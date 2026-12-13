"""B2 verification Job, credential isolation, evidence and collection. No cluster calls."""
import argparse
import hashlib
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from deployment import node
from deployment.kubernetes import SPARK_DRIVER, render, role_secrets
from deployment.settings import SECRET_KEYS
from deployment.__main__ import job, job_record, main, pod_record, secrets
from test_deployment_foundation import configuration
from test_deployment_reference import policy_allows


def secret_names(template):
    return {v['secret']['secretName'] for v in template['spec']['volumes'] if 'secret' in v}


class VerificationRenderingTests(unittest.TestCase):
    def setUp(self):
        self.rendered = render(configuration())
        self.resources = self.rendered['foundation']['items']
        self.verify = self.rendered['jobs']['verify']

    def test_dedicated_job_on_epoch_volume_with_verifier_role_only(self):
        pod = self.verify['spec']['template']['spec'];container = pod['containers'][0]
        self.assertEqual(container['command'], ['python', '-m', 'deployment.node', 'verify'])
        self.assertEqual((self.verify['spec']['backoffLimit'], pod['restartPolicy']), (0, 'Never'))
        self.assertIn({'name': 'data', 'mountPath': '/work'}, container['volumeMounts'])
        self.assertEqual(secret_names(self.verify['spec']['template']), {'gdelt-trust', *role_secrets('verifier')})
        self.assertEqual(set(role_secrets('verifier')), {'gdelt-canonical', 'gdelt-clickhouse-reader', 'gdelt-grafana-verifier'})
        labels = self.verify['spec']['template']['metadata']['labels']
        self.assertEqual(labels['app.kubernetes.io/component'], 'gdelt-verify')
        self.assertNotIn(SPARK_DRIVER, labels)

    def test_grafana_credentials_reach_only_the_verification_job(self):
        self.assertEqual(SECRET_KEYS['gdelt-grafana-verifier'], ['username', 'password'])
        for mode, template in self.rendered['jobs'].items():
            mounted = secret_names(template['spec']['template'])
            if mode != 'verify':
                self.assertFalse({'gdelt-grafana-verifier', 'gdelt-grafana'} & mounted, mode)
        for item in self.resources:
            if item['kind'] in ('StatefulSet', 'Deployment'):
                spec = item['spec']['template']['spec']
                mounted = secret_names(item['spec']['template'])
                env = json.dumps(spec['containers'][0].get('env', []))
                self.assertNotIn('gdelt-grafana-verifier', mounted | ({'x'} if 'grafana-verifier' in env else set()), item['metadata']['name'])

    def test_network_policy_grants_verification_only_what_it_needs(self):
        for service in ('grafana', 'clickhouse', 'postgres'):
            self.assertTrue(policy_allows(self.resources, service, 'gdelt-verify'), service)
        for service in ('kafka', 'seaweedfs'):
            self.assertFalse(policy_allows(self.resources, service, 'gdelt-verify'), service)
        grafana = next(x for x in self.resources if x['kind'] == 'NetworkPolicy' and x['metadata']['name'] == 'gdelt-grafana')
        allowed = grafana['spec']['ingress'][0]['from'][0]['podSelector']['matchExpressions'][0]['values']
        self.assertEqual(sorted(allowed), ['gdelt-health', 'gdelt-telemetry', 'gdelt-verify'])  # not broadly all workloads; M09 probe
        self.assertEqual(grafana['spec']['ingress'][0]['ports'], [{'port': 3000, 'protocol': 'TCP'}])

    def test_no_service_or_policy_exposes_plaintext_s3(self):
        for item in self.resources:
            if item['kind'] == 'Service' and item['metadata']['name'].startswith('seaweedfs'):
                self.assertEqual([p['port'] for p in item['spec']['ports']], [8334])
            if item['kind'] == 'NetworkPolicy':
                ports = [p.get('port') for rule in item['spec'].get('ingress', []) + item['spec'].get('egress', [])
                         for p in rule.get('ports', [])]
                self.assertNotIn(8333, ports, item['metadata']['name'])


class VerificationOrderingTests(unittest.TestCase):
    def attempt(self, jobs):
        created = []

        def kube(c, args, body=None, missing=False):
            if args[0] == 'get':
                return jobs.get(args[2])
            created.append(body['metadata']['name']);return body
        with patch('deployment.__main__.owned'), patch('deployment.__main__.kube', side_effect=kube):
            job(configuration(), 'verify', argparse.Namespace(execute=True))
        return created

    def test_verification_requires_driver_reference_and_serving_success(self):
        ok = {'status': {'completionTime': 't', 'succeeded': 1}}
        with self.assertRaisesRegex(ValueError, r'\(gdelt-reference\)'):
            self.attempt({'gdelt-driver': ok, 'gdelt-serving': ok})
        with self.assertRaisesRegex(ValueError, r'\(gdelt-serving\)'):
            self.attempt({'gdelt-driver': ok, 'gdelt-reference': ok})
        self.assertEqual(self.attempt({'gdelt-driver': ok, 'gdelt-reference': ok, 'gdelt-serving': ok}), ['gdelt-verify'])

    def test_grafana_admin_cannot_be_the_verifier(self):
        c = configuration()
        with tempfile.TemporaryDirectory() as tmp:
            for name, keys in SECRET_KEYS.items():
                folder = Path(tmp) / name;folder.mkdir()
                for key in keys:
                    p = folder / key;p.write_text('test-only-credential');p.chmod(0o600)
            with patch('deployment.certificates.validate'):
                self.assertEqual(secrets(c, tmp, False)['action'], 'VALIDATED_ONLY')
                (Path(tmp) / 'gdelt-grafana-verifier/username').write_text('admin\n')
                with self.assertRaisesRegex(ValueError, 'not admin'):
                    secrets(c, tmp, False)

    def test_configure_exports_verifier_only_when_mounted(self):
        c = configuration();domain = f"{c['namespace']}.svc.{c['cluster_dns']}"
        files = {'/run/credentials/grafana-verifier/username': 'verifier', '/run/credentials/grafana-verifier/password': 'pw-test'}
        mounted = {'/run/credentials/grafana-verifier'}
        with patch.dict(os.environ, {}, clear=True), patch.object(node.Path, 'is_dir', lambda self: str(self) in mounted), \
                patch.object(node.Path, 'mkdir', lambda self, **k: None), patch.object(node, 'read', lambda p: files[str(p)]):
            node.configure(c)
            self.assertEqual(os.environ['M08_GRAFANA_URL'], f'https://grafana.{domain}:3000')
            self.assertEqual((os.environ['M08_GRAFANA_USER'], os.environ['GRAFANA_PASSWORD']), ('verifier', 'pw-test'))
        mounted.clear()
        with patch.dict(os.environ, {}, clear=True), patch.object(node.Path, 'is_dir', lambda self: False), \
                patch.object(node.Path, 'mkdir', lambda self, **k: None):
            node.configure(c)
            self.assertNotIn('GRAFANA_PASSWORD', os.environ)


class EvidenceTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup)
        self.work = Path(self.temp.name)
        # verify() enforces contract = configuration = packaged artifact (R2 scoped rule); align the fixture with it.
        patcher = patch('storage.manifests.artifact', lambda: ('rev', configuration()['application_artifact']))
        patcher.start();self.addCleanup(patcher.stop)

    def write(self, relative, text='x'):
        path = self.work / relative;path.parent.mkdir(parents=True, exist_ok=True);path.write_text(text);return path

    def test_manifest_covers_evidence_and_excludes_archives_scratch_and_transients(self):
        for keep in ('prepared/k/contract.json', 'prepared/k/input.json', 'execution/runs/r.json',
                     'execution/checkpoint/commits/0', 'reference/reference-result.json', 'serving/receipt.json',
                     'evidence/driver.json', 'worker-probe.json', 'verification/verification-result.json'):
            self.write(keep, keep)
        for drop in ('acquisition/landing/a.zip', 'scratch/spill', 'prepared/.lock', 'prepared/k/.pending-x',
                     'execution/scratch/tmp', 'verification/evidence-manifest.json', 'contract.json'):
            self.write(drop)
        manifest = node.evidence_manifest(self.work, exclude=('verification/evidence-manifest.json',))
        self.assertEqual(set(manifest), {'prepared/k/contract.json', 'prepared/k/input.json', 'execution/runs/r.json',
                                         'execution/checkpoint/commits/0', 'reference/reference-result.json',
                                         'serving/receipt.json', 'evidence/driver.json', 'worker-probe.json',
                                         'verification/verification-result.json'})
        self.assertEqual(manifest['worker-probe.json'], hashlib.sha256(b'worker-probe.json').hexdigest())

    def staged(self, reference='PASS'):
        contract = {'query_epoch': 'abcdef012345', 'artifact': configuration()['application_artifact']};raw = json.dumps(contract).encode()
        (self.work / 'contract.json').write_bytes(raw)
        self.write('prepared/abcdef012345/contract.json').write_bytes(raw)
        self.write('prepared/abcdef012345/state.json', json.dumps({'state': 'COMPLETE'}))
        self.write('prepared/abcdef012345/input.json', '{}')
        self.write('execution/runs/r.json', json.dumps({'run_id': 'r', 'started_at': '2026-12-01T00:00:00+00:00', 'finished_at': '2026-12-01T00:05:00+00:00', 'exit_status': 0,
                                                       'spark_stopped': True, 'query_epoch': 'abcdef012345'}))
        self.write('reference/reference-result.json', json.dumps({'result': reference}))
        self.write('serving/receipt.json', '{}')
        self.write('evidence/driver.json', json.dumps({'pod': 'driver-pod', 'node': 'n1'}))
        self.write('evidence/executors-r.json', json.dumps({'state': 'RECORDED', 'distinct_hosts': ['10.0.0.5', '10.0.0.6']}))

    def test_verify_refuses_a_contract_frozen_with_another_artifact(self):
        self.staged()
        raw = json.dumps({'query_epoch': 'abcdef012345', 'artifact': 'f' * 64}).encode()
        (self.work / 'contract.json').write_bytes(raw);(self.work / 'prepared/abcdef012345/contract.json').write_bytes(raw)
        with patch('serving.real.run') as run:
            with self.assertRaisesRegex(ValueError, 'Execution/image artifact differs'):
                node.verify(configuration(), self.work)
            run.assert_not_called()
        self.assertFalse((self.work / 'verification').exists())

    def test_verify_uses_split_layout_actual_identities_and_writes_manifest(self):
        self.staged()
        calls = []

        def fake_run(root, *, verify_only, identities, paths):
            calls.append((verify_only, identities, paths))
            self.write('verification/verification-result.json', '{"result":"PASS"}')
            return {'result': 'PASS', 'publication_id': 'pub-1'}
        with patch('serving.real.run', side_effect=fake_run), patch('sys.stdout', new_callable=io.StringIO) as out:
            node.verify(configuration(), self.work)
        verify_only, identities, paths = calls[0]
        self.assertTrue(verify_only)
        self.assertEqual(paths, {'contract': self.work / 'contract.json', 'input': self.work / 'prepared/abcdef012345/input.json',
                                 'runtime': self.work / 'execution', 'publication': self.work / 'serving',
                                 'output': self.work / 'verification'})
        self.assertEqual(identities['driver'], [{'pod': 'driver-pod', 'node': 'n1'}])
        self.assertEqual(identities['m06_run']['run_id'], 'r')
        self.assertEqual(identities['executor_placement']['distinct_hosts'], ['10.0.0.5', '10.0.0.6'])
        self.assertEqual(identities['reference']['result'], 'PASS')
        manifest = json.loads((self.work / 'verification/evidence-manifest.json').read_text())
        self.assertIn('reference/reference-result.json', manifest['files'])
        self.assertNotIn('verification/evidence-manifest.json', manifest['files'])
        printed = json.loads(out.getvalue().strip().splitlines()[-1])
        self.assertEqual(printed['evidence_manifest_sha256'],
                         hashlib.sha256((self.work / 'verification/evidence-manifest.json').read_bytes()).hexdigest())
        with self.assertRaisesRegex(ValueError, 'Verification evidence exists'):
            node.verify(configuration(), self.work)

    def test_verify_requires_passing_reference_and_serving_evidence(self):
        self.staged(reference='FAIL')
        with patch('serving.real.run') as run:
            with self.assertRaisesRegex(ValueError, 'PASSING reference'):
                node.verify(configuration(), self.work)
            self.write('reference/reference-result.json', json.dumps({'result': 'PASS'}))
            (self.work / 'serving/receipt.json').unlink()
            with self.assertRaisesRegex(ValueError, 'No M07 serving evidence'):
                node.verify(configuration(), self.work)
            run.assert_not_called()


class PlacementAndRetryTests(EvidenceTests):
    def test_verification_requires_m06_executors_on_two_hosts(self):
        self.staged()
        for placement in ({'state': 'UNAVAILABLE', 'error_type': 'URLError'}, {'state': 'RECORDED', 'distinct_hosts': ['10.0.0.5']}):
            self.write('evidence/executors-r.json', json.dumps(placement))
            with patch('serving.real.run') as run:
                with self.assertRaisesRegex(ValueError, 'two distinct worker hosts'):
                    node.verify(configuration(), self.work)
                run.assert_not_called()

    def test_placement_reads_master_and_workers_for_the_run_window_only(self):
        c = configuration();master_url = f"http://spark-master.{c['namespace']}.svc.{c['cluster_dns']}:8080/json/"
        start = 1796083200000  # 2026-12-01T00:00:00Z in ms
        pages = {master_url: {'workers': [{'id': 'w0', 'host': '10.0.0.5', 'webuiaddress': 'http://10.0.0.5:8081'},
                                          {'id': 'w1', 'host': '10.0.0.6', 'webuiaddress': 'http://10.0.0.6:8081/'}],
                              'completedapps': [{'id': 'app-m06', 'name': 'gdelt-m04', 'starttime': start + 5000},
                                                {'id': 'app-old', 'name': 'gdelt-m04', 'starttime': start - 3600000},
                                                {'id': 'app-probe', 'name': 'gdelt-a1-runtime-probe', 'starttime': start + 6000}]},
                 'http://10.0.0.5:8081/json/': {'finishedexecutors': [{'id': 0, 'appid': 'app-m06'}, {'id': 9, 'appid': 'app-old'}]},
                 'http://10.0.0.6:8081/json/': {'executors': [], 'finishedexecutors': [{'id': 1, 'appid': 'app-m06'}, {'id': 2, 'appid': 'app-probe'}]}}
        result = node.executor_placement(c, '2026-12-01T00:00:00+00:00', '2026-12-01T00:05:00+00:00', fetch=pages.__getitem__)
        self.assertEqual(result['applications'], ['app-m06'])
        self.assertEqual(result['distinct_hosts'], ['10.0.0.5', '10.0.0.6'])
        self.assertEqual([e['executor_id'] for e in result['executors']], [0, 1])

    def test_placement_failure_is_recorded_without_failing_the_completed_run(self):
        self.staged()
        with patch.object(node, 'executor_placement', side_effect=OSError('master unreachable')), \
                patch('sys.stdout', new_callable=io.StringIO) as out:
            placement = node.record_placement(configuration(), self.work)
        self.assertEqual((placement['state'], placement['error_type'], placement['run_id']), ('UNAVAILABLE', 'OSError', 'r'))
        self.assertEqual(json.loads((self.work / 'evidence/executors-r.json').read_text())['state'], 'UNAVAILABLE')
        self.assertIn('"executor_placement": "UNAVAILABLE"', out.getvalue())

    def first_verification(self, result):
        def fake_run(root, *, verify_only, identities, paths):
            Path(paths['output']).mkdir(parents=True, exist_ok=True)
            (Path(paths['output']) / 'verification-result.json').write_text(json.dumps(result))
            return result
        return fake_run

    def test_identical_completed_retry_must_leave_release_and_facts_unchanged(self):
        self.staged()
        original = {'result': 'PASS', 'publication_id': 'pub-1', 'source_generation': 'g', 'counts': {'windows': 3},
                    'canonical_counts': {'events': 1}, 'scope': 's'}
        with patch('sys.stdout', new_callable=io.StringIO):
            with self.assertRaisesRegex(ValueError, 'needs the first verification'):
                node.verify(configuration(), self.work, retry=True)
            with patch('serving.real.run', side_effect=self.first_verification(original)):
                node.verify(configuration(), self.work)
            with patch('serving.real.run', side_effect=self.first_verification(original)) as run:
                node.verify(configuration(), self.work, retry=True)
                self.assertEqual(run.call_args.kwargs['paths']['output'], self.work / 'verification-retry')
            comparison = json.loads((self.work / 'verification-retry/retry-comparison.json').read_text())
            self.assertEqual(comparison['result'], 'UNCHANGED')
            manifest = json.loads((self.work / 'verification-retry/evidence-manifest.json').read_text())['files']
            self.assertIn('verification/verification-result.json', manifest)
            self.assertNotIn('verification-retry/evidence-manifest.json', manifest)
            (self.work / 'verification-retry/verification-result.json').unlink()
            changed = dict(original, publication_id='pub-2')
            with patch('serving.real.run', side_effect=self.first_verification(changed)):
                with self.assertRaisesRegex(ValueError, 'changed logical facts or the active release: publication_id'):
                    node.verify(configuration(), self.work, retry=True)

    def test_second_retry_is_refused_by_the_evidence_guard_without_running(self):
        """O9 (2026-12-10): a repeated `verify -- retry` on an epoch whose retry already passed must stop at the
        create-only guard before any serving run, leaving the first retry evidence byte-identical."""
        self.staged()
        original = {'result': 'PASS', 'publication_id': 'pub-1', 'source_generation': 'g', 'counts': {'windows': 3},
                    'canonical_counts': {'events': 1}, 'scope': 's'}
        with patch('sys.stdout', new_callable=io.StringIO):
            with patch('serving.real.run', side_effect=self.first_verification(original)):
                node.verify(configuration(), self.work)
                node.verify(configuration(), self.work, retry=True)
            before = {p: p.read_bytes() for p in sorted((self.work / 'verification-retry').rglob('*')) if p.is_file()}
            with patch('serving.real.run') as run:
                with self.assertRaisesRegex(ValueError, '^Verification evidence exists; preserve it$'):
                    node.verify(configuration(), self.work, retry=True)
                run.assert_not_called()
        after = {p: p.read_bytes() for p in sorted((self.work / 'verification-retry').rglob('*')) if p.is_file()}
        self.assertEqual(before, after)

    def test_verify_job_accepts_only_optional_retry(self):
        spec = job(configuration(), 'verify', argparse.Namespace(execute=False, arguments=['--', 'retry']))['job']
        self.assertEqual(spec['spec']['template']['spec']['containers'][0]['args'], ['retry'])
        with self.assertRaisesRegex(ValueError, 'optional retry'):
            job(configuration(), 'verify', argparse.Namespace(execute=False, arguments=['--', 'anything']))

    def test_verify_mode_dispatches_to_epoch_verification_not_runtime_identity(self):
        # Regression (B4, attempt 7): a function-local `from deployment.runtime import verify`
        # in node.main shadowed node.verify, so `verify` Jobs failed with TypeError.
        called = []
        identity = {'processing_artifact': 'artifact'}
        with patch.object(node, 'load', return_value={'application_artifact': 'artifact'}), \
                patch.object(node, 'configure', return_value='domain'), \
                patch('deployment.runtime.verify', return_value=identity), \
                patch.object(node, 'verify', side_effect=lambda c, work, retry=False: called.append((str(work), retry))), \
                patch.dict(os.environ, {'GDELT_CONFIG': '/dev/null'}):
            self.assertEqual(node.main(['verify']), 0)
            self.assertEqual(node.main(['verify', 'retry']), 0)
        self.assertEqual(called, [('/work', False), ('/work', True)])


class RealVerificationLayoutTests(unittest.TestCase):
    """serving.real.run: explicit split paths and no invented subprocess records."""

    def doubles(self):
        from serving.projection import digest
        contract = {'gold_namespace': 'g', 'silver_namespace': 's', 'destination': {'topics': {}}}
        release = {'source_generation': 'gen', 'publication_id': 'pub'}
        rows = {'windows': [{'a': 1}], 'baselines': [], 'bursts': []}
        inventory = {k: {'count': digest(v)[0], 'sha256': digest(v)[1]} for k, v in rows.items()}
        heads = {'gold:g': {'generation_id': 'gen', 'operation_id': 'op'},
                 's': {'complete_source_versions': list(range(6)), 'canonical_counts': {'events': 1}}}

        class Control:
            def __init__(self, dsn): pass
            def get(self, table, key): return heads.get(key) if table == 'heads' else {'plan': {}}
            def rows(self, table): return [{'plan': {'publication_id': 'pub', 'inventory': inventory}}]
            def close(self): pass

        class Client:
            def __init__(self, settings): pass
            def query(self, sql, params=None):
                if 'active_releases' in sql: return [release]
                if 'GROUP BY eligibility' in sql: return [{'eligibility': 'INSUFFICIENT_HISTORY', 'rows': 1, 'max_support': 0}]
                return rows[sql.split('active_')[1].split()[0]]
        return contract, Control, Client

    def run_real(self, paths, identities):
        from serving import real
        contract, Control, Client = self.doubles()
        Path(paths['contract']).write_text(json.dumps(contract))
        Path(paths['input']).write_text(json.dumps({'source_manifests': [{'source_slot_utc': '20261106001500'}]}))
        with patch.object(real, 'Control', Control), patch.object(real, 'Client', Client), \
                patch.object(real, 'StorageSettings', type('S', (), {'environment': staticmethod(lambda r: type('X', (), {'control_dsn': ''})())})), \
                patch.object(real, 'Settings', type('S', (), {'environment': staticmethod(lambda r: None)})), \
                patch('serving.dashboard.verify.run', return_value={'result': 'PASS'}), patch('sys.stdout', new_callable=io.StringIO):
            return real.run(paths['output'], verify_only=True, identities=identities, paths=paths)

    def test_split_layout_records_identities_and_runtime_paths(self):
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp);(work / 'execution/checkpoint.batches').mkdir(parents=True)
            (work / 'execution/checkpoint.batches/0.complete.json').write_text('{}')
            (work / 'prepared').mkdir()
            paths = {'contract': work / 'contract.json', 'input': work / 'prepared/input.json', 'runtime': work / 'execution',
                     'publication': work / 'serving', 'output': work / 'verification'}
            result = self.run_real(paths, {'driver': [{'pod': 'p'}]})
            self.assertIsNone(result['commands'])
            self.assertEqual(result['execution_identities'], {'driver': [{'pod': 'p'}]})
            self.assertEqual(result['checkpoint'], str(work / 'execution/checkpoint'))
            self.assertEqual(result['micro_batches'], 1)
            self.assertTrue((work / 'verification/verification-result.json').is_file())
            self.assertFalse((work / 'verification/commands.json').exists())

    def test_without_identities_or_commands_record_verification_refuses(self):
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp)
            paths = {'contract': work / 'contract.json', 'input': work / 'input.json', 'runtime': work / 'runtime',
                     'publication': work / 'publication', 'output': work}
            with self.assertRaisesRegex(ValueError, 'must pass the actual execution identities'):
                self.run_real(paths, None)

    def test_local_default_layout_is_unchanged(self):
        from serving.real import layout
        root = Path('/tmp/real-run')
        self.assertEqual(layout(root), {'contract': root / 'contract.json', 'input': root / 'input.json',
                                        'runtime': root / 'runtime', 'publication': root / 'publication', 'output': root})
        with self.assertRaisesRegex(ValueError, 'Unknown verification path'):
            layout(root, {'other': '/x'})


class CollectionTests(unittest.TestCase):
    POD = {'metadata': {'name': 'gdelt-verify-abc', 'uid': 'u1', 'labels': {'app.kubernetes.io/component': 'gdelt-verify'},
                        'ownerReferences': [{'kind': 'Job', 'name': 'gdelt-verify'}]},
           'spec': {'nodeName': 'node-a'},
           'status': {'phase': 'Succeeded', 'startTime': 's0', 'containerStatuses': [
               {'name': 'driver', 'image': 'img', 'imageID': 'sha', 'restartCount': 0,
                'state': {'terminated': {'exitCode': 0, 'reason': 'Completed', 'startedAt': 's1', 'finishedAt': 'f1'}}}]}}

    def test_pod_and_job_records_include_exit_code_reason_and_timing(self):
        record = pod_record(self.POD)
        self.assertEqual((record['job'], record['node'], record['component']), ('gdelt-verify', 'node-a', 'gdelt-verify'))
        self.assertIsNone(record['podIP'])
        self.assertEqual(pod_record({**self.POD, 'status': {**self.POD['status'], 'podIP': '10.0.0.5'}})['podIP'], '10.0.0.5')
        self.assertEqual(record['images'][0], {'name': 'driver', 'image': 'img', 'imageID': 'sha', 'restartCount': 0,
                                               'state': 'terminated', 'startedAt': 's1', 'finishedAt': 'f1',
                                               'exitCode': 0, 'reason': 'Completed'})
        job = job_record({'metadata': {'name': 'gdelt-verify', 'uid': 'j1'}, 'status': {
            'startTime': 's', 'completionTime': 'c', 'succeeded': 1,
            'conditions': [{'type': 'Complete', 'status': 'True', 'reason': None, 'lastTransitionTime': 'c', 'message': 'm'}]}})
        self.assertEqual((job['completionTime'], job['succeeded'], job['failed']), ('c', 1, 0))
        self.assertNotIn('message', job['conditions'][0])

    def test_collect_keeps_job_logs_with_digests_and_never_secrets(self):
        c = configuration()
        service = dict(self.POD, metadata=dict(self.POD['metadata'], name='postgres-0', ownerReferences=[]))

        def kube(config, args, body=None, missing=False):
            return {'items': [self.POD, service]} if args[1] == 'pods' else {'items': []}

        class Done:
            returncode = 0;stdout = b'{"verification":"PASS"}\n'
        with tempfile.TemporaryDirectory() as tmp, patch('deployment.__main__.owned'), \
                patch('deployment.__main__.kube', side_effect=kube), patch('deployment.__main__.load', return_value=c), \
                patch('deployment.__main__.subprocess.run', return_value=Done()) as run, \
                patch('sys.stdout', new_callable=io.StringIO):
            output = Path(tmp) / 'evidence'
            main(['--config', 'unused.json', 'collect', '--output', str(output)])
            identities = json.loads((output / 'cluster-identities.json').read_text())
            self.assertEqual(identities['pods'][0]['images'][0]['exitCode'], 0)
            self.assertEqual(identities['jobs'], [])
            self.assertEqual(json.loads((output / 'logs.json').read_text()),
                             {'gdelt-verify-abc': hashlib.sha256(Done.stdout).hexdigest()})
            self.assertEqual([x.name for x in (output / 'logs').iterdir()], ['gdelt-verify-abc.log'])
            self.assertEqual(run.call_count, 1)  # only Job pods, never stateful service logs here


class PlaintextS3Tests(unittest.TestCase):
    def test_gate_requires_every_pod_address_to_be_unreachable(self):
        from deployment.initialize import plaintext_s3_blocked
        c = configuration()
        addresses = [(2, 1, 6, '', ('10.0.0.5', 8333)), (2, 1, 6, '', ('10.0.0.6', 8333))]
        with patch('socket.getaddrinfo', return_value=addresses) as lookup, \
                patch('socket.create_connection', side_effect=TimeoutError('dropped by NetworkPolicy')):
            self.assertEqual(plaintext_s3_blocked(c), 'BLOCKED')
            self.assertEqual(lookup.call_args.args[0], f"seaweedfs-headless.{c['namespace']}.svc.{c['cluster_dns']}")

        class Open:
            def __enter__(self): return self
            def __exit__(self, *a): return False
        with patch('socket.getaddrinfo', return_value=addresses), patch('socket.create_connection', return_value=Open()):
            with self.assertRaisesRegex(ValueError, '8333 is reachable'):
                plaintext_s3_blocked(c)
        with patch('socket.getaddrinfo', return_value=[]):
            with self.assertRaisesRegex(ValueError, 'isolation unproven'):
                plaintext_s3_blocked(c)


if __name__ == '__main__':
    unittest.main()
