"""B3 reference Job: rendering, least access, ordering and in-pod preflight. No cluster calls."""
import argparse
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from deployment.kubernetes import SPARK_DRIVER, render, role_secrets
from deployment.__main__ import job, succeeded
from deployment import node
from test_deployment_foundation import configuration


def policy_allows(resources, service, component):
    item = next(x for x in resources if x['kind'] == 'NetworkPolicy' and x['metadata']['name'] == 'gdelt-' + service)
    allowed = item['spec']['ingress'][0]['from'][0]['podSelector']['matchExpressions'][0]['values']
    return component in allowed


class ReferenceRenderingTests(unittest.TestCase):
    def setUp(self):
        self.rendered = render(configuration())
        self.resources = self.rendered['foundation']['items']
        self.reference = self.rendered['jobs']['reference']

    def test_job_runs_canonical_reference_on_the_epoch_volume_without_retries(self):
        spec = self.reference['spec'];pod = spec['template']['spec'];container = pod['containers'][0]
        self.assertEqual(self.reference['metadata']['name'], 'gdelt-reference')
        self.assertEqual(container['command'], ['python', '-m', 'deployment.node', 'reference'])
        self.assertEqual((spec['backoffLimit'], pod['restartPolicy']), (0, 'Never'))
        volumes = {v['name']: v for v in pod['volumes']}
        self.assertEqual(volumes['data']['persistentVolumeClaim']['claimName'], 'epoch')
        self.assertNotIn('scratch', volumes)
        self.assertIn({'name': 'data', 'mountPath': '/work'}, container['volumeMounts'])
        self.assertEqual(pod['nodeSelector'], configuration()['node_selectors']['services'])
        self.assertFalse(pod['automountServiceAccountToken'])

    def test_least_credentials_no_kafka_clickhouse_or_grafana(self):
        mounted = {v['secret']['secretName'] for v in self.reference['spec']['template']['spec']['volumes'] if 'secret' in v}
        self.assertEqual(mounted, {'gdelt-trust', *role_secrets('reference')})
        self.assertEqual(set(role_secrets('reference')), {'gdelt-spark', 'gdelt-object-owner', 'gdelt-canonical', 'gdelt-catalog'})
        for forbidden in ('kafka', 'clickhouse', 'grafana', 'admin', 'ingestion', 'bronze'):
            self.assertFalse(any(forbidden in m for m in mounted), forbidden)

    def test_spark_driver_service_follows_dedicated_label_not_component(self):
        service = next(x for x in self.resources if x['kind'] == 'Service' and x['metadata']['name'] == 'spark-driver')
        self.assertEqual(service['spec']['selector'][SPARK_DRIVER], 'true')
        self.assertNotIn('app.kubernetes.io/component', service['spec']['selector'])
        jobs = self.rendered['jobs']
        for mode in ('driver', 'serving', 'probe', 'reference'):
            self.assertEqual(jobs[mode]['spec']['template']['metadata']['labels'].get(SPARK_DRIVER), 'true', mode)
        for mode in ('initialize', 'health', 'ingestion', 'prepare'):
            self.assertNotIn(SPARK_DRIVER, jobs[mode]['spec']['template']['metadata']['labels'], mode)
        self.assertEqual(self.reference['spec']['template']['metadata']['labels']['app.kubernetes.io/component'], 'gdelt-reference')

    def test_network_policy_reaches_only_storage_and_spark(self):
        for service in ('postgres', 'seaweedfs'):
            self.assertTrue(policy_allows(self.resources, service, 'gdelt-reference'), service)
        for service in ('kafka', 'clickhouse', 'grafana'):
            self.assertFalse(policy_allows(self.resources, service, 'gdelt-reference'), service)
        spark = next(x for x in self.resources if x['kind'] == 'NetworkPolicy' and x['metadata']['name'] == 'gdelt-spark-private')
        self.assertIn('gdelt-reference', spark['spec']['podSelector']['matchExpressions'][0]['values'])


class ReferenceOrderingTests(unittest.TestCase):
    def run_job(self, jobs):
        def kube(c, args, body=None, missing=False):
            if args[0] == 'get':
                return jobs.get(args[2])
            created.append(body['metadata']['name']);return body
        created = []
        with patch('deployment.__main__.owned'), patch('deployment.__main__.kube', side_effect=kube):
            job(configuration(), 'reference', argparse.Namespace(execute=True))
        return created

    def test_reference_requires_successful_driver_and_no_unresolved_epoch_job(self):
        ok = {'status': {'completionTime': 't', 'succeeded': 1}}
        with self.assertRaisesRegex(ValueError, 'M06 must complete successfully'):
            self.run_job({})
        with self.assertRaisesRegex(ValueError, 'unresolved'):
            self.run_job({'gdelt-driver': {'status': {'failed': 1}}})  # failed driver stays unresolved
        with self.assertRaisesRegex(ValueError, 'unresolved'):
            self.run_job({'gdelt-driver': ok, 'gdelt-serving': {'status': {'active': 1}}})
        self.assertEqual(self.run_job({'gdelt-driver': ok}), ['gdelt-reference'])

    def test_succeeded_requires_completion_and_a_successful_pod(self):
        cases = [({'status': {'completionTime': 't', 'succeeded': 1}}, True), ({'status': {'succeeded': 1}}, False),
                 ({'status': {'completionTime': 't', 'succeeded': 1, 'failed': 1}}, False), (None, False)]
        for value, expected in cases:
            with patch('deployment.__main__.kube', return_value=value):
                self.assertIs(succeeded(configuration(), 'gdelt-driver'), expected)


class ReferencePreflightTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup)
        self.work = Path(self.temp.name)
        self.c = configuration()
        self.contract = {'query_epoch': 'abcdef012345', 'artifact': self.c['application_artifact']}
        raw = json.dumps(self.contract).encode()
        (self.work / 'contract.json').write_bytes(raw)
        prepared = self.work / 'prepared/abcdef012345';prepared.mkdir(parents=True)
        (prepared / 'contract.json').write_bytes(raw)
        (prepared / 'state.json').write_text(json.dumps({'state': 'COMPLETE'}))
        (self.work / 'execution/runs').mkdir(parents=True)

    def record(self, name, **values):
        base = {'run_id': name, 'started_at': '2026-12-07T00:00:00+00:00', 'exit_status': 0,
                'spark_stopped': True, 'query_epoch': 'abcdef012345'}
        (self.work / 'execution/runs' / (name + '.json')).write_text(json.dumps({**base, **values}))

    def test_completed_execution_requires_bound_successful_m06_run(self):
        with self.assertRaisesRegex(ValueError, 'No M06 driver execution'):
            node.completed_execution(self.work)
        self.record('old', started_at='2026-12-07T00:00:00+00:00')
        self.record('new', started_at='2026-12-07T01:00:00+00:00', exit_status=1)
        with self.assertRaisesRegex(ValueError, 'did not complete successfully'):
            node.completed_execution(self.work)
        self.record('newest', started_at='2026-12-07T02:00:00+00:00')
        self.assertEqual(node.completed_execution(self.work)[1]['run_id'], 'newest')
        (self.work / 'prepared/abcdef012345/state.json').write_text(json.dumps({'state': 'FAILED'}))
        with self.assertRaisesRegex(ValueError, 'COMPLETE prepared epoch'):
            node.completed_execution(self.work)

    def test_reference_runs_canonical_implementation_once_and_prints_evidence(self):
        self.record('ok')
        calls = []

        def fake_run(contract, directory, ivy):
            calls.append((str(contract), str(directory), ivy))
            Path(directory).mkdir(parents=True, exist_ok=True)
            (Path(directory) / 'reference-result.json').write_text(json.dumps({'result': 'PASS'}))
        owner = {'state': 'STOPPED'}
        control = type('C', (), {'get': lambda self, t, k: owner, 'close': lambda self: None})
        with patch('processing.batch.reference.run', side_effect=fake_run), \
                patch('storage.control.Control', lambda dsn: control()), \
                patch('storage.manifests.artifact', return_value=('r', self.c['application_artifact'])), \
                patch.dict('os.environ', {'M04_CANONICAL_DSN': 'unused'}), \
                patch('sys.stdout', new_callable=io.StringIO) as out:
            node.reference(self.c, self.work)
            self.assertEqual(calls, [(str(self.work / 'contract.json'), str(self.work / 'reference'), '/opt/ivy')])
            printed = json.loads(out.getvalue().strip().splitlines()[-1])
            self.assertEqual((printed['reference'], printed['query_epoch']), ('PASS', 'abcdef012345'))
            with self.assertRaisesRegex(ValueError, 'Reference evidence exists'):
                node.reference(self.c, self.work)
            owner['state'] = 'RUNNING';(self.work / 'reference/reference-result.json').unlink()
            with self.assertRaisesRegex(ValueError, 'Canonical owner unresolved'):
                node.reference(self.c, self.work)
            self.assertEqual(len(calls), 1)

    def test_reference_namespace_isolation_is_the_canonical_one(self):
        # ADR-004 D3: isolated reference GOLD over the pinned accepted canonical Silver head; no
        # per-epoch Bronze-to-Silver rebuild. Completeness, repairs and M06 endpoints still gate it.
        source = Path('processing/batch/reference.py').read_text()
        self.assertIn("reference_namespace = 'p4_refgold_' + contract['query_epoch'][:12]", source)
        self.assertNotIn("p3_ref_", source)                                   # no reference Silver rebuild
        self.assertIn("reference_gold.run(scope['ends'], contract['as_of'], settings.namespace)", source)
        self.assertIn("Silver(settings, bronze, spark).read_head()", source)  # pinned accepted head
        self.assertIn("complete_source_versions", source)
        self.assertIn("Required repairs have not completed", source)
        for check in ('audit_source', 'renormalization_mismatch', 'canonical_sql', 'compare_all', 'pending_correction'):
            self.assertIn(check, source)


if __name__ == '__main__':
    unittest.main()
