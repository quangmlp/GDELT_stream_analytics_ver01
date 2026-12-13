"""C5 deployment-aware recovery and H1 attempt markers (synthetic Kubernetes/Spark/control state)."""
import copy
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from test_deployment_foundation import configuration
from deployment import node
from deployment.recovery import PROOF_SCHEMA, kube_proof, recover, spark_proof

NOW = datetime(2026, 12, 9, 13, 0, tzinfo=timezone.utc)


def pod(name='gdelt-driver-x', uid='u1', node_name='n1', phase='Failed', terminated=True):
    status = {'state': {'terminated': {'exitCode': 1, 'reason': 'Error', 'startedAt': 's', 'finishedAt': 'f'}}} if terminated else {'state': {'running': {}}}
    return {'metadata': {'name': name, 'uid': uid, 'labels': {'app.kubernetes.io/component': 'driver', 'job-name': 'gdelt-driver'}},
            'spec': {'nodeName': node_name}, 'status': {'phase': phase, 'containerStatuses': [status]}}


def nodes(*ready):
    return [{'metadata': {'name': n}, 'status': {'conditions': [{'type': 'Ready', 'status': 'True' if ok else 'Unknown'}]}} for n, ok in ready]


class KubernetesProofTests(unittest.TestCase):
    def test_terminated_pod_on_ready_node_is_proof(self):
        proof = kube_proof([pod()], nodes(('n1', True)), at='t')
        self.assertEqual((proof['schema'], proof['driver_pods'][0]['uid']), (PROOF_SCHEMA, 'u1'))

    def test_ambiguous_states_refuse(self):
        cases = [([pod(phase='Running', terminated=False)], nodes(('n1', True)), (), 'not terminated'),
                 ([pod()], nodes(('n1', False)), (), 'not Ready; fence it'),
                 ([pod()], nodes(('n2', True)), (), 'absent; pass it as fenced'),
                 ([pod()], nodes(('n1', True)), ('n1',), 'claimed fenced but still registered')]
        for pods, ns, fenced, message in cases:
            with self.subTest(message=message), self.assertRaisesRegex(ValueError, message):
                kube_proof(pods, ns, fenced=fenced)

    def test_h2_fenced_unreachable_node_after_vm_removal(self):
        proof = kube_proof([pod(node_name='lost')], nodes(('n1', True)), fenced=('lost',))
        self.assertTrue(proof['driver_pods'][0]['node_fenced']);self.assertEqual(proof['fenced_nodes'], ['lost'])


class SparkProofTests(unittest.TestCase):
    def fetch(self, master, workers):
        return lambda url: master if url == 'm' else workers[url]

    def test_requires_no_application_and_no_executor(self):
        clean = {'activeapps': [], 'workers': [{'id': 'w0', 'webuiaddress': 'http://w0', 'state': 'ALIVE'}]}
        self.assertEqual(spark_proof(self.fetch(clean, {'http://w0/json/': {'executors': []}}), 'm')['active_applications'], [])
        with self.assertRaisesRegex(ValueError, 'active Spark applications'):
            spark_proof(self.fetch({**clean, 'activeapps': [{'id': 'a', 'name': 'gdelt-m04'}]}, {'http://w0/json/': {'executors': []}}), 'm')
        with self.assertRaisesRegex(ValueError, 'still runs executors'):
            spark_proof(self.fetch(clean, {'http://w0/json/': {'executors': [{'appid': 'a'}]}}), 'm')
        with self.assertRaisesRegex(ValueError, 'no workers'):
            spark_proof(self.fetch({'activeapps': [], 'workers': []}, {}), 'm')


class Control:
    def __init__(self, owner=None, claim=None, dirty=()):
        self.data = {('owners', 'canonical'): owner, ('heads', 'm06:claim:p5_g_cday'): claim};self.dirty = list(dirty);self.released = []

    def get(self, table, key): return copy.deepcopy(self.data.get((table, key)))

    def rows(self, table): return copy.deepcopy(self.dirty)

    def release_owner(self, key, token, previous_owner_stopped=False):
        assert previous_owner_stopped;self.released.append(token)


class RecoverTests(unittest.TestCase):
    def setUp(self):
        self.t = tempfile.TemporaryDirectory();self.addCleanup(self.t.cleanup);self.work = Path(self.t.name)
        self.contract = json.dumps({'query_epoch': 'k', 'gold_namespace': 'p5_g_cday'}).encode()
        (self.work / 'contract.json').write_bytes(self.contract);self.sha = hashlib.sha256(self.contract).hexdigest()
        self.marker = {'attempt_id': 'a1', 'state': 'STARTED', 'started_at': '2026-12-09T12:00:00+00:00', 'pod_uid': 'u1',
                       'config_sha256': 'cfg', 'artifact': 'art', 'contract_sha256': self.sha, 'query_epoch': 'k'}
        (self.work / 'execution' / 'attempts').mkdir(parents=True);self.write(self.marker)
        self.proof = kube_proof([pod()], nodes(('n1', True)), at='t')
        clean = {'activeapps': [], 'workers': [{'id': 'w0', 'webuiaddress': 'http://w0'}]}
        self.fetch = lambda url: clean if url == 'm' else {'executors': []}

    def write(self, marker):
        (self.work / 'execution' / 'attempts' / (marker['attempt_id'] + '.json')).write_text(json.dumps(marker))

    def run_recover(self, control, **kw):
        options = dict(control=control, config_sha256='cfg', artifact='art', fetch=self.fetch, master_url='m',
                       validate_offsets=lambda c, p: None, now=NOW)
        options.update(kw)
        return recover(self.work, self.proof, **options)

    def test_proved_stop_releases_only_the_attempt_owner_and_unblocks_retry(self):
        control = Control(owner={'state': 'RUNNING', 'token': 'tok', 'started_at': '2026-12-09T12:00:05+00:00'})
        self.assertTrue(node.unresolved_attempts(self.work))
        result = self.run_recover(control)
        self.assertEqual((result['resolved'], result['owner_released'], control.released), (['a1'], True, ['tok']))
        self.assertFalse(node.unresolved_attempts(self.work))
        self.assertTrue((self.work / 'execution' / 'attempts' / 'a1.resolved.json').is_file())

    def test_refusals_write_nothing(self):
        stale = dict(config_sha256='other')
        cases = [
            ('Ambiguous driver loss', lambda: setattr(self, 'proof', {**self.proof, 'driver_pods': []}), Control(), {}),
            ('Stale identity', lambda: None, Control(), stale),
            ('Owner predates', lambda: None, Control(owner={'state': 'RUNNING', 'token': 'old', 'started_at': '2026-12-09T11:00:00+00:00'}), {}),
            ('Expired claim', lambda: None, Control(claim={'lease_until': (NOW - timedelta(minutes=1)).isoformat()},
                                                    dirty=[{'query_epoch': 'k', 'state': 'PENDING', 'claim': {'id': 'c'}}]), {}),
            ('offsets expired', lambda: None, Control(), dict(validate_offsets=lambda c, p: (_ for _ in ()).throw(ValueError('Checkpoint offsets expired/truncated')))),
        ]
        for message, prepare, control, kw in cases:
            with self.subTest(message=message):
                saved = self.proof;prepare()
                with self.assertRaisesRegex(ValueError, message):
                    self.run_recover(control, **kw)
                self.proof = saved
                self.assertEqual(control.released, []);self.assertTrue(node.unresolved_attempts(self.work))

    def test_remote_pid_alone_never_authorizes(self):
        self.proof = {**self.proof, 'driver_pods': [], 'remote_pid': {'pid': 71, 'alive': False}}
        with self.assertRaisesRegex(ValueError, 'Ambiguous driver loss'):
            self.run_recover(Control())


class AttemptMarkerTests(unittest.TestCase):
    """H1 through the real driver(): markers bracket native work and block retries until resolved."""
    def setUp(self):
        self.t = tempfile.TemporaryDirectory();self.addCleanup(self.t.cleanup);self.work = Path(self.t.name)
        self.c = configuration()
        (self.work / 'contract.json').write_text(json.dumps({'query_epoch': 'k', 'artifact': self.c['application_artifact'],
            'bootstrap': f"kafka.{self.c['namespace']}.svc.{self.c['cluster_dns']}:9093", 'initial_offsets': {self.c['topic_prefix'] + '.events': {}}}))

    def driver(self, run):
        class C:
            def __init__(self, dsn): pass
            def get(self, t, k): return None
            def close(self): pass
        with patch('deployment.contract.validate'), patch.object(node, 'prepared_contract'), patch.object(node, 'record_placement'), \
                patch('storage.manifests.artifact', return_value=('r', self.c['application_artifact'])), \
                patch('storage.control.Control', C), patch('processing.streaming.runtime.run', side_effect=run), \
                patch.dict(os.environ, {'M04_CANONICAL_DSN': 'x'}):
            node.driver(self.c, self.work)

    def test_failure_blocks_retry_until_resolved_and_success_finishes(self):
        def crash(*a, **k): raise ConnectionRefusedError('JVM gone')
        with self.assertRaises(ConnectionRefusedError):self.driver(crash)
        [failed] = node.attempts(self.work);self.assertEqual((failed['state'], failed['error_type']), ('FAILED', 'ConnectionRefusedError'))
        with self.assertRaisesRegex(ValueError, 'Unresolved driver attempt'):
            self.driver(lambda *a, **k: None)
        (self.work / 'execution' / 'attempts' / (failed['attempt_id'] + '.resolved.json')).write_text('{}')

        def ok(contract, directory, ivy, **k):
            runs = Path(directory) / 'runs';runs.mkdir(parents=True, exist_ok=True)
            (runs / 'r1.json').write_text(json.dumps({'run_id': 'r1', 'started_at': '9', 'exit_status': 0, 'spark_stopped': True, 'query_epoch': 'k'}))
        self.driver(ok)
        self.assertEqual([a['state'] for a in node.attempts(self.work)], ['FAILED', 'FINISHED'])
        self.assertEqual(node.attempts(self.work)[-1]['run_id'], 'r1')

    def test_started_marker_from_a_crash_blocks_completion(self):
        (self.work / 'execution' / 'runs').mkdir(parents=True)
        (self.work / 'execution' / 'runs' / 'r0.json').write_text(json.dumps({'run_id': 'r0', 'started_at': '1', 'exit_status': 0, 'spark_stopped': True, 'query_epoch': 'k'}))
        (self.work / 'execution' / 'attempts').mkdir(parents=True)
        (self.work / 'execution' / 'attempts' / 'z.json').write_text(json.dumps({'attempt_id': 'z', 'state': 'STARTED', 'started_at': '2'}))
        with patch.object(node, 'prepared_contract'):
            with self.assertRaisesRegex(ValueError, 'unresolved driver attempt'):
                node.completed_execution(self.work)


class RecoverAttemptCommandTests(unittest.TestCase):
    def test_plan_builds_proof_configmap_and_driver_identity_job(self):
        import argparse
        from deployment.__main__ import recover_attempt
        from deployment.settings import fingerprint
        c = configuration()

        def kube(cfg, args, **kw):
            if args[:2] == ['get', 'namespace']:
                return {'metadata': {'labels': {'gdelt.io/deployment': c['deployment_id']}, 'annotations': {'gdelt.io/config-sha256': fingerprint(c)}}}
            if args[:2] == ['get', 'pods']: return {'items': [pod()]}
            if args[:2] == ['get', 'nodes']: return {'items': nodes(('n1', True))}
            raise AssertionError(args)
        with patch('deployment.__main__.kube', side_effect=kube):
            plan = recover_attempt(c, argparse.Namespace(epoch='aaaaaaaaaaaa', fenced_node=[], execute=False))
        t = plan['job']['spec']['template']
        self.assertEqual((t['spec']['containers'][0]['command'][-1], t['spec']['containers'][0]['args']), ('recover', ['--epoch', 'aaaaaaaaaaaa']))
        self.assertEqual(t['metadata']['labels']['app.kubernetes.io/component'], 'driver')
        self.assertTrue(any(v['name'] == 'recovery' for v in t['spec']['volumes']))


if __name__ == '__main__':
    unittest.main()


class StopDriverTests(unittest.TestCase):
    """A hung driver is stopped only by kubelet-confirmed graceful deletion on a Ready node."""
    def record(self, **kw):
        return {'schema': 'gdelt-c5-stop-record-v1', 'uid': 'u9', 'pod': 'gdelt-driver-h', 'node': 'n1', 'method': 'graceful-delete',
                'node_ready_before': True, 'node_ready_after': True, 'removed_confirmed': True, **kw}

    def test_graceful_stop_record_proves_a_removed_pod(self):
        proof = kube_proof([], nodes(('n1', True)), stopped=[self.record()])
        [p] = proof['driver_pods'];self.assertEqual((p['uid'], p['stopped_by']), ('u9', 'graceful-delete'))

    def test_force_deletion_or_unready_node_is_never_proof(self):
        for bad, message in [({'method': 'force-delete'}, 'graceful'), ({'node_ready_before': False}, 'Ready'),
                             ({'removed_confirmed': False}, 'removal'), ({}, 'still present')]:
            pods = [pod(uid='u9')] if not bad else []
            with self.subTest(message=message), self.assertRaisesRegex(ValueError, message):
                kube_proof(pods, nodes(('n1', True)), stopped=[self.record(**bad)])
        with self.assertRaisesRegex(ValueError, 'not Ready'):
            kube_proof([], nodes(('n1', False)), stopped=[self.record()])

    def test_stop_driver_deletes_gracefully_and_records_confirmation(self):
        from deployment.__main__ import stop_driver
        c = configuration();state = {'pods': [pod(uid='u9', name='gdelt-driver-h', phase='Running', terminated=False)], 'calls': []}

        def kube(cfg, args, **kw):
            state['calls'].append((args, kw))
            if args[:2] == ['get', 'pods']: return {'items': state['pods']}
            if args[:2] == ['get', 'nodes']: return {'items': nodes(('n1', True))}
            if args[:2] == ['delete', 'pod']:
                assert '--grace-period=0' not in args and '--force' not in args and kw.get('parse') is False
                state['pods'] = [];return None
            raise AssertionError(args)
        with tempfile.TemporaryDirectory() as t, patch('deployment.__main__.kube', side_effect=kube), patch('deployment.__main__.owned'):
            plan = stop_driver(c, False, Path(t) / 'r.json')
            self.assertEqual(plan['action'], 'PLAN_ONLY');self.assertEqual(state['pods'][0]['metadata']['uid'], 'u9')
            out = stop_driver(c, True, Path(t) / 'r.json', sleep=lambda s: None)
            record = json.loads((Path(t) / 'r.json').read_text())
        self.assertEqual((out['action'], record['method'], record['removed_confirmed'], record['node_ready_after']), ('STOPPED', 'graceful-delete', True, True))
