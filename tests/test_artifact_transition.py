"""R2 scoped rule (2026-12-10): one processing artifact per domain epoch chain, enforced in code.

- update-image: the default artifact refusal is unchanged; only an explicit transition may change it.
- planner: an existing domain is bound to the artifact of its prepared contracts; a new domain records its own.
- serving/verify: strict contract = configuration = image identity, checked before any write.
"""
import copy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from test_deployment_foundation import configuration
from test_deployment_update import Cluster, new_image
from deployment.update import update_image
from deployment import planner, node

OLD, NEW = 'a' * 64, 'f' * 64


def transitioned(live):
    n = new_image(live);n['application_artifact'] = NEW
    return n


class UpdateTransitionTests(unittest.TestCase):
    def setUp(self):
        self.live = configuration();self.live['application_artifact'] = OLD

    def test_default_refusal_is_unchanged(self):
        with self.assertRaisesRegex(ValueError, '^Processing artifact change requires a new frozen deployment$'):
            update_image(transitioned(self.live), False, Cluster(self.live))
        with self.assertRaisesRegex(ValueError, 'requires a new frozen deployment'):
            update_image(transitioned(self.live), True, Cluster(self.live))

    def test_explicit_transition_plans_and_records_it(self):
        cluster = Cluster(self.live)
        plan = update_image(transitioned(self.live), False, cluster, artifact_transition=True)
        self.assertEqual(plan['action'], 'PLAN_ONLY')
        self.assertEqual(plan['artifact_transition'], {'from': OLD, 'to': NEW})
        self.assertEqual(plan['application_artifact'], NEW)
        self.assertFalse([c for c in cluster.calls if c[0] in ('apply', 'delete')])

    def test_transition_flag_without_artifact_change_is_refused(self):
        with self.assertRaisesRegex(ValueError, 'processing artifact is unchanged'):
            update_image(new_image(self.live), False, Cluster(self.live), artifact_transition=True)

    def test_transition_still_refuses_other_keys_and_service_images(self):
        other = transitioned(self.live);other['topic_prefix'] = 'other-prefix'
        with self.assertRaisesRegex(ValueError, 'Only the application image may change: topic_prefix'):
            update_image(other, False, Cluster(self.live), artifact_transition=True)
        svc = transitioned(self.live);svc['images']['clickhouse'] = svc['images']['clickhouse'].replace('@sha256:', '@sha256:0') [:len(svc['images']['clickhouse'])]
        with self.assertRaisesRegex(ValueError, 'Only the application image may change'):
            update_image(svc, False, Cluster(self.live), artifact_transition=True)

    def test_transition_still_requires_quiescence(self):
        cluster = Cluster(self.live, jobs=[('gdelt-driver', {})])
        with self.assertRaisesRegex(ValueError, 'Unresolved Jobs'):
            update_image(transitioned(self.live), True, cluster, artifact_transition=True)


class DomainArtifactTests(unittest.TestCase):
    def setUp(self):
        self.t = tempfile.TemporaryDirectory();self.addCleanup(self.t.cleanup);self.base = Path(self.t.name)
        (self.base / 'domains').mkdir()

    def domain(self, name, epochs, recorded=None):
        d = {**planner.new_domain(name, '20261210014500'), 'epochs': [{'key': k, 'state': 'COMPLETE'} for k, _ in epochs]}
        if recorded:d['artifact'] = recorded
        for key, art in epochs:
            p = self.base / 'prepared' / key;p.mkdir(parents=True)
            (p / 'contract.json').write_text(json.dumps({'artifact': art}))
        path = self.base / 'domains' / (name + '.json');path.write_text(json.dumps(d))
        return path

    def prepare(self, name, current, create_start=None):
        with patch('storage.manifests.artifact', lambda: ('rev', current)):
            return planner.prepare_epoch({}, name, '20261210034500', create_start=create_start, base=self.base)

    def test_existing_domain_bound_to_old_artifact_refuses_before_any_write(self):
        path = self.domain('cday', [('1fa87f6d57bc', OLD), ('8bb9ab9aa30f', OLD)])
        before = path.read_bytes();dirs = sorted(p.name for p in (self.base / 'prepared').iterdir())
        with self.assertRaisesRegex(ValueError, 'bound to processing artifact ' + OLD + '; a different artifact requires a new domain'):
            self.prepare('cday', NEW)
        self.assertEqual(path.read_bytes(), before)
        self.assertEqual(sorted(p.name for p in (self.base / 'prepared').iterdir()), dirs)

    def test_same_artifact_passes_the_binding_check(self):
        self.domain('cday', [('1fa87f6d57bc', OLD)])
        with self.assertRaises(Exception) as caught:  # proceeds past the binding to the (absent) supervisor state
            self.prepare('cday', OLD)
        self.assertNotIn('bound to processing artifact', str(caught.exception))

    def test_recorded_artifact_is_enforced(self):
        self.domain('cdayb', [], recorded=NEW)
        with self.assertRaisesRegex(ValueError, 'bound to processing artifact'):
            self.prepare('cdayb', OLD)

    def test_mixed_chain_is_refused(self):
        self.domain('mixed', [('aaaaaaaaaaaa', OLD), ('bbbbbbbbbbbb', NEW)])
        with self.assertRaisesRegex(ValueError, 'bound to processing artifact'):
            self.prepare('mixed', NEW)

    def test_new_domain_records_its_artifact(self):
        with self.assertRaises(Exception):
            self.prepare('cdayb', NEW, create_start='20261210014500')
        self.assertEqual(json.loads((self.base / 'domains' / 'cdayb.json').read_text())['artifact'], NEW)

    def test_epoch_without_prepared_contract_is_refused(self):
        self.domain('cday', [('1fa87f6d57bc', OLD)])
        (self.base / 'prepared' / '1fa87f6d57bc' / 'contract.json').unlink()
        with self.assertRaisesRegex(ValueError, 'artifact binding unknown'):
            self.prepare('cday', OLD)


class EpochArtifactGateTests(unittest.TestCase):
    def test_gate(self):
        c = {'application_artifact': NEW}
        with patch('storage.manifests.artifact', lambda: ('rev', NEW)):
            node.require_epoch_artifact(c, {'artifact': NEW})
            with self.assertRaisesRegex(ValueError, 'Execution/image artifact differs'):
                node.require_epoch_artifact(c, {'artifact': OLD})
        with patch('storage.manifests.artifact', lambda: ('rev', OLD)):
            with self.assertRaisesRegex(ValueError, 'Execution/image artifact differs'):
                node.require_epoch_artifact(c, {'artifact': NEW})

    def test_serving_of_an_old_epoch_is_refused_before_authorize(self):
        t = tempfile.TemporaryDirectory();self.addCleanup(t.cleanup)
        work = Path(t.name) / 'epochs' / '8bb9ab9aa30f';work.mkdir(parents=True)
        (work / 'contract.json').write_text(json.dumps({'artifact': OLD, 'gold_namespace': 'p5_g_cday'}))
        c = {'application_artifact': NEW}
        calls = []
        with patch.object(node, 'load', lambda path: c), \
             patch('deployment.runtime.verify', lambda: {'processing_artifact': NEW}), \
             patch.object(node, 'configure', lambda c: 'domain'), \
             patch.object(node, 'epoch_root', lambda epoch: work), \
             patch('storage.manifests.artifact', lambda: ('rev', NEW)), \
             patch('deployment.completion.authorize', lambda *a: calls.append('authorize')), \
             patch.dict('os.environ', {'GDELT_CONFIG': 'x'}):
            import io, contextlib
            err = io.StringIO()
            with contextlib.redirect_stderr(err):
                code = node.main(['serving', '--epoch', '8bb9ab9aa30f', 'publish'])
        self.assertEqual(code, 1)
        self.assertEqual(json.loads(err.getvalue())['error_type'], 'ValueError')
        self.assertEqual(calls, [])  # refused before any domain/serving write

    def run_abandon(self, artifact, *rest):
        t = tempfile.TemporaryDirectory();self.addCleanup(t.cleanup)
        work = Path(t.name) / 'epochs' / 'e097a435cad2';work.mkdir(parents=True)
        (work / 'contract.json').write_text(json.dumps({'artifact': artifact, 'gold_namespace': 'p5_g_livea', 'query_epoch': 'e097a435cad2'}))
        calls = []
        with patch.object(node, 'load', lambda path: {'application_artifact': NEW}), \
             patch('deployment.runtime.verify', lambda: {'processing_artifact': NEW}), \
             patch.object(node, 'configure', lambda c: 'domain'), \
             patch.object(node, 'epoch_root', lambda epoch: work), \
             patch('storage.manifests.artifact', lambda: ('rev', NEW)), \
             patch('deployment.completion.authorize', lambda *a: calls.append('authorize')), \
             patch('deployment.completion.published', lambda *a: calls.append('published')), \
             patch('serving.__main__.main', lambda: calls.append(list(__import__('sys').argv))), \
             patch.dict('os.environ', {'GDELT_CONFIG': 'x'}):
            import io, contextlib
            err = io.StringIO()
            with contextlib.redirect_stderr(err):
                code = node.main(['serving', '--epoch', 'e097a435cad2', *rest])
        return code, calls, err.getvalue()

    def test_abandon_targets_only_this_epoch_scope_without_authorization(self):
        code, calls, _ = self.run_abandon(NEW, 'abandon', 'b' * 64)
        self.assertEqual(code, 0)
        self.assertEqual(calls, [['serving', 'abandon', '--gold-namespace', 'p5_g_livea', '--publication', 'b' * 64, '--reason',
                                  'superseded: epoch e097a435cad2 is served under a newer serving-code digest']])
        for rest in (('abandon',), ('abandon', 'B' * 64), ('abandon', 'b' * 63), ('abandon', 'b' * 64, 'extra')):
            code, calls, err = self.run_abandon(NEW, *rest)
            self.assertEqual((code, calls), (1, []), rest)
        code, calls, err = self.run_abandon(OLD, 'abandon', 'b' * 64)  # artifact guard still applies
        self.assertEqual((code, calls, json.loads(err)['error_type']), (1, [], 'ValueError'))

    def test_verify_of_an_old_epoch_is_refused_before_writing(self):
        with patch.object(node, 'completed_execution', lambda work: ({'artifact': OLD}, {'run_id': 'r'})), \
             patch('storage.manifests.artifact', lambda: ('rev', NEW)):
            t = tempfile.TemporaryDirectory();self.addCleanup(t.cleanup)
            with self.assertRaisesRegex(ValueError, 'Execution/image artifact differs'):
                node.verify({'application_artifact': NEW}, Path(t.name))
            self.assertEqual(list(Path(t.name).iterdir()), [])


if __name__ == '__main__':
    unittest.main()
