"""Abandonment of a FAILED, partially committed Silver operation of a namespace without a head
(storage/reconcile.py `abandon`): pure rules and the apply path with an in-memory control. The real-Iceberg evidence,
the Silver refusal of a retired operation and the unblocked guard are covered by the opt-in
tests/test_silver_input_lifecycle.py."""
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path[:0] = [str(Path.cwd()), str(Path.cwd() / 'tests')]

from storage.control import FINISHED   # noqa: E402
from storage.reconcile import abandon, classify_abandon   # noqa: E402

RECEIPTS = ('observations', 'quarantine', 'events', 'mentions')


def record(**changes):
    r = {'id': 'op-1', 'state': 'FAILED', 'active_step': 'gkg', 'namespace': 'm6s_x', 'batch_id': 'bpb_x',
         'input_digest': 'digest', 'created_at': '2026-12-13T00:57:38+00:00',
         'receipts': {n: {'table_uuid': 'uuid-' + n, 'snapshot_id': i + 1} for i, n in enumerate(RECEIPTS)}}
    r.update(changes)
    return r


def evidence(**changes):
    receipts = {n: {'table': 'lake.m6s_x.' + n, 'snapshot_id': i + 1, 'current': i + 1, 'uuid_equal': True,
                    'on_lineage': True} for i, n in enumerate(RECEIPTS)}
    for name, change in changes.items():
        receipts[name].update(change)
    return {'available': True, 'receipts': receipts}


def boot(state='FAILED', batch='bpb_x', name='m6_b'):
    return {'id': 'bootstrap:' + name, 'kind': 'bprime-bootstrap', 'state': state, 'stage': 'PREPARED',
            'plan': {'batch_id': batch}}


class ClassifyAbandonTests(unittest.TestCase):
    def test_failed_partial_operation_of_a_fresh_namespace_is_abandonable(self):
        for boots in ([boot()], [boot('RUNNING')], []):
            with self.subTest(boots=[b['state'] for b in boots]):
                self.assertEqual(classify_abandon(record(), evidence(), None, boots)[0], 'ABANDONABLE')

    def test_other_states_visible_namespaces_and_complete_bootstraps_are_not(self):
        cases = {'pending': (record(state='PENDING'), None, [boot()]),
                 'unresolved': (record(state='UNRESOLVED'), None, [boot()]),
                 'complete': (record(state='COMPLETE'), None, [boot()]),
                 'retired': (record(state='RETIRED'), None, [boot()]),
                 'namespace head': (record(), {'id': 'm6s_x', 'operation_id': 'op-0'}, [boot()]),
                 'complete bootstrap': (record(), None, [boot(), boot('COMPLETE', name='m6_c')])}
        for label, (r, head, boots) in cases.items():
            with self.subTest(label):
                outcome, reasons = classify_abandon(r, evidence(), head, boots)
                self.assertEqual(outcome, 'NOT_ABANDONABLE')
                self.assertTrue(reasons)
        self.assertIn('reconcile it first', classify_abandon(record(state='UNRESOLVED'), {}, None, [])[1][0])

    def test_invalid_or_partial_evidence_blocks(self):
        for label, ev in {'unavailable': {'available': False, 'reason': 'x'},
                          'replaced table': evidence(events={'uuid_equal': False}),
                          'receipt off lineage': evidence(quarantine={'on_lineage': False})}.items():
            with self.subTest(label):
                self.assertEqual(classify_abandon(record(), ev, None, [boot()])[0], 'NOT_ABANDONABLE')
        ev = evidence()
        del ev['receipts']['mentions']
        self.assertEqual(classify_abandon(record(), ev, None, [boot()])[0], 'NOT_ABANDONABLE')


class AbandonApplyTests(unittest.TestCase):
    def setUp(self):
        from test_storage import MemoryControl
        self.control = MemoryControl()
        self.control.put('operations', 'op-1', record())
        for b in (boot('FAILED', name='m6_b'), boot('RUNNING', name='m6_stale'), boot('RUNNING', 'bpb_other', 'm6_other')):
            self.control.put('heads', b['id'], b)

    def run_abandon(self, ev=None, **kwargs):
        with patch('storage.reconcile.abandon_evidence', return_value=ev or evidence()):
            return abandon(None, self.control, 'op-1', reason='batch frozen with retired code', **kwargs)

    def test_report_only_changes_nothing(self):
        result = self.run_abandon()
        self.assertEqual((result['outcome'], result['applied']), ('ABANDONABLE', False))
        self.assertEqual(self.control.get('operations', 'op-1'), record())
        self.assertEqual([b['id'] for b in result['bootstraps']], ['bootstrap:m6_b', 'bootstrap:m6_stale'])

    def test_apply_retires_and_stops_the_bound_bootstraps_only(self):
        result = self.run_abandon(apply=True)
        self.assertEqual((result['outcome'], result['applied']), ('ABANDONABLE', True))
        after = self.control.get('operations', 'op-1')
        self.assertEqual(after['state'], 'RETIRED')
        self.assertIn(after['state'], FINISHED)
        self.assertEqual((after['retired']['kind'], after['retired']['previous_state']), ('ABANDONED', 'FAILED'))
        self.assertEqual(set(after['retired']['evidence']), set(RECEIPTS))
        self.assertEqual({k: v for k, v in after.items() if k not in ('state', 'retired')},
                         {k: v for k, v in record().items() if k != 'state'})   # receipts kept, nothing deleted
        for name, previous in (('m6_b', 'FAILED'), ('m6_stale', 'RUNNING')):
            b = self.control.get('heads', 'bootstrap:' + name)
            self.assertEqual((b['state'], b['abandoned_operation']['operation'], b['abandoned_operation']['previous_state']),
                             ('FAILED', 'op-1', previous))
        self.assertEqual(self.control.get('heads', 'bootstrap:m6_other'), boot('RUNNING', 'bpb_other', 'm6_other'))
        self.assertEqual(self.control.get('owners', 'canonical')['state'], 'STOPPED')
        again = self.run_abandon(apply=True)
        self.assertEqual((again['outcome'], again['applied']), ('NOT_ABANDONABLE', False))

    def test_apply_refuses_unproven_or_owned(self):
        result = self.run_abandon(evidence(events={'on_lineage': False}), apply=True)
        self.assertEqual((result['outcome'], result['applied']), ('NOT_ABANDONABLE', False))
        self.assertEqual(self.control.get('operations', 'op-1')['state'], 'FAILED')
        self.control.put('owners', 'canonical', {'state': 'RUNNING'})   # a stale driver not yet proven stopped
        with self.assertRaises(RuntimeError):
            self.run_abandon(apply=True)
        self.assertEqual(self.control.get('operations', 'op-1')['state'], 'FAILED')
        self.assertEqual(self.control.get('heads', 'bootstrap:m6_stale')['state'], 'RUNNING')
        with self.assertRaises(ValueError):
            abandon(None, self.control, 'op-1', reason=' ')

    def test_abandoned_bootstrap_refuses_to_resume(self):
        from storage.bootstrap import Bootstrap
        self.run_abandon(apply=True)
        b = object.__new__(Bootstrap)
        b.c, b.key = self.control, 'bootstrap:m6_b'
        b.record = lambda: self.control.get('heads', 'bootstrap:m6_b')
        with self.assertRaisesRegex(RuntimeError, 'abandoned'):
            Bootstrap.run(b)


if __name__ == '__main__':
    unittest.main()
