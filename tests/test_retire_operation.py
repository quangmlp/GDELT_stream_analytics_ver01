"""Retirement of a never-started PENDING Silver operation (storage/reconcile.py `retire`): pure rules and the apply
path with an in-memory control. The real-Iceberg evidence and the Silver guard are covered by the opt-in
tests/test_silver_input_lifecycle.py."""
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path[:0] = [str(Path.cwd()), str(Path.cwd() / 'tests')]

from storage.control import FINISHED   # noqa: E402
from storage.reconcile import classify_retire, retire   # noqa: E402

CREATED = '2026-12-12T15:41:11.267564+00:00'
START_MS = 1797090071267
TABLES = ('observations', 'quarantine', 'events', 'mentions', 'gkg')


def record(**changes):
    r = {'id': 'op-1', 'state': 'PENDING', 'receipts': {}, 'namespace': 'm6s_x', 'created_at': CREATED,
         'input_digest': 'digest', 'batch_id': 'bpb_old',
         'base_snapshots': {n: {'table_uuid': 'uuid-' + n, 'snapshot_id': None} for n in TABLES}}
    r.update(changes)
    return r


def evidence(**table_changes):
    tables = {n: {'table': 'lake.m6s_x.' + n, 'table_uuid': 'uuid-' + n, 'current': None, 'tagged': [],
                  'metadata_log': [{'at_ms': START_MS - 60_000, 'snapshot_id': None}]} for n in TABLES}
    for name, change in table_changes.items():
        tables[name].update(change)
    return {'available': True, 'tables': tables}


class ClassifyRetireTests(unittest.TestCase):
    def test_never_started_operation_is_retireable(self):
        self.assertEqual(classify_retire(record(), evidence())[0], 'RETIREABLE')

    def test_started_or_committed_operations_are_not(self):
        for r in (record(state='RUNNING'), record(state='UNRESOLVED', active_step='observations'),
                  record(state='FAILED'), record(state='COMPLETE'), record(state='RETIRED'),
                  record(receipts={'observations': {'snapshot_id': 1}}), record(active_step='observations'),
                  {k: v for k, v in record().items() if k != 'created_at'}):
            with self.subTest(state=r.get('state'), receipts=bool(r.get('receipts')), step=r.get('active_step')):
                self.assertEqual(classify_retire(r, evidence())[0], 'NOT_RETIREABLE')

    def test_any_table_evidence_of_change_blocks_retirement(self):
        cases = {'replaced table': {'events': {'table_uuid': 'other'}},
                 'moved current snapshot': {'gkg': {'current': 42}},
                 'tagged snapshot': {'observations': {'tagged': [7]}},
                 'log too short': {'quarantine': {'metadata_log': [{'at_ms': START_MS + 1, 'snapshot_id': None}]}},
                 'empty log': {'mentions': {'metadata_log': []}},
                 'snapshot after start, rolled back': {'events': {'metadata_log': [
                     {'at_ms': START_MS - 60_000, 'snapshot_id': None}, {'at_ms': START_MS + 5, 'snapshot_id': 9},
                     {'at_ms': START_MS + 9, 'snapshot_id': None}]}}}
        for label, change in cases.items():
            with self.subTest(label):
                outcome, reasons = classify_retire(record(), evidence(**change))
                self.assertEqual(outcome, 'NOT_RETIREABLE')
                self.assertTrue(reasons)

    def test_missing_or_partial_evidence_blocks_retirement(self):
        self.assertEqual(classify_retire(record(), {'available': False, 'reason': 'x'})[0], 'NOT_RETIREABLE')
        ev = evidence()
        del ev['tables']['gkg']
        self.assertEqual(classify_retire(record(), ev)[0], 'NOT_RETIREABLE')


class RetireApplyTests(unittest.TestCase):
    def setUp(self):
        from test_storage import MemoryControl
        self.control = MemoryControl()
        self.control.put('operations', 'op-1', record())

    def run_retire(self, ev, **kwargs):
        with patch('storage.reconcile.retire_evidence', return_value=ev):
            return retire(None, self.control, 'op-1', reason='abandoned batch bpb_old', **kwargs)

    def test_report_only_changes_nothing(self):
        result = self.run_retire(evidence())
        self.assertEqual((result['outcome'], result['applied']), ('RETIREABLE', False))
        self.assertEqual(self.control.get('operations', 'op-1'), record())

    def test_apply_retires_with_evidence_and_keeps_the_record(self):
        result = self.run_retire(evidence(), apply=True)
        self.assertEqual((result['outcome'], result['applied']), ('RETIREABLE', True))
        after = self.control.get('operations', 'op-1')
        self.assertEqual(after['state'], 'RETIRED')
        self.assertIn(after['state'], FINISHED)
        self.assertEqual(after['retired']['reason'], 'abandoned batch bpb_old')
        self.assertEqual(set(after['retired']['evidence']), set(TABLES))
        self.assertEqual({k: v for k, v in after.items() if k not in ('state', 'retired')},
                         {k: v for k, v in record().items() if k != 'state'})   # nothing else changed or deleted
        self.assertEqual(self.control.get('owners', 'canonical')['state'], 'STOPPED')   # owner held, then released
        again = self.run_retire(evidence(), apply=True)   # terminal: a second apply is refused
        self.assertEqual((again['outcome'], again['applied']), ('NOT_RETIREABLE', False))

    def test_apply_refuses_unproven_operation(self):
        result = self.run_retire(evidence(gkg={'current': 42}), apply=True)
        self.assertEqual((result['outcome'], result['applied']), ('NOT_RETIREABLE', False))
        self.assertEqual(self.control.get('operations', 'op-1')['state'], 'PENDING')

    def test_apply_requires_a_stopped_owner_and_a_reason(self):
        self.control.put('owners', 'canonical', {'state': 'RUNNING'})
        with self.assertRaises(RuntimeError):
            self.run_retire(evidence(), apply=True)
        self.assertEqual(self.control.get('operations', 'op-1')['state'], 'PENDING')
        with self.assertRaises(ValueError):
            retire(None, self.control, 'op-1', reason=' ')

    def test_finished_states(self):
        self.assertEqual(FINISHED, ('COMPLETE', 'RETIRED'))


if __name__ == '__main__':
    unittest.main()
