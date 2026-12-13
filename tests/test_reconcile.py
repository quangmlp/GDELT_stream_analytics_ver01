"""Proof rules of storage.reconcile.classify (pure). Real-failure qualification: processing/reconcile_local.py."""
import copy
import unittest

from storage.reconcile import classify, millis

START = '2026-12-12T12:00:00+00:00'
T0 = millis(START)
BASE = {'table_uuid': 'u1', 'snapshot_id': 10}


def record(**over):
    value = {'id': 'op', 'state': 'UNRESOLVED', 'active_step': 'gkg', 'input_digest': 'd1', 'created_at': START,
             'base_snapshots': {'gkg': BASE, 'events': {'table_uuid': 'ue', 'snapshot_id': 3}}, 'receipts': {}}
    value.update(over)
    return value


def evidence(**over):
    value = {'available': True, 'table': 'lake.ns.gkg', 'table_uuid': 'u1', 'current': 10, 'tagged': [],
             'lineage': [5, 10], 'metadata_log': [{'at_ms': T0 - 5000, 'snapshot_id': 10},
                                                  {'at_ms': T0 + 100, 'snapshot_id': 10}],
             'receipts': {'events': {'uuid_equal': True, 'on_lineage': True}}}
    value.update(over)
    return value


COMMITTED = dict(tagged=[{'snapshot_id': 11, 'input': 'd1'}], current=11, lineage=[5, 10, 11],
                 metadata_log=[{'at_ms': T0 - 5000, 'snapshot_id': 10}, {'at_ms': T0 + 900, 'snapshot_id': 11}])


class ClassifyTests(unittest.TestCase):
    def outcome(self, rec=None, ev=None):
        return classify(rec or record(), ev or evidence())[0]

    def test_not_unresolved_is_never_touched(self):
        for state in ('COMPLETE', 'FAILED', 'RUNNING', 'PENDING'):
            self.assertEqual(self.outcome(record(state=state)), 'NOT_UNRESOLVED')

    def test_untouched_table_is_not_committed(self):
        self.assertEqual(self.outcome(), 'NOT_COMMITTED')

    def test_unique_current_tagged_snapshot_is_committed(self):
        self.assertEqual(self.outcome(ev=evidence(**COMMITTED)), 'COMMITTED')

    def test_ambiguous_cases(self):
        cases = {
            'table changed without evidence': evidence(current=12, lineage=[5, 10, 12]),
            'commit later rolled back or expired': evidence(metadata_log=[{'at_ms': T0 - 5000, 'snapshot_id': 10},
                                                                         {'at_ms': T0 + 50, 'snapshot_id': 13},
                                                                         {'at_ms': T0 + 90, 'snapshot_id': 10}]),
            'history truncated': evidence(metadata_log=[{'at_ms': T0 + 10, 'snapshot_id': 10}]),
            'no history': evidence(metadata_log=[]),
            'table replaced': evidence(table_uuid='u2'),
            'earlier receipt off lineage': evidence(receipts={'events': {'uuid_equal': True, 'on_lineage': False}}),
            'tag rolled back': evidence(**{**COMMITTED, 'current': 10, 'lineage': [5, 10]}),
            'commits after tag': evidence(**{**COMMITTED, 'current': 14, 'lineage': [5, 10, 11, 14]}),
            'tag with other input': evidence(**{**COMMITTED, 'tagged': [{'snapshot_id': 11, 'input': 'd2'}]}),
            'two tags': evidence(**{**COMMITTED, 'tagged': [{'snapshot_id': 11, 'input': 'd1'},
                                                            {'snapshot_id': 12, 'input': 'd1'}]}),
            'evidence unavailable': {'available': False, 'reason': 'no step'},
        }
        for name, ev in cases.items():
            with self.subTest(name):
                outcome, reasons = classify(record(), ev)
                self.assertEqual(outcome, 'AMBIGUOUS')
                self.assertTrue(reasons)

    def test_records_without_pre_operation_evidence_are_ambiguous(self):
        legacy = record()
        legacy.pop('base_snapshots')
        self.assertEqual(self.outcome(legacy), 'AMBIGUOUS')
        no_clock = record()
        no_clock.pop('created_at')
        self.assertEqual(self.outcome(no_clock), 'AMBIGUOUS')

    def test_empty_table_before_operation(self):
        rec = record(base_snapshots={'gkg': {'table_uuid': 'u1', 'snapshot_id': None}})
        ev = evidence(current=None, lineage=[], metadata_log=[{'at_ms': T0 - 1, 'snapshot_id': None}])
        self.assertEqual(self.outcome(rec, ev), 'NOT_COMMITTED')

    def test_classify_is_pure(self):
        rec, ev = record(), evidence(**COMMITTED)
        before = copy.deepcopy((rec, ev))
        classify(rec, ev)
        self.assertEqual((rec, ev), before)


if __name__ == '__main__':
    unittest.main()
