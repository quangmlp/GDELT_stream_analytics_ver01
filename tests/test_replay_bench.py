"""Resumability of the replay benchmark ledger (no Spark)."""
import json
import tempfile
import unittest
from pathlib import Path

from prototypes.replay.bench import Ledger, Runner, Sampler, endpoints


class LedgerTests(unittest.TestCase):
    def test_completed_stage_is_skipped_on_rerun_and_failures_are_recorded(self):
        with tempfile.TemporaryDirectory() as work:
            calls = []
            first = Runner(Ledger(work, {'a': 1}), Sampler())
            self.assertEqual(first.stage('s1', lambda: calls.append(1) or {'v': 1}), {'v': 1})
            with self.assertRaises(ValueError):
                first.stage('s2', lambda: (_ for _ in ()).throw(ValueError('boom')))
            again = Runner(Ledger(work, {'a': 1}), Sampler())
            self.assertEqual(again.stage('s1', lambda: calls.append(2) or {'v': 2}), {'v': 1})
            self.assertEqual(calls, [1])
            self.assertEqual(again.stage('s2', lambda: {'ok': True}), {'ok': True})
            records = [json.loads(l) for l in (Path(work) / 'ledger.jsonl').read_text().splitlines()]
            self.assertEqual([(r.get('stage'), r.get('status')) for r in records if r['kind'] == 'stage'],
                             [('s1', 'COMPLETE'), ('s2', 'FAILED'), ('s2', 'COMPLETE')])

    def test_other_configuration_is_refused(self):
        with tempfile.TemporaryDirectory() as work:
            Ledger(work, {'slots': 32, 'contract': 'dense-v1'})
            Ledger(work, {'slots': 32, 'contract': 'm05-v3'})  # contract and code are per stage, not run identity
            with self.assertRaises(SystemExit):
                Ledger(work, {'slots': 8})

    def test_endpoints_are_slot_ends(self):
        ends = endpoints([{'source_slot_utc': '20261207230000'}, {'source_slot_utc': '20261207230000'},
                          {'source_slot_utc': '20261120000000'}])
        self.assertEqual([e.isoformat() for e in ends], ['2026-11-20T00:15:00+00:00', '2026-12-07T23:15:00+00:00'])


if __name__ == '__main__':
    unittest.main()
