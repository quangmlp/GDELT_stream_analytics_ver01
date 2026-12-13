"""M6 bootstrap: pure contract tests (no services).

The end-to-end crash/resume, oracle, reproducibility and tamper scenarios run with real local services through
`python -m processing.bootstrap_local RESULT_DIR IVY` (docs/verification/m6_bootstrap_qualification.md).
"""
from datetime import datetime, timedelta, timezone
import unittest

from storage.bootstrap import NotReady, ends_for, inventory, require_complete, validate_spec

UTC = timezone.utc
SPEC = {'bootstrap_id': 'b', 'selection_id': 's', 'start': '2026-12-10T00:00:00+00:00',
        'watermark': '2026-12-12T00:00:00+00:00', 'silver_namespace': 'ns_s', 'gold_namespace': 'ns_g'}


class RangeTests(unittest.TestCase):
    def test_two_day_range_has_192_ends_ending_at_w(self):
        ends = ends_for(SPEC['start'], SPEC['watermark'])
        self.assertEqual(len(ends), 192)
        self.assertEqual(ends[0], datetime(2026, 12, 10, 0, 15, tzinfo=UTC))
        self.assertEqual(ends[-1], datetime(2026, 12, 12, tzinfo=UTC))

    def test_28_day_range_uses_the_same_rule(self):
        self.assertEqual(len(ends_for('2026-11-14T00:00:00+00:00', '2026-12-12T00:00:00+00:00')), 28 * 96)

    def test_invalid_ranges(self):
        for start, end in (('2026-12-10T00:00:00+00:00', '2026-12-10T00:00:00+00:00'),
                           ('2026-12-10T00:05:00+00:00', '2026-12-11T00:00:00+00:00'),
                           ('2026-12-10T00:00:00', '2026-12-11T00:00:00+00:00')):
            with self.subTest(start=start), self.assertRaises(ValueError):
                ends_for(start, end)


class SpecTests(unittest.TestCase):
    def test_defaults_are_the_accepted_contracts(self):
        spec = validate_spec(SPEC)
        self.assertEqual((spec['quality_policy'], spec['output_contract'], spec['oracle_ends'], spec['gold_mode'],
                          spec['gold_files_per_day'], spec['gold_cadence'], spec['reconcile_oracle']),
                         ('m05-v2', 'm05-v3', 'watermark', 'lean', 1, 'natural', True))
        self.assertIs(validate_spec({**SPEC, 'reconcile_oracle': False})['reconcile_oracle'], False)
        self.assertEqual(validate_spec({**SPEC, 'gold_mode': 'full'})['gold_mode'], 'full')

    def test_rejections(self):
        for bad in ({**SPEC, 'gold_namespace': 'ns_s'}, {k: v for k, v in SPEC.items() if k != 'selection_id'},
                    {**SPEC, 'quality_policy': 'm05-v9'}, {**SPEC, 'oracle_ends': 'some'}, {**SPEC, 'schema': 'x'},
                    {**SPEC, 'gold_mode': 'fast'}, {**SPEC, 'gold_files_per_day': 0},
                    {**SPEC, 'gold_cadence': 'hourly'}, {**SPEC, 'reconcile_oracle': 'no'}):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                validate_spec(bad)


class FakeControl:
    def __init__(self, selection, slots, heads=None):
        self.selection, self.slots, self.heads = selection, slots, heads or {}

    def get(self, table, key):
        return self.selection if table == 'selections' else self.heads.get(key)

    def rows(self, table):
        return self.slots

    def lock(self, key):
        from contextlib import nullcontext
        return nullcontext()


class FakeBronze:
    def __init__(self, conflicted=()):
        self.conflicted, self.checked = set(conflicted), []

    def registered(self, version):
        self.checked.append(version)
        if version in self.conflicted:
            raise ValueError('Unresolved source-version conflict')
        return {}


def selection(start='2026-12-10T00:00:00+00:00', end='2026-12-10T00:15:00+00:00', states=None):
    from ingestion.downloader.sources import expected_source
    expected, slots = [], []
    for d in ('events', 'mentions', 'gkg'):
        for f in ('main', 'translingual'):
            source = expected_source(d, f, '20261210000000')
            item = {'source': {'dataset': d, 'feed': f, 'slot': '20261210000000', 'filename': source.filename,
                               'url': source.url, 'size': None, 'md5': None}}
            expected.append(item)
            state = (states or {}).get((d, f), 'REGISTERED')
            binding = ({'source_version': f'v-{d}-{f}', 'file_id': source.file_id, 'registered_at': start}
                       if state in ('REGISTERED', 'EMPTY') else None)
            slots.append({'id': f's:{d}/{f}/20261210000000', 'selection_id': 's', 'source': item['source'],
                          'acquisition': state, 'binding': binding, 'quality_complete': state != 'REJECTED'})
    bound = {'schema_version': 'gdelt-selection-v1', 'start': start, 'end': end, 'datasets': ['events', 'gkg', 'mentions'],
             'feeds': ['main', 'translingual'], 'expected': expected}
    return {'id': 's', 'state': 'FROZEN', 'bound': bound}, slots


class InventoryTests(unittest.TestCase):
    spec = {**SPEC, 'watermark': '2026-12-10T00:15:00+00:00'}

    def test_terminal_inventory_binds_registered_versions_only(self):
        sel, slots = selection(states={('mentions', 'translingual'): 'MISSING', ('gkg', 'main'): 'REJECTED',
                                       ('events', 'translingual'): 'EMPTY'})
        bronze = FakeBronze()
        versions, rows, counts, _ = inventory(FakeControl(sel, slots), bronze, self.spec)
        self.assertEqual(len(versions), 4)
        self.assertEqual(counts, {'REGISTERED': 3, 'EMPTY': 1, 'MISSING': 1, 'REJECTED': 1})
        self.assertEqual(sorted(bronze.checked), versions)

    def test_non_terminal_sources_block(self):
        for state in ('EXPECTED', 'UNAVAILABLE'):
            sel, slots = selection(states={('gkg', 'translingual'): state})
            with self.subTest(state=state), self.assertRaises(NotReady):
                inventory(FakeControl(sel, slots), FakeBronze(), self.spec)

    def test_range_must_equal_the_selection(self):
        sel, slots = selection(end='2026-12-10T00:30:00+00:00')
        with self.assertRaises(NotReady):
            inventory(FakeControl(sel, slots), FakeBronze(), self.spec)

    def test_unresolved_duplicate_version_fails_closed(self):
        sel, slots = selection()
        with self.assertRaises(ValueError):
            inventory(FakeControl(sel, slots), FakeBronze(conflicted={'v-events-main'}), self.spec)

    def test_require_complete(self):
        for record in (None, {'state': 'RUNNING'}, {'state': 'FAILED'}):
            with self.subTest(record=record), self.assertRaises(RuntimeError):
                require_complete(FakeControl(None, [], {'bootstrap:b': record} if record else {}), 'b')
        self.assertEqual(require_complete(FakeControl(None, [], {'bootstrap:b': {'state': 'COMPLETE'}}), 'b')['state'], 'COMPLETE')


if __name__ == '__main__':
    unittest.main()
