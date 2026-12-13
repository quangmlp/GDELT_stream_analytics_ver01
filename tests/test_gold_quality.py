"""m05-v2 window-scoped quality (ADR-007 §7). Spark computation is opt-in (RUN_M05_SPARK=1)."""
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
import gc
import os
import tempfile
import unittest
from unittest.mock import patch

import test_gold
from storage.gold import Gold, WIDTHS, attribute_slot_quality, rejected_slots

T = datetime(2026, 11, 6, 1, tzinfo=timezone.utc)
DATASETS = ('events', 'mentions', 'gkg')
# Generation id produced by the unmodified m05-v1 storage/gold.py (HEAD 2c4a751) for
# run_fixture() below. A change here means the legacy plan or its identity drifted.
LEGACY_GENERATION = '5ff4e8e61355eb01661e2d252a8ae5528e6c78dfadc49723dafc2f837eb57ecd'


def slot(value):
    return value.strftime('%Y%m%d%H%M%S')


def clean_coverage(ends=(T,), days=29):
    return [(end - timedelta(days=k), w, d, 0, True, True) for end in ends for k in range(days)
            for w in WIDTHS for d in DATASETS]


def quality(coverage, end, width, dataset):
    return next(r[5] for r in coverage if r[:3] == (end, width, dataset))


class SlotAttributionTests(unittest.TestCase):
    """Rule (a): rejects/quarantine degrade exactly the windows [E-w, E) containing their slot."""

    def test_inside_before_after_and_boundaries_for_each_width(self):
        for width in WIDTHS:
            start = T - timedelta(minutes=width)
            cases = {'start boundary (E-w) included': (start, False),
                     'last quarter (E-15m) included': (T - timedelta(minutes=15), False),
                     'end boundary (E) excluded': (T, True),
                     'before window (E-w-15m)': (start - timedelta(minutes=15), True),
                     'after window (E+15m)': (T + timedelta(minutes=15), True)}
            if width > 15:
                cases['inside'] = (start + timedelta(minutes=15), False)
            for name, (value, expected) in cases.items():
                with self.subTest(width=width, case=name):
                    result = attribute_slot_quality(clean_coverage(days=1), {('gkg', slot(value))})
                    self.assertEqual(quality(result, T, width, 'gkg'), expected)

    def test_dataset_isolation_and_preserved_fields(self):
        coverage = [(T, 60, d, 3, False, True) for d in DATASETS]
        result = attribute_slot_quality(coverage, {('events', slot(T - timedelta(minutes=30)))})
        self.assertEqual(result, [(T, 60, 'events', 3, False, False), (T, 60, 'mentions', 3, False, True),
                                  (T, 60, 'gkg', 3, False, True)])
        # Already-degraded windows stay degraded; nothing is ever re-marked as complete.
        self.assertFalse(attribute_slot_quality([(T, 15, 'gkg', 0, True, False)], set())[0][5])

    def test_unattributable_rejects_degrade_their_whole_dataset(self):
        coverage = clean_coverage(days=2)
        result = attribute_slot_quality(coverage, {('mentions', None)})
        for row in result:
            self.assertEqual(row[5], row[2] != 'mentions')

    def test_version_to_slot_mapping(self):
        sources = [{'id': 'v-gkg', 'source': {'dataset': 'gkg', 'feed': 'main', 'slot': '20261106004500'}},
                   {'id': 'v-ev', 'source': {'dataset': 'events', 'feed': 'translingual', 'slot': '20261106000000'}}]
        self.assertEqual(rejected_slots(sources, {('v-gkg', 'gkg'), ('v-ev', None)}),
                         {('gkg', '20261106004500'), ('events', '20261106000000')})
        # Unknown version with a known dataset: that dataset only. Unknown everything: all datasets.
        self.assertEqual(rejected_slots(sources, {('lost', 'gkg')}), {('gkg', None)})
        self.assertEqual(rejected_slots(sources, {('lost', None)}), {(d, None) for d in DATASETS})
        # A dataset contradicting the registered source is never trusted for a narrower attribution.
        self.assertEqual(rejected_slots(sources, {('v-gkg', 'events')}), {('events', None)})


def run_fixture(policy=None, *, quarantine=(), parser_rejections=None, sources=(), **options):
    """Run Gold.run through the existing publication double; return (record, coverage given to compute)."""
    engine, ctl, head, frames = test_gold.GoldPublicationTests.fixture(None)
    if parser_rejections is not None:
        head['parser_rejections'] = parser_rejections
        ctl.put('heads', 'silver', head)
    for row in sources:
        ctl.put('sources', row['id'], row)
    frames['quarantine'].select.return_value.distinct.return_value.toLocalIterator.return_value = [
        SimpleNamespace(file_version_id=v, dataset=d) for v, d in quarantine]
    with ExitStack() as stack:
        stack.enter_context(patch('storage.gold.missing_source_names', return_value=0))
        stack.enter_context(patch('storage.gold.Silver')).return_value.read_head.return_value = (head, frames)
        stack.enter_context(patch('storage.gold.artifact', return_value=('revision', 'artifact')))
        stack.enter_context(patch('storage.gold.logical_digest', return_value=(1, 'digest')))
        stack.enter_context(patch('storage.gold.committed_step', return_value={'snapshot_id': 17, 'table_uuid': 'uuid'}))
        if policy is not None:
            options['quality_policy'] = policy
        record = engine.run([T], T, **options)
    args = engine.compute.call_args.args
    return record, args[4], engine.compute.call_args


class PolicyIdentityTests(unittest.TestCase):
    def test_legacy_default_generation_identity_is_unchanged(self):
        record, _, call = run_fixture()
        self.assertEqual(record['plan']['policy'], 'm05-v1')
        self.assertNotIn('quality_policy', record['plan'])
        self.assertEqual(record['id'], LEGACY_GENERATION)
        # Explicit m05-v1 is the same generation, and compute keeps its legacy call shape.
        self.assertEqual(run_fixture('m05-v1')[0]['id'], LEGACY_GENERATION)
        self.assertEqual(len(call.args), 5)
        self.assertEqual(call.kwargs, {})

    def test_m05_v2_identity_is_distinct_and_deterministic(self):
        first, _, call = run_fixture('m05-v2')
        self.assertEqual(first['plan']['policy'], 'm05-v2')
        self.assertNotEqual(first['id'], LEGACY_GENERATION)
        self.assertEqual(run_fixture('m05-v2')[0]['id'], first['id'])
        self.assertEqual(call.args[5], 'm05-v2')

    def test_unknown_policy_refused(self):
        with self.assertRaises(ValueError):
            run_fixture('m05-v3')


class RunAttributionTests(unittest.TestCase):
    SOURCES = [{'id': 'q-version', 'file_id': 'q-file', 'state': 'QUARANTINED', 'source': {'dataset': 'gkg', 'feed': 'main',
                                                                       'slot': slot(T - timedelta(minutes=30))}},
               {'id': 'r-version', 'file_id': 'r-file', 'state': 'QUARANTINED', 'source': {'dataset': 'events', 'feed': 'main',
                                                                       'slot': slot(T - timedelta(days=3, minutes=15))}}]

    def test_quarantine_and_parser_rejects_attributed_to_their_slots(self):
        _, coverage, _ = run_fixture('m05-v2', quarantine=[('q-version', 'gkg')],
                                     parser_rejections={'r-version': 2, 'clean-version': 0}, sources=self.SOURCES)
        bad = {(e, w, d) for e, w, d, *_, q in coverage if not q}
        # Quarantined gkg slot T-30m: the 1h and 24h windows ending T only.
        self.assertIn((T, 60, 'gkg'), bad)
        self.assertIn((T, 1440, 'gkg'), bad)
        self.assertNotIn((T, 15, 'gkg'), bad)
        # Rejecting events slot T-3d-15m: only the training windows of day 3 that contain it.
        day3 = T - timedelta(days=3)
        # (Day 2's 24h window [T-3d, T-2d) starts one quarter after the slot.)
        self.assertEqual({k for k in bad if k[2] == 'events'},
                         {(day3, 15, 'events'), (day3, 60, 'events'), (day3, 1440, 'events')})
        self.assertFalse(any(d == 'mentions' for _, _, d in bad))

    def test_legacy_parser_rejections_still_degrade_globally(self):
        _, coverage, _ = run_fixture(parser_rejections={'r-version': 2}, sources=self.SOURCES)
        self.assertFalse(any(row[5] for row in coverage))

    def test_v2_without_rejections_keeps_coverage(self):
        self.assertEqual(run_fixture('m05-v2')[1], run_fixture()[1])


@unittest.skipUnless(os.environ.get('RUN_M05_SPARK') == '1', 'Opt-in isolated local Spark numerical reference')
class WindowQualitySparkTests(unittest.TestCase):
    """Rules (b)/(c), baseline eligibility and clean equivalence against the full Gold computation."""

    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        from pyspark.sql.types import StructType, StructField, StringType, LongType, TimestampType, ArrayType, DoubleType
        cls.scratch = tempfile.TemporaryDirectory(prefix='m05-v2-')
        cls.spark = (SparkSession.builder.master('local[1]').appName('m05-v2')
                     .config('spark.ui.enabled', 'false').config('spark.sql.shuffle.partitions', '1')
                     .config('spark.sql.session.timeZone', 'UTC').config('spark.local.dir', cls.scratch.name)
                     .config('spark.driver.memory', '512m').getOrCreate())
        fields = [('observed_at', TimestampType()), ('status', StringType()), ('event_id', LongType()),
                  ('collection_id', LongType()), ('document_identifier', StringType()), ('source_name', StringType()),
                  ('themes', ArrayType(StringType())), ('persons', ArrayType(StringType())),
                  ('organizations', ArrayType(StringType())), ('action_country', StringType()),
                  ('event_root_code', StringType()), ('event_base_code', StringType()), ('event_code', StringType()),
                  ('action_latitude', DoubleType()), ('action_longitude', DoubleType())]
        cls.fields = fields
        cls.schema = StructType([StructField(n, t, True) for n, t in fields])
        cls.engine = object.__new__(Gold)
        cls.engine.spark = cls.spark

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.scratch.cleanup()

    def row(self, minutes, **values):
        result = {n: None for n, _ in self.fields}
        result.update(observed_at=T - timedelta(minutes=minutes), status='VALID', collection_id=1,
                      themes=[], persons=[], organizations=[])
        result.update(values)
        return result

    def base(self, history_days=7):
        events = [self.row(50, event_id=1, action_country='US', event_root_code='01'),
                  self.row(5, event_id=2, event_root_code='14')]
        mentions = [self.row(50, event_id=1, document_identifier='A'), self.row(5, event_id=2, document_identifier='B')]
        gkg = [self.row(50, document_identifier='A', themes=['X']), self.row(5, document_identifier='B', themes=['X', 'Y'])]
        for day in range(1, history_days + 1):
            gkg.append(self.row(day * 1440 + 15, document_identifier='historical-' + str(day), themes=['X']))
        return dict(events=events, mentions=mentions, gkg=gkg, quarantine=[])

    def compute(self, data, policy, coverage=None):
        frames = {name: self.spark.createDataFrame(values, self.schema) for name, values in data.items()}
        outputs = self.engine.compute(frames, [T], T, 'reference', coverage or clean_coverage(), policy)
        result = {name: [r.asDict() for r in frame.collect()] for name, frame in outputs.items()}
        # Bounded 512m local driver: release the replaced local checkpoints before the next computation.
        del outputs, frames
        self.spark.catalog.clearCache()
        gc.collect()  # drop py4j handles held in Python reference cycles first
        self.spark.sparkContext._jvm.System.gc()
        return result

    @staticmethod
    def flags(outputs):
        """quality_complete per (population, width) for the current end; must be uniform per population."""
        result = {}
        for r in outputs['windows']:
            result.setdefault((r['population'], r['width_minutes']), set()).add(r['quality_complete'])
        for key, values in result.items():
            assert len(values) == 1, key
        return {k: v.pop() for k, v in result.items()}

    @staticmethod
    def baseline(outputs, width, label='X'):
        return next(r for r in outputs['baselines'] if r['width_minutes'] == width and r['dimension'] == label)

    @staticmethod
    def burst(outputs, width, label='X'):
        return next(r for r in outputs['bursts'] if r['width_minutes'] == width and r['dimension'] == label)

    def test_clean_input_m05_v1_equals_m05_v2(self):
        data = self.base()
        v1, v2 = self.compute(data, 'm05-v1'), self.compute(data, 'm05-v2')
        for name in v1:
            key = lambda r: repr(sorted(r.items()))
            self.assertEqual(sorted(v1[name], key=key), sorted(v2[name], key=key), name)
        self.assertTrue(all(self.flags(v2).values()))

    def test_disputed_event_degrades_only_event_windows_containing_its_quarter(self):
        data = self.base()
        data['events'].append(self.row(40, event_id=9, status='DISPUTED'))
        flags = self.flags(self.compute(data, 'm05-v2'))
        self.assertTrue(flags[('events_feed_union_v1', 15)])
        self.assertFalse(flags[('events_feed_union_v1', 60)])
        self.assertFalse(flags[('events_feed_union_v1', 1440)])
        # No mention references event 9: mentions and documents stay complete (v1 degraded both).
        self.assertTrue(all(v for (p, _), v in flags.items() if p != 'events_feed_union_v1'))
        legacy = self.flags(self.compute(data, 'm05-v1'))
        self.assertFalse(any(v for (p, _), v in legacy.items() if p != 'web_documents_v1'))

    def test_mentions_degraded_at_mention_quarter_through_disputed_event(self):
        data = self.base()
        # Event disputed two days ago (outside every current window); a current mention references it.
        data['events'].append(self.row(2 * 1440 + 30, event_id=9, status='DISPUTED'))
        data['mentions'].append(self.row(40, event_id=9, document_identifier='C'))
        # Offline (collection 2) and earlier mentions of the disputed event never degrade the current windows.
        data['mentions'].append(self.row(10, event_id=9, document_identifier='D', collection_id=2))
        outputs = self.compute(data, 'm05-v2')
        flags = self.flags(outputs)
        self.assertEqual([flags[('web_mentions_v1', w)] for w in WIDTHS], [True, False, False])
        self.assertTrue(all(flags[('events_feed_union_v1', w)] for w in WIDTHS))
        self.assertTrue(all(flags[('web_documents_v1', w)] for w in WIDTHS))
        # The disputed-event exclusion itself is unchanged: C is not counted.
        pairs = next(r for r in outputs['windows'] if r['metric'] == 'A04' and r['dimension_kind'] == 'pairs'
                     and r['width_minutes'] == 60)
        self.assertEqual(pairs['count'], 2)

    def test_disputed_row_without_time_degrades_its_dataset(self):
        data = self.base()
        data['gkg'].append(self.row(0, observed_at=None, document_identifier='Z', status='DISPUTED'))
        flags = self.flags(self.compute(data, 'm05-v2'))
        self.assertFalse(any(flags[('web_documents_v1', w)] for w in WIDTHS))
        self.assertTrue(all(flags[('events_feed_union_v1', w)] for w in WIDTHS))

    def test_degraded_training_day_reduces_support_by_exactly_one(self):
        clean = self.compute(self.base(8), 'm05-v2')
        data = self.base(8)
        # Day 3's 1h training window contains a DISPUTED document; its 15m window does not.
        data['gkg'].append(self.row(3 * 1440 + 40, document_identifier='disputed', status='DISPUTED'))
        degraded = self.compute(data, 'm05-v2')
        self.assertEqual(self.baseline(clean, 60)['support'], 8)
        self.assertEqual(self.baseline(degraded, 60)['support'], 7)
        self.assertNotIn(T - timedelta(days=3), self.baseline(degraded, 60)['training_ends'])
        self.assertEqual(self.baseline(degraded, 15)['support'], self.baseline(clean, 15)['support'])
        # Current windows are clean, so the burst stays eligible on 7 samples.
        self.assertNotEqual(self.burst(degraded, 60)['eligibility'], 'INSUFFICIENT_HISTORY')
        # Legacy disclosure removes every gkg window, including all training samples.
        legacy = self.compute(data, 'm05-v1')
        self.assertEqual(self.baseline(legacy, 60)['support'], 0)
        self.assertEqual(self.burst(legacy, 60)['eligibility'], 'INCOMPLETE_OR_DEGRADED')

    def test_support_six_versus_seven(self):
        def disputed(days):
            data = self.base(days)
            data['gkg'].append(self.row(3 * 1440 + 40, document_identifier='disputed', status='DISPUTED'))
            return self.compute(data, 'm05-v2')
        six, seven = disputed(7), disputed(8)
        self.assertEqual(self.baseline(six, 60)['support'], 6)
        self.assertEqual(self.burst(six, 60)['eligibility'], 'INSUFFICIENT_HISTORY')
        self.assertIsNone(self.burst(six, 60)['score'])
        self.assertEqual(self.baseline(seven, 60)['support'], 7)
        self.assertIn(self.burst(seven, 60)['eligibility'], ('RANKED', 'BELOW_THRESHOLD'))
        self.assertIsNotNone(self.burst(seven, 60)['score'])

    def test_quarantine_slot_coverage_drops_one_training_sample(self):
        coverage = attribute_slot_quality(clean_coverage(), {('gkg', slot(T - timedelta(days=3, minutes=30)))})
        outputs = self.compute(self.base(8), 'm05-v2', coverage)
        self.assertEqual(self.baseline(outputs, 60)['support'], 7)
        self.assertEqual(self.baseline(outputs, 15)['support'], self.baseline(self.compute(self.base(8), 'm05-v2'), 15)['support'])
        self.assertTrue(all(self.flags(outputs).values()))


class P11AttributionTests(unittest.TestCase):
    """R1 real-data case (docs/verification/m1_qualification.md): P11's three parser rejects are in the GKG
    translingual files of slots 02:45 and 03:00 (2026-12-10). With every slot 01:45–03:30 registered, rule (a)
    degrades exactly GKG 60 and 1440 at 03:45 and nothing else at the two ends."""

    def test_p11_reject_slots_degrade_only_gkg_hour_and_day_at_0345(self):
        from storage.gold import coverage_rows
        base = datetime(2026, 12, 10, 1, 45, tzinfo=timezone.utc)
        ends = [datetime(2026, 12, 10, 2, 45, tzinfo=timezone.utc), datetime(2026, 12, 10, 3, 45, tzinfo=timezone.utc)]
        sources = [{'id': f'{d}-{f}-{k}', 'state': 'REGISTERED', 'registered_at': '2026-12-10T05:00:00+00:00',
                    'source': {'dataset': d, 'feed': f, 'slot': slot(base + k * timedelta(minutes=15))}}
                   for d in DATASETS for f in ('main', 'translingual') for k in range(8)]
        rejected = {('gkg-translingual-4', 'gkg'), ('gkg-translingual-5', 'gkg')}
        rows = attribute_slot_quality(coverage_rows(ends, ends[-1] + timedelta(hours=2), sources, {s['id'] for s in sources}),
                                      rejected_slots(sources, rejected))
        degraded = {(e, w, d) for e, w, d, _, _, q in rows if not q}
        self.assertEqual(degraded, {(ends[1], 60, 'gkg'), (ends[1], 1440, 'gkg')})


if __name__ == '__main__':
    unittest.main()
