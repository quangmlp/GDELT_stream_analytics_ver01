"""Exact occurrence/gap cells (window computation §4, R2). Spark property tests are opt-in."""
from collections import defaultdict
from datetime import datetime, timedelta, timezone
import gc
import os
import random
import tempfile
import unittest

from storage import gold_cells as cells
from storage.gold import WIDTHS

B = datetime(2026, 11, 5, tzinfo=timezone.utc)
Q = timedelta(minutes=15)
QUARTERS = 130                                     # > 96 + 24: every 24 h window and every gap class
GAPS = (1, 2, 3, 5, 14, 40, 94, 95, 96, 97, 120)   # 95/96 straddle the lookback cap


def utc(value):
    return value.astimezone(timezone.utc)


class AffectedEndpointTests(unittest.TestCase):
    def test_widths_and_baseline_dependents(self):
        q = B + 10 * Q
        clock = B + timedelta(days=3)
        result = cells.affected_endpoints([q], clock)
        self.assertEqual(result[15][:1], [q + Q])
        own = [e for e in result[60] if e < q + timedelta(hours=2)]
        self.assertEqual(own, [q + k * Q for k in range(1, 5)])
        self.assertEqual(len([e for e in result[1440] if e <= q + timedelta(days=1)]), 96)
        # Baseline dependents E + d days, d = 1..28, bounded by the clock.
        self.assertIn(q + Q + timedelta(days=1), result[15])
        self.assertIn(q + Q + timedelta(days=2), result[15])
        self.assertTrue(all(e <= clock for w in WIDTHS for e in result[w]))
        self.assertEqual(cells.affected_endpoints([], clock), {w: [] for w in WIDTHS})


def generate(seed):
    """Canonical Silver-like rows for events, mentions and gkg over QUARTERS quarters."""
    rnd = random.Random(seed)
    def when(q):
        # Quarter boundaries: first and last microsecond of the quarter, and the interior.
        offset = rnd.choice((timedelta(0), Q - timedelta(microseconds=1), timedelta(seconds=rnd.randrange(1, 899))))
        return B + q * Q + offset
    def quarters():
        q, result = rnd.randrange(0, 40), []
        while q < QUARTERS:
            result.append(q)
            q += rnd.choice(GAPS)
        return result
    events = []
    for event_id in range(1, 61):
        events.append(dict(observed_at=when(rnd.randrange(QUARTERS)), event_id=event_id,
                           status='DISPUTED' if rnd.random() < .1 else 'VALID',
                           action_country=rnd.choice(('US', 'FR', None)), event_root_code=rnd.choice(('01', '14')),
                           event_base_code=rnd.choice(('010', '140', None)), event_code=rnd.choice(('0101', '1400')),
                           action_latitude=rnd.choice((1.5, None)), action_longitude=2.5))
    gkg, mentions, serial = [], [], 0
    for doc in range(40):
        collection = 2 if doc % 13 == 0 else 1
        for q in quarters():
            for _ in range(rnd.choice((1, 1, 2, 3))):                   # several records per quarter
                serial += 1
                gkg.append(dict(observed_at=when(q), collection_id=collection, document_identifier='doc-%d' % doc,
                                source_name=rnd.choice(('alpha', 'beta', 'gamma', None)), record=serial,
                                status='DISPUTED' if rnd.random() < .05 else 'VALID',
                                themes=rnd.sample(['T1', 'T2', 'T3'], rnd.randrange(0, 3)),
                                persons=rnd.sample(['P1', 'P2'], rnd.randrange(0, 2)),
                                organizations=rnd.sample(['O1'], rnd.randrange(0, 2))))
    for doc in range(30):
        for q in quarters():
            for _ in range(rnd.choice((1, 2))):
                serial += 1
                mentions.append(dict(observed_at=when(q), event_id=rnd.randrange(1, 61), record=serial,
                                     collection_id=2 if rnd.random() < .1 else 1, document_identifier='web-%d' % doc,
                                     source_name=rnd.choice(('alpha', 'beta')),
                                     status='DISPUTED' if rnd.random() < .05 else 'VALID'))
    # Literal duplicate records must not inflate occurrences.
    gkg += [dict(r) for r in rnd.sample(gkg, 10)]
    mentions += [dict(r) for r in rnd.sample(mentions, 10)]
    return dict(events=events, mentions=mentions, gkg=gkg)


def mutate(state, seed):
    """Late insertions into history, removals and dispute transitions; returns (state, Q*)."""
    rnd = random.Random(seed)
    new = {k: [dict(r) for r in v] for k, v in state.items()}
    quarter = lambda r: int((r['observed_at'] - B) // Q)
    changed = set()
    for name in ('gkg', 'mentions'):
        rows = new[name]
        for r in rnd.sample(rows, 12):                                    # removals
            rows.remove(r)
            changed.add(quarter(r))
        for r in rnd.sample(rows, 8):                                     # dispute flips, both directions
            r['status'] = 'VALID' if r['status'] == 'DISPUTED' else 'DISPUTED'
            changed.add(quarter(r))
        for r in rnd.sample(rows, 12):                                    # late insertion mid-sequence
            late = dict(r, record=-len(rows), source_name='late',
                        observed_at=B + rnd.randrange(0, QUARTERS) * Q + timedelta(seconds=rnd.randrange(900)))
            rows.append(late)
            changed.add(quarter(late))
    flipped = set()
    for r in rnd.sample(new['events'], 6):
        r['status'] = 'VALID' if r['status'] == 'DISPUTED' else 'DISPUTED'
        flipped.add(r['event_id'])
        changed.add(quarter(r))
    # An event's dispute transition changes the counted mentions in the mentions' quarters.
    changed |= {quarter(r) for s in (state, new) for r in s['mentions'] if r['event_id'] in flipped}
    return new, sorted(B + q * Q for q in changed)


def oracle(state, ends):
    """Independent exhaustive count(DISTINCT)/collect_set reference over raw rows."""
    disputed = {e['event_id'] for e in state['events'] if e['status'] == 'DISPUTED'}
    gkg = [r for r in state['gkg'] if r['status'] == 'VALID' and r['collection_id'] == 1]
    mentions = [r for r in state['mentions'] if r['status'] == 'VALID' and r['collection_id'] == 1
                and r['event_id'] not in disputed]
    events = [e for e in state['events'] if e['status'] == 'VALID']
    counts, sets, event_counts = {}, {}, {}
    for end in ends:
        for width in WIDTHS:
            inside = lambda rows: [r for r in rows if end - timedelta(minutes=width) <= r['observed_at'] < end]
            groups = defaultdict(set)
            evidence = defaultdict(lambda: (set(), set()))
            for r in inside(gkg):
                doc = (r['collection_id'], r['document_identifier'])
                groups['gkg_total', 'total', 'ALL'].add(doc)
                for kind, column in (('theme', 'themes'), ('person', 'persons'), ('organization', 'organizations')):
                    for label in r[column]:
                        groups['gkg_label', kind, label].add(doc)
                        evidence['gkg_label', kind, label][0].add(r['source_name'])
                        evidence['gkg_label', kind, label][1].add(r['document_identifier'])
            for r in inside(mentions):
                doc = (r['collection_id'], r['document_identifier'])
                groups['mention_pair', 'pairs', 'ALL'].add((r['event_id'], doc))
                groups['mention_doc', 'documents', 'ALL'].add(doc)
                groups['mention_event', 'event', str(r['event_id'])].add(doc)
                evidence['mention_event', 'event', str(r['event_id'])][0].add(r['source_name'])
                evidence['mention_event', 'event', str(r['event_id'])][1].add(r['document_identifier'])
            for key, values in groups.items():
                counts[(end, width) + key] = len(values)
            for key, (sources, docs) in evidence.items():
                sets[(end, width) + key] = (sorted(s for s in sources if s is not None), sorted(docs))
            per = defaultdict(set)
            for e in inside(events):
                per['total', 'ALL'].add(e['event_id'])
                for kind, column in cells.EVENT_KINDS:
                    per[kind, e[column] if e[column] is not None else 'UNKNOWN'].add(e['event_id'])
                if e['action_latitude'] is not None and e['action_longitude'] is not None:
                    per['coordinate_coverage', 'ALL'].add(e['event_id'])
            for key, values in per.items():
                event_counts[(end, width) + key] = len(values)
    return counts, sets, event_counts


@unittest.skipUnless(os.environ.get('RUN_M05_SPARK') == '1', 'Opt-in isolated local Spark numerical reference')
class GapCellSparkTests(unittest.TestCase):
    SEEDS = (11, 2026)

    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        from pyspark.sql.types import (StructType, StructField, StringType, LongType, TimestampType,
                                       ArrayType, DoubleType)
        cls.scratch = tempfile.TemporaryDirectory(prefix='m05-cells-')
        cls.spark = (SparkSession.builder.master('local[1]').appName('m05-cells')
                     .config('spark.ui.enabled', 'false').config('spark.sql.shuffle.partitions', '2')
                     .config('spark.sql.session.timeZone', 'UTC').config('spark.local.dir', cls.scratch.name)
                     .config('spark.driver.memory', '512m').getOrCreate())
        fields = [('observed_at', TimestampType()), ('status', StringType()), ('event_id', LongType()),
                  ('collection_id', LongType()), ('document_identifier', StringType()), ('source_name', StringType()),
                  ('themes', ArrayType(StringType())), ('persons', ArrayType(StringType())),
                  ('organizations', ArrayType(StringType())), ('action_country', StringType()),
                  ('event_root_code', StringType()), ('event_base_code', StringType()), ('event_code', StringType()),
                  ('action_latitude', DoubleType()), ('action_longitude', DoubleType())]
        cls.names = [n for n, _ in fields]
        cls.schema = StructType([StructField(n, t, True) for n, t in fields])
        cls.ends = [B + k * Q for k in range(1, QUARTERS + 1)]

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.scratch.cleanup()

    def tearDown(self):
        self.spark.catalog.clearCache()
        gc.collect()
        self.spark.sparkContext._jvm.System.gc()

    def frames(self, state):
        base = dict(themes=[], persons=[], organizations=[], collection_id=1)
        result = {name: self.spark.createDataFrame([{**{n: None for n in self.names}, **base,
                                                     **{k: v for k, v in r.items() if k in self.names}} for r in rows],
                                                   self.schema) for name, rows in state.items()}
        result['quarantine'] = self.spark.createDataFrame([], self.schema)
        return result

    def full_cells(self, occ):
        return cells.cells_distinct(cells.gaps(occ))

    @staticmethod
    def keyed(frame, value='count'):
        return {(utc(r.window_end), r.width_minutes, r.family, r.kind, r.label): r[value] for r in frame.collect()}

    def test_window_counts_equal_exhaustive_distinct_oracle(self):
        for seed in self.SEEDS:
            state = generate(seed)
            for label, current in (('initial', state), ('mutated', mutate(state, seed + 1)[0])):
                with self.subTest(seed=seed, state=label):
                    frames = self.frames(current)
                    requested = cells.requests(self.spark, self.ends)
                    counts, sets, event_counts = oracle(current, self.ends)
                    cell = self.full_cells(cells.occurrences(self.spark, frames)).cache()
                    self.assertEqual(self.keyed(cells.window_counts(cell, requested)), counts)
                    events = cells.window_event_counts(cells.cells_events(self.spark, frames), requested).collect()
                    self.assertEqual({(utc(r.window_end), r.width_minutes, r.kind, r.dimension): r['count'] for r in events},
                                     event_counts)
                    shown = {(utc(r.window_end), r.width_minutes, r.family, r.kind, r.label): (r.sources, r.evidence)
                             for r in cells.window_evidence(cells.evidence(self.spark, frames), requested).collect()}
                    self.assertEqual(shown, sets)
                    # Drill-down distinct documents equal the released count (§6, G9).
                    documents = self.keyed(cells.window_evidence(cells.evidence(self.spark, frames), requested), 'documents')
                    self.assertEqual(documents, {k: v for k, v in counts.items() if k[2] in ('gkg_label', 'mention_event')})
                    cell.unpersist()

    def test_gap_distribution_covers_cap_and_repeat_classes(self):
        occ = cells.occurrences(self.spark, self.frames(generate(self.SEEDS[0])))
        observed = {r.gap for r in cells.gaps(occ).select('gap').distinct().collect()}
        self.assertTrue({0, 1, 94, 95}.issubset(observed))
        self.assertFalse({g for g in observed if g > cells.LOOKBACK})   # 96+ collapses to 0 (exact, §4.3.3)

    def test_source_names_and_duplicates_do_not_inflate(self):
        rows = [dict(observed_at=B + timedelta(minutes=m), collection_id=1, document_identifier='d', source_name=s,
                     status='VALID', themes=['T'], persons=[], organizations=[])
                for m, s in ((1, 'a'), (2, 'b'), (2, 'b'), (14, None))]
        frames = self.frames(dict(events=[], mentions=[], gkg=rows))
        occ = cells.occurrences(self.spark, frames)
        self.assertEqual(occ.count(), 2)                                 # gkg_total + one theme occurrence
        counts = self.keyed(cells.window_counts(self.full_cells(occ), cells.requests(self.spark, [B + Q])))
        self.assertEqual(counts[(B + Q, 15, 'gkg_label', 'theme', 'T')], 1)

    def test_incremental_maintenance_equals_full_rebuild(self):
        from processing.comparison import compare_all
        for seed in self.SEEDS:
            with self.subTest(seed=seed):
                state = generate(seed)
                changed_state, changed = mutate(state, seed + 1)
                old_occ = cells.occurrences(self.spark, self.frames(state), 'old').cache()
                new_occ = cells.occurrences(self.spark, self.frames(changed_state), 'new').cache()
                # Silver's Q* must cover every quarter whose occurrences changed.
                diff = old_occ.exceptAll(new_occ).unionByName(new_occ.exceptAll(old_occ))
                self.assertTrue({utc(r.q) for r in diff.select('q').distinct().collect()} <= set(changed))
                maintained, affected = cells.maintain(self.full_cells(old_occ), old_occ, new_occ, changed)
                rebuilt = self.full_cells(new_occ)
                report = compare_all(maintained.select(*rebuilt.columns), rebuilt)
                self.assertEqual(report['result'], 'PASS', report['mismatches'][:3])
                self.assertTrue(set(changed) <= set(affected))
                self.assertGreater(len(affected), len(changed))          # successor gaps were recomputed
                # Recomputing only Q* (no successors) is detectably wrong: the test has teeth.
                partial = self.full_cells(old_occ).filter(~cells_q_in(changed)).unionByName(
                    cells.cells_distinct(cells.gaps(new_occ, changed)).select(*rebuilt.columns))
                self.assertEqual(compare_all(partial.select(*rebuilt.columns), rebuilt)['result'], 'FAIL')
                old_occ.unpersist(); new_occ.unpersist()

    def test_cells_match_existing_gold_compute_oracle(self):
        from storage.gold import Gold
        state = mutate(generate(self.SEEDS[0]), 99)[0]
        frames = self.frames(state)
        sample = [B + k * Q for k in (1, 37, 95, 96, 97, 112, QUARTERS)]
        engine = object.__new__(Gold)
        engine.spark = self.spark
        coverage = [(e - timedelta(days=d), w, s, 0, True, True) for e in sample for d in range(29)
                    for w in WIDTHS for s in ('events', 'mentions', 'gkg')]
        windows = engine.compute(frames, sample, sample[-1], 'oracle', coverage, 'm05-v2')['windows']
        gold = {}
        for r in windows.collect():
            gold[utc(r.window_end), r.width_minutes, r.metric, r.dimension_kind, r.dimension] = r
        requested = cells.requests(self.spark, sample)
        counts = self.keyed(cells.window_counts(self.full_cells(cells.occurrences(self.spark, frames)), requested))
        shown = {(utc(r.window_end), r.width_minutes, r.family, r.kind, r.label): r
                 for r in cells.window_evidence(cells.evidence(self.spark, frames), requested).collect()}
        checked = 0
        for (end, width, family, kind, label), count in counts.items():
            metric, fixed_kind, fixed_label = cells.FAMILIES[family]
            row = gold[end, width, metric, fixed_kind or kind, fixed_label or label]
            self.assertEqual(row['count'], count)
            if (end, width, family, kind, label) in shown:
                self.assertEqual((row.sources, row.evidence), (shown[end, width, family, kind, label].sources,
                                                               shown[end, width, family, kind, label].evidence))
            checked += 1
        # Every positive distinct-count oracle row is produced by the cells, and vice versa.
        positive = {k for k, r in gold.items() if k[2] in ('A03', 'A04') and r['count'] > 0}
        produced = {(e, w) + (cells.FAMILIES[f][0], cells.FAMILIES[f][1] or k, cells.FAMILIES[f][2] or l)
                    for e, w, f, k, l in counts}
        self.assertEqual(positive, produced)
        events = {(utc(r.window_end), r.width_minutes, r.kind, r.dimension): r['count'] for r in
                  cells.window_event_counts(cells.cells_events(self.spark, frames), requested).collect()}
        for (end, width, kind, dim), count in events.items():
            metric = {'total': ('A01', 'total'), 'country': ('A01', 'country'), 'root': ('A02', 'root'),
                      'base': ('A02', 'base'), 'action': ('A02', 'action'),
                      'coordinate_coverage': ('A05', 'coordinate_coverage')}[kind]
            self.assertEqual(gold[end, width, metric[0], metric[1], dim]['count'], count)
        self.assertGreater(checked, 100)


def cells_q_in(quarters):
    from pyspark.sql import functions as F
    return F.col('q').isin(list(quarters))


if __name__ == '__main__':
    unittest.main()
