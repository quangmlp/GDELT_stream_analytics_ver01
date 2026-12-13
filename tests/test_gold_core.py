"""storage.gold_core: standalone B′ Gold core (bulk and incremental, manifest-based publication).

Opt-in (RUN_GOLD_CORE=1, M04_COMMIT_JAR, pinned Iceberg runtime; local Hadoop catalog, in-memory control/objects).
Synthetic canonical Silver from tests/test_gold_cells.py: state A = generate(11); state B = mutate(A, 99) with its
exact changed quarters Q* (late insertions, removals, dispute flips in both directions).

- Correctness: bulk(B) equals the unchanged oracle Gold.compute (m05-v2, m05-v3) on boundary ends, every shared
  column; A03/A04 drill-down rebuilt from the pinned evidence equals the oracle's arrays.
- Incremental: bulk(A) then incremental(B, Q*) equals a fresh bulk(B), all 8 tables.
- Receipts: every manifest table hash equals a full multiset-sha256-sum-v2 pass over its pinned snapshot; serving's
  verify_outputs accepts the manifest; explicit layout: one file per partition (day; day and width for outputs).
- Merge-on-read: incremental DELETEs add position delete files and never rewrite data files; compaction keeps every
  partition within max_files_per_partition and preserves content; work tables are purged once a publication is
  terminal (accepted, rejected, abandoned) and kept for the retry of a crashed one.
- Fault injection: a crash after every publication step (compaction included), then resume; a writer that stores
  rows other than the computed ones; a second publication while one is unfinished; abandon + rollback; stale head;
  evidence retention.
- Lean (ADR-009 O1, bulk only): equals full; refused for incremental; detects rows added or dropped after counting;
  documents that a count-preserving value change is caught by full only; crash at every step, including between
  the commit and its count receipt, then resume.
- M6 wiring: Bootstrap.gold publishes through the core (lean), resumes after a crash, refuses a namespace with a
  head, and its oracle reconciliation passes.
"""
import os
import tempfile
import unittest
import uuid
from datetime import timedelta
from pathlib import Path

RUN = os.environ.get('RUN_GOLD_CORE') == '1' and os.environ.get('M04_COMMIT_JAR')
OUTPUTS = ('windows', 'baselines', 'bursts')


class MemoryObjects:
    def __init__(self):
        self.data = {}

    def create(self, uri, body, expected_sha, size):
        from storage.manifests import sha256
        if sha256(body) != expected_sha or len(body) != size:
            raise ValueError('checksum/size mismatch')
        if uri in self.data and self.data[uri] != body:
            raise ValueError('object exists with different bytes')
        self.data[uri] = bytes(body)

    def read(self, uri):
        return self.data[uri]


class Crash(Exception):
    pass


@unittest.skipUnless(RUN, 'Opt-in: RUN_GOLD_CORE=1 with M04_COMMIT_JAR and the pinned Iceberg runtime')
class GoldCoreTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        try:
            from tests.test_gold_cells import B, Q, QUARTERS, generate, mutate
        except ImportError:
            from test_gold_cells import B, Q, QUARTERS, generate, mutate
        runtime = Path('.local-data/dependencies/iceberg-spark-runtime-4.1_2.13-1.12.0.jar').resolve()
        if not runtime.is_file():
            runtime = Path(os.environ['ICEBERG_RUNTIME_JAR'])
        cls.tmp = tempfile.TemporaryDirectory(prefix='gold-core-')
        cls.spark = (SparkSession.builder.master('local[2]').appName('gold-core-tests')
                     .config('spark.ui.enabled', 'false').config('spark.sql.shuffle.partitions', '2')
                     .config('spark.driver.memory', '2g').config('spark.sql.session.timeZone', 'UTC')
                     .config('spark.local.dir', cls.tmp.name + '/local')
                     .config('spark.sql.optimizer.runtime.rowLevelOperationGroupFilter.enabled', 'false')
                     .config('spark.jars', str(runtime) + ',' + os.environ['M04_COMMIT_JAR'])
                     .config('spark.sql.extensions', 'org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions')
                     .config('spark.sql.catalog.lake', 'org.apache.iceberg.spark.SparkCatalog')
                     .config('spark.sql.catalog.lake.type', 'hadoop')
                     .config('spark.sql.catalog.lake.warehouse', cls.tmp.name + '/warehouse').getOrCreate())
        cls.spark.sparkContext.setLogLevel('ERROR')
        cls.B, cls.Q, cls.N = B, Q, QUARTERS
        state_a = generate(11)
        state_b, changed = mutate(state_a, 99)
        cls.changed = changed
        cls.frames_a, cls.frames_b = cls.frames(state_a), cls.frames(state_b)
        cls.start, cls.clock = B, B + QUARTERS * Q
        cls.quarters = [B + k * Q for k in range(QUARTERS)]

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.tmp.cleanup()

    @classmethod
    def frames(cls, state, upto=None):
        from pyspark.sql.types import (ArrayType, DoubleType, LongType, StringType, StructField, StructType,
                                       TimestampType)
        fields = [('observed_at', TimestampType()), ('status', StringType()), ('event_id', LongType()),
                  ('collection_id', LongType()), ('document_identifier', StringType()), ('source_name', StringType()),
                  ('themes', ArrayType(StringType())), ('persons', ArrayType(StringType())),
                  ('organizations', ArrayType(StringType())), ('action_country', StringType()),
                  ('event_root_code', StringType()), ('event_base_code', StringType()), ('event_code', StringType()),
                  ('action_latitude', DoubleType()), ('action_longitude', DoubleType()),
                  ('file_version_id', StringType()), ('dataset', StringType())]
        names = [n for n, _ in fields]
        schema = StructType([StructField(n, t, True) for n, t in fields])
        base = dict(themes=[], persons=[], organizations=[], collection_id=1)
        keep = (lambda r: r['observed_at'] < upto) if upto else (lambda r: True)
        frames = {name: cls.spark.createDataFrame(
            [{**{n: None for n in names}, **base, **{k: v for k, v in r.items() if k in names}} for r in rows if keep(r)],
            schema).cache() for name, rows in state.items()}
        frames['quarantine'] = cls.spark.createDataFrame([], schema)
        return frames

    @staticmethod
    def coverage(all_ends):
        """Deterministic per end (independent of which ends are requested): some missing sources, some degraded."""
        from storage.gold import WIDTHS
        rows = []
        for end in all_ends:
            k = int(end.timestamp() // 900)
            for width in WIDTHS:
                for dataset in ('events', 'mentions', 'gkg'):
                    missing = 1 if (k + width) % 7 == 0 else 0
                    rows.append((end, width, dataset, missing, missing == 0, (k + len(dataset)) % 5 != 0))
        return rows

    def core(self, namespace=None, objects=None, control=None, fault=lambda point: None, files_per_day=1, **options):
        import sys
        from storage.gold_core import GoldCore
        sys.path.insert(0, str(Path(__file__).resolve().parent))  # test_storage imports its sibling modules
        from test_storage import MemoryControl
        return GoldCore(self.spark, control or MemoryControl(), objects or MemoryObjects(),
                        namespace=namespace or 'gc_' + uuid.uuid4().hex[:8], manifest_root='mem://gold',
                        files_per_day=files_per_day, fault=fault, **options)

    def silver(self, name, frames):
        from storage.gold_core import SilverSnapshot
        return SilverSnapshot({'namespace': 'synthetic', 'state': name}, frames)

    def bulk(self, core, frames, name, quarters=None, clock=None):
        return core.run(self.silver(name, frames), quarters or self.quarters, clock=clock or self.clock,
                        coverage=self.coverage, start=self.start)

    def work_exists(self, core):
        return bool(self.spark.sql(f"SHOW NAMESPACES IN lake LIKE '{core.namespace}_work'").collect())

    def assertBounded(self, core):
        from storage.gold_core import ORDER
        for name in ORDER:
            parts = self.spark.sql(f'SELECT partition, file_count, position_delete_file_count FROM {core.prefix}.{name}.partitions').collect()
            self.assertTrue(all(r.file_count + r.position_delete_file_count <= core.max_files for r in parts),
                            (name, [(r.file_count, r.position_delete_file_count) for r in parts]))

    def content(self, core, name, frame=None):
        """Multiset digest of a table at the head, generation_id excluded (publication ids differ by namespace)."""
        from storage.gold import multiset_digest
        if frame is None:
            frame = core.read(include_evidence=False)[1][name]
        return multiset_digest(frame.drop('generation_id') if 'generation_id' in frame.columns else frame)

    def assertSameState(self, a, b):
        from storage.gold_core import ORDER
        for name in ORDER:
            with self.subTest(table=name):
                self.assertEqual(self.content(a, name), self.content(b, name))

    # -- correctness -----------------------------------------------------------------------------------------------
    def test_bulk_equals_oracle_and_evidence_drill_down(self):
        from pyspark.sql import functions as F
        from storage import gold_cells
        from storage.bootstrap import ARRAYS_NOT_REDUNDANT, masked
        from storage.gold import Gold, multiset_digest
        from storage.gold_assembly import BY_REFERENCE
        from storage.gold_core import ORDER
        from serving.source import verify_outputs
        core = self.core()
        record = self.bulk(core, self.frames_b, 'B')
        self.assertEqual(record['generation_state'], 'ACCEPTED')
        manifest, frames = core.read()
        self.assertEqual(manifest['hash_policy_version'], 'multiset-sha256-sum-v2')
        self.assertEqual(len(manifest['affected_ends']), self.N)
        for name in ORDER:
            full = core.read(include_evidence=False)[1][name]
            self.assertEqual(multiset_digest(full), (manifest['tables'][name]['row_count'], manifest['tables'][name]['content_hash']))
        verify_outputs(manifest, frames)
        B, Q, N = self.B, self.Q, self.N
        ends = [B + k * Q for k in (1, 4, 37, 95, 96, 97, 101, 112, N)]
        engine = object.__new__(Gold)
        engine.spark = self.spark
        oracle = engine.compute(self.frames_b, ends, ends[-1], 'g', self.coverage(sorted({e - timedelta(days=d) for e in ends for d in range(29)})),
                                'm05-v2', 'm05-v3')
        oracle = {k: self.spark.createDataFrame(v.collect(), v.schema) for k, v in oracle.items()}
        for name in OUTPUTS:
            with self.subTest(table=name):
                expected = masked(oracle[name], name)
                candidate = frames[name].filter(F.col('window_end').isin(ends)).select(*expected.columns)
                self.assertGreater(expected.count(), 0)
                self.assertEqual((candidate.exceptAll(expected).count(), expected.exceptAll(candidate).count()), (0, 0))
        self.assertEqual(oracle['windows'].filter(ARRAYS_NOT_REDUNDANT).count(), 0)
        rebuilt = gold_cells.window_evidence(frames['evidence'], gold_cells.requests(self.spark, ends)).select(
            'window_end', 'width_minutes', F.when(F.col('family') == 'gkg_label', 'A03').otherwise('A04').alias('metric'),
            F.col('kind').alias('dimension_kind'), F.col('label').alias('dimension'), 'sources', 'evidence')
        arrays = oracle['windows'].filter(BY_REFERENCE).select(*rebuilt.columns)
        self.assertGreater(arrays.count(), 0)
        self.assertEqual((rebuilt.exceptAll(arrays).count(), arrays.exceptAll(rebuilt).count()), (0, 0))
        # Layout: exactly one data file per partition ((day, width) for outputs, day for q tables), no deletes.
        for name in ORDER:
            parts = self.spark.sql(f'SELECT partition, file_count, position_delete_file_count FROM {core.prefix}.{name}.partitions').collect()
            self.assertTrue(parts and all((r.file_count, r.position_delete_file_count) == (1, 0) for r in parts), name)
            if name in OUTPUTS:
                self.assertEqual(len(parts[0].partition), 2)
        self.assertFalse(self.work_exists(core))

    def test_incremental_equals_bulk(self):
        bulk_b = self.core()
        self.bulk(bulk_b, self.frames_b, 'B')
        core = self.core()
        self.bulk(core, self.frames_a, 'A')
        before = core.read(include_evidence=False)[0]
        record = core.run(self.silver('B', self.frames_b), self.changed, clock=self.clock, coverage=self.coverage)
        self.assertEqual(record['generation_state'], 'ACCEPTED')
        manifest = core.read(include_evidence=False)[0]
        self.assertLess(len(manifest['affected_ends']), self.N + 1)
        self.assertGreater(len(manifest['recomputed_quarters']), len(self.changed) - 1)
        self.assertEqual(manifest['previous'], core.control.get('operations', before['publication_id'])['manifest_ref'])
        self.assertSameState(core, bulk_b)
        # The previous publication stays readable at its pinned snapshots.
        old = core._at('windows', before['tables']['windows']['snapshot_id'])
        self.assertEqual(old.count(), before['tables']['windows']['row_count'])

    # -- fault injection -----------------------------------------------------------------------------------------------
    def small(self):
        """A short range (16 quarters) for repeated publications."""
        upto = self.B + 16 * self.Q
        return (self.frames(self._state('A'), upto), self.frames(self._state('B'), upto), upto,
                [q for q in self.changed if q < upto], [self.B + k * self.Q for k in range(16)])

    def _state(self, which):
        try:
            from tests.test_gold_cells import generate, mutate
        except ImportError:
            from test_gold_cells import generate, mutate
        state = generate(11)
        return state if which == 'A' else mutate(state, 99)[0]

    def test_crash_after_every_step_then_resume(self):
        from storage.gold_core import ORDER
        frames_a, frames_b, clock, changed, quarters = self.small()
        reference = self.core()
        self.bulk(reference, frames_a, 'A', quarters, clock)
        reference.run(self.silver('B', frames_b), changed, clock=clock, coverage=self.coverage)
        points = [f'{n}:{s}' for n in ORDER for s in ('delete', 'insert', 'compact', 'verified')] + ['assembled', 'manifest']
        seen, armed = [], {'point': None}

        def fault(point):
            seen.append(point)
            if point == armed['point']:
                raise Crash(point)
        core = self.core(fault=fault, max_files_per_partition=2)   # every rewritten partition is compacted
        self.bulk(core, frames_a, 'A', quarters, clock)
        crashed = []
        for point in points:
            armed['point'] = point
            try:
                core.run(self.silver('B', frames_b), changed, clock=clock, coverage=self.coverage)
            except Crash:
                crashed.append(point)
        armed['point'] = None
        record = core.run(self.silver('B', frames_b), changed, clock=clock, coverage=self.coverage)
        self.assertEqual(record['generation_state'], 'ACCEPTED')
        self.assertGreaterEqual(len(crashed), 25, crashed)  # every reachable step crashed once and resumed
        self.assertTrue(any(p.endswith(':compact') for p in crashed), crashed)
        self.assertTrue(record['compactions'] and all(c['verified'] for c in record['compactions'].values()))
        self.assertSameState(core, reference)
        self.assertBounded(core)
        self.assertFalse(self.work_exists(core))
        # Resume never repeats a committed step: one insert snapshot per table and publication.
        for name in ('occ', 'windows'):
            steps = [r.summary.get('m04.step') for r in self.spark.sql(
                f'SELECT summary FROM {core.prefix}.{name}.snapshots').collect() if r.summary.get('m04.operation') == record['id']]
            self.assertEqual(steps.count(name + ':insert'), 1, steps)

    def test_crash_after_head_swap_is_idempotent(self):
        frames_a, _, clock, _, quarters = self.small()

        def fault(point):
            if point == 'accepted':
                raise Crash(point)
        core = self.core(fault=fault)
        with self.assertRaises(Crash):
            self.bulk(core, frames_a, 'A', quarters, clock)
        head = core.head()
        record = self.bulk(core, frames_a, 'A', quarters, clock)
        self.assertEqual(record['generation_state'], 'ACCEPTED')
        self.assertEqual(core.head(), head)

    def test_writer_storing_other_rows_is_detected(self):
        from storage.gold_core import GoldCore
        frames_a, _, clock, _, quarters = self.small()
        core = self.core()
        original = GoldCore._layout

        def corrupt(self, frame, name, days):
            frame = original(self, frame, name, days)
            return frame.unionByName(frame.limit(1)) if name == 'windows' else frame
        GoldCore._layout = corrupt
        try:
            # The extra row is refused by the INSERT's added-records check (or, if counts agree, the lanes check).
            with self.assertRaisesRegex(RuntimeError, 'the insert commit added|differ from the computed candidate'):
                self.bulk(core, frames_a, 'A', quarters, clock)
        finally:
            GoldCore._layout = original
        self.assertIsNone(core.head())

    def test_concurrent_publication_refused_then_abandon_rolls_back(self):
        frames_a, frames_b, clock, changed, quarters = self.small()
        reference = self.core()
        self.bulk(reference, frames_a, 'A', quarters, clock)
        reference.run(self.silver('B', frames_b), changed, clock=clock, coverage=self.coverage)

        def fault(point):
            if point == 'windows:insert':
                raise Crash(point)
        core = self.core()
        self.bulk(core, frames_a, 'A', quarters, clock)
        head = core.head()
        core.fault = fault
        with self.assertRaises(Crash):
            core.run(self.silver('A2', frames_a), quarters[:3], clock=clock, coverage=self.coverage)
        pending = [r for r in core.control.rows('operations') if r['state'] == 'PENDING']
        self.assertEqual(len(pending), 1)
        core.fault = lambda point: None
        with self.assertRaisesRegex(RuntimeError, 'Unfinished Gold core publication'):
            core.run(self.silver('B', frames_b), changed, clock=clock, coverage=self.coverage)
        self.assertEqual(core.head(), head)
        self.assertTrue(self.work_exists(core))      # kept for the retry of the crashed publication
        core.abandon(pending[0]['id'])
        self.assertFalse(self.work_exists(core))
        record = core.run(self.silver('B', frames_b), changed, clock=clock, coverage=self.coverage)
        self.assertEqual(record['generation_state'], 'ACCEPTED')
        self.assertSameState(core, reference)

    def test_stale_head_is_rejected_and_rolled_back_next_time(self):
        frames_a, frames_b, clock, changed, quarters = self.small()
        reference = self.core()
        self.bulk(reference, frames_a, 'A', quarters, clock)
        reference.run(self.silver('B', frames_b), changed, clock=clock, coverage=self.coverage)
        core = self.core()
        self.bulk(core, frames_a, 'A', quarters, clock)
        head = core.head()

        def fault(point):
            if point == 'manifest':  # another writer moved the head meanwhile
                core.control.put('heads', core.head_key, {**head, 'publication_id': 'other'})
        core.fault = fault
        record = core.run(self.silver('B', frames_b), changed, clock=clock, coverage=self.coverage)
        self.assertEqual(record['generation_state'], 'REJECTED')
        self.assertFalse(self.work_exists(core))
        self.assertEqual(core.head()['publication_id'], 'other')
        core.control.put('heads', core.head_key, head)  # restore the true head; tables hold the rejected writes
        core.fault = lambda point: None
        record = core.run(self.silver('B', frames_b), changed, clock=clock + self.Q, coverage=self.coverage)
        self.assertEqual(record['generation_state'], 'ACCEPTED')
        for name in ('occ', 'evidence', 'cells_distinct'):
            self.assertEqual(self.content(core, name), self.content(reference, name))

    def test_evidence_retention_follows_pinned_releases(self):
        frames_a, frames_b, clock, changed, quarters = self.small()
        core = self.core()
        self.bulk(core, frames_a, 'A', quarters, clock)
        first = core.head()['manifest_ref']
        old = core.manifest(first)['evidence_revisions']
        with_rows = {r.qrev for r in core.read()[1]['evidence'].select('qrev').distinct().collect()}
        core.run(self.silver('B', frames_b), changed, clock=clock, coverage=self.coverage, retain=[first])
        manifest, frames = core.read()
        # Old revisions of changed quarters that had evidence rows (an empty quarter's qrev has no rows).
        replaced = {q: v for q, v in old.items() if manifest['evidence_revisions'][q] != v and v in with_rows}
        self.assertTrue(replaced)
        present = {r.qrev for r in core.read(include_evidence=False)[1]['evidence'].select('qrev').distinct().collect()}
        self.assertTrue(set(replaced.values()) <= present)          # pinned release keeps its quarter revisions
        self.assertFalse(set(replaced.values()) & {r.qrev for r in frames['evidence'].select('qrev').distinct().collect()})
        core.run(self.silver('B', frames_b), [], clock=clock + self.Q, coverage=self.coverage)  # release unpinned
        present = {r.qrev for r in core.read(include_evidence=False)[1]['evidence'].select('qrev').distinct().collect()}
        self.assertFalse(set(replaced.values()) & present)
        self.assertEqual(self.content(core, 'evidence'), self.content(core, 'evidence', core.read()[1]['evidence']))

    # -- merge-on-read and bounded layout ------------------------------------------------------------------------------
    def test_incremental_deletes_are_merge_on_read_and_layout_stays_bounded(self):
        frames_a, frames_b, clock, changed, quarters = self.small()
        fresh = self.core()
        self.bulk(fresh, frames_b, 'B', quarters, clock)
        core = self.core(max_files_per_partition=3)
        self.bulk(core, frames_a, 'A', quarters, clock)
        compacted = []
        for k, (name, frames) in enumerate((('B', frames_b), ('A', frames_a), ('B', frames_b))):
            record = core.run(self.silver(f'{name}{k}', frames), changed, clock=clock, coverage=self.coverage)
            self.assertEqual(record['generation_state'], 'ACCEPTED')
            compacted += list(record.get('compactions', {}))
            self.assertBounded(core)
            self.assertFalse(self.work_exists(core))
            for table in ('occ', 'windows', 'bursts'):
                deletes = [r.summary for r in self.spark.sql(f'SELECT summary FROM {core.prefix}.{table}.snapshots').collect()
                           if r.summary.get('m04.operation') == record['id'] and r.summary.get('m04.step') == table + ':delete']
                self.assertEqual(len(deletes), 1, table)
                self.assertNotIn('added-data-files', deletes[0])       # no data file rewritten by the DELETE
                self.assertIn('added-position-delete-files', deletes[0])
        self.assertTrue(compacted)
        for name in ('occ', 'windows', 'baselines', 'bursts', 'cells_distinct', 'cells_event_counts'):
            self.assertEqual(self.content(core, name), self.content(fresh, name))   # final state B == fresh bulk(B)

    # -- lean (ADR-009 O1, bulk only) -----------------------------------------------------------------------------------
    def test_lean_bulk_equals_full_and_is_refused_for_incremental(self):
        from storage.gold_core import ORDER
        frames_a, frames_b, clock, changed, quarters = self.small()
        full, lean = self.core(), self.core(mode='lean')
        self.bulk(full, frames_a, 'A', quarters, clock)
        record = self.bulk(lean, frames_a, 'A', quarters, clock)
        self.assertEqual(record['generation_state'], 'ACCEPTED')
        a, b = full.read(include_evidence=False)[0], lean.read(include_evidence=False)[0]
        self.assertEqual((a['persistence_mode'], b['persistence_mode']), ('full', 'lean'))
        for name in ORDER:   # outputs carry generation_id = publication id: compared without it below
            if name not in OUTPUTS:
                self.assertEqual((a['tables'][name]['row_count'], a['tables'][name]['content_hash']),
                                 (b['tables'][name]['row_count'], b['tables'][name]['content_hash']), name)
        self.assertSameState(full, lean)
        self.assertFalse(self.work_exists(lean))
        with self.assertRaisesRegex(ValueError, 'first \\(bulk\\) publication'):
            lean.run(self.silver('B', frames_b), changed, clock=clock, coverage=self.coverage)

    def corrupted(self, table, change, mode, expect=None):
        from storage.gold_core import GoldCore
        frames_a, _, clock, _, quarters = self.small()
        core = self.core(mode=mode)
        original = GoldCore._layout

        def layout(self_, frame, name, days):
            frame = original(self_, frame, name, days)
            return change(frame) if name == table else frame
        GoldCore._layout = layout
        try:
            if expect:
                with self.assertRaisesRegex(RuntimeError, expect):
                    self.bulk(core, frames_a, 'A', quarters, clock)
                self.assertIsNone(core.head())
                return None
            return self.bulk(core, frames_a, 'A', quarters, clock)
        finally:
            GoldCore._layout = original

    def test_lean_detects_rows_added_or_dropped_after_counting(self):
        self.corrupted('windows', lambda f: f.unionByName(f.limit(1)), 'lean', 'the insert commit added')
        self.corrupted('bursts', lambda f: f.filter('pmod(xxhash64(dimension), 5) <> 0'), 'lean', 'the insert commit added')

    def test_lean_does_not_detect_a_count_preserving_value_change_full_does(self):
        from pyspark.sql import functions as F
        change = lambda f: f.withColumn('n', F.col('n') + 1)
        record = self.corrupted('cells_event_counts', change, 'lean')
        self.assertEqual(record['generation_state'], 'ACCEPTED')     # residual risk accepted in ADR-009 O1
        self.corrupted('cells_event_counts', change, 'full', 'differ from the computed candidate')

    def test_lean_crash_after_every_step_then_resume(self):
        from storage.gold_core import ORDER
        frames_a, _, clock, _, quarters = self.small()
        seen = []
        reference = self.core(fault=seen.append, mode='lean')         # dry run: the points a lean bulk passes
        self.bulk(reference, frames_a, 'A', quarters, clock)
        armed = {'point': None}

        def fault(point):
            if point == armed['point']:
                raise Crash(point)
        core = self.core(fault=fault, mode='lean')
        crashed = []
        # 'assembled' fires only in the run that verifies the last output (a resume after bursts:verified skips it).
        points = [p for p in seen if p not in ('accepted', 'assembled')]
        self.assertIn('windows:insert', points)
        for point in points:
            armed['point'] = point
            try:
                self.bulk(core, frames_a, 'A', quarters, clock)
            except Crash:
                crashed.append(point)
                if point == 'windows:insert':
                    # The commit happened but its observed count was never receipted: the retry recounts.
                    pending = [r for r in core.control.rows('operations') if r['state'] == 'PENDING'][0]
                    del pending['candidates']['windows']
                    core.control.put('operations', pending['id'], pending)
        armed['point'] = None
        record = self.bulk(core, frames_a, 'A', quarters, clock)
        self.assertEqual(record['generation_state'], 'ACCEPTED')
        self.assertEqual(crashed, points)
        self.assertGreaterEqual(len(points), 2 * len(ORDER), points)
        self.assertSameState(core, reference)
        for name in ('occ', 'windows'):
            steps = [r.summary.get('m04.step') for r in self.spark.sql(
                f'SELECT summary FROM {core.prefix}.{name}.snapshots').collect() if r.summary.get('m04.operation') == record['id']]
            self.assertEqual(steps, [name + ':insert'])

    # -- M6 wiring ------------------------------------------------------------------------------------------------------
    def test_m6_bootstrap_gold_stage_publishes_through_the_core(self):
        import sys
        from types import SimpleNamespace
        from unittest import mock
        from storage import bootstrap as m6
        sys.path.insert(0, str(Path(__file__).resolve().parent))
        from test_storage import MemoryControl
        frames_a, _, clock, _, _ = self.small()
        control = MemoryControl()
        tag = uuid.uuid4().hex[:8]
        spec = m6.validate_spec({'bootstrap_id': 'b' + tag, 'selection_id': 's', 'start': self.B.isoformat(),
                                 'watermark': clock.isoformat(), 'silver_namespace': 'ms_' + tag,
                                 'gold_namespace': 'mg_' + tag, 'oracle_ends': [(self.B + k * self.Q).isoformat() for k in (1, 7, 16)]})
        self.assertEqual((spec['gold_mode'], spec['gold_cadence']), ('lean', 'natural'))
        armed = {'point': 'GOLD:windows:verified'}

        def fault(point):
            if point == armed['point']:
                raise Crash(point)
        boot = object.__new__(m6.Bootstrap)
        boot.spec, boot.spark, boot.c, boot.fault, boot.timings = spec, self.spark, control, fault, {}
        boot.settings = SimpleNamespace(warehouse='mem://warehouse')
        boot.bronze = SimpleNamespace(objects=MemoryObjects(), control=control)
        boot.frames = lambda record: frames_a
        boot._selection = lambda record: []
        boot.save = lambda record, **updates: record.update(updates) or record
        control.put('batches', 'batch', {'bound': {'versions': []}})
        record = {'plan': {'batch_id': 'batch', 'as_of': clock.isoformat(), 'selection_revision': 1},
                  'silver': {'operation': 'silver-op', 'snapshot_vector': {'events': 1}}, 'stage': 'SILVER'}
        fake = lambda c, sel, versions, ends, as_of, frames, policy, training=True: self.coverage(
            sorted({e - timedelta(days=d) for e in ends for d in range(29 if training else 1)}))
        with mock.patch.object(m6, 'coverage', fake):
            with self.assertRaises(Crash):
                boot.gold(record)
            self.assertNotIn('publication', record['gold'])
            armed['point'] = None
            record = boot.gold(record)                                   # resumes the same publication
            self.assertEqual(record['stage'], 'GOLD')
            self.assertEqual((record['gold']['persistence_mode'], record['gold']['hash_policy_version']),
                             ('lean', 'multiset-sha256-sum-v2'))
            self.assertEqual(set(record['gold']['receipts']), set(m6.GOLD_TABLES))
            self.assertTrue(all(boot._in_lineage(r['table_identifier'], r) for r in record['gold']['receipts'].values()))
            result = boot.reconcile(record, frames_a)
            self.assertTrue(result['pass'], result)
            self.assertEqual((result['ends'], result['cadence'], result['widths']), (3, 'natural', [15, 60]))
            self.assertTrue(all(result['evidence'][k]['rows'] > 0 for k in ('keys', 'sources', 'documents')))
            core = boot.core()
            self.assertEqual(core.read(include_evidence=False)[0]['output_cadence'], 'natural')
            self.assertFalse(self.work_exists(core))
            reference = self.core(cadence='natural')
            self.bulk(reference, frames_a, 'A', [self.B + k * self.Q for k in range(16)], clock)
            self.assertSameState(core, reference)
            again = object.__new__(m6.Bootstrap)
            again.__dict__.update(boot.__dict__)
            with self.assertRaisesRegex(RuntimeError, 'already has a published head'):
                again.gold({**record, 'gold': None})

    # -- natural cadence (ADR-012) and the checker's memory safeguards ------------------------------------------------
    def test_natural_cadence_equals_full_restricted_to_on_cadence_windows(self):
        from pyspark.sql import functions as F
        from storage.gold_assembly import cadence_filter
        from storage.gold_core import INTERMEDIATE
        full, natural = self.core(), self.core(cadence='natural')
        self.bulk(full, self.frames_b, 'B')
        self.bulk(natural, self.frames_b, 'B')
        self.assertEqual(natural.read(include_evidence=False)[0]['output_cadence'], 'natural')
        for name in INTERMEDIATE:                                       # quarter tables: every quarter either way
            self.assertEqual(self.content(natural, name), self.content(full, name), name)
        for name in OUTPUTS:
            with self.subTest(table=name):
                f = full.read(include_evidence=False)[1][name]
                n = natural.read(include_evidence=False)[1][name]
                self.assertEqual(self.content(natural, name, n), self.content(full, name, cadence_filter(f, 'natural')))
                self.assertLess(n.count(), f.count())
                widths = {(r.width_minutes, r.on) for r in n.select('width_minutes', (F.pmod(
                    F.unix_seconds('window_end'), 86400) == 0).alias('on')).distinct().collect()}
                self.assertIn((1440, True), widths)
                self.assertNotIn((1440, False), widths)               # 24h only at 00:00
                self.assertEqual(n.filter("width_minutes = 60 AND minute(window_end) <> 0").count(), 0)

    def test_evidence_drilldown_rows_match_and_detect_a_missing_row(self):
        from datetime import timedelta
        from pyspark.sql import functions as F
        from storage.bootstrap import evidence_drilldown
        from storage.gold import Gold
        frames_a, _, clock, _, quarters = self.small()
        core = self.core()
        self.bulk(core, frames_a, 'A', quarters, clock)
        evidence = core.read()[1]['evidence']
        engine = object.__new__(Gold)
        engine.spark = self.spark
        oracle = engine.compute(frames_a, [clock], clock, 'g', self.coverage(sorted({clock - timedelta(days=d) for d in range(29)})),
                                'm05-v2', 'm05-v3')['windows']
        good = evidence_drilldown(self.spark, evidence, oracle, [clock])
        self.assertTrue(good['pass'], good)
        self.assertTrue(all(good[k]['rows'] > 0 for k in ('keys', 'sources', 'documents')))
        victim = evidence.filter((F.col('q') >= F.lit(clock - self.Q)) & (F.col('q') < F.lit(clock))).limit(1)
        bad = evidence_drilldown(self.spark, evidence.exceptAll(victim), oracle, [clock])
        self.assertFalse(bad['pass'])
        self.assertGreater(bad['documents']['only_oracle'], 0)

    def test_disk_checkpoints_and_evidence_row_groups(self):
        from pyspark import StorageLevel
        from storage.bootstrap import disk_checkpoints
        sc = self.spark.sparkContext

        def level(checkpoint):
            """Storage level of the RDD a local checkpoint stored (the newest cached RDD)."""
            before = {i.id() for i in sc._jsc.sc().getRDDStorageInfo()}
            frame = checkpoint(self.spark.range(10).repartition(2))
            frame.count()
            new = [i for i in sc._jsc.sc().getRDDStorageInfo() if i.id() not in before]
            self.assertEqual(len(new), 1)
            stored = new[0].storageLevel()
            return stored.useMemory(), stored.useDisk()
        with disk_checkpoints():
            self.assertEqual(level(lambda f: f.localCheckpoint()), (False, True))          # DISK_ONLY
            self.assertEqual(level(lambda f: f.localCheckpoint(storageLevel=StorageLevel.MEMORY_AND_DISK)), (True, True))
        self.assertEqual(level(lambda f: f.localCheckpoint()), (True, True))              # restored: Spark's default
        core = self.core()
        core._create_tables()
        props = {r.key: r.value for r in self.spark.sql(f'SHOW TBLPROPERTIES {core.prefix}.evidence').collect()}
        self.assertEqual(props.get('write.parquet.row-group-size-bytes'), str(16 * 2**20))


if __name__ == '__main__':
    unittest.main()
