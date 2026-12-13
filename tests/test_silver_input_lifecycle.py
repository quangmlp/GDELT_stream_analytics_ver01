"""Regression tests for the cached-input lifecycle of `Silver.apply` (M6 scratch optimization, 2026-12-13) and for
retiring a never-started operation (real Iceberg evidence; RETIRED no longer blocks canonical work).

C3 released the deduplicated input after the observations/quarantine steps; under ADR-010 (thin observation index)
the input feeds the canonical steps and is released when the operation ends. These tests run `Silver.apply` end to end (opt-in RUN_SILVER_LIFECYCLE=1;
pinned Iceberg runtime and M04_COMMIT_JAR, local Hadoop catalog, in-memory control) and check that duplicate
handling and conflict detection are unchanged and that nothing is cached when the canonical relations are built.
"""
import os
import sys
import tempfile
import unittest
import uuid
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

sys.path[:0] = [str(Path.cwd()), str(Path.cwd() / 'tests')]

STAMP = datetime(2026, 12, 10, tzinfo=timezone.utc)


def rows(n=4):
    """n distinct normalized events rows (distinct row_number -> distinct row_id)."""
    from storage.normalize import normalize
    from test_processing_envelopes import EnvelopeTests
    m, raw, _ = EnvelopeTests().fixture('events')
    return [normalize(raw, m, i, STAMP) for i in range(1, n + 1)]


@unittest.skipUnless(os.environ.get('RUN_SILVER_LIFECYCLE') == '1' and os.environ.get('M04_COMMIT_JAR'),
                     'Opt-in: pinned Iceberg runtime + M04_COMMIT_JAR, local Hadoop catalog')
class ApplyLifecycleTests(unittest.TestCase):
    def setUp(self):
        from pyspark.sql import SparkSession
        from test_storage import MemoryControl
        runtime = Path('.local-data/dependencies/iceberg-spark-runtime-4.1_2.13-1.12.0.jar').resolve()
        if not runtime.is_file():
            runtime = Path(os.environ['ICEBERG_RUNTIME_JAR'])
        self.tmp = tempfile.TemporaryDirectory()
        self.spark = (SparkSession.builder.master('local[1]').appName('silver-lifecycle-tests')
                      .config('spark.ui.enabled', 'false').config('spark.sql.shuffle.partitions', '1')
                      .config('spark.sql.session.timeZone', 'UTC')
                      .config('spark.sql.optimizer.runtime.rowLevelOperationGroupFilter.enabled', 'false')
                      .config('spark.jars', str(runtime) + ',' + os.environ['M04_COMMIT_JAR'])
                      .config('spark.sql.extensions', 'org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions')
                      .config('spark.sql.catalog.lake', 'org.apache.iceberg.spark.SparkCatalog')
                      .config('spark.sql.catalog.lake.type', 'hadoop')
                      .config('spark.sql.catalog.lake.warehouse', self.tmp.name).getOrCreate())
        self.control = MemoryControl()

    def tearDown(self):
        self.spark.stop()
        self.tmp.cleanup()

    def engine(self):
        from storage.config import Settings
        from storage.manifests import artifact
        from storage.normalize import POLICY
        from storage.silver import Silver
        manifest = {'artifact_digest': artifact()[1], 'identity_policy_version': POLICY, 'versions': ['version']}
        bronze = SimpleNamespace(control=self.control, load_batch=lambda batch: manifest)
        return Silver(replace(Settings(), namespace='lifecycle_' + uuid.uuid4().hex[:8]), bronze, self.spark)

    def test_duplicates_collapse_and_cached_input_is_released_after_canonical_merges(self):
        """ADR-010 changed the lifecycle: the thin index holds no payload, so the deduplicated input is the source of
        new canonical rows and stays cached through the canonical steps (C3's early release no longer applies). It
        must still be the only wide cached frame there, and be released when the operation ends."""
        from storage.silver import SCHEMA, Silver
        a, b, c, _ = rows()
        engine = self.engine()
        persisted_at_canonical = []
        original = Silver.canonical_step

        def spy(self_, operation, name, incoming, *args, **kwargs):
            persisted_at_canonical.append(self.spark.sparkContext._jsc.getPersistentRDDs().size())
            return original(self_, operation, name, incoming, *args, **kwargs)
        Silver.canonical_step = spy
        try:
            frame = self.spark.createDataFrame([a, a, b, c, c], SCHEMA)
            result = engine.apply('synthetic-batch', frame, {'kind': 'stream', 'case': 'dup'}, 'op-dup')
        finally:
            Silver.canonical_step = original
        self.assertEqual(result['state'], 'COMPLETE')
        self.assertEqual(result['counts'], {'ACCEPTED': 3})
        self.assertEqual(self.spark.table(engine.prefix + '.observations').count(), 3)
        self.assertEqual(persisted_at_canonical, [1, 1, 1])      # only the deduplicated input
        self.assertEqual(self.spark.sparkContext._jsc.getPersistentRDDs().size(), 0)
        head = self.control.get('heads', engine.settings.namespace)
        self.assertEqual(head['source_versions'], ['version'])   # stream input versions collected before release

    def test_absent_raw_line_is_a_duplicate_not_a_conflict(self):
        from storage.silver import SCHEMA
        a, b, _, _ = rows()
        engine = self.engine()
        frame = self.spark.createDataFrame([a, {**a, 'raw_b64': None}, b], SCHEMA)
        result = engine.apply('synthetic-batch', frame, {'kind': 'stream', 'case': 'raw-null'}, 'op-raw-null')
        self.assertEqual(result['counts'], {'ACCEPTED': 2})
        self.assertEqual(self.spark.table(engine.prefix + '.observations').count(), 2)
        self.assertEqual(self.spark.sparkContext._jsc.getPersistentRDDs().size(), 0)

    def test_in_batch_conflict_fails_closed_before_any_operation_record(self):
        from storage.silver import SCHEMA
        a, b, _, _ = rows()
        engine = self.engine()
        frame = self.spark.createDataFrame([a, {**a, 'source_name': (a['source_name'] or '') + 'x'}, b], SCHEMA)
        with self.assertRaisesRegex(ValueError, 'Conflicting payloads under one source occurrence identity'):
            engine.apply('synthetic-batch', frame, {'kind': 'stream', 'case': 'conflict'}, 'op-conflict')
        self.assertIsNone(self.control.get('operations', 'op-conflict'))
        self.assertEqual(self.spark.sparkContext._jsc.getPersistentRDDs().size(), 0)


    def test_retire_evidence_on_real_iceberg_tables(self):
        from storage.control import now
        from storage.reconcile import classify_retire, retire_evidence
        from storage.silver import OBSERVATION_COLUMNS, SCHEMA
        from storage.spark import table_identity
        engine = self.engine()
        engine.initialize()
        names = ('observations', 'quarantine', 'events', 'mentions', 'gkg')
        old = {'id': 'op-old', 'state': 'PENDING', 'receipts': {}, 'namespace': engine.settings.namespace,
               'created_at': now(), 'input_digest': 'd', 'batch_id': 'bpb_old',
               'base_snapshots': {n: table_identity(self.spark, engine.prefix + '.' + n) for n in names}}
        self.assertEqual(classify_retire(old, retire_evidence(self.spark, old))[0], 'RETIREABLE')
        a, _, _, _ = rows()
        self.spark.createDataFrame([a], SCHEMA).createOrReplaceTempView('retire_probe')
        self.spark.sql(f"INSERT INTO {engine.prefix}.observations SELECT {', '.join(OBSERVATION_COLUMNS)} FROM retire_probe")
        outcome, reasons = classify_retire(old, retire_evidence(self.spark, old))
        self.assertEqual(outcome, 'NOT_RETIREABLE')
        self.assertTrue(any(r.startswith('observations:') for r in reasons))

    def test_pending_foreign_operation_blocks_and_retired_one_does_not(self):
        from storage.silver import SCHEMA
        a, b, _, _ = rows()
        engine = self.engine()
        self.control.put('operations', 'op-old', {'id': 'op-old', 'state': 'PENDING', 'receipts': {}})
        frame = self.spark.createDataFrame([a, b], SCHEMA)
        with self.assertRaisesRegex(RuntimeError, 'Another canonical operation is unfinished'):
            engine.apply('synthetic-batch', frame, {'kind': 'stream', 'case': 'blocked'}, 'op-new')
        self.assertIsNone(self.control.get('operations', 'op-new'))
        self.control.stopped()   # the refused attempt held the owner; an operator confirms it stopped
        self.control.put('operations', 'op-old', {'id': 'op-old', 'state': 'RETIRED', 'receipts': {}})
        result = engine.apply('synthetic-batch', frame, {'kind': 'stream', 'case': 'blocked'}, 'op-new')
        self.assertEqual(result['state'], 'COMPLETE')

    def test_abandon_partial_failed_operation_on_real_iceberg_tables(self):
        from storage.reconcile import abandon, abandon_evidence, classify_abandon
        from storage.silver import SCHEMA
        a, b, _, _ = rows()
        engine = self.engine()
        frame = self.spark.createDataFrame([a, b], SCHEMA)

        def fail_at_events(point):
            if point == 'COMMITTED:events':
                raise InterruptedError(point)
        with self.assertRaises(InterruptedError):
            engine.apply('synthetic-batch', frame, {'kind': 'stream', 'case': 'partial'}, 'op-partial', fault=fail_at_events)
        old = self.control.get('operations', 'op-partial')
        self.assertTrue(old['receipts'])
        self.control.stopped()
        old.update(state='FAILED')                   # as after a reconcile (UNRESOLVED -> FAILED) or a failed retry
        self.control.put('operations', 'op-partial', old)
        self.assertEqual(classify_abandon(old, abandon_evidence(self.spark, old), None, [])[0], 'ABANDONABLE')
        with self.assertRaisesRegex(RuntimeError, 'Another canonical operation is unfinished'):
            engine.apply('synthetic-batch', frame, {'kind': 'stream', 'case': 'next'}, 'op-next')
        self.control.stopped()
        result = abandon(self.spark, self.control, 'op-partial', reason='test', apply=True)
        self.assertEqual((result['outcome'], result['applied']), ('ABANDONABLE', True))
        with self.assertRaisesRegex(RuntimeError, 'retired or abandoned'):   # never resumed
            engine.apply('synthetic-batch', frame, {'kind': 'stream', 'case': 'partial'}, 'op-partial')
        self.control.stopped()
        # The retired operation no longer blocks unrelated canonical work.
        result = engine.apply('synthetic-batch', frame, {'kind': 'stream', 'case': 'next'}, 'op-next')
        self.assertEqual(result['state'], 'COMPLETE')

if __name__ == '__main__':
    unittest.main()
