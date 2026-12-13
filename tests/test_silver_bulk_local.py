"""Production bulk Silver (`Silver.ingest` → `Silver.apply`, archive input) on real registered Bronze through the local
read-only GCS reader (opt-in RUN_SILVER_BULK_LOCAL=1, M04_TEST_BRONZE_INPUT=<dir with registered `manifests/*.json`
and `objects/<sha256>.zip`>, pinned Iceberg runtime + M04_COMMIT_JAR, local Hadoop catalog, in-memory control).

Reference: `canonical_sql` (the full-recompute oracle) over every row of the same archives normalized independently by
`archive_rows`, compared on all columns in both directions; observations compared on the thin columns.
"""
from dataclasses import replace
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
import uuid

sys.path[:0] = [str(Path.cwd()), str(Path.cwd() / 'tests')]

STAMP = '2026-12-10T12:00:00+00:00'


@unittest.skipUnless(os.environ.get('RUN_SILVER_BULK_LOCAL') == '1' and os.environ.get('M04_TEST_BRONZE_INPUT')
                     and os.environ.get('M04_COMMIT_JAR'), 'Opt-in: real local Bronze, Iceberg runtime, M04_COMMIT_JAR')
class BulkLocalTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        from test_storage_local_bronze import mirror
        cls.tmp = tempfile.TemporaryDirectory()
        source = Path(os.environ['M04_TEST_BRONZE_INPUT'])
        manifests = [json.loads(p.read_text()) for p in sorted((source / 'manifests').glob('*.json'))]
        slots = sorted({m['source_slot_utc'] for m in manifests})[:2]
        cls.slots = {s: [m for m in manifests if m['source_slot_utc'] == s] for s in slots}
        cls.root = Path(cls.tmp.name) / 'bronze'
        for ms in cls.slots.values():
            for m in ms:
                mirror(cls.root, m['object_uri'], source / 'objects' / (m['sha256'] + '.zip'))
        cls.spark = (SparkSession.builder.master('local[2]').appName('silver-bulk-local-tests')
                     .config('spark.driver.memory', '2g').config('spark.ui.enabled', 'false')
                     .config('spark.sql.shuffle.partitions', '4').config('spark.sql.session.timeZone', 'UTC')
                     .config('spark.sql.optimizer.runtime.rowLevelOperationGroupFilter.enabled', 'false')
                     .config('spark.jars', os.environ['ICEBERG_RUNTIME_JAR'] + ',' + os.environ['M04_COMMIT_JAR'])
                     .config('spark.sql.extensions', 'org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions')
                     .config('spark.sql.catalog.lake', 'org.apache.iceberg.spark.SparkCatalog')
                     .config('spark.sql.catalog.lake.type', 'hadoop')
                     .config('spark.sql.catalog.lake.warehouse', cls.tmp.name + '/warehouse').getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.tmp.cleanup()

    def setUp(self):
        from test_storage import MemoryControl
        self.control = MemoryControl()

    def engine(self, namespace):
        from types import SimpleNamespace
        from storage.config import Settings
        from storage.manifests import artifact
        from storage.normalize import POLICY
        from storage.silver import Silver
        registry = {m['file_version_id']: m for ms in self.slots.values() for m in ms}
        batches = {}

        def batch(slots):
            versions = sorted(m['file_version_id'] for s in slots for m in self.slots[s])
            batch_id = 'bpb_' + '_'.join(s[8:12] for s in slots)
            batches[batch_id] = {'artifact_digest': artifact()[1], 'identity_policy_version': POLICY,
                                 'sources': [{'file_version_id': v} for v in versions], 'versions': versions,
                                 'created_at_utc': STAMP}
            return batch_id
        bronze = SimpleNamespace(control=self.control, load_batch=lambda b: batches[b], registered=lambda v: registry[v])
        settings = replace(Settings(), namespace=namespace, local_bronze_root=str(self.root),
                           scratch=self.tmp.name + '/scratch')
        return Silver(settings, bronze, self.spark), batch

    def reference(self, engine, slots):
        """Every row of the slots' archives, normalized by `archive_rows`, against the committed tables."""
        from storage.silver import OBSERVATION_COLUMNS, SCHEMA, archive_rows, canonical_sql
        manifests = [m for s in slots for m in self.slots[s]]
        settings, stamp = engine.settings, datetime.fromisoformat(STAMP)
        frame = self.spark.createDataFrame(self.spark.sparkContext.parallelize(manifests, len(manifests)).mapPartitions(
            lambda part: archive_rows(part, settings, stamp)), SCHEMA)
        accepted = frame.filter('rejection_reason IS NULL')
        accepted.createOrReplaceTempView('bulk_reference_rows')
        index = self.spark.table(engine.prefix + '.observations')
        self.assertEqual(index.count(), accepted.count())
        self.assertEqual(index.exceptAll(accepted.select(*OBSERVATION_COLUMNS)).count(), 0)
        quarantine = self.spark.table(engine.prefix + '.quarantine')
        self.assertEqual(quarantine.exceptAll(frame.filter('rejection_reason IS NOT NULL').select(quarantine.columns)).count(), 0)
        for name in ('events', 'mentions', 'gkg'):
            actual = self.spark.table(engine.prefix + '.' + name)
            expected = self.spark.sql(canonical_sql('bulk_reference_rows', name)).select(actual.columns)
            self.assertEqual(actual.exceptAll(expected).count(), 0, name)
            self.assertEqual(expected.exceptAll(actual).count(), 0, name)
        return frame.count()

    def test_ingest_reads_size_bounded_tasks_and_records_the_operation(self):
        from pyspark import SparkContext
        from storage.silver import GKG_RETAINED, READ_TASK_BYTES, reader_groups
        engine, batch = self.engine('bulk_' + uuid.uuid4().hex[:8])
        first = sorted(self.slots)[0]
        slices, original = [], SparkContext.parallelize

        def spy(self_, data, numSlices=None):
            slices.append((len(data), numSlices))
            return original(self_, data, numSlices)
        SparkContext.parallelize = spy
        try:
            record = engine.ingest(batch([first]), operation_id='op-a')
        finally:
            SparkContext.parallelize = original
        archives = len(self.slots[first])
        # Reader tasks: groups of at most READ_TASK_BYTES compressed (one per archive above it), every archive once.
        groups = reader_groups(sorted(self.slots[first], key=lambda m: m['file_version_id']))   # batch order
        self.assertEqual(sum(len(g) for g in groups), archives)
        self.assertTrue(all(len(g) == 1 or sum(m['compressed_size_bytes'] for m in g) <= READ_TASK_BYTES for g in groups))
        self.assertIn((len(groups), len(groups)), slices)
        self.assertEqual(record['state'], 'COMPLETE')
        self.assertEqual(set(record['receipts']), {'observations', 'quarantine', 'events', 'mentions', 'gkg'})
        self.assertEqual(record['skipped_versions'], [])
        self.assertEqual([e['state'] for e in record['lifecycle']], ['PENDING', 'COMPLETE'])
        self.assertEqual(record['input_versions'], archives)
        self.assertEqual(self.control.get('heads', engine.settings.namespace)['operation_id'], 'op-a')
        self.reference(engine, [first])
        fields = self.spark.table(engine.prefix + '.gkg').select('source_fields').first()['source_fields']
        self.assertEqual(len(fields), 27)
        self.assertTrue(all(fields[i] is None for i in range(27) if i not in GKG_RETAINED))
        self.assertIsNotNone(fields[0])

    def test_already_ingested_file_versions_are_skipped(self):
        engine, batch = self.engine('bulk_' + uuid.uuid4().hex[:8])
        a, b = sorted(self.slots)
        engine.ingest(batch([a]), operation_id='op-a')
        before = {r['business_key']: r['source_occurrences'] for r in self.spark.table(engine.prefix + '.events').collect()}
        record = engine.ingest(batch([a, b]), operation_id='op-ab')
        self.assertEqual(record['state'], 'COMPLETE')
        self.assertEqual(record['skipped_versions'], sorted(m['file_version_id'] for m in self.slots[a]))
        self.reference(engine, [a, b])                                  # nothing counted twice
        after = {r['business_key']: r['source_occurrences'] for r in self.spark.table(engine.prefix + '.events').collect()}
        self.assertTrue(all(after[k] >= v for k, v in before.items()))
        again = engine.ingest(batch([a, b]), operation_id='op-ab')      # same operation: returns the record
        self.assertEqual(again['completed_at'], record['completed_at'])

    def test_retry_after_failures_keeps_the_skip_set_and_converges(self):
        engine, batch = self.engine('bulk_' + uuid.uuid4().hex[:8])
        a, b = sorted(self.slots)
        engine.ingest(batch([a]), operation_id='op-a')
        for point, operation in (('COMMITTED:observations', 'op-b1'), ('COMMITTED:gkg', 'op-b1')):
            def fault(p, point=point):
                if p == point:
                    raise InterruptedError(p)
            with self.assertRaises(InterruptedError):
                engine.ingest(batch([a, b]), operation_id=operation, fault=fault)
            self.assertEqual(self.control.get('operations', operation)['state'], 'UNRESOLVED')
            self.control.stopped()          # recovery procedure: the dead writer's owner is released before a retry
        record = engine.ingest(batch([a, b]), operation_id='op-b1')
        self.assertEqual(record['state'], 'COMPLETE')
        self.assertEqual(record['skipped_versions'], sorted(m['file_version_id'] for m in self.slots[a]))
        self.assertIn('RETRY', [e['state'] for e in record['lifecycle']])
        self.reference(engine, [a, b])


if __name__ == '__main__':
    unittest.main()
