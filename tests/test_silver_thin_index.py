"""ADR-010 thin observation index: correctness of narrow-key Silver on real Spark/Iceberg (opt-in RUN_SILVER_THIN=1;
pinned Iceberg runtime + M04_COMMIT_JAR, local Hadoop catalog, in-memory control).

A fake Bronze holds the source rows (raw lines + manifests) and replaces `Silver.fetch`, so every targeted Bronze
retrieval is counted. The independent reference is `canonical_sql` over the FULL normalized rows of every distinct
occurrence ever applied (first ingestion kept), i.e. a full recompute from source evidence.
"""
import hashlib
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

T0 = datetime(2026, 12, 10, tzinfo=timezone.utc)


def manifest(dataset, version, feed='main', slot='20261101000000'):
    from ingestion.downloader.sources import expected_source
    source = expected_source(dataset, feed, slot)
    return {'dataset': dataset, 'feed': feed, 'file_id': source.file_id, 'file_version_id': version,
            'object_uri': 's3://bronze/' + version, 'sha256': hashlib.sha256(version.encode()).hexdigest(),
            'zip_member': source.filename[:-4], 'source_slot_utc': slot, 'source_filename': source.filename,
            'source_url': source.url, 'compressed_size_bytes': 1}


def event_line(event_id, country='US', day='20261101'):
    from processing.fixtures import rows
    f = next(rows('events')).decode().removesuffix('\n').split('\t')
    f[0], f[53] = str(event_id), country
    f[59] = day + '000000'                       # DATEADDED: the event's observation time
    return '\t'.join(f).encode()


def mention_line(event_id, document):
    from processing.fixtures import rows
    f = next(rows('mentions')).decode().removesuffix('\n').split('\t')
    f[0], f[5] = str(event_id), document
    return '\t'.join(f).encode()


def gkg_line(record_id, document, themes='T1;', date='20261101000000'):
    """`R<n>` names a valid GKGRECORDID (timestamp-serial); equal names are the same record ID."""
    if record_id.startswith('R'):
        record_id = '20261101000000-' + record_id[1:]
    f = [''] * 27
    f[0], f[1], f[2], f[3], f[4], f[7] = record_id, date, '1', 'example.org', document, themes
    return '\t'.join(f).encode()


class FakeBronze:
    """Immutable source rows by (file_version_id, row_number); counts targeted retrievals."""

    def __init__(self):
        self.lines, self.manifests, self.calls = {}, {}, []

    def add(self, dataset, version, lines, feed='main'):
        self.manifests[version] = manifest(dataset, version, feed)
        for n, line in enumerate(lines, 1):
            self.lines[(version, n)] = line
        return version

    def rows(self, version, numbers, ingested_at):
        from storage.normalize import normalize
        return [normalize(self.lines[(version, n)], self.manifests[version], n, ingested_at) for n in numbers]


@unittest.skipUnless(os.environ.get('RUN_SILVER_THIN') == '1' and os.environ.get('M04_COMMIT_JAR'),
                     'Opt-in: pinned Iceberg runtime + M04_COMMIT_JAR, local Hadoop catalog')
class ThinIndexTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        runtime = Path('.local-data/dependencies/iceberg-spark-runtime-4.1_2.13-1.12.0.jar').resolve()
        if not runtime.is_file():
            runtime = Path(os.environ['ICEBERG_RUNTIME_JAR'])
        cls.tmp = tempfile.TemporaryDirectory()
        cls.spark = (SparkSession.builder.master('local[2]').appName('silver-thin-index-tests')
                     .config('spark.ui.enabled', 'false').config('spark.sql.shuffle.partitions', '2')
                     .config('spark.driver.memory', '2g')
                     .config('spark.sql.session.timeZone', 'UTC')
                     .config('spark.sql.optimizer.runtime.rowLevelOperationGroupFilter.enabled', 'false')
                     .config('spark.jars', str(runtime) + ',' + os.environ['M04_COMMIT_JAR'])
                     .config('spark.sql.extensions', 'org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions')
                     .config('spark.sql.catalog.lake', 'org.apache.iceberg.spark.SparkCatalog')
                     .config('spark.sql.catalog.lake.type', 'hadoop')
                     .config('spark.sql.catalog.lake.warehouse', cls.tmp.name).getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.tmp.cleanup()

    def setUp(self):
        from test_storage import MemoryControl
        self.control = MemoryControl()
        self.bronze = FakeBronze()
        self.applied = {}           # row_id -> full row, first ingestion kept (the reference's source evidence)
        self.batch = 0

    # -- engines ---------------------------------------------------------------------------------------------------
    def _wire(self, engine):
        def fetch(locators, name):
            from storage.silver import SCHEMA
            self.bronze.calls.append((name, len(locators)))
            rows = [r for v, n, at in locators for r in self.bronze.rows(v, [n], at)]
            engine.retrieved[name] = engine.retrieved.get(name, 0) + len(rows)
            return self.spark.createDataFrame(rows, SCHEMA)
        engine.fetch = fetch
        return engine

    def incremental(self, namespace=None):
        from storage.config import Settings
        from storage.silver_incremental import IncrementalSilver
        settings = replace(Settings(), namespace=namespace or 'thin_' + uuid.uuid4().hex[:8])
        return self._wire(IncrementalSilver(settings, SimpleNamespace(control=self.control), self.spark))

    def bulk(self):
        from storage.config import Settings
        from storage.manifests import artifact
        from storage.normalize import POLICY
        from storage.silver import Silver
        batch = {'artifact_digest': artifact()[1], 'identity_policy_version': POLICY, 'versions': ['bulk']}
        bronze = SimpleNamespace(control=self.control, load_batch=lambda batch_id: batch)
        return self._wire(Silver(replace(Settings(), namespace='bulk_' + uuid.uuid4().hex[:8]), bronze, self.spark))

    def rows(self, sources):
        """sources: [(version, [row numbers])] -> normalized rows at this batch's ingestion clock."""
        self.batch += 1
        stamp = T0 + timedelta(minutes=self.batch)
        out = [r for v, numbers in sources for r in self.bronze.rows(v, numbers, stamp)]
        rejected = [(r['dataset'], r['row_number'], r['rejection_reason']) for r in out if r['rejection_reason']]
        assert not rejected, f'fixture rows rejected by the parser: {rejected}'
        for r in out:
            if r['rejection_reason'] is None:
                self.applied.setdefault(r['row_id'], r)
        return out

    def run_batch(self, engine, sources, fault=lambda point: None, record=None):
        from storage.silver import SCHEMA
        rows = self.rows(sources)
        record = record or engine.operation('stream', {'batch': self.batch, 'sources': [[v, n] for v, n in sources]})
        return engine.apply_batch(record, self.spark.createDataFrame(rows, SCHEMA), fault=fault)

    # -- views -----------------------------------------------------------------------------------------------------
    def table(self, engine, name):
        return self.spark.table(engine.prefix + '.' + name)

    def canonical(self, engine, name):
        return {r['business_key']: r for r in self.table(engine, name).collect()}

    def assert_reference(self, engine):
        """Canonical tables == canonical_sql over the full rows of every distinct occurrence (all columns)."""
        from storage.silver import SCHEMA, canonical_sql
        self.spark.createDataFrame(list(self.applied.values()), SCHEMA).createOrReplaceTempView('thin_reference_rows')
        for name in ('events', 'mentions', 'gkg'):
            actual = self.table(engine, name)
            expected = self.spark.sql(canonical_sql('thin_reference_rows', name)).select(actual.columns)
            self.assertEqual(actual.exceptAll(expected).count(), 0, name)
            self.assertEqual(expected.exceptAll(actual).count(), 0, name)
        self.assertEqual(self.table(engine, 'observations').count(), len(self.applied))

    # -- schema ----------------------------------------------------------------------------------------------------
    def test_observations_are_a_thin_index(self):
        from storage.silver import OBSERVATION_COLUMNS
        v = self.bronze.add('gkg', 'g1', [gkg_line('R1', 'https://a/1')])
        engine = self.incremental()
        self.run_batch(engine, [(v, [1])])
        self.assertEqual(tuple(self.table(engine, 'observations').columns), OBSERVATION_COLUMNS)
        for name in ('observations', 'events', 'mentions', 'gkg'):
            columns = self.table(engine, name).columns
            self.assertNotIn('equality_payload', columns)
            if name == 'observations':
                self.assertFalse({'source_fields', 'raw_b64', 'themes', 'document_identifier'} & set(columns))
        self.assertIn('source_fields', self.table(engine, 'gkg').columns)   # canonical payload is kept
        # ADR-011: canonical GKG keeps the retained positions; pruned positions are null (Bronze keeps them).
        from storage.silver import GKG_RETAINED
        original = self.bronze.rows(v, [1], T0)[0]['source_fields']
        kept = self.table(engine, 'gkg').first()['source_fields']
        self.assertEqual(len(kept), 27)
        self.assertEqual([kept[i] for i in GKG_RETAINED], [original[i] for i in GKG_RETAINED])
        self.assertTrue(all(kept[i] is None for i in range(27) if i not in GKG_RETAINED))

    # -- required scenarios (incremental path) ---------------------------------------------------------------------
    def test_replayed_source_row_adds_no_observation_and_no_occurrence(self):
        v = self.bronze.add('events', 'e1', [event_line(1), event_line(2)])
        engine = self.incremental()
        self.run_batch(engine, [(v, [1, 2])])
        record = self.run_batch(engine, [(v, [1, 2])])            # same source rows, later batch (Kafka replay)
        self.assertEqual(self.table(engine, 'observations').count(), 2)
        self.assertEqual({r['source_occurrences'] for r in self.canonical(engine, 'events').values()}, {1})
        self.assertEqual(record['touched_keys']['events'], 0)       # nothing new: no canonical work
        self.assertEqual(self.bronze.calls, [])
        self.assert_reference(engine)

    def test_same_record_in_distinct_source_rows_counts_each_occurrence_without_dispute(self):
        a = self.bronze.add('events', 'e1', [event_line(7)])
        b = self.bronze.add('events', 'e2', [event_line(7)], feed='translingual')
        engine = self.incremental()
        self.run_batch(engine, [(a, [1])])
        self.run_batch(engine, [(b, [1])])
        row = self.canonical(engine, 'events')['7']
        self.assertEqual((row['source_occurrences'], row['status']), (2, 'VALID'))
        self.assertEqual(self.bronze.calls, [])                      # equal hashes: no Bronze read
        self.assert_reference(engine)

    def test_repeated_gkg_record_is_confirmed_against_bronze(self):
        """Pruned canonical GKG cannot stand for the full typed vector: the prior occurrence comes from Bronze."""
        a = self.bronze.add('gkg', 'g1', [gkg_line('R6', 'https://a/6', themes='T1;T2;')])
        b = self.bronze.add('gkg', 'g2', [gkg_line('R6', 'https://a/6', themes='T1;T2;')], feed='translingual')
        engine = self.incremental()
        self.run_batch(engine, [(a, [1])])
        self.run_batch(engine, [(b, [1])])
        row = list(self.canonical(engine, 'gkg').values())[0]
        self.assertEqual((row['source_occurrences'], row['status']), (2, 'VALID'))
        self.assertEqual(self.bronze.calls, [('gkg', 1)])
        self.assert_reference(engine)

    def test_different_payload_under_one_key_is_disputed_after_bronze_verification(self):
        a = self.bronze.add('events', 'e1', [event_line(9, 'US')])
        b = self.bronze.add('events', 'e2', [event_line(9, 'VN')])
        engine = self.incremental()
        self.run_batch(engine, [(a, [1])])
        self.run_batch(engine, [(b, [1])])
        row = self.canonical(engine, 'events')['9']
        self.assertEqual((row['status'], row['source_occurrences']), ('DISPUTED', 2))
        self.assertEqual(self.bronze.calls, [('events', 2)])          # one representative per payload hash
        # Already DISPUTED: a third variant is not re-verified.
        c = self.bronze.add('events', 'e3', [event_line(9, 'FR')])
        self.run_batch(engine, [(c, [1])])
        self.assertEqual(self.bronze.calls, [('events', 2)])
        self.assertEqual(self.canonical(engine, 'events')['9']['source_occurrences'], 3)
        self.assert_reference(engine)

    def test_index_contradicted_by_bronze_fails_closed(self):
        a = self.bronze.add('events', 'e1', [event_line(11, 'US')])
        b = self.bronze.add('events', 'e2', [event_line(11, 'VN')])
        engine = self.incremental()
        self.run_batch(engine, [(a, [1])])
        self.bronze.lines[('e1', 1)] = event_line(11, 'DE')         # Bronze no longer matches the indexed hash
        with self.assertRaisesRegex(RuntimeError, 'Bronze re-derivation contradicts'):
            self.run_batch(engine, [(b, [1])])
        self.assertEqual(self.canonical(engine, 'events')['11']['status'], 'VALID')   # nothing merged

    def test_equal_hash_over_unequal_typed_values_fails_closed(self):
        """A hash is an index, not a proof of equality: equal hashes are confirmed on complete typed values."""
        from storage.silver import SCHEMA
        a = self.bronze.add('events', 'e1', [event_line(40, 'US')])
        b = self.bronze.add('events', 'e2', [event_line(40, 'VN')])
        engine = self.incremental()
        first = self.run_batch(engine, [(a, [1])])
        indexed = self.table(engine, 'observations').first()['payload_hash']
        forged = {**self.rows([(b, [1])])[0], 'payload_hash': indexed}       # simulated collision
        with self.assertRaisesRegex(RuntimeError, 'Equal payload hashes over unequal typed source values'):
            engine.apply_batch(engine.operation('stream', {'case': 'collision'}), self.spark.createDataFrame([forged], SCHEMA))
        self.assertEqual(self.canonical(engine, 'events')['40']['source_occurrences'], 1)
        self.assertEqual(first['state'], 'COMPLETE')

    def test_gkg_record_id_reuse_flags_every_affected_key(self):
        v = self.bronze.add('gkg', 'g1', [gkg_line('R1', 'https://a/1'), gkg_line('R1', 'https://b/2'),
                                          gkg_line('R2', 'https://c/3')])
        engine = self.incremental()
        self.run_batch(engine, [(v, [1, 2, 3])])
        flags = {r['document_identifier']: r['quality_flags'] for r in self.canonical(engine, 'gkg').values()}
        self.assertEqual(flags, {'https://a/1': ['RECORD_ID_REUSED'], 'https://b/2': ['RECORD_ID_REUSED'],
                                 'https://c/3': []})
        self.assert_reference(engine)

    def test_later_reuse_updates_previously_existing_canonical_rows(self):
        a = self.bronze.add('gkg', 'g1', [gkg_line('R5', 'https://a/1', date='20261101000000')])
        b = self.bronze.add('gkg', 'g2', [gkg_line('R5', 'https://b/2', date='20261102000000')])
        engine = self.incremental()
        self.run_batch(engine, [(a, [1])])
        self.assertEqual([r['quality_flags'] for r in self.canonical(engine, 'gkg').values()], [[]])
        record = self.run_batch(engine, [(b, [1])])
        self.assertEqual(sorted(r['quality_flags'] for r in self.canonical(engine, 'gkg').values()),
                         [['RECORD_ID_REUSED'], ['RECORD_ID_REUSED']])
        self.assertEqual(record['touched_keys']['gkg'], 2)          # the closure includes the earlier key
        self.assertIn('2026-11-01T00:00:00+00:00', record['changed_quarters'])   # its quarter is dirty
        self.assertEqual(self.bronze.calls, [])                      # its payload came from the canonical row
        self.assert_reference(engine)

    def test_batch_of_new_keys_does_not_recompute_unrelated_history(self):
        history = self.bronze.add('events', 'e1', [event_line(i) for i in range(100, 140)])
        fresh = self.bronze.add('events', 'e2', [event_line(i) for i in range(200, 203)])
        engine = self.incremental()
        self.run_batch(engine, [(history, list(range(1, 41)))])
        before = self.table(engine, 'events').select('business_key', 'row_id', 'status', 'source_occurrences').collect()
        snapshot = self.spark.sql(f'SELECT snapshot_id FROM {engine.prefix}.events.snapshots').count()
        record = self.run_batch(engine, [(fresh, [1, 2, 3])])
        self.assertEqual(record['touched_keys'], {'events': 3, 'mentions': 0, 'gkg': 0})
        after = self.table(engine, 'events').select('business_key', 'row_id', 'status', 'source_occurrences')
        self.assertEqual(sorted(map(tuple, before)), sorted(map(tuple, after.filter("business_key < '2'").collect())))
        self.assertEqual(self.spark.sql(f'SELECT snapshot_id FROM {engine.prefix}.events.snapshots').count(), snapshot + 1)
        added = self.spark.sql(f'SELECT summary FROM {engine.prefix}.events.snapshots ORDER BY committed_at DESC').first()
        self.assertEqual(int(added['summary']['added-records']), 3)   # only the three new keys written
        self.assertEqual(self.bronze.calls, [])
        self.assert_reference(engine)

    def test_retry_after_uncertain_writes_is_idempotent(self):
        a = self.bronze.add('gkg', 'g1', [gkg_line('R7', 'https://a/1'), gkg_line('R8', 'https://b/1')])
        b = self.bronze.add('gkg', 'g2', [gkg_line('R7', 'https://c/1'), gkg_line('R8', 'https://b/1')])
        engine = self.incremental()
        self.run_batch(engine, [(a, [1, 2])])
        for point in ('COMMITTED:observations', 'COMMITTED:gkg'):
            engine = self.incremental(engine.settings.namespace)
            plan = {'retry': point}
            record = engine.operation('stream', plan)

            def fail(p, point=point):
                if p == point:
                    raise InterruptedError(p)
            from storage.silver import SCHEMA
            rows = self.rows([(b, [1, 2])])
            with self.assertRaises(InterruptedError):
                engine.apply_batch(record, self.spark.createDataFrame(rows, SCHEMA), fault=fail)
            self.assertEqual(self.control.get('operations', record['id'])['state'], 'UNRESOLVED')
            done = engine.apply_batch(self.control.get('operations', record['id']),
                                      self.spark.createDataFrame(rows, SCHEMA))
            self.assertEqual(done['state'], 'COMPLETE')
            self.assert_reference(engine)
        occurrences = {r['document_identifier']: r['source_occurrences'] for r in self.canonical(engine, 'gkg').values()}
        self.assertEqual(occurrences, {'https://a/1': 1, 'https://b/1': 2, 'https://c/1': 1})

    def test_mixed_sequence_matches_full_recompute_reference(self):
        e1 = self.bronze.add('events', 'e1', [event_line(1), event_line(2, 'VN'), event_line(3)])
        e2 = self.bronze.add('events', 'e2', [event_line(2, 'US'), event_line(3), event_line(4)], feed='translingual')
        m1 = self.bronze.add('mentions', 'm1', [mention_line(1, 'https://d/1'), mention_line(1, 'https://d/1'),
                                                mention_line(2, 'https://d/2')])
        g1 = self.bronze.add('gkg', 'g1', [gkg_line('R1', 'https://a/1'), gkg_line('R2', 'https://b/1')])
        g2 = self.bronze.add('gkg', 'g2', [gkg_line('R1', 'https://a/1', themes='T2;'), gkg_line('R2', 'https://x/9'),
                                           gkg_line('R3', 'https://c/1')])
        engine = self.incremental()
        self.run_batch(engine, [(e1, [1, 2]), (m1, [1]), (g1, [1])])
        self.run_batch(engine, [(e2, [1, 2]), (m1, [2, 3]), (g1, [2]), (g2, [1])])
        self.run_batch(engine, [(e1, [3]), (e2, [3]), (g2, [2, 3]), (e1, [1])])
        self.assert_reference(engine)
        statuses = {k: r['status'] for k, r in self.canonical(engine, 'events').items()}
        self.assertEqual(statuses, {'1': 'VALID', '2': 'DISPUTED', '3': 'VALID', '4': 'VALID'})

    # -- the bulk/rebuild path shares the algorithm ----------------------------------------------------------------
    def test_bulk_apply_matches_reference_and_incremental(self):
        from storage.silver import SCHEMA
        e1 = self.bronze.add('events', 'e1', [event_line(1), event_line(2, 'VN'), event_line(2, 'US')])
        g1 = self.bronze.add('gkg', 'g1', [gkg_line('R1', 'https://a/1'), gkg_line('R1', 'https://b/2'),
                                           gkg_line('R4', 'https://c/1')])
        m1 = self.bronze.add('mentions', 'm1', [mention_line(5, 'https://d/5')])
        engine = self.bulk()
        rows = self.rows([(e1, [1, 2, 3]), (g1, [1, 2, 3]), (m1, [1])])
        result = engine.apply('bulk', self.spark.createDataFrame(rows + rows[:2], SCHEMA), {'kind': 'stream', 'n': 1}, 'op-bulk')
        self.assertEqual(result['state'], 'COMPLETE')
        self.assertEqual(result['counts'], {'ACCEPTED': 7})
        self.assertEqual(result['bronze_rows'], {'events': 2})        # the one new DISPUTED key, verified
        self.assert_reference(engine)
        # A second bulk batch on the same namespace is key-scoped too.
        g2 = self.bronze.add('gkg', 'g2', [gkg_line('R4', 'https://z/9')])
        rows = self.rows([(g2, [1])])
        engine.apply('bulk', self.spark.createDataFrame(rows, SCHEMA), {'kind': 'stream', 'n': 2}, 'op-bulk-2')
        self.assert_reference(engine)
        self.assertEqual(sum('RECORD_ID_REUSED' in r['quality_flags'] for r in self.canonical(engine, 'gkg').values()), 4)

    def test_archive_batch_skips_ingested_versions_and_keeps_quarantine_columns(self):
        """Version-level duplicate protection (archive input) with a rejected row: positional INSERT stays aligned."""
        from storage.silver import SCHEMA
        bad = event_line(61).decode().split('\t')
        bad[25] = '7'                                              # IsRootEvent outside {0, 1}: typed reject
        v1 = self.bronze.add('events', 'e1', [event_line(60)])
        v2 = self.bronze.add('events', 'e2', [event_line(62), '\t'.join(bad).encode()])
        engine = self.bulk()
        first = self.rows([(v1, [1])])
        engine.apply('bulk', self.spark.createDataFrame(first, SCHEMA), {'kind': 'archive', 'manifest': {}}, 'op-a1')
        self.batch += 1
        stamp = T0 + timedelta(minutes=self.batch)
        second = self.bronze.rows(v1, [1], stamp) + self.bronze.rows(v2, [1, 2], stamp)
        rejected = second[-1]
        self.assertIsNotNone(rejected['rejection_reason'])
        self.applied.setdefault(second[1]['row_id'], second[1])
        record = engine.apply('bulk', self.spark.createDataFrame(second, SCHEMA), {'kind': 'archive', 'manifest': {}}, 'op-a2')
        self.assertEqual(record['skipped_versions'], ['e1'])
        self.assertEqual(record['counts'], {'ACCEPTED': 1, rejected['rejection_reason']: 1})
        quarantine = self.table(engine, 'quarantine')
        expected = self.spark.createDataFrame([rejected], SCHEMA).select(quarantine.columns)
        self.assertEqual(quarantine.exceptAll(expected).count() + expected.exceptAll(quarantine).count(), 0)
        self.assert_reference(engine)

    def test_in_batch_conflict_and_persisted_conflict_fail_closed(self):
        from storage.silver import SCHEMA
        v = self.bronze.add('events', 'e1', [event_line(30), event_line(31)])
        engine = self.incremental()
        a, b = self.rows([(v, [1, 2])])
        record = engine.operation('stream', {'case': 'conflict'})
        with self.assertRaisesRegex(ValueError, 'Conflicting payloads under one source occurrence identity'):
            engine.apply_batch(record, self.spark.createDataFrame([a, {**a, 'source_name': 'x'}, b], SCHEMA))
        engine.apply_batch(engine.operation('stream', {'case': 'ok'}), self.spark.createDataFrame([a, b], SCHEMA))
        changed = {**a, 'payload_hash': 'f' * 64}
        with self.assertRaisesRegex(ValueError, 'persisted source occurrence identity'):
            engine.apply_batch(engine.operation('stream', {'case': 'persisted'}), self.spark.createDataFrame([changed], SCHEMA))

    def test_pre_adr010_namespace_is_refused(self):
        from storage.silver import SCHEMA
        engine = self.incremental()
        self.spark.sql(f'CREATE NAMESPACE IF NOT EXISTS {engine.prefix}')
        self.spark.sql(f'CREATE TABLE {engine.prefix}.observations ({SCHEMA}, equality_payload STRING) USING iceberg')
        with self.assertRaisesRegex(RuntimeError, 'pre-ADR-010'):
            engine.initialize()


if __name__ == '__main__':
    unittest.main()
