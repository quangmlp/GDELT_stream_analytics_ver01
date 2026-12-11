"""Opt-in pinned Spark/Iceberg regression using temporary local files, no services.

This proves the planner workaround and native commit properties, not S3 behavior.
"""
import os
from pathlib import Path
import tempfile
import unittest

from storage.config import ROOT, check_java_home, check_jvm, check_python
from storage.spark import execute


@unittest.skipUnless(os.environ.get('RUN_PHASE2_NATIVE_MERGE') == '1',
                     'Opt-in temporary local Spark/Iceberg MERGE regression')
class NativeMergeTests(unittest.TestCase):
    def test_group_filter_workaround_preserves_conflicts_counts_and_commit_metadata(self):
        check_python()
        check_java_home()
        runtime = Path(os.environ.get('M04_TEST_ICEBERG_JAR', str(
            ROOT / '.local-data/dependencies/iceberg-spark-runtime-4.1_2.13-1.12.0.jar')))
        bridge = Path(os.environ.get('M04_COMMIT_JAR', ''))
        self.assertTrue(runtime.is_file(), 'Supply the existing pinned Iceberg runtime JAR')
        self.assertTrue(bridge.is_file(), 'Supply the existing metadata bridge JAR')
        from pyspark.sql import SparkSession
        with tempfile.TemporaryDirectory(prefix='phase2-merge-test-') as directory:
            spark = (SparkSession.builder.master('local[1]').appName('phase2-local-merge-regression')
                     .config('spark.driver.memory', '512m').config('spark.ui.enabled', 'false')
                     .config('spark.sql.shuffle.partitions', '1')
                     .config('spark.sql.warehouse.dir', directory + '/warehouse')
                     .config('spark.local.dir', directory + '/scratch')
                     .config('spark.jars', str(runtime.resolve()) + ',' + str(bridge.resolve()))
                     .config('spark.sql.extensions', 'org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions')
                     .config('spark.sql.catalog.fixture', 'org.apache.iceberg.spark.SparkCatalog')
                     .config('spark.sql.catalog.fixture.type', 'hadoop')
                     .config('spark.sql.catalog.fixture.warehouse', directory + '/iceberg').getOrCreate())
            try:
                check_jvm(spark.version, spark._jvm.scala.util.Properties.versionNumberString(),
                          spark._jvm.java.lang.System.getProperty('java.runtime.version'))
                spark.sql('CREATE NAMESPACE fixture.repro')
                spark.sql('CREATE TABLE fixture.repro.observations '
                          '(row_id STRING, business_key STRING, equality_payload STRING, dataset STRING) USING iceberg')
                spark.sql("INSERT INTO fixture.repro.observations VALUES "
                          "('a','1','same','events'),('b','1','same','events'),"
                          "('c','2','original','events'),('d','2','conflict','events')")
                schema = ('row_id STRING, business_key STRING, equality_payload STRING, dataset STRING, '
                          'source_occurrences BIGINT, status STRING')
                for target in ('broken', 'fixed'):
                    spark.sql(f'CREATE TABLE fixture.repro.{target} ({schema}) USING iceberg')
                candidates = spark.sql('''WITH variants AS (
                    SELECT *, count(*) OVER (PARTITION BY business_key) source_occurrences,
                    row_number() OVER (PARTITION BY business_key ORDER BY row_id) choice
                    FROM fixture.repro.observations WHERE dataset='events'
                  ), conflicts AS (
                    SELECT business_key, count(DISTINCT equality_payload) variants
                    FROM fixture.repro.observations WHERE dataset='events' GROUP BY business_key
                  ) SELECT v.*, CASE WHEN c.variants>1 THEN 'DISPUTED' ELSE 'VALID' END status
                    FROM variants v JOIN conflicts c ON v.business_key=c.business_key WHERE choice=1''').drop('choice')
                candidates.createOrReplaceTempView('candidate')
                desired = spark.table('candidate').persist()
                desired.createOrReplaceTempView('desired')

                def merge(target):
                    return (f'MERGE INTO fixture.repro.{target} t USING desired s '
                            'ON t.business_key=s.business_key '
                            'WHEN MATCHED AND (t.row_id<>s.row_id OR t.status<>s.status OR '
                            't.source_occurrences<>s.source_occurrences) THEN UPDATE SET * '
                            'WHEN NOT MATCHED THEN INSERT *')
                try:
                    setting = 'spark.sql.optimizer.runtime.rowLevelOperationGroupFilter.enabled'
                    spark.conf.set(setting, 'true')
                    with self.assertRaises(Exception) as failure:
                        execute(spark, merge('broken'), 'fixture-broken', 'events', 'input-v1')
                    self.assertIn('No plan for TableReference', str(failure.exception))
                    self.assertEqual(spark.table('fixture.repro.broken').count(), 0)
                    spark.conf.set(setting, 'false')
                    execute(spark, merge('fixed'), 'fixture-fixed', 'events', 'input-v1')
                    expected = [('a', '1', 'same', 'events', 2, 'VALID'),
                                ('c', '2', 'original', 'events', 2, 'DISPUTED')]
                    self.assertEqual([tuple(r) for r in spark.table('fixture.repro.fixed').orderBy('business_key').collect()], expected)
                    summary = spark.sql('SELECT summary FROM fixture.repro.fixed.snapshots').first().summary
                    for key, value in {'m04.operation': 'fixture-fixed', 'm04.step': 'events',
                                       'm04.input': 'input-v1'}.items():
                        self.assertEqual(summary[key], value)
                    execute(spark, merge('fixed'), 'fixture-fixed', 'events', 'input-v1')
                    self.assertEqual([tuple(r) for r in spark.table('fixture.repro.fixed').orderBy('business_key').collect()], expected)
                    snapshot = spark.sql('SELECT snapshot_id FROM fixture.repro.fixed.snapshots '
                                         'ORDER BY committed_at DESC').first().snapshot_id
                    execute(spark, "INSERT INTO fixture.repro.fixed VALUES ('e','3','later','events',1,'VALID')",
                            'fixture-later', 'events', 'input-v2')
                    self.assertEqual(spark.table('fixture.repro.fixed').count(), 3)
                    # Both application read paths must retain the old two-row snapshot.
                    for pinned in (spark.read.format('iceberg').option('versionAsOf', snapshot).load('fixture.repro.fixed'),
                                   spark.read.option('versionAsOf', snapshot).table('fixture.repro.fixed')):
                        self.assertEqual([tuple(r) for r in pinned.orderBy('business_key').collect()], expected)
                finally:
                    desired.unpersist()
            finally:
                spark.stop()


if __name__ == '__main__':
    unittest.main()
