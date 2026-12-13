"""X1 harness phases against a local Iceberg warehouse (Hadoop catalog on a temporary directory).

Opt-in: RUN_X1_LOCAL=1 and JAVA_HOME pointing at Java 17. GCS itself is exercised only by the GKE X1 Job.
"""
import argparse
import os
from pathlib import Path
import tempfile
import unittest

from deployment import qualify_lake

ROOT = Path(__file__).resolve().parents[1]
IVY = Path.home() / '.ivy2.5.2/jars'
RUNTIME = IVY / 'org.apache.iceberg_iceberg-spark-runtime-4.1_2.13-1.12.0.jar'
BRIDGE = next((ROOT / '.local-data/m04-build').glob('*/m04-commit.jar'), None)


def options(phase, workdir, **extra):
    args = qualify_lake.parser().parse_args([phase, '--namespace', 'x1_local', '--workdir', workdir])
    for key, value in extra.items():
        setattr(args, key, value)
    return args


class GcsWarehouseSettingsTests(unittest.TestCase):
    def test_gs_warehouse_uses_gcsfileio_without_keys(self):
        from storage.config import GCP_PACKAGE, PACKAGES, Settings
        from storage.spark import gcs_options
        settings = Settings(warehouse='gs://lake/warehouse', gcs_project='p')
        self.assertEqual(gcs_options(settings), {'spark.sql.catalog.lake.io-impl': 'org.apache.iceberg.gcp.gcs.GCSFileIO',
                                                 'spark.sql.catalog.lake.gcs.project-id': 'p'})
        self.assertEqual(GCP_PACKAGE, 'org.apache.iceberg:iceberg-gcp-bundle:1.12.0')
        self.assertNotIn(GCP_PACKAGE, PACKAGES)  # legacy S3 sessions do not load the GCP bundle
        with self.assertRaises(ValueError):
            gcs_options(Settings(warehouse='gs://lake/warehouse'))
        with self.assertRaises(ValueError):
            Settings(warehouse='file:///tmp/w')

    def test_gcp_bundle_is_a_pinned_spark_jar_never_a_package(self):
        # F5: a spark.jars.packages JAR reaches the Python path, where the bundle's grpc/ directory breaks the GCS client.
        from unittest import mock
        import storage.spark
        from storage.config import GCP_PACKAGE, Settings
        with tempfile.TemporaryDirectory() as root:
            wrong = Path(root) / 'iceberg-gcp-bundle-1.12.0.jar'
            wrong.write_bytes(b'not the bundle')
            for value in ('', str(Path(root) / 'missing.jar'), str(wrong)):
                with mock.patch.dict(os.environ, {'M04_GCP_BUNDLE_JAR': value}), self.assertRaises(ValueError):
                    storage.spark.gcp_bundle()
            settings = Settings(warehouse='gs://lake/warehouse', gcs_project='p')
            with mock.patch.object(storage.spark, 'gcp_bundle', return_value=str(wrong)), \
                    mock.patch.object(storage.spark, '_session') as built, \
                    mock.patch.object(storage.spark, 'check_python'), mock.patch.object(storage.spark, 'check_java_home'):
                storage.spark.session(settings, extra_packages=('a:b:1',))
            args, kwargs = built.call_args
            self.assertEqual(args[3], ('a:b:1',))
            self.assertNotIn(GCP_PACKAGE, args[3])
            self.assertEqual(kwargs['jars'], (str(wrong),))

    def test_namespace_guard(self):
        with self.assertRaises(ValueError):
            qualify_lake.main(['identity', '--namespace', 'silver'])


@unittest.skipUnless(os.environ.get('RUN_X1_LOCAL') == '1' and RUNTIME.is_file() and BRIDGE,
                     'Opt-in local Spark (RUN_X1_LOCAL=1, Java 17, local Iceberg runtime and commit bridge)')
class LocalLakeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.root = tempfile.TemporaryDirectory()
        warehouse = Path(cls.root.name) / 'warehouse'
        cls.spark = (SparkSession.builder.master('local[2]').appName('x1-local')
                     .config('spark.jars', f'{RUNTIME},{BRIDGE}')
                     .config('spark.sql.extensions', 'org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions')
                     .config('spark.sql.catalog.lake', 'org.apache.iceberg.spark.SparkCatalog')
                     .config('spark.sql.catalog.lake.type', 'hadoop')
                     .config('spark.sql.catalog.lake.warehouse', 'file://' + str(warehouse))
                     .config('spark.sql.session.timeZone', 'UTC').config('spark.ui.enabled', 'false')
                     .config('spark.sql.shuffle.partitions', '2').config('spark.driver.memory', '1g')
                     .config('spark.sql.optimizer.runtime.rowLevelOperationGroupFilter.enabled', 'false')
                     .config('spark.local.dir', cls.root.name).getOrCreate())

    @classmethod
    def tearDownClass(cls):
        qualify_lake.stop(cls.spark)
        cls.root.cleanup()

    def phase(self, name, **extra):
        record = qualify_lake.run(self.spark, options(name, self.root.name, **extra))
        self.assertTrue(record.get('pass'), record)
        return record

    def test_identity(self):
        record = self.phase('identity')
        self.assertEqual(record['rows_read_back'], 1000)
        self.assertEqual(record['file_scheme'], ['file'])

    def test_operations(self):
        record = self.phase('operations')
        self.assertTrue(record['retry_skipped'])
        self.assertGreater(record['after_merge']['position_delete_files'], 0)
        self.assertEqual(record['after_expiry']['snapshots'], 1)
        self.assertEqual(len(record['orphans']['files']), 1)

    def test_commits(self):
        record = self.phase('commits', commits=20)
        self.assertEqual(record['commit_seconds']['n'], 20)

    def test_interrupt_resume_is_idempotent(self):
        first = self.phase('interrupt', steps=5)
        self.assertEqual(first['committed_on_resume'], 5)
        # A resumed run over a longer range skips the committed prefix and adds only the rest.
        second = self.phase('interrupt', steps=8)
        self.assertEqual((second['skipped_on_resume'], second['committed_on_resume']), (5, 3))

    def test_concurrency(self):
        record = self.phase('concurrency', appends=4)
        self.assertEqual(len(record['merge_errors']), 1, record)

    def test_stream_restart_contiguous(self):
        first = self.phase('stream', seconds=8, trigger=1, rate=5)
        second = self.phase('stream', seconds=8, trigger=1, rate=5)
        self.assertGreater(second['batches'], first['batches'])
        self.assertEqual(second['batch_ids'][0], first['batch_ids'][0])


if __name__ == '__main__':
    unittest.main()
