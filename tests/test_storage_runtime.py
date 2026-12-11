"""Runtime regression checks and an opt-in, service-free Python-worker smoke test."""
from datetime import datetime
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

from storage.config import PACKAGES, PYTHON_PINS, VERSIONS, Settings, check_java_home, check_jvm, check_python


class RuntimeTests(unittest.TestCase):
    def test_python_guard_rejects_old_profile(self):
        check_python((3, 14, 4))
        with self.assertRaisesRegex(ValueError, '3.14.4'):
            check_python((3, 11, 14))

    def test_jvm_guard_rejects_incompatible_binary_versions(self):
        check_jvm('4.1.3', '2.13.17', VERSIONS['java'])
        for spark, scala, java in [('3.5.7', '2.13.17', VERSIONS['java']),
                                   ('4.1.3', '2.12.18', VERSIONS['java']),
                                   ('4.1.3', '2.13.17', '17.0.20.1+10')]:
            with self.subTest(spark=spark, scala=scala, java=java), self.assertRaises(ValueError):
                check_jvm(spark, scala, java)

    def test_dependency_pins_and_artifacts_agree(self):
        root = Path(__file__).resolve().parents[1]
        pins = dict(line.split('==') for line in (root / 'storage/requirements.txt').read_text().splitlines()
                    if '==' in line)
        self.assertEqual(pins['pyspark'], VERSIONS['spark'])
        self.assertEqual(pins['py4j'], VERSIONS['py4j'])
        raw = json.loads((root / 'storage/runtime-versions.json').read_text())
        self.assertNotIn('spark', raw)
        self.assertNotIn('py4j', raw)
        self.assertEqual(PYTHON_PINS['confluent-kafka'], '2.16.1')
        self.assertNotIn('confluent-kafka', pins)  # reused through -r ../requirements.txt
        self.assertIn(f"iceberg-spark-runtime-4.1_2.13:{VERSIONS['iceberg']}", PACKAGES[0])
        self.assertEqual(PACKAGES[1], f"org.apache.iceberg:iceberg-aws-bundle:{VERSIONS['iceberg']}")
        compose = (root / 'storage/compose.yaml').read_text()
        self.assertEqual(VERSIONS['postgresql_image'], f"postgres:{VERSIONS['postgresql']}-bookworm")
        self.assertEqual(VERSIONS['seaweedfs_image'], f"chrislusf/seaweedfs:{VERSIONS['seaweedfs']}")
        for key in ('seaweedfs_image', 'postgresql_image'):
            self.assertIn('image: ' + VERSIONS[key], compose)

    def test_java_home_guard_detects_stale_launcher_without_mutation(self):
        from types import SimpleNamespace
        with tempfile.TemporaryDirectory() as directory:
            home = Path(directory)
            (home / 'bin').mkdir()
            (home / 'bin/java').touch()
            with patch.dict(os.environ, {'JAVA_HOME': directory}):
                for version in ('1.8.0_504', '17.0.20.1'):
                    result = SimpleNamespace(stderr=f'openjdk version "{version}"', stdout='')
                    with patch('storage.config.subprocess.run', return_value=result):
                        if version.startswith('1.8'):
                            with self.assertRaisesRegex(ValueError, 'JAVA_HOME selects Java'):
                                check_java_home()
                        else:
                            check_java_home()
                self.assertEqual(os.environ['JAVA_HOME'], directory)

    def test_settings_environment_and_secret_redaction(self):
        with patch.dict(os.environ, {'M04_NAMESPACE': 'silver_candidate',
                                    'M04_CONTROL_DSN': 'secret-control',
                                    'M04_CATALOG_PASSWORD': 'secret-catalog'}, clear=True):
            settings = Settings.environment()
        self.assertEqual(settings.namespace, 'silver_candidate')
        self.assertNotIn('secret-', repr(settings))
        with self.assertRaisesRegex(ValueError, 'lowercase SQL'):
            Settings(namespace='bad; SQL')

    def test_bridge_rejects_unverified_jar_before_compilation(self):
        from types import SimpleNamespace
        from storage.build import main
        with tempfile.TemporaryDirectory() as directory:
            jar = Path(directory) / 'iceberg.jar'
            jar.write_bytes(b'untrusted fixture')
            fake = SimpleNamespace(__version__=VERSIONS['spark'], __file__=str(Path(directory) / '__init__.py'))
            with patch.dict(sys.modules, {'pyspark': fake}), patch.dict(os.environ, {'JAVA_HOME': ''}), patch(
                    'storage.build.subprocess.run') as compiler, patch('sys.stderr'):
                with self.assertRaises(SystemExit) as error:
                    main(['--iceberg-jar', str(jar), '--sha256', '0' * 64])
                self.assertEqual(error.exception.code, 2)
                compiler.assert_not_called()

    def test_artifact_binds_shared_dependencies_but_not_documentation(self):
        from storage.manifests import artifact
        from storage.cli import artifact as cli_artifact
        self.assertIs(cli_artifact, artifact)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'ingestion').mkdir()
            (root / 'storage').mkdir()
            (root / 'ingestion/parser.py').write_text('policy = 1\n')
            dependencies = root / 'requirements.txt'
            dependencies.write_text('confluent-kafka==2.16.1\n')
            with patch('storage.manifests.__file__', str(root / 'storage/manifests.py')), patch(
                    'storage.manifests.subprocess.check_output', return_value='fixture-revision\n'):
                first = artifact()
                (root / 'storage/README.md').write_text('documentation only\n')
                self.assertEqual(artifact(), first)
                dependencies.write_text('confluent-kafka==0.0.0\n')
                self.assertEqual(artifact()[0], first[0])
                self.assertNotEqual(artifact()[1], first[1])

    @unittest.skipUnless(os.environ.get('RUN_M04_SPARK_SMOKE') == '1',
                         'opt-in installed PySpark/Java local worker test')
    def test_python_worker_and_canonical_projection(self):
        from pyspark.sql import SparkSession
        from storage.normalize import normalize
        from storage.silver import SCHEMA
        from test_events import fields

        check_python()
        root = Path(__file__).resolve().parents[1]
        (root / '.local-data').mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(dir=root / '.local-data', prefix='m04-smoke-') as scratch:
            spark = (SparkSession.builder.master('local[1]').appName('m04-python314-smoke')
                     .config('spark.pyspark.python', sys.executable)
                     .config('spark.pyspark.driver.python', sys.executable)
                     .config('spark.sql.session.timeZone', 'UTC')
                     .config('spark.sql.shuffle.partitions', '2')
                     .config('spark.driver.memory', '512m')
                     .config('spark.executor.memory', '512m')
                     .config('spark.local.dir', scratch)
                     .config('spark.sql.warehouse.dir', str(Path(scratch) / 'warehouse'))
                     .config('spark.ui.enabled', 'false').getOrCreate())
            try:
                check_jvm(spark.version, spark._jvm.scala.util.Properties.versionNumberString(),
                          spark._jvm.java.lang.System.getProperty('java.runtime.version'))
                versions = spark.sparkContext.parallelize([0], 1).mapPartitions(
                    lambda _: [tuple(sys.version_info[:3])]).collect()
                self.assertEqual(versions, [(3, 14, 4)])
                manifest = dict(dataset='events', feed='main', file_id='fixture',
                                file_version_id='fixture-v1', object_uri='s3://fixture/source.zip',
                                sha256='0' * 64, zip_member='source.CSV')
                raw = ('\t'.join(fields()) + '\n').encode()
                stamp = datetime(2026, 11, 13)
                rows = spark.sparkContext.parallelize([raw], 1).mapPartitions(
                    lambda partition: (normalize(raw, manifest, number, stamp)
                                       for number, raw in enumerate(partition, 1)))
                frame = spark.createDataFrame(rows, SCHEMA)
                actual = frame.collect()
                self.assertEqual(len(actual), 1)
                row = actual[0]
                self.assertIsNone(row.rejection_reason)
                self.assertEqual(row.source_uri, manifest['object_uri'])
                self.assertEqual(row.row_number, 1)
                self.assertEqual(row.ingested_at, stamp)
                self.assertIsInstance(row.source_fields, list)
                self.assertEqual(frame.filter('event_id IS NOT NULL').count(), 1)
                print('M04 smoke: Python worker', versions[0], 'Spark', spark.version,
                      'Scala', VERSIONS['scala'], 'canonical rows', len(actual))
            finally:
                spark.stop()


if __name__ == '__main__':
    unittest.main()
