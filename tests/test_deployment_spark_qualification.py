"""Local Spark Standalone kit: static checks only. Docker is never invoked here."""
import json
from pathlib import Path
import re
import stat
import subprocess
import tempfile
import unittest

from deployment import qualify_spark as kit
from git_fixtures import clean_clone, git
from test_deployment_storage_qualification import docker_lines


class SparkKitTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory()
        cls.repository = clean_clone(cls.temp.name)
        cls.output = Path(cls.temp.name) / 'kit'
        cls.revision = git(cls.repository, 'rev-parse', 'HEAD')
        cls.result = kit.prepare(cls.output, root=cls.repository, expected_revision=cls.revision, artifact='a' * 64)
        cls.script = (cls.output / 'run-native.sh').read_text()
        cls.plan = json.loads((cls.output / 'fixture/public/fixture.json').read_text())

    @classmethod
    def tearDownClass(cls):
        cls.temp.cleanup()

    def test_isolated_and_never_pulls_builds_pushes_or_prunes(self):
        subprocess.run(['bash', '-n', str(self.output / 'run-native.sh')], check=True)
        self.assertIn('docker network create --internal', self.script)
        self.assertIn('required_kib=3670016', self.script)
        for line in docker_lines(self.script):
            self.assertNotRegex(line, r'(^| )(-p|--publish|--publish-all|-P)( |=)')
            self.assertNotRegex(line, r'^docker (pull|push|build|compose|system|rmi)\b')
            self.assertNotIn('prune', line)
            if line.startswith('docker run'):
                self.assertIn('--pull never', line)
                self.assertNotIn('dst=/opt', line)
                self.assertNotIn('.venv', line)
        self.assertFalse(any(l.startswith('docker volume rm') for l in docker_lines(self.script)))

    def test_rendered_roles_auth_and_identity_checks(self):
        for mode in ('spark-master', 'spark-worker', 'probe'):
            self.assertIn(f'exec python -m deployment.node {mode}', self.script)
        self.assertEqual(self.script.count('python -m deployment.node spark-worker'), 2)
        self.assertIn('volume-subpath=good,readonly', self.script)
        self.assertIn('volume-subpath=bad,readonly', self.script)
        self.assertIn(self.plan['aliases']['master'], self.script)
        self.assertIn('Image is not the expected committed source', self.script)
        self.assertEqual(self.plan['expected_revision'], self.revision)
        self.assertTrue(self.plan['rendered_spark']['spark.authenticate'])
        spark = json.loads((self.output / 'fixture/public/config/spark.json').read_text())
        self.assertEqual({k: v for k, v in spark.items() if k not in ('spark.driver.memory', 'spark.executor.memory')},
                         {k: v for k, v in self.plan['rendered_spark'].items() if k not in ('spark.driver.memory', 'spark.executor.memory')})

    def test_remote_executor_kafka_read_uses_real_session_and_pinned_broker(self):
        # GKE B2 (2026-12-08): connector JARs reached executors only as files. Probe and local[*] runs missed it.
        self.assertIn('python -m deployment.qualify_spark kafka-read --bootstrap kafka:9092 --records 30', self.script)
        self.assertIn(kit.KAFKA_IMAGE, self.script)
        self.assertRegex(kit.KAFKA_IMAGE, r'@sha256:[0-9a-f]{64}$')
        source = Path(kit.__file__).read_text()
        self.assertIn('from processing.streaming.job import spark_session', source)
        self.assertIn("frame.count()", source)
        self.assertNotIn("AdminClient({'bootstrap.servers':bootstrap}).create_topics", source)  # temporary client: _DESTROY

    def test_secrets_are_private_distinct_and_not_public(self):
        good = (self.output / 'fixture/secrets/good/auth-secret').read_text()
        bad = (self.output / 'fixture/secrets/bad/auth-secret').read_text()
        self.assertNotEqual(good, bad)
        self.assertTrue(re.fullmatch('[A-Za-z0-9]{48}', good))
        for path in (self.output / 'fixture/secrets').rglob('*'):
            self.assertEqual(stat.S_IMODE(path.stat().st_mode) & 0o077, 0, path)
        public = ''.join(p.read_text() for p in (self.output / 'fixture/public').rglob('*') if p.is_file()) + self.script
        self.assertNotIn(good, public);self.assertNotIn(bad, public)

    def test_refuses_dirty_or_mismatched_source_and_existing_output(self):
        with self.assertRaises(FileExistsError):
            kit.prepare(self.output, root=self.repository, expected_revision=self.revision, artifact='a' * 64)
        with tempfile.TemporaryDirectory() as other:
            with self.assertRaisesRegex(ValueError, 'not the clean committed HEAD'):
                kit.prepare(Path(other) / 'k', root=self.repository, expected_revision='0' * 40, artifact='a' * 64)
            (self.repository / 'deployment/dirty_module.py').write_text('X = 1\n')
            try:
                with self.assertRaisesRegex(ValueError, 'dirty_module.py'):
                    kit.prepare(Path(other) / 'k2', root=self.repository, expected_revision=self.revision, artifact='a' * 64)
            finally:
                (self.repository / 'deployment/dirty_module.py').unlink()

    def test_summary_requires_every_check(self):
        with tempfile.TemporaryDirectory() as tmp:
            results = Path(tmp)
            plan = {'run_id': 'r', 'expected_revision': 'rev', 'application_artifact': 'art', 'deviations': {}}
            (results / 'fixture.json').write_text(json.dumps(plan))
            (results / 'runtime.json').write_text(json.dumps({'revision': 'rev', 'processing_artifact': 'art'}))
            (results / 'master.log').write_text('Registering worker a\nRegistering worker b\n')
            (results / 'probe.log').write_text('noise\n' + json.dumps({'result': 'PASS', 'observed_worker_hosts': ['h1', 'h2']}) + '\n')
            (results / 'placement.json').write_text(json.dumps({'distinct_hosts': ['10.0.0.2', '10.0.0.3']}))
            (results / 'denied.log').write_text('All masters are unresponsive! Giving up.\n')
            (results / 'denied-exit.txt').write_text('1\n')
            (results / 'kafka-read.log').write_text('noise\n' + json.dumps({'result': 'PASS', 'records': 30, 'read': 30}) + '\n')
            self.assertEqual(kit.summarize(results, results)['result'], 'PASS')
            (results / 'kafka-read.log').write_text(json.dumps({'result': 'FAIL', 'records': 30, 'error_type': 'ClassCastException'}) + '\n')
            self.assertEqual(kit.summarize(results, results)['checks']['executor_kafka_read'], 'FAIL')
            (results / 'kafka-read.log').write_text(json.dumps({'result': 'PASS', 'records': 30, 'read': 30}) + '\n')
            (results / 'denied-exit.txt').write_text('0\n')
            self.assertEqual(kit.summarize(results, results)['checks']['wrong_secret_refused'], 'FAIL')
            (results / 'denied-exit.txt').write_text('1\n')
            (results / 'placement.json').write_text(json.dumps({'distinct_hosts': ['10.0.0.2']}))
            self.assertEqual(kit.summarize(results, results)['result'], 'FAIL')


if __name__ == '__main__':
    unittest.main()
