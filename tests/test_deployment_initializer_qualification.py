"""Full-initializer native kit: static checks only. Docker is never invoked here."""
import json
from pathlib import Path
import shlex
import subprocess
import tempfile
import unittest

from deployment import qualify_initializer as kit
from deployment.kubernetes import kafka_files, render
from git_fixtures import clean_clone, git
from test_deployment_material import keytool
from test_deployment_storage_qualification import docker_lines


@unittest.skipUnless(keytool(), 'Requires a JDK keytool for test material')
class InitializerKitTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory()
        cls.repository = clean_clone(cls.temp.name)
        cls.revision = git(cls.repository, 'rev-parse', 'HEAD')
        cls.output = Path(cls.temp.name) / 'kit'
        cls.result = kit.prepare(cls.output, root=cls.repository, expected_revision=cls.revision, artifact='a' * 64)
        cls.script = (cls.output / 'run-native.sh').read_text()
        cls.plan = json.loads((cls.output / 'fixture/public/fixture.json').read_text())

    @classmethod
    def tearDownClass(cls):
        cls.temp.cleanup()

    def test_runs_the_real_initializer_three_times_with_refusal_case(self):
        subprocess.run(['bash', '-n', str(self.output / 'run-native.sh')], check=True)
        self.assertEqual(self.script.count('python -m deployment.node initialize'), 3)
        self.assertIn('src=$root/fixture/public/changed,dst=/run/config', self.script)
        self.assertIn('initialize-changed-exit.txt', self.script)
        changed = json.loads((self.output / 'fixture/public/changed/deployment.json').read_text())
        original = json.loads((self.output / 'fixture/public/app/deployment.json').read_text())
        self.assertEqual({k for k in original if original[k] != changed[k]}, {'retention_hours'})
        for step in ('wait', 'check-initial', 'check-after'):
            self.assertIn(f'native --step {step}', self.script)

    def test_isolated_pinned_and_never_pulls_pushes_or_prunes(self):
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
        for image in (kit.KAFKA_IMAGE, kit.CLICKHOUSE_IMAGE, kit.POSTGRES_IMAGE, kit.SEAWEEDFS_IMAGE):
            self.assertIn(image, self.script)
        for declared in ('/etc/kafka/secrets', '/mnt/shared/config', '/var/lib/kafka/data'):
            self.assertIn('--tmpfs ' + declared, self.script)  # no anonymous image volumes
        for target in ('/var/lib/postgresql/data', '/data', '/var/lib/clickhouse'):
            self.assertIn(f'dst={target},volume-nocopy=true"', self.script)

    def test_services_use_rendered_settings(self):
        config = json.loads((self.output / 'fixture/public/app/deployment.json').read_text())
        resources = render(config)['foundation']['items']
        from deployment.qualify_storage import service_spec
        for name in ('postgres', 'seaweedfs', 'kafka', 'clickhouse'):
            self.assertEqual(self.plan['services'][name], service_spec(resources, name))
        for name, content in kafka_files(config).items():
            self.assertEqual((self.output / 'fixture/public/kafka' / name).read_text(), content)
        self.assertIn("'KAFKA_HEAP_OPTS=-Xms512m -Xmx512m'", self.script)
        self.assertIn('kafka.heap', self.plan['deviations'])
        self.assertIn(' '.join(shlex.quote(x) for x in self.plan['services']['kafka']['command']), self.script)
        self.assertIn('-e CLICKHOUSE_PASSWORD_FILE=/run/admin/password', self.script)
        self.assertIn('kafka-0.kafka-headless.' + self.plan['domain'], self.script)

    def test_material_is_generated_by_the_shared_tool_in_test_profile(self):
        from deployment.material import validate
        manifest = json.loads((self.output / 'material/manifest.json').read_text())
        self.assertEqual(manifest['profile'], 'test')
        config = json.loads((self.output / 'fixture/public/app/deployment.json').read_text())
        self.assertEqual(validate(self.output / 'material', config, profile='test', keytool=keytool())['result'], 'VALID')
        public = ''.join(p.read_text() for p in (self.output / 'fixture/public').rglob('*') if p.is_file()) + self.script
        for path in (self.output / 'material/secrets').rglob('password'):
            self.assertNotIn(path.read_text(), public)
        self.assertNotIn('PRIVATE KEY', public)

    def test_refuses_dirty_source_mismatched_revision_and_existing_output(self):
        with self.assertRaises(FileExistsError):
            kit.prepare(self.output, root=self.repository, expected_revision=self.revision, artifact='a' * 64)
        with tempfile.TemporaryDirectory() as other:
            with self.assertRaisesRegex(ValueError, 'not the clean committed HEAD'):
                kit.prepare(Path(other) / 'k', root=self.repository, expected_revision='0' * 40, artifact='a' * 64)


class InitializerSummaryTests(unittest.TestCase):
    def test_every_step_including_refusal_is_required(self):
        with tempfile.TemporaryDirectory() as tmp:
            results = Path(tmp)
            (results / 'fixture.json').write_text(json.dumps({'run_id': 'r', 'expected_revision': 'v', 'application_artifact': 'a', 'deviations': {}}))
            (results / 'setup.log').write_text('{"setup": "PASS"}\n')
            for step in ('wait', 'check-initial', 'check-after'):
                (results / (step + '.json')).write_text('{"result": "PASS"}')
            (results / 'initialize.log').write_text('{"config_sha256": "x", "deployment": "d", "state": "READY"}\n')
            (results / 'initialize-ready.log').write_text('{"state": "HEALTHY_DEPENDENCIES_ONLY"}\n')
            (results / 'initialize-changed.log').write_text('{"state": "FAILED", "error_type": "ValueError"}\n')
            (results / 'initialize-changed-exit.txt').write_text('1\n')
            self.assertEqual(kit.summarize(results, results)['result'], 'PASS')
            (results / 'initialize-changed-exit.txt').write_text('0\n')
            self.assertEqual(kit.summarize(results, results)['steps']['initialize-changed-refused'], 'FAIL')


if __name__ == '__main__':
    unittest.main()


class DenialSemanticsTests(unittest.TestCase):
    """A negative check passes only on the specific authorization denial (lesson: _DESTROY is not a denial)."""

    def test_only_broker_authorization_errors_count(self):
        from confluent_kafka import KafkaError, KafkaException
        def fail(code):
            def call():raise KafkaException(KafkaError(code))
            return call
        self.assertEqual(kit.authorization_error(fail(KafkaError.TOPIC_AUTHORIZATION_FAILED))['name'], 'TOPIC_AUTHORIZATION_FAILED')
        self.assertEqual(kit.authorization_error(fail(KafkaError.CLUSTER_AUTHORIZATION_FAILED))['name'], 'CLUSTER_AUTHORIZATION_FAILED')
        for code in (KafkaError._DESTROY, KafkaError._TIMED_OUT, KafkaError._TRANSPORT):
            with self.assertRaisesRegex(AssertionError, 'Expected an authorization denial'):
                kit.authorization_error(fail(code))
        with self.assertRaisesRegex(AssertionError, 'unexpectedly succeeded'):
            kit.authorization_error(lambda: None)

    def test_rendered_clickhouse_exposes_only_https(self):
        from test_deployment_foundation import configuration
        from deployment.qualify_storage import configmap
        xml = configmap(render(configuration())['foundation']['items'], 'gdelt-clickhouse')['cloud.xml']
        for listener in ('http_port', 'tcp_port', 'mysql_port', 'postgresql_port', 'interserver_http_port'):
            self.assertIn(f'<{listener} remove="1"/>', xml)
        self.assertIn('<https_port>8443</https_port>', xml)
