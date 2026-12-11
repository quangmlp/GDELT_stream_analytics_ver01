"""A1 native storage kit: static/offline checks only. Docker is never invoked here."""
import json
from pathlib import Path
import re
import shlex
import stat
import subprocess
import tempfile
import unittest

from deployment import qualify_storage as kit
from deployment.kubernetes import render
from deployment.settings import load
from git_fixtures import clean_clone, git


def docker_lines(script):
    """Logical docker command lines (backslash continuations joined)."""
    joined = script.replace('\\\n', ' ')
    return [line.strip() for line in joined.splitlines() if line.strip().startswith('docker ')]


class StorageKitTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory()
        cls.repository = clean_clone(cls.temp.name)
        cls.output = Path(cls.temp.name) / 'kit'
        cls.result = kit.prepare(cls.output, root=cls.repository)
        cls.plan = json.loads((cls.output / 'fixture/public/fixture.json').read_text())
        cls.script = (cls.output / 'run-native.sh').read_text()

    @classmethod
    def tearDownClass(cls):
        cls.temp.cleanup()

    def test_prepared_identity_is_the_clean_committed_head(self):
        self.assertEqual(self.result['state'], 'PREPARED_NOT_EXECUTED')
        self.assertEqual(self.plan['expected_revision'], git(self.repository, 'rev-parse', 'HEAD'))
        self.assertEqual(self.plan['application_artifact'], self.result['application_artifact'])
        stage = json.loads((self.output / 'image-context/stage-source.json').read_text())
        self.assertEqual(stage['source']['revision'], self.plan['expected_revision'])
        self.assertTrue(self.plan['run_id'].startswith('gdelt-a1s-'))
        self.assertEqual(self.plan['silver_namespace'], 'a1_silver_' + self.plan['key'])
        self.assertEqual(self.plan['gold_namespace'], 'a1_gold_' + self.plan['key'])
        subprocess.run(['bash', '-n', str(self.output / 'run-native.sh')], check=True)

    def test_script_is_isolated_and_never_pulls_pushes_or_prunes(self):
        lines = docker_lines(self.script)
        self.assertIn('docker network create --internal', self.script)
        for line in lines:
            self.assertNotRegex(line, r'(^| )(-p|--publish|--publish-all|-P)( |=)')
            self.assertNotRegex(line, r'^docker (pull|push|compose|system|volume prune|image prune|container prune|network prune|builder prune|rmi)\b')
            self.assertNotIn('prune', line)
            self.assertNotIn('--privileged', line)
            if line.startswith('docker run'):
                self.assertIn('--pull never', line)
                self.assertNotIn('--network host', line)
                self.assertNotIn('dst=/opt', line)
                self.assertNotIn('.venv', line)
                for source in re.findall(r'src=([^,"]+)', line):
                    self.assertTrue(source.startswith('$root/') or source.startswith('$run-'), source)
            if line.startswith('docker build'):
                self.assertIn('--pull=false --network=none', line)
        self.assertNotIn('docker compose', self.script)
        self.assertNotIn('docker-compose', self.script)
        # Volume removal is only printed for the owner, never executed.
        self.assertFalse(any(l.startswith('docker volume rm') for l in lines))
        self.assertIn('echo "  docker volume rm', self.script)
        removed = [l for l in lines if l.startswith('docker rm') or l.startswith('docker network rm')]
        self.assertTrue(all('$run' in l or '"$name"' in l for l in removed))
        self.assertIn('MemAvailable', self.script)
        self.assertIn('required_kib=3670016', self.script)

    def test_service_arguments_match_rendered_deployment(self):
        config = json.loads((self.output / 'fixture/public/config/app/deployment.json').read_text())
        resources = render(config)['foundation']['items']
        for name, image in (('postgres', kit.POSTGRES_IMAGE), ('seaweedfs', kit.SEAWEEDFS_IMAGE)):
            spec = kit.service_spec(resources, name)
            self.assertEqual(self.plan['services'][name], spec)
            self.assertIn(shlex.quote(image) + ' ' + ' '.join(shlex.quote(a) for a in spec['args']), self.script)
            self.assertIn(f"--user {spec['user']}:{spec['fs_group']}", self.script)
        self.assertIn('-e PGDATA=/var/lib/postgresql/data/pgdata', self.script)
        # Docker copy-up must not replace fsGroup-style data-volume ownership (observed:
        # SeaweedFS /data became root 0755 and the master could not start).
        for target in ('/var/lib/postgresql/data', '/data', '/work'):
            self.assertIn(f'dst={target},volume-nocopy=true"', self.script)
        self.assertIn('--entrypoint /usr/bin/weed', self.script)
        self.assertIn('-s3.port.https=8334', self.script)
        hba = (self.output / 'fixture/public/config/postgres/pg_hba.conf').read_text()
        self.assertIn('hostnossl all all 0.0.0.0/0 reject', hba)
        spark = json.loads((self.output / 'fixture/public/config/app/spark.json').read_text())
        rendered = json.loads(next(x for x in resources if x['kind'] == 'ConfigMap' and
                                   x['metadata']['name'] == 'gdelt-config')['data']['spark.json'])
        self.assertEqual({k: v for k, v in spark.items() if k != 'spark.driver.memory'},
                         {k: v for k, v in rendered.items() if k != 'spark.driver.memory'})
        self.assertEqual(spark['spark.driver.memory'], '1g')
        self.assertIn('spark.driver.memory', self.plan['deviations'])

    def test_aliases_match_kubernetes_service_names_used_by_configure(self):
        config = load(self.output / 'fixture/public/config/app/deployment.json')
        domain = f"{config['namespace']}.svc.{config['cluster_dns']}"
        self.assertEqual(self.plan['aliases']['postgres'], 'postgres.' + domain)
        self.assertEqual(self.plan['aliases']['seaweedfs'], 'seaweedfs.' + domain)
        self.assertEqual(self.plan['aliases']['spark'], 'spark-driver.' + domain)
        self.assertEqual(config['namespace'], self.plan['run_id'])
        for name in ('postgres', 'seaweedfs'):
            san = subprocess.run(['openssl', 'x509', '-noout', '-ext', 'subjectAltName', '-in',
                                  str(self.output / 'fixture/secrets' / name / 'tls/tls.crt')],
                                 check=True, capture_output=True, text=True).stdout
            self.assertIn('DNS:' + self.plan['aliases'][name], san)
            self.assertNotIn(self.plan['aliases']['postgres_mismatch'], san)

    def test_private_material_permissions_and_no_secrets_in_public_files(self):
        secrets = self.output / 'fixture/secrets'
        for path in [secrets, *secrets.rglob('*')]:
            mode = stat.S_IMODE(path.stat().st_mode)
            if path.is_dir():
                self.assertEqual(mode & 0o077, 0, path)
            elif path.name != 'tls.crt' and path.name != 'ca.crt':
                self.assertEqual(mode, 0o600, path)
        for key in (self.output / 'issuers').glob('*.key'):
            self.assertEqual(stat.S_IMODE(key.stat().st_mode), 0o600)
        self.assertEqual(stat.S_IMODE(self.output.stat().st_mode), 0o700)
        values = [p.read_text() for p in secrets.rglob('password')]
        values += [p.read_text() for p in secrets.rglob('secret-key')]
        values.append((secrets / 'app/credentials/spark/auth-secret').read_text())
        public = ''.join(p.read_text() for p in (self.output / 'fixture/public').rglob('*') if p.is_file())
        public += self.script
        for value in values:
            self.assertNotIn(value, public)
        self.assertNotIn('PRIVATE KEY', public)

    def test_names_are_unique_and_existing_output_is_refused(self):
        run = self.plan['run_id']
        for suffix in ('postgres-data', 'seaweedfs-data', 'postgres-secrets', 'seaweedfs-secrets', 'app-secrets', 'work'):
            self.assertIn('"$run-' + suffix + '"', self.script)
        self.assertIn('run=' + run, self.script)
        with self.assertRaises(FileExistsError):
            kit.prepare(self.output, root=self.repository)
        with tempfile.TemporaryDirectory() as other:
            second = kit.prepare(Path(other) / 'kit', root=self.repository)
            self.assertNotEqual(second['run_id'], run)

    def test_dirty_source_is_refused_before_any_output(self):
        with tempfile.TemporaryDirectory() as other:
            repository = clean_clone(other)
            (repository / 'storage/untracked_module.py').write_text('VALUE = 1\n')
            output = Path(other) / 'kit'
            with self.assertRaisesRegex(ValueError, 'untracked_module.py'):
                kit.prepare(output, root=repository)
            self.assertFalse(output.exists())

    def test_role_credentials_mirror_deployment_role_mounts(self):
        from deployment.kubernetes import role_secrets
        def names(role):
            return {k.removeprefix('gdelt-') for k in role_secrets(role)}
        self.assertLessEqual(set(kit.ROLE_CREDENTIALS['ingestion']), names('ingestion'))
        self.assertLessEqual(set(kit.ROLE_CREDENTIALS['canonical']), names('canonical'))
        self.assertLessEqual(set(kit.ROLE_CREDENTIALS['initializer']), names('initializer'))
        self.assertNotIn('object-admin', kit.ROLE_CREDENTIALS['canonical'])
        self.assertNotIn('postgres-admin', kit.ROLE_CREDENTIALS['canonical'])


class FixtureDesignTests(unittest.TestCase):
    """Hand-calculated expectations follow from the actual parsers, independent of Spark."""

    def test_synthetic_rows_parse_to_the_documented_expectations(self):
        from processing.fixtures import rows
        from ingestion.publisher.parsing import PARSERS
        from ingestion.parsers import RejectedRow
        parsed = {d: [PARSERS[d](r, source_id='fixture', row_number=n + 1) for n, r in
                      enumerate(rows(d, kit.SLOT, count=kit.COUNTS[d], theme='X', prefix='a1qkey'))]
                  for d in kit.DATASETS}
        self.assertFalse(any(isinstance(x, RejectedRow) for v in parsed.values() for x in v))
        expected = kit.expected()
        silver = expected['silver_counts']
        self.assertEqual({d: len(v) for d, v in parsed.items()}, {d: silver[d] for d in kit.DATASETS})
        self.assertEqual(silver['observations'], sum(kit.COUNTS.values()))
        events = parsed['events']
        self.assertEqual(len({e.event_id for e in events}), 3)
        self.assertTrue(all(e.source_fields[53] == 'US' and e.event_root_code == '14' for e in events))
        self.assertEqual(expected['windows']['A01/country/US'], (3, 3))
        mentions = parsed['mentions']
        self.assertEqual({m.event_id for m in mentions}, {events[0].event_id})
        self.assertEqual(len({m.document_identifier for m in mentions}), expected['windows']['A04/documents/ALL'][0])
        gkg = parsed['gkg']
        self.assertEqual(len({g.document_identifier for g in gkg}), expected['windows']['A03/total/ALL'][0])
        self.assertTrue(all(g.themes == ('X',) and g.collection_id == 1 for g in gkg))
        from datetime import datetime, timedelta, timezone
        start = datetime(2026, 11, 1, tzinfo=timezone.utc)
        end = datetime.fromisoformat(kit.WINDOW_END)
        self.assertEqual(end - start, timedelta(minutes=15))
        for value in [e.first_observed_at for e in events] + [m.mention_observed_at for m in mentions] + \
                [g.document_observation_proxy_at for g in gkg]:
            self.assertTrue(start <= value < end)
        self.assertEqual(expected['bursts'], {15: 'INSUFFICIENT_HISTORY', 60: 'INCOMPLETE_OR_DEGRADED',
                                              1440: 'INCOMPLETE_OR_DEGRADED'})


@unittest.skipUnless(__import__('os').environ.get('RUN_M05_SPARK') == '1', 'Opt-in local Spark M05 check of the kit expectations')
class FixtureAnalyticsSparkTests(unittest.TestCase):
    """Real normalize/coverage/Gold.compute on the kit fixture; no Iceberg/S3 (the native kit covers those)."""

    def test_hand_calculated_expectations_equal_actual_m05_outputs(self):
        from datetime import datetime, timedelta, timezone
        from pyspark.sql import SparkSession
        from pyspark.sql.types import (StructType, StructField, StringType, LongType, TimestampType,
                                       ArrayType, DoubleType)
        from processing.fixtures import rows
        from storage.gold import Gold, coverage_rows
        from storage.normalize import normalize
        end = datetime.fromisoformat(kit.WINDOW_END)
        now = datetime.now(timezone.utc)
        sources, frames_rows = [], {d: [] for d in kit.DATASETS}
        for dataset in kit.DATASETS:
            for feed in ('main', 'translingual'):
                version = f'{dataset}-{feed}'
                sources.append({'id': version, 'state': 'REGISTERED', 'registered_at': now.isoformat(),
                                'source': {'dataset': dataset, 'feed': feed, 'slot': kit.SLOT}})
                if feed != 'main':
                    continue
                manifest = {'dataset': dataset, 'feed': feed, 'file_version_id': version, 'file_id': version,
                            'object_uri': 's3://fixture/' + version, 'sha256': '0' * 64, 'zip_member': 'source.CSV'}
                for number, raw in enumerate(rows(dataset, kit.SLOT, count=kit.COUNTS[dataset], theme='X', prefix='a1qkey'), 1):
                    row = normalize(raw, manifest, number, now)
                    self.assertIsNone(row['rejection_reason'])
                    frames_rows[dataset].append({**row, 'status': 'VALID'})
        fields = [('observed_at', TimestampType()), ('status', StringType()), ('event_id', LongType()),
                  ('collection_id', LongType()), ('document_identifier', StringType()), ('source_name', StringType()),
                  ('themes', ArrayType(StringType())), ('persons', ArrayType(StringType())),
                  ('organizations', ArrayType(StringType())), ('action_country', StringType()),
                  ('event_root_code', StringType()), ('event_base_code', StringType()), ('event_code', StringType()),
                  ('action_latitude', DoubleType()), ('action_longitude', DoubleType())]
        schema = StructType([StructField(n, t, True) for n, t in fields])
        with tempfile.TemporaryDirectory(prefix='a1-kit-m05-') as scratch:
            spark = (SparkSession.builder.master('local[1]').appName('a1-kit-m05')
                     .config('spark.ui.enabled', 'false').config('spark.sql.shuffle.partitions', '1')
                     .config('spark.sql.session.timeZone', 'UTC').config('spark.local.dir', scratch)
                     .config('spark.driver.memory', '512m').getOrCreate())
            try:
                frames = {d: spark.createDataFrame([{n: r.get(n) for n, _ in fields} for r in values], schema)
                          for d, values in frames_rows.items()}
                frames['quarantine'] = spark.createDataFrame([], schema)
                all_ends = sorted({end - timedelta(days=k) for k in range(29)})
                coverage = coverage_rows(all_ends, now, sources, {s['id'] for s in sources})
                engine = object.__new__(Gold); engine.spark = spark
                outputs = engine.compute(frames, [end], now, 'kit-reference', coverage)
                want = kit.expected()
                windows = [r.asDict() for r in outputs['windows'].collect()
                           if r['window_end'].timestamp() == end.timestamp()]
                for width in (15, 60, 1440):
                    found = {f"{r['metric']}/{r['dimension_kind']}/{r['dimension']}": r for r in windows
                             if r['width_minutes'] == width}
                    for label, pair in want['windows'].items():
                        self.assertEqual((found[label]['count'], found[label]['denominator']), tuple(pair), (label, width))
                    self.assertEqual(found['A05/concentration/ALL']['hhi'], want['hhi'])
                bursts = {r['width_minutes']: r for r in outputs['bursts'].collect()
                          if r['window_end'].timestamp() == end.timestamp()
                          and (r['dimension_kind'], r['dimension']) == ('theme', 'X')}
                for width, status in want['bursts'].items():
                    self.assertEqual((bursts[width]['eligibility'], bursts[width]['support']), (status, want['burst_support']), width)
            finally:
                spark.stop()

class SummaryTests(unittest.TestCase):
    def test_summary_requires_every_step_and_carries_no_secret_material(self):
        with tempfile.TemporaryDirectory() as tmp:
            fixture = Path(tmp) / 'public'; results = Path(tmp) / 'results'
            fixture.mkdir(); results.mkdir()
            plan = {'run_id': 'gdelt-a1s-test', 'expected_revision': 'r', 'application_artifact': 'a',
                    'silver_namespace': 's', 'gold_namespace': 'g', 'deviations': kit.DEVIATIONS, 'scope': 'x'}
            (fixture / 'fixture.json').write_text(json.dumps(plan))
            (results / 'setup.log').write_text(json.dumps({'setup': 'PASS'}) + '\n')
            for step in ('bootstrap', 'register'):
                (results / (step + '.json')).write_text(json.dumps({'step': step, 'result': 'PASS'}))
            (results / 'failure-write.json').write_text(json.dumps({'step': 'write', 'result': 'FAIL', 'error_type': 'AssertionError'}))
            summary = kit.summarize(results, fixture)
            self.assertEqual(summary['result'], 'FAIL')
            self.assertEqual(summary['steps'], {'setup': 'PASS', 'bootstrap': 'PASS', 'register': 'PASS',
                                                'write': 'FAIL', 'verify': 'NOT_RUN'})
            self.assertEqual(summary['failures']['write']['error_type'], 'AssertionError')
            (results / 'failure-write.json').unlink()
            for step in ('write', 'verify'):
                (results / (step + '.json')).write_text(json.dumps({'step': step, 'result': 'PASS', 'identity': {'revision': 'r'}}))
            self.assertEqual(kit.summarize(results, fixture)['result'], 'PASS')
            self.assertTrue((results / 'result.json').is_file())


if __name__ == '__main__':
    unittest.main()
