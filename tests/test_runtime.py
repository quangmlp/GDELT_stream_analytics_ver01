"""CLI subprocess boundary, runtime artifacts, logging and legacy-layout compatibility."""
import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
import zipfile

from ingestion.config import RuntimePaths, REPOSITORY_ROOT
from ingestion.coordinator import run
from ingestion.downloader.fixtures import fixture_client
from test_ingestion import Network, START, END


def write_fixtures(directory):
    directory.mkdir(parents=True, exist_ok=True)
    network = Network()
    entries = {'main': [], 'translingual': []}
    for source in network.sources:
        # Fixed ZIP timestamps make these fixed synthetic fixtures byte-reproducible.
        with zipfile.ZipFile(io.BytesIO(network.data[source.url])) as archive:
            raw = archive.read(archive.namelist()[0])
        output = io.BytesIO()
        member = zipfile.ZipInfo('source.CSV', date_time=(2026, 11, 6, 0, 0, 0))
        member.compress_type = zipfile.ZIP_DEFLATED
        with zipfile.ZipFile(output, 'w') as archive:
            archive.writestr(member, raw)
        data = output.getvalue()
        (directory / source.filename).write_bytes(data)
        entries[source.feed].append(f'{len(data)} {hashlib.md5(data).hexdigest()} {source.url}\n')
    for feed, rows in entries.items():
        (directory / ('masterfilelist.txt' if feed == 'main' else 'masterfilelist-translation.txt')).write_text(''.join(rows))


class RuntimeTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.base = Path(self.temp.name)

    def test_offline_cli_artifacts_and_logs(self):
        base = Path(os.environ.get('INGESTION_ARTIFACT_ROOT', self.base))
        base.mkdir(parents=True, exist_ok=True)
        fixture = base / 'fixtures'
        write_fixtures(fixture)
        root = base / 'runtime'
        bronze, parsed, manifests, logs = (base / name for name in ('raw', 'parsed', 'metadata', 'logs'))
        command = [sys.executable, '-m', 'ingestion', '--root', str(root),
                   '--bronze-dir', str(bronze), '--intermediate-dir', str(parsed),
                   '--manifest-dir', str(manifests), '--log-dir', str(logs),
                   '--fixture-dir', str(fixture), '--retries', '0']
        def execute(args):
            result = subprocess.run(command + args, cwd=REPOSITORY_ROOT, capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            return result
        result = execute(['historical', '--start', START.isoformat(), '--end', END.isoformat()])
        run_id = json.loads(result.stdout)['run_id']
        report_path = manifests / 'runs' / run_id / 'report.json'
        report = json.loads(report_path.read_text())
        self.assertEqual(report['rows'], {'total': 0, 'accepted': 0, 'rejected': 0})
        download_run_id = run_id
        parsed_result = execute(['reprocess'])
        run_id = json.loads(parsed_result.stdout)['run_id']
        report_path = manifests / 'runs' / run_id / 'report.json'
        parsed_report = json.loads(report_path.read_text())
        self.assertEqual(parsed_report['rows'], {'total':12,'accepted':6,'rejected':6})
        self.assertEqual(report['configuration']['transport'], 'fixture')
        self.assertEqual(report['configuration']['bronze'], str(bronze))
        self.assertEqual(report['state'], 'complete')
        self.assertEqual(report['source_counts']['downloaded_this_execution'], 6)
        self.assertGreaterEqual(report['duration_seconds'], 0)
        self.assertIn('Run start', result.stderr)
        hashes = {str(p): p.read_bytes() for p in bronze.rglob('*.zip')}
        outputs = {str(p): p.read_bytes() for p in parsed.rglob('*') if p.is_file()}
        self.assertEqual(len(hashes), 6)
        self.assertEqual(len(list(manifests.glob('sources/*/*/*/source.json'))), 6)
        self.assertFalse(list(bronze.rglob('*.json')))
        for item in parsed_report['items']:
            for key in ('bronze', 'registration', 'valid.jsonl', 'rejected.jsonl', 'summary.json'):
                self.assertTrue(Path(item['artifacts'][key]).is_file())
        log = (logs / 'runs' / f'{download_run_id}.log').read_text() + (logs / 'runs' / f'{run_id}.log').read_text()
        for text in ('Discovery range=', 'Download start', 'Download complete', 'validation passed',
                     'Bronze registered', 'Parse complete', 'row=2 reason=INVALID_UTF8', 'Run finished'):
            self.assertIn(text, log)
        self.assertNotIn('invalid\\xff', log)
        self.assertIn(run_id, (logs / 'ingestion.log').read_text())
        summary = (report_path.parent / 'summary.txt').read_text()
        self.assertIn('Status: complete', summary)
        self.assertIn('sha256:', summary)
        for mode in (['historical', '--start', START.isoformat(), '--end', END.isoformat()],
                     ['resume', run_id], ['reprocess'], ['summary', run_id]):
            execute(mode)
        self.assertEqual(hashes, {str(p): p.read_bytes() for p in bronze.rglob('*.zip')})
        self.assertEqual(outputs, {str(p): p.read_bytes() for p in parsed.rglob('*') if p.is_file()})
        details = subprocess.run(command + ['--details', 'summary', run_id], cwd=REPOSITORY_ROOT, capture_output=True, text=True)
        self.assertEqual(details.returncode, 0)
        self.assertIn('Run: ' + run_id, details.stdout)
        (base / 'verified-run.txt').write_text(f'{run_id}\n{report_path}\n')

    def test_legacy_registration_and_run_migration_preserves_bytes(self):
        fixture = self.base / 'fixtures'
        write_fixtures(fixture)
        paths = RuntimePaths.create(self.base / 'data')
        report = run(paths, fixture_client(fixture, retries=0), start=START, end=END)
        before = {str(p): p.read_bytes() for p in paths.bronze.rglob('*.zip')}
        for registration in paths.manifests.glob('sources/*/*/*/source.json'):
            metadata = json.loads(registration.read_text())
            source = metadata['source']
            legacy = paths.bronze / source['dataset'] / source['feed'] / source['slot'] / 'source.json'
            registration.rename(legacy)
        new_dir = paths.manifests / 'runs' / report['run_id']
        legacy_dir = paths.root / 'runs' / report['run_id']
        legacy_dir.parent.mkdir(parents=True)
        shutil.move(new_dir, legacy_dir)
        resumed = run(paths, fixture_client(fixture, retries=0), resume=report['run_id'])
        self.assertEqual(resumed['rows'], report['rows'])
        self.assertEqual(before, {str(p): p.read_bytes() for p in paths.bronze.rglob('*.zip')})
        self.assertEqual(len(list(paths.manifests.glob('sources/*/*/*/source.json'))), 6)
        self.assertTrue((new_dir / 'main-index.txt').exists())

    def test_repo_relative_defaults_and_configurable_paths(self):
        paths = RuntimePaths.create('example-runtime', bronze='example-bronze')
        self.assertEqual(paths.root, REPOSITORY_ROOT / 'example-runtime')
        self.assertEqual(paths.bronze, REPOSITORY_ROOT / 'example-bronze')
        # Library root-based logs keep tests/embedding isolated; CLI supplies logs/ingestion.
        self.assertEqual(paths.logs, paths.root / 'logs' / 'ingestion')
