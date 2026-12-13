"""C1: landing archives are pruned only after verified Bronze registration, never losing provenance."""
from datetime import timedelta
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from test_ingestion import Network, START, END, zip_bytes
from ingestion.config import resolve_paths
from ingestion.downloader.sources import Source
from storage.bronze import archive_source, registrations
from deployment.supervisor import Supervisor, key, prune_landing


def registered_row(m):
    return {'id': 'v-' + m['sha256'][:12], 'file_id': m['file_id'], 'state': 'REGISTERED', 'sha256': m['sha256'], 'object_uri': 's3://b/' + m['archive'],
            'manifest_ref': {'sha256': 'm'}}


class LandingPruneTests(unittest.TestCase):
    def setUp(self):
        self.t = tempfile.TemporaryDirectory();self.addCleanup(self.t.cleanup)
        self.root = Path(self.t.name);self.paths = resolve_paths(self.root);self.net = Network()
        self.source = self.net.sources[0];self.client = self.net.client()
        self.metadata, status = archive_source(self.root, self.client, self.source)
        self.assertEqual(status, 'archived')
        self.archive = self.paths.bronze / self.source.key / self.metadata['archive']

    def test_pruned_registration_is_reused_without_download_or_file(self):
        freed = prune_landing(self.paths, self.metadata, registered_row(self.metadata))
        self.assertEqual(freed, self.metadata['compressed_size']);self.assertFalse(self.archive.exists())
        receipt = json.loads((self.paths.manifests / 'sources' / self.source.key / 'pruned.json').read_text())
        self.assertEqual((receipt['state'], receipt['sha256']), ('REGISTERED', self.metadata['sha256']))
        calls = len(self.net.calls)
        metadata, status = archive_source(self.root, self.client, self.source)
        self.assertEqual((status, metadata), ('archived', self.metadata))
        self.assertEqual(len(self.net.calls), calls)  # no re-download
        self.assertEqual(len(registrations(self.paths)), 1)  # provenance (source.json) retained

    def test_missing_landing_without_or_with_wrong_receipt_refuses(self):
        self.archive.unlink()
        with self.assertRaisesRegex(ValueError, 'without a verified Bronze receipt'):
            archive_source(self.root, self.client, self.source)
        (self.paths.manifests / 'sources' / self.source.key / 'pruned.json').write_text(json.dumps({'state': 'REGISTERED', 'sha256': 'other'}))
        with self.assertRaisesRegex(ValueError, 'does not match the registration'):
            archive_source(self.root, self.client, self.source)

    def test_upstream_change_after_pruning_is_still_a_conflict(self):
        prune_landing(self.paths, self.metadata, registered_row(self.metadata))
        changed = zip_bytes(b'changed\tupstream\r\n');self.net.data[self.source.url] = changed
        moved = Source(**{**self.metadata['source'], 'md5': hashlib.md5(changed).hexdigest(), 'size': len(changed)})
        metadata, status = archive_source(self.root, self.client, moved)
        self.assertEqual(status, 'conflict')

    def test_never_prunes_unregistered_or_mismatched_rows(self):
        for row in ({**registered_row(self.metadata), 'state': 'UPLOADING'}, {**registered_row(self.metadata), 'sha256': 'x'},
                    {**registered_row(self.metadata), 'object_uri': None}):
            self.assertEqual(prune_landing(self.paths, self.metadata, row), 0)
            self.assertTrue(self.archive.exists())


class SupervisorPruneTests(unittest.TestCase):
    def test_lookback_recheck_after_pruning_keeps_eligibility_without_downloads(self):
        from ingestion.coordinator import run as coordinator_run
        t = tempfile.TemporaryDirectory();self.addCleanup(t.cleanup)
        root = Path(t.name);paths = resolve_paths(root);net = Network()

        def promote(s):
            m = {key(x['source']): x for x in registrations(paths)}[key(s)]
            row = registered_row(m);prune_landing(paths, m, row);return row
        clock = {'now': START + timedelta(minutes=45)}
        sup = lambda: Supervisor(root, acquire=lambda a, b: coordinator_run(root, net.client(), start=a, end=b, operation='historical'),
                                 promote=promote, bronze_conflicts=lambda ids: {}, clock=lambda: clock['now'], sleep=lambda s: None,
                                 lookback=timedelta(minutes=30), delay=timedelta(minutes=30))
        first = sup().run(start='20261106000000', max_cycles=1)
        self.assertEqual(len(first['eligible']), 6)
        self.assertFalse(list(paths.bronze.rglob('*.zip')))  # every landing archive pruned
        archive_calls = len([u for u in net.calls if u.endswith('.zip')])
        clock['now'] += timedelta(minutes=15)
        second = sup().run(max_cycles=1)  # lookback re-checks the pruned slot
        self.assertEqual(second['eligible'], first['eligible'])
        self.assertFalse([k for k in second['backlog'] if k.endswith('20261106000000')])  # the pruned slot needs nothing
        self.assertTrue(all(v['reason'] == 'NOT_YET_LISTED' for v in second['backlog'].values()))  # only the next, unlisted slot
        self.assertEqual(len([u for u in net.calls if u.endswith('.zip')]), archive_calls)


if __name__ == '__main__':
    unittest.main()
