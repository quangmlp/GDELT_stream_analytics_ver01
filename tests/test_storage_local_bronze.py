"""Local read-only GCS Bronze (`Settings.local_bronze_root`): gs:// mapping, integrity, path safety, read-only.

Offline tests use synthetic files. The opt-in test (RUN_LOCAL_BRONZE=1, M04_TEST_BRONZE_INPUT=<dir with registered
`manifests/*.json` and `objects/<sha256>.zip`>) reads real registered Bronze archives through a hard-linked mirror and
normalizes every row with the production `archive_rows`.
"""
from dataclasses import replace
import hashlib
import json
import os
from pathlib import Path
import shutil
import tempfile
import unittest
import zipfile

from storage.config import Settings
from storage.objects import Objects


def mirror(root, uri, source):
    """Hard-link `source` at <root>/<bucket>/<key> for a gs:// URI (hard links stay inside the root)."""
    bucket, key = uri[len('gs://'):].split('/', 1)
    target = Path(root) / bucket / key
    target.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.link(source, target)
    except OSError:          # another filesystem: a copy also stays inside the root
        shutil.copyfile(source, target)
    return target


class LocalBronzeTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name) / 'bronze'
        self.root.mkdir()
        self.data = b'archive bytes'
        self.sha = hashlib.sha256(self.data).hexdigest()
        source = Path(self.tmp.name) / 'source.zip'
        source.write_bytes(self.data)
        self.uri = 'gs://bucket-a/bronze/events/main/date=2026-12-10/slot=20261210000000/' + self.sha + '.zip'
        mirror(self.root, self.uri, source)
        self.objects = Objects(replace(Settings(), local_bronze_root=str(self.root), scratch=self.tmp.name + '/scratch'),
                               role='OWNER')

    def tearDown(self):
        self.tmp.cleanup()

    def test_environment_setting(self):
        os.environ['M04_LOCAL_BRONZE_ROOT'] = str(self.root)
        try:
            self.assertEqual(Settings.environment().local_bronze_root, str(self.root))
        finally:
            del os.environ['M04_LOCAL_BRONZE_ROOT']

    def test_download_verifies_and_yields_the_local_object_without_credentials(self):
        for name in ('M04_OWNER_ACCESS_KEY', 'M04_OWNER_SECRET_KEY'):
            self.assertNotIn(name, os.environ)                      # no credential is needed
        self.assertIsNone(self.objects.client)
        with self.objects.download(self.uri, self.sha, len(self.data)) as path:
            self.assertEqual(Path(path).read_bytes(), self.data)
        self.objects.verify(self.uri, self.sha, len(self.data))
        self.assertEqual(self.objects.read(self.uri), self.data)

    def test_integrity_mismatches_fail_closed(self):
        for checksum, size, message in ((self.sha, len(self.data) + 1, 'does not match'), ('0' * 64, len(self.data), 'does not match'),
                                        (self.sha, len(self.data) - 1, 'longer than manifest')):
            with self.assertRaisesRegex(ValueError, message):
                with self.objects.download(self.uri, checksum, size):
                    pass
        with self.assertRaisesRegex(ValueError, 'missing'):
            with self.objects.download(self.uri.replace('.zip', 'x.zip'), self.sha, len(self.data)):
                pass
        with self.assertRaisesRegex(ValueError, 'compressed-byte limit'):
            with self.objects.download(self.uri, self.sha, 10**12):
                pass

    def test_only_gs_uris_inside_the_root(self):
        with self.assertRaisesRegex(ValueError, 'gs:// URIs only'):
            self.objects.read('s3://bucket-a/key')
        with self.assertRaisesRegex(ValueError, 'gs:// URIs only'):
            self.objects.read('file:///etc/passwd')
        with self.assertRaisesRegex(ValueError, 'escapes the local Bronze root'):
            self.objects.read('gs://bucket-a/../../outside')
        outside = Path(self.tmp.name) / 'outside.zip'
        outside.write_bytes(self.data)
        (self.root / 'bucket-a' / 'link.zip').symlink_to(outside)
        with self.assertRaisesRegex(ValueError, 'escapes the local Bronze root'):
            self.objects.read('gs://bucket-a/link.zip')

    def test_read_only(self):
        with self.assertRaisesRegex(ValueError, 'read-only'):
            self.objects.create('gs://bucket-a/new.zip', b'x', hashlib.sha256(b'x').hexdigest(), 1)

    def test_root_must_exist(self):
        with self.assertRaisesRegex(ValueError, 'not a directory'):
            Objects(replace(Settings(), local_bronze_root=str(self.root / 'absent')))


@unittest.skipUnless(os.environ.get('RUN_LOCAL_BRONZE') == '1' and os.environ.get('M04_TEST_BRONZE_INPUT'),
                     'Opt-in: real registered Bronze (M04_TEST_BRONZE_INPUT)')
class RealLocalBronzeTests(unittest.TestCase):
    def test_real_registered_archives_read_and_normalize(self):
        from datetime import datetime, timezone
        from storage.silver import archive_rows
        source = Path(os.environ['M04_TEST_BRONZE_INPUT'])
        manifests = [json.loads(p.read_text()) for p in sorted((source / 'manifests').glob('*.json'))]
        slot = sorted(m['source_slot_utc'] for m in manifests)[0]
        selected = [m for m in manifests if m['source_slot_utc'] == slot]
        self.assertEqual(len({m['dataset'] + m['feed'] for m in selected}), len(selected))
        with tempfile.TemporaryDirectory() as tmp:
            for m in selected:
                self.assertTrue(m['object_uri'].startswith('gs://'))
                mirror(Path(tmp) / 'bronze', m['object_uri'], source / 'objects' / (m['sha256'] + '.zip'))
            settings = replace(Settings(), local_bronze_root=str(Path(tmp) / 'bronze'), scratch=tmp + '/scratch')
            stamp = datetime(2026, 12, 10, tzinfo=timezone.utc)
            for m in selected:
                rows = list(archive_rows([m], settings, stamp))
                with zipfile.ZipFile(source / 'objects' / (m['sha256'] + '.zip')) as z:
                    lines = z.read(m['zip_member']).count(b'\n')
                self.assertEqual(len(rows), lines, m['source_filename'])
                self.assertEqual([r['row_number'] for r in rows], list(range(1, lines + 1)))   # deterministic order
                self.assertTrue(all(r['file_version_id'] == m['file_version_id'] and r['source_sha256'] == m['sha256']
                                    and r['source_uri'] == m['object_uri'] for r in rows))      # provenance
            tampered = dict(selected[0], sha256='0' * 64)
            with self.assertRaisesRegex(ValueError, 'does not match'):
                list(archive_rows([tampered], settings, stamp))


if __name__ == '__main__':
    unittest.main()
