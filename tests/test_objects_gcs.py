"""C1: GCS Bronze backend (native client) with the same create-only/checksum contracts as S3."""
import hashlib
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
import unittest
from unittest.mock import patch

from storage.config import Settings
from storage.objects import GcsStore, Objects

EMULATOR = 'fsouza/fake-gcs-server:1.52.2@sha256:d47b4cf8b87006cab8fbbecfa5f06a2a3c5722e464abddc0d107729663d40ec4'


class RoutingTests(unittest.TestCase):
    def test_scheme_routes_to_backend(self):
        calls = []

        class S3:
            def get_object(self, Bucket, Key):
                calls.append(('s3', Bucket, Key));raise RuntimeError('s3 path')

        class Gcs:
            def read(self, uri):
                calls.append(('gs', uri));return b'x'
        o = Objects(Settings(), client=S3());o._gcs = Gcs()
        self.assertEqual(o.read('gs://bronze/a/b.zip'), b'x')
        with self.assertRaisesRegex(RuntimeError, 's3 path'):
            o.read('s3://curated/k')
        self.assertEqual(calls, [('gs', 'gs://bronze/a/b.zip'), ('s3', 'curated', 'k')])

    def test_bronze_scheme_and_uri(self):
        self.assertEqual(Settings().bronze_uri('bronze/x.zip'), 's3://gdelt-bronze/bronze/x.zip')
        self.assertEqual(Settings(bronze_scheme='gs', bronze_bucket='b').bronze_uri('manifests/m.json'), 'gs://b/manifests/m.json')
        with self.assertRaisesRegex(ValueError, 'Bronze scheme'):
            Settings(bronze_scheme='file')
        with patch.dict(os.environ, {'M04_BRONZE_SCHEME': 'gs', 'M04_GCS_PROJECT': 'p'}):
            s = Settings.environment();self.assertEqual((s.bronze_scheme, s.gcs_project), ('gs', 'p'))

    def test_client_uses_application_default_credentials_only(self):
        seen = {}

        class Client:
            def __init__(self, **kw):
                seen.update(kw)
        import google.cloud.storage as storage
        with patch.object(storage, 'Client', Client), patch.dict(os.environ, {}, clear=False):
            os.environ.pop('STORAGE_EMULATOR_HOST', None)
            GcsStore(Settings(gcs_project='proj'))
        self.assertEqual(seen, {'project': 'proj'})  # no credentials/key file argument: ADC (Workload Identity)


class ConcurrentCreateTests(unittest.TestCase):
    """Another writer creates the key between our existence check and our create-only upload (HTTP 412)."""
    def store(self, existing_after_race):
        from google.api_core.exceptions import NotFound, PreconditionFailed
        state = {'stored': None, 'uploads': []}

        class Blob:
            metadata = None
            def open(self, mode, chunk_size=None):
                import io
                if state['stored'] is None:
                    raise NotFound('absent')
                return io.BytesIO(state['stored'])
            def upload_from_string(self, data, if_generation_match=None, checksum=None):
                state['uploads'].append(if_generation_match)
                state['stored'] = existing_after_race  # the racing writer won
                raise PreconditionFailed('exists')

        class Bucket:
            def blob(self, key): return Blob()

        class Client:
            def bucket(self, name): return Bucket()
        return GcsStore(Settings(), client=Client()), state

    def test_race_with_identical_bytes_is_reuse(self):
        data = b'same';store, state = self.store(b'same')
        store.create('gs://b/k', data, hashlib.sha256(data).hexdigest(), len(data))
        self.assertEqual(state['uploads'], [0])  # create-only precondition was requested

    def test_race_with_different_bytes_is_refused(self):
        data = b'mine';store, state = self.store(b'theirs')
        with self.assertRaisesRegex(ValueError, 'checksum/size mismatch'):
            store.create('gs://b/k', data, hashlib.sha256(data).hexdigest(), len(data))


def free_port():
    with socket.socket() as s:
        s.bind(('127.0.0.1', 0));return s.getsockname()[1]


@unittest.skipUnless(os.environ.get('RUN_GCS_EMULATOR') == '1', 'opt-in: needs Docker and the pinned fake-gcs-server image')
class EmulatorTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.port = free_port();cls.name = f'gcs-emu-{os.getpid()}'
        subprocess.run(['docker', 'run', '-d', '--name', cls.name, '-p', f'127.0.0.1:{cls.port}:4443', EMULATOR,
                        '-scheme', 'http', '-port', '4443', '-public-host', f'127.0.0.1:{cls.port}'], check=True, capture_output=True)
        cls.env = patch.dict(os.environ, {'STORAGE_EMULATOR_HOST': f'http://127.0.0.1:{cls.port}'});cls.env.start()
        cls.tmp = tempfile.TemporaryDirectory()
        cls.settings = Settings(bronze_scheme='gs', bronze_bucket='bronze-test', gcs_project='emu', scratch=cls.tmp.name)
        cls.store = GcsStore(cls.settings)
        for _ in range(60):
            try:
                cls.store.client.create_bucket('bronze-test');break
            except Exception:
                time.sleep(1)

    @classmethod
    def tearDownClass(cls):
        cls.env.stop();cls.tmp.cleanup()
        subprocess.run(['docker', 'rm', '-f', cls.name], capture_output=True)

    def objects(self):
        o = Objects(self.settings, client=object());o._gcs = self.store
        return o

    def test_create_only_reuse_and_conflict(self):
        o, data = self.objects(), b'archive-bytes' * 1000
        sha = hashlib.sha256(data).hexdigest();uri = 'gs://bronze-test/bronze/events/main/a.zip'
        o.create(uri, data, sha, len(data))
        head = o.head(uri);self.assertEqual((head['ContentLength'], head['Metadata']['sha256']), (len(data), sha))
        o.create(uri, data, sha, len(data))  # identical retry reuses the object
        self.assertEqual(o.head(uri)['Generation'], head['Generation'])
        other = b'different'
        with self.assertRaisesRegex(ValueError, 'checksum/size mismatch'):
            o.create(uri, other, hashlib.sha256(other).hexdigest(), len(other))
        self.assertEqual(o.read(uri), data)  # the original bytes are untouched
        with self.assertRaisesRegex(ValueError, 'checksum/size mismatch'):
            o.verify(uri, 'f' * 64, len(data))

    def test_download_spools_and_bounds_size(self):
        o, data = self.objects(), os.urandom(3 * 1048576 + 17)
        sha = hashlib.sha256(data).hexdigest();uri = 'gs://bronze-test/bronze/gkg/main/b.zip'
        o.create(uri, data, sha, len(data))
        with o.download(uri, sha, len(data)) as path:
            self.assertEqual(Path(path).read_bytes(), data)
        with self.assertRaisesRegex(ValueError, 'longer than manifest'):
            with o.download(uri, sha, len(data) - 1):
                pass


if __name__ == '__main__':
    unittest.main()
