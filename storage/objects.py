"""Object operations for s3:// (SeaweedFS/S3) and gs:// (Google Cloud Storage, C1 hybrid Bronze).

One `Objects` instance serves both schemes with identical contracts: create-only with
reuse of matching bytes, SHA-256/size verification, bounded disk-spooled download.
GCS uses Application Default Credentials only (Workload Identity in GKE, or the
emulator via STORAGE_EMULATOR_HOST); no key file or embedded credential is read.

Local Bronze (`Settings.local_bronze_root`, `M04_LOCAL_BRONZE_ROOT`): a read-only directory mirroring GCS Bronze as
<root>/<bucket>/<key> for gs:// URIs only, for local Silver processing and verification on real registered Bronze. The same URIs,
SHA-256/size verification and size limit apply; nothing is written and no client or credential is created.
"""
from contextlib import contextmanager
import hashlib
import os
import tempfile
from pathlib import Path
from urllib.parse import urlsplit


def location(uri, scheme='s3'):
    parsed = urlsplit(uri)
    if parsed.scheme != scheme or not parsed.netloc or not parsed.path.lstrip('/'):
        raise ValueError(f'Expected {scheme}://bucket/key')
    return parsed.netloc, parsed.path.lstrip('/')


def is_gcs(uri):
    return urlsplit(uri).scheme == 'gs'


class GcsStore:
    """Native google-cloud-storage client with the same contracts as the S3 path."""

    def __init__(self, settings, client=None):
        self.settings = settings
        if client is None:
            from google.cloud import storage
            if os.environ.get('STORAGE_EMULATOR_HOST'):
                from google.auth.credentials import AnonymousCredentials
                client = storage.Client(project=settings.gcs_project or 'local-emulator', credentials=AnonymousCredentials())
            else:
                client = storage.Client(project=settings.gcs_project or None)  # ADC: Workload Identity in GKE
        self.client = client

    def _blob(self, uri):
        bucket, key = location(uri, 'gs')
        return self.client.bucket(bucket).blob(key)

    def head(self, uri):
        blob = self._blob(uri)
        blob.reload()
        return {'ContentLength': blob.size, 'Metadata': dict(blob.metadata or {}), 'Generation': blob.generation,
                'MD5': blob.md5_hash, 'CRC32C': blob.crc32c}

    def read(self, uri):
        return self._blob(uri).download_as_bytes(checksum='md5')

    def _stream(self, uri, sink, limit=None):
        """Stream 1 MiB chunks into `sink`; never holds a whole archive in memory. Returns bytes read.

        Integrity is the caller's SHA-256 against the manifest (as on the S3 path).
        """
        total = 0
        with self._blob(uri).open('rb', chunk_size=1048576) as reader:
            for chunk in iter(lambda: reader.read(1048576), b''):
                total += len(chunk)
                if limit is not None and total > limit:
                    raise ValueError('Remote archive longer than manifest')
                sink(chunk)
        return total

    def verify(self, uri, expected_sha, expected_size):
        checksum = hashlib.sha256()
        size = self._stream(uri, checksum.update)
        if size != expected_size or checksum.hexdigest() != expected_sha:
            raise ValueError('Remote object checksum/size mismatch')

    def create(self, uri, body, expected_sha, size):
        """Create-only (if_generation_match=0, enforced by GCS); reuse matching bytes; reject conflicts."""
        from google.api_core.exceptions import NotFound, PreconditionFailed
        try:
            self.verify(uri, expected_sha, size)
        except NotFound:
            pass
        else:
            return
        blob = self._blob(uri)
        blob.metadata = {'sha256': expected_sha}
        data = body if isinstance(body, (bytes, bytearray)) else body.read()
        if len(data) != size:
            raise ValueError('Upload body size differs from the declared size')
        try:
            blob.upload_from_string(bytes(data), if_generation_match=0, checksum='md5')
        except PreconditionFailed:
            pass  # created concurrently: the read-back below decides reuse or conflict
        self.verify(uri, expected_sha, size)


class Objects:
    def __init__(self, settings, client=None, *, role=None):
        self.settings = settings
        self.local = Path(settings.local_bronze_root).resolve() if getattr(settings, 'local_bronze_root', '') else None
        if self.local is not None:
            if not self.local.is_dir():
                raise ValueError('Local Bronze root is not a directory')
            self.client = None
            return
        if client is None:
            import boto3
            from botocore.config import Config
            credentials = {}
            if role is not None:
                if role not in ('ADMIN', 'BRONZE', 'OWNER', 'WORKER', 'READER'):
                    raise ValueError('Unknown object-storage role')
                access = os.environ.get(f'M04_{role}_ACCESS_KEY')
                secret = os.environ.get(f'M04_{role}_SECRET_KEY')
                if not access or not secret:
                    raise ValueError(f'M04_{role}_ACCESS_KEY and M04_{role}_SECRET_KEY are required; no identity fallback')
                credentials = {'aws_access_key_id': access, 'aws_secret_access_key': secret,
                               'aws_session_token': os.environ.get(f'M04_{role}_SESSION_TOKEN') or None}
            client = boto3.client('s3', endpoint_url=settings.endpoint,
                                  region_name=settings.region,
                                  config=Config(s3={'addressing_style': 'path'},
                                                retries={'max_attempts': 3, 'mode': 'standard'}),
                                  **credentials)
        self.client = client

    @property
    def gcs(self):
        if getattr(self, '_gcs', None) is None:
            self._gcs = GcsStore(self.settings)
        return self._gcs

    def _local_path(self, uri):
        """<root>/<bucket>/<key> for a gs:// object URI only (GCS is the Bronze target, ADR-005); never outside the
        root. Any other scheme is refused, not mapped."""
        if not is_gcs(uri):
            raise ValueError('Local Bronze maps gs:// URIs only')
        bucket, key = location(uri, 'gs')
        path = (self.local / bucket / key).resolve()
        if self.local not in path.parents:
            raise ValueError('Object key escapes the local Bronze root')
        return path

    def _local_verify(self, path, checksum, size):
        if not path.is_file():
            raise ValueError('Local Bronze object is missing')
        actual, length = hashlib.sha256(), 0
        with open(path, 'rb') as f:
            for chunk in iter(lambda: f.read(1048576), b''):
                length += len(chunk)
                if length > size:
                    raise ValueError('Local archive longer than manifest')
                actual.update(chunk)
        if length != size or actual.hexdigest() != checksum:
            raise ValueError('Local Bronze does not match manifest')

    def head(self, uri):
        if self.local is not None:
            path = self._local_path(uri)
            return {'ContentLength': path.stat().st_size, 'Metadata': {}}
        if is_gcs(uri):
            return self.gcs.head(uri)
        bucket, key = location(uri)
        return self.client.head_object(Bucket=bucket, Key=key)

    def read(self, uri):
        if self.local is not None:
            return self._local_path(uri).read_bytes()
        if is_gcs(uri):
            return self.gcs.read(uri)
        bucket, key = location(uri)
        response = self.client.get_object(Bucket=bucket, Key=key)
        try:
            return response['Body'].read()
        finally:
            response['Body'].close()

    def verify(self, uri, expected_sha, expected_size):
        if self.local is not None:
            return self._local_verify(self._local_path(uri), expected_sha, expected_size)
        if is_gcs(uri):
            return self.gcs.verify(uri, expected_sha, expected_size)
        bucket, key = location(uri)
        response = self.client.get_object(Bucket=bucket, Key=key)
        checksum, size = hashlib.sha256(), 0
        try:
            for chunk in iter(lambda: response['Body'].read(1048576), b''):
                checksum.update(chunk)
                size += len(chunk)
        finally:
            response['Body'].close()
        if size != expected_size or checksum.hexdigest() != expected_sha:
            raise ValueError('Remote object checksum/size mismatch')

    def create(self, uri, body, expected_sha, size):
        """Application append-only convention; reuse matching bytes, reject conflicts.

        Normal acquisition/batch writers already serialize their logical keys in SQL.
        GET-before-PUT is not a storage security boundary or a concurrency guarantee.
        Retain the supported conditional request as an additional accidental-write guard.
        """
        if self.local is not None:
            raise ValueError('Local Bronze is read-only')
        if is_gcs(uri):
            return self.gcs.create(uri, body, expected_sha, size)
        try:
            self.verify(uri, expected_sha, size)
        except Exception as exc:
            code = str(getattr(exc, 'response', {}).get('Error', {}).get('Code', ''))
            if code not in ('NoSuchKey', 'NotFound', '404'):
                raise
        else:
            return
        bucket, key = location(uri)
        try:
            self.client.put_object(Bucket=bucket, Key=key, Body=body, ContentLength=size,
                                   IfNoneMatch='*', Metadata={'sha256': expected_sha})
        except Exception as exc:
            code = getattr(exc, 'response', {}).get('Error', {}).get('Code')
            if code not in ('PreconditionFailed', '412'):
                # Unknown upload result must be reconciled by the next invocation.
                raise
        self.verify(uri, expected_sha, size)

    @contextmanager
    def download(self, uri, checksum, size):
        """Bounded disk spool, not an in-memory ZIP or a /tmp assumption."""
        if size > self.settings.max_archive_bytes:
            raise ValueError('Archive exceeds configured compressed-byte limit')
        if self.local is not None:
            path = self._local_path(uri)
            self._local_verify(path, checksum, size)
            yield str(path)
            return
        if is_gcs(uri):
            with tempfile.NamedTemporaryFile(dir=self.settings.scratch_path(), suffix='.zip') as f:
                actual = hashlib.sha256()
                def sink(data):
                    actual.update(data);f.write(data)
                length = self.gcs._stream(uri, sink, limit=size)
                f.flush()
                if length != size or actual.hexdigest() != checksum:
                    raise ValueError('Downloaded Bronze does not match manifest')
                yield f.name
            return
        bucket, key = location(uri)
        response = self.client.get_object(Bucket=bucket, Key=key)
        with tempfile.NamedTemporaryFile(dir=self.settings.scratch_path(), suffix='.zip') as f:
            actual, length = hashlib.sha256(), 0
            try:
                for chunk in iter(lambda: response['Body'].read(1048576), b''):
                    length += len(chunk)
                    if length > size:
                        raise ValueError('Remote archive longer than manifest')
                    actual.update(chunk)
                    f.write(chunk)
            finally:
                response['Body'].close()
            f.flush()
            if length != size or actual.hexdigest() != checksum:
                raise ValueError('Downloaded Bronze does not match manifest')
            yield f.name
