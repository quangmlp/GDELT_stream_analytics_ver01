"""Portable ordinary S3 operations. No vendor catalog or on-disk assumptions."""
from contextlib import contextmanager
import hashlib
import os
import tempfile
from urllib.parse import urlsplit


def location(uri):
    parsed = urlsplit(uri)
    if parsed.scheme != 's3' or not parsed.netloc or not parsed.path.lstrip('/'):
        raise ValueError('Expected s3://bucket/key')
    return parsed.netloc, parsed.path.lstrip('/')


class Objects:
    def __init__(self, settings, client=None, *, role=None):
        self.settings = settings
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

    def head(self, uri):
        bucket, key = location(uri)
        return self.client.head_object(Bucket=bucket, Key=key)

    def read(self, uri):
        bucket, key = location(uri)
        response = self.client.get_object(Bucket=bucket, Key=key)
        try:
            return response['Body'].read()
        finally:
            response['Body'].close()

    def verify(self, uri, expected_sha, expected_size):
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
