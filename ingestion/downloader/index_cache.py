"""Verified incremental cache for GDELT's append-only master file lists (C1, 2026-12-09).

GDELT serves `masterfilelist*.txt` from Google Cloud Storage (observed `x-goog-*` headers,
ETag, `x-goog-hash` MD5/CRC32C, `accept-ranges: bytes`; conditional GET -> 304; tail range
-> 206). The lists only grow (about six lines per 15 minutes), yet discovery downloaded and
retained both full lists (~273 MB) on every poll. This cache keeps one verified copy per
list and fetches only appended bytes:

1. `Range: bytes=<cached length>-` with `If-None-Match: <cached ETag>`: unchanged -> 304
   (0 bytes); extended -> 206 with only the new tail.
2. The candidate (cached prefix + tail) must match the server's whole-object length and MD5
   (`x-goog-hash`), otherwise a full download replaces it; nothing unverified is used.
3. The cache file is replaced atomically. Each fetch returns provenance (URL, HTTP status,
   ETag, GCS generation, Last-Modified, length, server MD5, local SHA-256, downloaded and
   appended bytes) that the caller retains per run instead of a full copy.
4. One gzip snapshot per list per UTC day is kept for audit, pruned after `keep_days`.
"""
import base64
from datetime import datetime, timedelta, timezone
import gzip
import hashlib
import http.client
import json
import os
from pathlib import Path
import shutil
import tempfile
import time
import urllib.error
import urllib.request


def _header(headers, name, prefix=None):
    """Case-insensitive header; with `prefix`, the `prefix=` part of a (possibly repeated) `x-goog-hash`."""
    values = headers.get_all(name) if hasattr(headers, 'get_all') else [headers.get(name)]
    values = [v.strip() for v in values or [] if v]
    if prefix is None:
        return values[0] if values else None
    for value in values:
        for part in value.split(','):
            part = part.strip()
            if part.startswith(prefix + '='):
                return part[len(prefix) + 1:]
    return None


def _digests(path):
    md5, sha = hashlib.md5(), hashlib.sha256()
    with open(path, 'rb') as stream:
        while chunk := stream.read(1024 * 1024):
            md5.update(chunk);sha.update(chunk)
    return base64.b64encode(md5.digest()).decode(), sha.hexdigest()


class IndexCache:
    def __init__(self, root, *, opener=urllib.request.urlopen, timeout=60, keep_days=3, clock=None):
        if keep_days < 0:
            raise ValueError('keep_days must be nonnegative')
        self.root, self.opener, self.timeout, self.keep_days = Path(root), opener, timeout, keep_days
        self.clock = clock or (lambda: datetime.now(timezone.utc))

    def _paths(self, url):
        name = url.rstrip('/').rsplit('/', 1)[-1]
        directory = self.root / name
        return directory, directory / 'current.txt', directory / 'meta.json'

    def fetch(self, url):
        """Return (path to the verified current list, provenance dict)."""
        directory, current, meta_path = self._paths(url)
        directory.mkdir(parents=True, exist_ok=True)
        meta = json.loads(meta_path.read_text()) if meta_path.is_file() and current.is_file() else None
        if meta and current.stat().st_size != meta['length']:
            meta = None  # cache file and record disagree: never extend an unverified prefix
        began = time.monotonic()
        provenance = None
        if meta:
            provenance = self._incremental(url, current, meta)
        if provenance is None:
            provenance = self._full(url, current)
        provenance.update(url=url, fetched_at=self.clock().isoformat(), seconds=round(time.monotonic() - began, 3))
        meta_new = {k: provenance[k] for k in ('etag', 'generation', 'last_modified', 'length', 'md5', 'sha256')}
        tmp = meta_path.with_suffix('.tmp');tmp.write_text(json.dumps(meta_new, sort_keys=True));os.replace(tmp, meta_path)
        provenance['retained_bytes'] = current.stat().st_size + self._snapshot(directory, current)
        return current, provenance

    def _request(self, url, headers):
        return self.opener(urllib.request.Request(url, headers=headers), timeout=self.timeout)

    def _incremental(self, url, current, meta):
        headers = {'Range': f"bytes={meta['length']}-"}
        if meta.get('etag'):
            headers['If-None-Match'] = meta['etag']
        try:
            response = self._request(url, headers)
        except urllib.error.HTTPError as exc:
            exc.close()
            if exc.code == 304:
                return {**meta, 'status': 304, 'mode': 'not-modified', 'downloaded_bytes': 0, 'appended_bytes': 0}
            return None  # 416 or anything else: rebuild from a full download
        except (OSError, http.client.HTTPException):
            return None
        with response:
            status = getattr(response, 'status', 200)
            if status != 206:
                return None  # range ignored: full download path verifies the whole object
            total = _header(response.headers, 'x-goog-stored-content-length')
            server_md5 = _header(response.headers, 'x-goog-hash', 'md5')
            if not total or not server_md5:
                return None
            fd, name = tempfile.mkstemp(dir=current.parent, prefix='.pending-')
            appended = 0
            try:
                with os.fdopen(fd, 'wb') as out, open(current, 'rb') as prefix:
                    shutil.copyfileobj(prefix, out, 1024 * 1024)
                    while chunk := response.read(1024 * 1024):
                        out.write(chunk);appended += len(chunk)
                    out.flush();os.fsync(out.fileno())
                md5, sha = _digests(name)
                if os.path.getsize(name) != int(total) or md5 != server_md5:
                    os.unlink(name)
                    return None  # the list was not a pure append: verify by full download
                os.replace(name, current)
            except BaseException:
                if os.path.exists(name):
                    os.unlink(name)
                raise
            return {'status': 206, 'mode': 'appended', 'etag': _header(response.headers, 'ETag'),
                    'generation': _header(response.headers, 'x-goog-generation'),
                    'last_modified': _header(response.headers, 'Last-Modified'), 'length': int(total),
                    'md5': md5, 'sha256': sha, 'downloaded_bytes': appended, 'appended_bytes': appended}

    def _full(self, url, current):
        fd, name = tempfile.mkstemp(dir=current.parent, prefix='.pending-')
        try:
            with self._request(url, {}) as response, os.fdopen(fd, 'wb') as out:
                status = getattr(response, 'status', 200)
                if status != 200:
                    raise OSError(f'Unexpected HTTP status {status} for {url}')
                total = 0
                while chunk := response.read(1024 * 1024):
                    out.write(chunk);total += len(chunk)
                out.flush();os.fsync(out.fileno())
                length = response.headers.get('Content-Length')
                if length is not None and total != int(length):
                    raise OSError('Incomplete HTTP response')
                server_md5 = _header(response.headers, 'x-goog-hash', 'md5')
                etag, generation = _header(response.headers, 'ETag'), _header(response.headers, 'x-goog-generation')
                modified = _header(response.headers, 'Last-Modified')
            md5, sha = _digests(name)
            if server_md5 and md5 != server_md5:
                raise OSError('Master list MD5 differs from the server hash')
            os.replace(name, current)
        except BaseException:
            if os.path.exists(name):
                os.unlink(name)
            raise
        return {'status': 200, 'mode': 'full', 'etag': etag, 'generation': generation, 'last_modified': modified,
                'length': total, 'md5': md5, 'sha256': sha, 'downloaded_bytes': total, 'appended_bytes': None,
                'server_md5_verified': bool(server_md5)}

    def _snapshot(self, directory, current):
        """One gzip copy per UTC day for audit; prune days beyond keep_days. Returns bytes kept."""
        snapshots = directory / 'snapshots';snapshots.mkdir(exist_ok=True)
        today = self.clock().date()
        target = snapshots / f'{today.isoformat()}.txt.gz'
        if not target.exists() and self.keep_days > 0:
            fd, name = tempfile.mkstemp(dir=snapshots, prefix='.pending-')
            with os.fdopen(fd, 'wb') as raw, gzip.GzipFile(fileobj=raw, mode='wb', mtime=0) as out, open(current, 'rb') as source:
                shutil.copyfileobj(source, out, 1024 * 1024)
            os.replace(name, target)
        cutoff = today - timedelta(days=self.keep_days)
        kept = 0
        for path in snapshots.glob('*.txt.gz'):
            try:
                day = datetime.strptime(path.name[:10], '%Y-%m-%d').date()
            except ValueError:
                continue
            if day <= cutoff:
                path.unlink()
            else:
                kept += path.stat().st_size
        return kept
