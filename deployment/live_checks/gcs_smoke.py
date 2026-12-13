"""Application-level GCS Bronze smoke test (attempt 9; prepared, run only with owner approval after the image push).

Runs inside the attempt-9 application image and goes through the production path:
- `deployment.node.load` and the runtime identity check (packaged artifact = configured artifact);
- `deployment.node.configure` (environment, trust bundle, `M04_BRONZE_*` from `bronze_store`);
- `storage.config.Settings.environment()`, `storage.objects.Objects`;
- `GcsStore` with Application Default Credentials (Workload Identity on GKE). No key file is read.

Roles (one Job each; the writer runs first, the reader gets its handoff):
  writer  KSA gdelt-ingestion. Checks: create through Objects.create (create-only, MD5), head metadata, verify,
          read, bounded download, idempotent re-create (same generation), conflicting create refused and object
          unchanged, server-side ifGenerationMatch=0 refused (412), unconditional overwrite refused (403),
          wrong expected checksum refused.
  reader  KSA gdelt-driver. Checks: verify and bounded download of the writer's object; create refused (403).

Objects go under `smoke/<run>/` and stay under the bucket's 30-day retention.
Output is one JSON line per check plus a summary; exit 0 only if every check passes. No tokens are printed.
"""
import argparse
import hashlib
import json
import os
import sys
import time
from pathlib import Path


def _error(exc):
    return {'error_type': type(exc).__name__, 'code': getattr(exc, 'code', None)}


class Smoke:
    def __init__(self, objects, out=print):
        self.objects, self.out, self.results = objects, out, []

    def check(self, name, ok, **detail):
        self.results.append(bool(ok))
        self.out(json.dumps({'check': name, 'pass': bool(ok), **detail}, sort_keys=True, default=str))
        return ok

    def expect_error(self, name, func, accepted, **detail):
        try:
            func()
        except Exception as exc:  # the expected refusal is the check
            return self.check(name, any(isinstance(exc, a) for a in accepted), **_error(exc), **detail)
        return self.check(name, False, error_type=None, **detail)

    def downloaded(self, uri, sha, size):
        with self.objects.download(uri, sha, size) as path:
            return hashlib.sha256(Path(path).read_bytes()).hexdigest() == sha

    def writer(self, uri, data):
        from google.api_core.exceptions import Forbidden, PreconditionFailed
        sha, size = hashlib.sha256(data).hexdigest(), len(data)
        try:
            self.objects.create(uri, data, sha, size)
            created = True
        except Exception as exc:
            created = False
            self.check('create', False, **_error(exc))
        if created:
            self.check('create', True, uri=uri, sha256=sha, size=size)
        head = self.objects.head(uri) if created else {}
        generation = head.get('Generation')
        self.check('head_metadata', head.get('ContentLength') == size and head.get('Metadata', {}).get('sha256') == sha,
                   generation=generation)
        self.check('verify', self._ok(lambda: self.objects.verify(uri, sha, size)))
        self.check('read', self._ok(lambda: self.objects.read(uri) == data, value=True))
        self.check('bounded_download', self._ok(lambda: self.downloaded(uri, sha, size), value=True))
        self.check('idempotent_recreate_same_generation',
                   self._ok(lambda: self.objects.create(uri, data, sha, size)) and self.objects.head(uri).get('Generation') == generation)
        other = data[::-1] + b'conflict'
        self.expect_error('conflicting_create_refused', lambda: self.objects.create(uri, other, hashlib.sha256(other).hexdigest(), len(other)),
                          (ValueError,))
        blob = self.objects.gcs._blob(uri)
        self.expect_error('server_precondition_412', lambda: blob.upload_from_string(other, if_generation_match=0), (PreconditionFailed,))
        self.expect_error('unconditional_overwrite_refused', lambda: blob.upload_from_string(other), (Forbidden,))
        self.check('object_unchanged', self.objects.head(uri).get('Generation') == generation and self.objects.read(uri) == data)
        self.expect_error('wrong_expected_checksum_refused', lambda: self.objects.verify(uri, '0' * 64, size), (ValueError,))
        self.out(json.dumps({'info': 'reader_input', 'uri': uri, 'sha256': sha, 'size': size}))

    def reader(self, uri, sha, size):
        from google.api_core.exceptions import Forbidden
        self.check('verify', self._ok(lambda: self.objects.verify(uri, sha, size)))
        self.check('bounded_download', self._ok(lambda: self.downloaded(uri, sha, size), value=True))
        attempt = uri.rsplit('/', 1)[0] + '/reader-attempt.bin'
        body = b'reader must not write'
        self.expect_error('create_refused', lambda: self.objects.create(attempt, body, hashlib.sha256(body).hexdigest(), len(body)),
                          (Forbidden,))

    def _ok(self, func, value=None):
        try:
            result = func()
        except Exception as exc:
            self.out(json.dumps({'info': 'exception', **_error(exc)}))
            return False
        return result is True if value is True else True

    def summary(self):
        ok = bool(self.results) and all(self.results)
        self.out(json.dumps({'summary': 'PASS' if ok else 'FAIL', 'checks': len(self.results), 'failed': self.results.count(False)}))
        return ok


def production_objects(config_path, scratch):
    """The application's own configuration, identity check and storage abstraction."""
    from deployment.node import configure, load
    from deployment.runtime import verify as runtime_identity
    from storage.config import Settings
    from storage.objects import Objects
    c = load(config_path)
    if runtime_identity()['processing_artifact'] != c['application_artifact']:
        raise ValueError('Packaged artifact differs from deployment configuration')
    if not c.get('bronze_store'):
        raise ValueError('The smoke test needs a configuration with bronze_store')
    configure(c)
    os.environ['M04_SCRATCH'] = scratch
    settings = Settings.environment()
    if settings.bronze_scheme != 'gs':
        raise ValueError('Bronze scheme is not gs')
    return Objects(settings), settings


def main(argv=None, objects=None, settings=None):
    p = argparse.ArgumentParser(prog='gcs_smoke')
    p.add_argument('role', choices=('writer', 'reader'))
    p.add_argument('--config', default=os.environ.get('GDELT_CONFIG', '/run/gdelt-config/config.json'))
    p.add_argument('--scratch', default='/scratch')
    p.add_argument('--run', default=time.strftime('%Y%m%dT%H%M%SZ', time.gmtime()))
    p.add_argument('--uri')
    p.add_argument('--sha256')
    p.add_argument('--size', type=int)
    a = p.parse_args(argv)
    try:
        if objects is None:
            objects, settings = production_objects(a.config, a.scratch)
    except Exception as exc:
        print(json.dumps({'summary': 'FAIL', 'stage': 'setup', **_error(exc)}))
        return 1
    smoke = Smoke(objects)
    if a.role == 'writer':
        smoke.writer(settings.bronze_uri(f'smoke/{a.run}/object.bin'), os.urandom(131072) + a.run.encode())
    else:
        if not (a.uri and a.sha256 and a.size):
            p.error('reader needs --uri, --sha256 and --size from the writer output')
        smoke.reader(a.uri, a.sha256, a.size)
    return 0 if smoke.summary() else 1


if __name__ == '__main__':
    sys.exit(main())
