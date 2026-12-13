"""Offline tests for deployment/live_checks/gcs_smoke.py through the real Objects/GcsStore classes."""
import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout

from google.api_core.exceptions import Forbidden, NotFound, PreconditionFailed

from deployment.live_checks import gcs_smoke
from storage.config import Settings
from storage.objects import GcsStore, Objects


class FakeBucketState:
    def __init__(self):
        self.objects, self.generation = {}, 100


class FakeBlob:
    """google.cloud.storage.Blob subset used by GcsStore, with IAM, preconditions and retention."""

    def __init__(self, state, grants, name, overwrite_ok=False):
        self.state, self.grants, self.name, self.overwrite_ok = state, grants, name, overwrite_ok
        self.metadata = None

    def _get(self):
        if 'get' not in self.grants:
            raise Forbidden('no get')
        if self.name not in self.state.objects:
            raise NotFound('missing')
        return self.state.objects[self.name]

    def reload(self):
        o = self._get()
        self.size, self.generation, self.metadata = len(o['data']), o['generation'], o['metadata']
        self.md5_hash = self.crc32c = 'x'

    def download_as_bytes(self, checksum=None):
        return self._get()['data']

    def open(self, mode, chunk_size=None):
        return io.BytesIO(self._get()['data'])

    def upload_from_string(self, data, if_generation_match=None, checksum=None):
        if 'create' not in self.grants:
            raise Forbidden('no create')
        if self.name in self.state.objects:
            if if_generation_match == 0:
                raise PreconditionFailed('exists')
            if not self.overwrite_ok:
                raise Forbidden('overwrite needs delete permission (and retention forbids it)')
        self.state.generation += 1
        self.state.objects[self.name] = {'data': bytes(data), 'generation': self.state.generation, 'metadata': dict(self.metadata or {})}


class FakeClient:
    def __init__(self, state, grants, overwrite_ok=False):
        self.state, self.grants, self.overwrite_ok = state, grants, overwrite_ok

    def bucket(self, name):
        client = self

        class Bucket:
            def blob(self, key):
                return FakeBlob(client.state, client.grants, f'{name}/{key}', client.overwrite_ok)
        return Bucket()


def objects_for(state, grants, scratch, overwrite_ok=False):
    settings = Settings(bronze_scheme='gs', bronze_bucket='bronze-test', scratch=scratch)
    o = Objects(settings, client=object())
    o._gcs = GcsStore(settings, client=FakeClient(state, grants, overwrite_ok))
    return o, settings


def run(role, objects, settings, *args):
    out = io.StringIO()
    with redirect_stdout(out):
        code = gcs_smoke.main([role, *args], objects=objects, settings=settings)
    return code, [json.loads(l) for l in out.getvalue().splitlines()]


class SmokeTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.state = FakeBucketState()

    def test_writer_then_reader_pass_with_least_privilege(self):
        o, s = objects_for(self.state, {'create', 'get'}, self.tmp.name)
        code, out = run('writer', o, s, '--run', 'r1')
        self.assertEqual(code, 0, out)
        self.assertEqual(list(self.state.objects), ['bronze-test/smoke/r1/object.bin'])
        handoff = next(x for x in out if x.get('info') == 'reader_input')
        self.assertEqual(handoff['uri'], 'gs://bronze-test/smoke/r1/object.bin')
        o, s = objects_for(self.state, {'get'}, self.tmp.name)
        code, out = run('reader', o, s, '--uri', handoff['uri'], '--sha256', handoff['sha256'], '--size', str(handoff['size']))
        self.assertEqual(code, 0, out)
        self.assertEqual(len(self.state.objects), 1)  # the reader created nothing

    def test_failures_are_detected(self):
        o, s = objects_for(self.state, {'create', 'get'}, self.tmp.name, overwrite_ok=True)
        code, out = run('writer', o, s, '--run', 'r2')
        self.assertEqual(code, 1)
        failed = {x['check'] for x in out if x.get('pass') is False}
        self.assertEqual(failed, {'unconditional_overwrite_refused', 'object_unchanged'})
        handoff = next(x for x in out if x.get('info') == 'reader_input')
        o, s = objects_for(self.state, {'create', 'get'}, self.tmp.name)  # a "reader" that can write
        code, out = run('reader', o, s, '--uri', handoff['uri'], '--sha256', handoff['sha256'], '--size', str(handoff['size']))
        self.assertEqual(code, 1)
        self.assertIn('create_refused', {x['check'] for x in out if x.get('pass') is False})

    def test_setup_failure_is_reported_not_raised(self):
        out = io.StringIO()
        with redirect_stdout(out):
            code = gcs_smoke.main(['writer', '--config', '/nonexistent/config.json'])
        self.assertEqual(code, 1)
        self.assertEqual(json.loads(out.getvalue())['stage'], 'setup')


if __name__ == '__main__':
    unittest.main()


class SmokeJobManifestTests(unittest.TestCase):
    def test_jobs_keep_identity_and_security_but_no_credentials(self):
        import sys
        from pathlib import Path
        sys.path.insert(0, str(Path(__file__).with_name('live')))
        import a9_smoke_jobs
        from test_bronze_store_deployment import with_store
        from deployment.kubernetes import render
        c = with_store()
        rendered = render(c)
        for role, template, account, component in (('writer', 'ingestion', 'gdelt-ingestion', 'gdelt-ingestion'),
                                                    ('reader', 'probe', 'gdelt-driver', 'driver')):
            with self.subTest(role):
                config, job = a9_smoke_jobs.smoke_job(c, role, [])
                self.assertEqual(config, next(i for i in rendered['foundation']['items'] if i['metadata']['name'] == 'gdelt-config'))
                spec, base = job['spec']['template']['spec'], rendered['jobs'][template]['spec']['template']['spec']
                self.assertEqual(spec['serviceAccountName'], account)
                self.assertIs(spec['automountServiceAccountToken'], False)
                self.assertEqual(job['spec']['template']['metadata']['labels']['app.kubernetes.io/component'], component)
                self.assertEqual(spec['containers'][0]['securityContext'], base['containers'][0]['securityContext'])
                self.assertEqual(spec['containers'][0]['image'], base['containers'][0]['image'])
                self.assertEqual(spec['containers'][0]['env'], base['containers'][0]['env'])
                kinds = {k for v in spec['volumes'] for k in v if k != 'name'}
                self.assertEqual(kinds, {'configMap', 'emptyDir'})  # no Secret, no PVC
                self.assertEqual(spec['containers'][0]['command'][:4], ['python', '-m', 'deployment.live_checks.gcs_smoke', role])


class SmokeExtraManifestTests(unittest.TestCase):
    def test_extra_jobs_identity_and_no_credentials(self):
        import sys
        from pathlib import Path
        sys.path.insert(0, str(Path(__file__).with_name('live')))
        import a9_smoke_jobs
        from test_bronze_store_deployment import with_store
        c = with_store()
        for role, account, component in (('writer', 'gdelt-ingestion', 'gdelt-ingestion'), ('reader', 'gdelt-driver', 'driver'),
                                          ('unbound', 'gdelt-smoke-unbound', 'driver')):
            with self.subTest(role):
                items = a9_smoke_jobs.extra_objects(c, role, ['--uri', 'gs://b/smoke/x', '--sha256', 's', '--size', '1', '--email', 'e'])
                job = items[-1]
                spec = job['spec']['template']['spec']
                self.assertEqual(spec['serviceAccountName'], account)
                self.assertIs(spec['automountServiceAccountToken'], False)
                self.assertEqual(job['spec']['template']['metadata']['labels']['app.kubernetes.io/component'], component)
                self.assertEqual({k for v in spec['volumes'] for k in v if k != 'name'}, {'configMap', 'emptyDir'})
                sas = [i for i in items if i['kind'] == 'ServiceAccount']
                self.assertEqual(len(sas), 1 if role == 'unbound' else 0)
                if sas:
                    self.assertNotIn('annotations', sas[0]['metadata'])
