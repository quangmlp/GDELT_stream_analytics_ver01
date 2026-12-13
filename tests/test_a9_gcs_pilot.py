"""Offline tests for the prepared attempt-9 Workload Identity / GCS pilot (tests/live)."""
import base64
import hashlib
import json
import sys
import unittest
import urllib.parse
from pathlib import Path

sys.path.insert(0, str(Path(__file__).with_name('live')))
import a9_gcs_pilot as pilot  # noqa: E402
import a9_pilot_manifests as manifests  # noqa: E402
from test_bronze_store_deployment import with_store  # noqa: E402
from deployment.kubernetes import render  # noqa: E402

WRITER = 'gdelt-bronze-writer@example-project.iam.gserviceaccount.com'
READER = 'gdelt-bronze-reader@example-project.iam.gserviceaccount.com'


class FakeGcs:
    """GCS JSON API semantics for objectCreator(+Viewer) / objectViewer, keyed by bearer token."""

    def __init__(self, identity, objects=None, *, overwrite_allowed=False, metadata=True, dns=('199.36.153.9',)):
        self.identity, self.objects, self.overwrite_allowed = identity, objects if objects is not None else {}, overwrite_allowed
        self.metadata, self.dns = metadata, list(dns)
        self.grants = {WRITER: {'create', 'get'}, READER: {'get'}}.get(identity, set())

    def connect(self, host, port, timeout=3):
        return 'open' if self.metadata else 'TimeoutError'

    def resolve(self, name):
        return self.dns

    def request(self, method, url, body=None, headers=None, timeout=20):
        headers = headers or {}
        if url.startswith(pilot.METADATA):
            if not self.metadata:
                raise TimeoutError('blocked')
            if url.endswith('email'):
                return 200, self.identity.encode()
            return 200, json.dumps({'access_token': 'tok-' + self.identity, 'expires_in': 3599}).encode()
        allowed = self.grants if headers.get('Authorization') == 'Bearer tok-' + self.identity else set()
        parsed = urllib.parse.urlparse(url)
        query = dict(urllib.parse.parse_qsl(parsed.query))
        if parsed.path.endswith('/iam'):
            return 403, b''
        if method == 'POST':
            if 'create' not in allowed:
                return 403, b''
            boundary = headers['Content-Type'].split('boundary=')[1].encode()
            parts = body.split(b'--' + boundary)
            meta = json.loads(parts[1].split(b'\r\n\r\n', 1)[1].rsplit(b'\r\n', 1)[0])
            data = parts[2].split(b'\r\n\r\n', 1)[1][:-2]
            if base64.b64encode(hashlib.md5(data).digest()).decode() != meta['md5Hash']:
                return 400, b''
            if meta['name'] in self.objects:
                if query.get('ifGenerationMatch') == '0':
                    return 412, b''
                if not self.overwrite_allowed:
                    return 403, b''
            self.objects[meta['name']] = data
            return 200, json.dumps({'name': meta['name'], 'md5Hash': meta['md5Hash']}).encode()
        if method == 'DELETE':
            return 403, b''
        if parsed.path.endswith('/o'):
            if 'get' not in allowed:
                return 403, b''
            items = [{'name': n} for n in self.objects if n.startswith(query.get('prefix', ''))]
            return 200, json.dumps({'items': items}).encode()
        name = urllib.parse.unquote(parsed.path.split('/o/', 1)[1])
        if 'get' not in allowed:
            return 403, b''
        return (200, self.objects[name]) if name in self.objects else (404, b'')


def run(role, http, *extra):
    lines = []
    argv = [role, '--bucket', 'b', *extra]
    original = pilot.Pilot  # drive main() for argument handling; capture output, skip sleeps
    ticks = iter(range(0, 10**6, 2))  # a fake clock: each read advances 2 s
    pilot.Pilot = lambda h, b: original(h, b, out=lines.append, clock=lambda: next(ticks), sleep=lambda s: None,
                                        token_file='/nonexistent')
    try:
        code = pilot.main(argv, http=http)
    finally:
        pilot.Pilot = original
    return code, [json.loads(l) for l in lines]


class PilotTests(unittest.TestCase):
    def test_full_sequence_passes_with_least_privilege(self):
        store = {}
        code, out = run('writer', FakeGcs(WRITER, store), '--email', WRITER, '--api-cidr', '199.36.153.8/30', '--run', 'r1')
        self.assertEqual(code, 0, out)
        handoff = next(o for o in out if o.get('info') == 'reader_input')
        self.assertEqual(list(store), ['pilot/r1/probe.bin'])  # the bad-checksum object was not created
        code, out = run('reader', FakeGcs(READER, store), '--email', READER, '--api-cidr', '199.36.153.8/30',
                        '--object', handoff['object'], '--sha256', handoff['sha256'])
        self.assertEqual(code, 0, out)
        code, out = run('unbound', FakeGcs('example-project.svc.id.goog', store), '--email', 'example-project.svc.id.goog',
                        '--object', handoff['object'])
        self.assertEqual(code, 0, out)
        code, out = run('isolated', FakeGcs(READER, store, metadata=False))
        self.assertEqual(code, 0, out)
        self.assertNotIn('tok-', json.dumps(out))  # tokens are never printed

    def test_failures_are_detected(self):
        cases = {'overwrite allowed': (FakeGcs(WRITER, overwrite_allowed=True), 'overwrite_refused'),
                 'wrong identity': (FakeGcs(READER), 'identity'),
                 'public DNS answer': (FakeGcs(WRITER, dns=('142.250.0.1',)), 'gcs_dns_answers_in_allowed_ranges'),
                 'metadata blocked': (FakeGcs(WRITER, metadata=False), 'identity')}
        for label, (http, check) in cases.items():
            with self.subTest(label):
                code, out = run('writer', http, '--email', WRITER, '--api-cidr', '199.36.153.8/30')
                self.assertEqual(code, 1)
                self.assertIn(check, [o['check'] for o in out if o.get('pass') is False])
        code, out = run('isolated', FakeGcs(READER))  # metadata reachable from a pod that must be isolated
        self.assertEqual(code, 1)


class ManifestTests(unittest.TestCase):
    def setUp(self):
        self.c = with_store()
        self.image = 'registry.example/application@sha256:' + 'a' * 64

    def test_base_reuses_rendered_objects(self):
        items = manifests.base(self.c)
        rendered = {(i['kind'], i['metadata']['name']): i for i in render(self.c)['foundation']['items']}
        for i in items:
            key = (i['kind'], i['metadata']['name'])
            if key in rendered:
                self.assertEqual(i, rendered[key])
        names = sorted(i['metadata']['name'] for i in items)
        self.assertNotIn('gdelt-public-downloads', names)
        self.assertIn('gdelt-google-apis', names)
        self.assertFalse(any(i['kind'] == 'Secret' for i in items))
        unbound = next(i for i in items if i['metadata']['name'] == 'gdelt-pilot-unbound')
        self.assertNotIn('annotations', unbound['metadata'])

    def test_pods_keep_security_settings_and_policy_selection(self):
        policy = next(i for i in render(self.c)['foundation']['items'] if i['metadata']['name'] == 'gdelt-google-apis')
        selected = set(policy['spec']['podSelector']['matchExpressions'][0]['values'])
        for role, expect_selected in (('writer', True), ('reader', True), ('unbound', True), ('isolated', False)):
            with self.subTest(role):
                p = manifests.pod(self.c, role, self.image, object_name='o', sha256='s')
                s = p['spec']
                self.assertIs(s['automountServiceAccountToken'], False)
                c = s['containers'][0]['securityContext']
                self.assertTrue(c['runAsNonRoot'])
                self.assertFalse(c['allowPrivilegeEscalation'])
                self.assertEqual(c['capabilities'], {'drop': ['ALL']})
                self.assertEqual([v['name'] for v in s['volumes']], ['pilot'])  # no credentials mounted
                self.assertEqual(p['metadata']['labels']['app.kubernetes.io/component'] in selected, expect_selected)
        self.assertEqual(manifests.pod(self.c, 'isolated', self.image)['spec']['serviceAccountName'], 'gdelt-driver')

    def test_refuses_config_without_store(self):
        from test_deployment_foundation import configuration
        with self.assertRaises(ValueError):
            manifests.base(configuration())


if __name__ == '__main__':
    unittest.main()
