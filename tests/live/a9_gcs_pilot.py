"""Attempt-9 Workload Identity and GCS pilot (prepared, not yet run). Standard library only.

Runs inside one pilot pod per role, so it needs no GCS client and works with any image that
has Python 3. It never prints a token. It prints one JSON line per check and a final summary.
The exit code is 0 only if every check returns its expected result.

Roles:
  writer   bound to the writer GSA (objectCreator + objectViewer). Checks: identity, token,
           create-only upload with a server-verified MD5, rejection of a wrong checksum,
           read-back SHA-256, generation conflict (412), overwrite refused, delete refused,
           list, no bucket-IAM access.
  reader   bound to the reader GSA (objectViewer). Checks: identity, read-back of the writer's
           object, create, delete and bucket-IAM all refused, list.
  unbound  KSA without a GSA annotation, selected by the egress policy: no access to the bucket.
  isolated pod that the gdelt-google-apis policy does not select (for example the verify Job's
           component): the metadata server is unreachable.

This file is outside the image source allowlist (deployment/package.py SOURCE_DIRECTORIES),
so the qualified attempt-9 processing artifact is unchanged. It is delivered through a ConfigMap.
"""
import argparse
import base64
import hashlib
import ipaddress
import json
import os
import socket
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

METADATA = 'http://169.254.169.254/computeMetadata/v1/instance/service-accounts/default/'
API = 'https://storage.googleapis.com'
TOKEN_FILE = '/var/run/secrets/kubernetes.io/serviceaccount/token'
METADATA_ENDPOINTS = (('169.254.169.254', 80), ('169.254.169.254', 8080), ('169.254.169.252', 987), ('169.254.169.252', 988))


class Http:
    """A minimal HTTP client; a fake is substituted in unit tests."""

    def request(self, method, url, body=None, headers=None, timeout=20):
        req = urllib.request.Request(url, data=body, method=method, headers=headers or {})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as response:
                return response.status, response.read()
        except urllib.error.HTTPError as error:
            return error.code, error.read()

    def connect(self, host, port, timeout=3):
        try:
            with socket.create_connection((host, port), timeout=timeout):
                return 'open'
        except OSError as error:
            return type(error).__name__

    def resolve(self, name):
        return sorted({info[4][0] for info in socket.getaddrinfo(name, 443, proto=socket.IPPROTO_TCP)})


class Pilot:
    def __init__(self, http, bucket, *, out=print, clock=time.monotonic, sleep=time.sleep, token_file=TOKEN_FILE):
        self.http, self.bucket, self.out, self.clock, self.sleep = http, bucket, out, clock, sleep
        self.token_file, self.results, self._token = token_file, [], None

    def check(self, name, ok, **detail):
        self.results.append(bool(ok))
        self.out(json.dumps({'check': name, 'pass': bool(ok), **detail}, sort_keys=True))
        return ok

    # Identity and network
    def common(self, expected_email, api_cidrs):
        self.check('service_account_token_not_mounted', not os.path.exists(self.token_file))
        self.out(json.dumps({'info': 'metadata_tcp', 'result': {f'{h}:{p}': self.http.connect(h, p) for h, p in METADATA_ENDPOINTS}}))
        addresses = self.http.resolve('storage.googleapis.com')
        networks = [ipaddress.ip_network(c) for c in api_cidrs]
        inside = bool(addresses) and all(any(ipaddress.ip_address(a) in n for n in networks) for a in addresses)
        self.check('gcs_dns_answers_in_allowed_ranges', inside or not networks, addresses=addresses, allowed=list(api_cidrs))
        start, status, body = self.clock(), None, b''
        while self.clock() - start < 60:
            try:
                status, body = self.http.request('GET', METADATA + 'email', headers={'Metadata-Flavor': 'Google'}, timeout=5)
            except OSError as error:  # the metadata server is still starting, or egress is blocked
                status, body = type(error).__name__, b''
            if status == 200:
                break
            self.sleep(2)
        email = body.decode(errors='replace').strip() if status == 200 else None
        self.check('identity', email == expected_email, email=email, expected=expected_email,
                   seconds_to_first_answer=round(self.clock() - start, 1))
        try:
            status, body = self.http.request('GET', METADATA + 'token', headers={'Metadata-Flavor': 'Google'}, timeout=10)
        except OSError as error:
            status, body = type(error).__name__, b''
        payload = json.loads(body) if status == 200 else {}
        token, expires = payload.get('access_token'), payload.get('expires_in')
        self._token = token
        return self.check('token', bool(token) if expected_email.endswith('.iam.gserviceaccount.com') else True,
                          status=status, expires_in=expires)

    # GCS JSON API
    def auth(self):
        return {'Authorization': f'Bearer {self._token}'} if self._token else {}

    def object_url(self, name, suffix=''):
        return f'{API}/storage/v1/b/{self.bucket}/o/{urllib.parse.quote(name, safe="")}{suffix}'

    def upload(self, name, data, *, md5=None, precondition=True):
        boundary = 'gdelt-pilot-' + hashlib.sha256(data).hexdigest()[:16]
        meta = {'name': name, 'md5Hash': md5 or base64.b64encode(hashlib.md5(data).digest()).decode(),
                'metadata': {'sha256': hashlib.sha256(data).hexdigest()}}
        body = (f'--{boundary}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n{json.dumps(meta)}\r\n'
                f'--{boundary}\r\nContent-Type: application/octet-stream\r\n\r\n').encode() + data + f'\r\n--{boundary}--\r\n'.encode()
        query = {'uploadType': 'multipart'}
        if precondition:
            query['ifGenerationMatch'] = '0'
        url = f'{API}/upload/storage/v1/b/{self.bucket}/o?' + urllib.parse.urlencode(query)
        return self.http.request('POST', url, body, {**self.auth(), 'Content-Type': f'multipart/related; boundary={boundary}'})

    def read(self, name):
        return self.http.request('GET', self.object_url(name, '?alt=media'), headers=self.auth())

    def denied(self, status):
        return status in (401, 403)

    def writer(self, prefix, run):
        name, data = f'{prefix}/{run}/probe.bin', os.urandom(65536) + run.encode()
        sha = hashlib.sha256(data).hexdigest()
        status, body = self.upload(name, data)
        md5 = base64.b64encode(hashlib.md5(data).digest()).decode()
        server_md5 = json.loads(body).get('md5Hash') if status == 200 else None
        self.check('create_only_upload', status == 200 and server_md5 == md5, status=status, object=name, sha256=sha)
        bad = f'{prefix}/{run}/bad-checksum.bin'
        status, _ = self.upload(bad, data, md5=base64.b64encode(b'\0' * 16).decode())
        absent, _ = self.read(bad)
        self.check('wrong_checksum_rejected_and_absent', status == 400 and absent == 404, status=status, read_status=absent)
        status, got = self.read(name)
        self.check('read_back_sha256', status == 200 and hashlib.sha256(got).hexdigest() == sha, status=status)
        status, _ = self.upload(name, data)
        self.check('generation_conflict_412', status == 412, status=status)
        status, _ = self.upload(name, data[::-1], precondition=False)
        self.check('overwrite_refused', self.denied(status), status=status)
        status, _ = self.http.request('DELETE', self.object_url(name), headers=self.auth())
        self.check('delete_refused', self.denied(status), status=status)
        self.listing(prefix, name)
        self.no_bucket_admin()
        self.out(json.dumps({'info': 'reader_input', 'object': name, 'sha256': sha}))

    def reader(self, name, sha, prefix):
        status, got = self.read(name)
        self.check('read_back_sha256', status == 200 and hashlib.sha256(got).hexdigest() == sha, status=status)
        status, _ = self.upload(f'{name}.reader-attempt', b'reader must not write')
        self.check('create_refused', self.denied(status), status=status)
        status, _ = self.http.request('DELETE', self.object_url(name), headers=self.auth())
        self.check('delete_refused', self.denied(status), status=status)
        self.listing(prefix, name)
        self.no_bucket_admin()

    def unbound(self, name):
        status, _ = self.read(name)
        self.check('bucket_access_refused', self.denied(status), status=status)

    def isolated(self):
        status = None
        try:
            status, _ = self.http.request('GET', METADATA + 'email', headers={'Metadata-Flavor': 'Google'}, timeout=5)
        except OSError as error:
            status = type(error).__name__
        self.check('metadata_unreachable', status != 200, status=status)

    def listing(self, prefix, name):
        status, body = self.http.request('GET', f'{API}/storage/v1/b/{self.bucket}/o?' + urllib.parse.urlencode({'prefix': prefix}),
                                         headers=self.auth())
        names = [i['name'] for i in json.loads(body).get('items', [])] if status == 200 else []
        self.check('list', status == 200 and name in names, status=status)

    def no_bucket_admin(self):
        status, _ = self.http.request('GET', f'{API}/storage/v1/b/{self.bucket}/iam', headers=self.auth())
        self.check('bucket_iam_refused', self.denied(status), status=status)

    def summary(self):
        ok = bool(self.results) and all(self.results)
        self.out(json.dumps({'summary': 'PASS' if ok else 'FAIL', 'checks': len(self.results), 'failed': self.results.count(False)}))
        return ok


def main(argv=None, http=None):
    p = argparse.ArgumentParser()
    p.add_argument('role', choices=('writer', 'reader', 'unbound', 'isolated'))
    p.add_argument('--bucket', required=True)
    p.add_argument('--email', help='expected identity from the metadata server')
    p.add_argument('--api-cidr', action='append', default=[], help='allowed DNS answers for storage.googleapis.com')
    p.add_argument('--prefix', default='pilot')
    p.add_argument('--run', default=time.strftime('%Y%m%dT%H%M%SZ', time.gmtime()))
    p.add_argument('--object')
    p.add_argument('--sha256')
    a = p.parse_args(argv)
    pilot = Pilot(http or Http(), a.bucket)
    if a.role == 'isolated':
        pilot.isolated()
    else:
        if a.role in ('reader', 'unbound') and not a.object:
            p.error('--object is required')
        pilot.common(a.email, a.api_cidr)
        if a.role == 'writer':
            pilot.writer(a.prefix, a.run)
        elif a.role == 'reader':
            pilot.reader(a.object, a.sha256, a.prefix)
        else:
            pilot.unbound(a.object)
    return 0 if pilot.summary() else 1


if __name__ == '__main__':
    sys.exit(main())
