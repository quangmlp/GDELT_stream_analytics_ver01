"""Supplementary live checks for the attempt-9 GCS smoke test (delivered by ConfigMap; not part of the image).

Runs in the pushed attempt-9 image after `deployment.live_checks.gcs_smoke` and goes through the same production
path (`gcs_smoke.production_objects`: config load, runtime identity, `configure()`, `Settings`, `Objects/GcsStore`).
It covers what the packaged module does not:
- identity: the email the GKE metadata server reports for the pod;
- server checksums: the object's MD5 and CRC32C as stored by GCS equal those of the SHA-256-verified bytes;
- delete denial for the writer and the reader;
- no access for an unbound identity.
It creates no object. It prints no token. Exit 0 only if every check passes.

  python a9_smoke_extra.py writer|reader|unbound --uri URI --sha256 S --size N --email EXPECTED
"""
import argparse
import base64
import hashlib
import json
import sys
import urllib.request

sys.path.insert(0, '/opt/gdelt')


def metadata_email():
    req = urllib.request.Request('http://169.254.169.254/computeMetadata/v1/instance/service-accounts/default/email',
                                 headers={'Metadata-Flavor': 'Google'})
    with urllib.request.urlopen(req, timeout=10) as r:
        return r.read().decode().strip()


def crc32c(data):
    try:
        import google_crc32c
        return base64.b64encode(google_crc32c.value(data).to_bytes(4, 'big')).decode()
    except ImportError:  # the image ships google-crc32c with google-cloud-storage; fall back to reporting only
        return None


def main(argv=None):
    p = argparse.ArgumentParser()
    p.add_argument('role', choices=('writer', 'reader', 'unbound'))
    p.add_argument('--uri', required=True)
    p.add_argument('--sha256', required=True)
    p.add_argument('--size', type=int, required=True)
    p.add_argument('--email', required=True)
    p.add_argument('--config', default='/run/config/deployment.json')
    a = p.parse_args(argv)
    from deployment.live_checks.gcs_smoke import Smoke, production_objects
    from google.api_core.exceptions import Forbidden
    try:
        objects, _ = production_objects(a.config, '/scratch')
    except Exception as exc:
        print(json.dumps({'summary': 'FAIL', 'stage': 'setup', 'error_type': type(exc).__name__}))
        return 1
    smoke = Smoke(objects)
    try:
        email = metadata_email()
    except Exception as exc:
        email = type(exc).__name__
    smoke.check('identity', email == a.email, email=email, expected=a.email)
    blob = objects.gcs._blob(a.uri)
    if a.role in ('writer', 'reader'):
        data = objects.read(a.uri)
        head = objects.head(a.uri)
        ok = hashlib.sha256(data).hexdigest() == a.sha256 and len(data) == a.size
        md5 = base64.b64encode(hashlib.md5(data).digest()).decode()
        crc = crc32c(data)
        smoke.check('server_checksums_match_bytes', ok and head.get('MD5') == md5 and (crc is None or head.get('CRC32C') == crc),
                    size=head.get('ContentLength'), md5=head.get('MD5'), crc32c=head.get('CRC32C'), generation=head.get('Generation'),
                    sha256_metadata=head.get('Metadata', {}).get('sha256'))
        smoke.expect_error('delete_refused', blob.delete, (Forbidden,))
        smoke.check('object_still_present', objects.head(a.uri).get('Generation') == head.get('Generation'))
    else:
        smoke.expect_error('read_refused', lambda: objects.read(a.uri), (Forbidden,))
        smoke.expect_error('verify_refused', lambda: objects.verify(a.uri, a.sha256, a.size), (Forbidden,))
        smoke.expect_error('delete_refused', blob.delete, (Forbidden,))
    return 0 if smoke.summary() else 1


if __name__ == '__main__':
    sys.exit(main())
