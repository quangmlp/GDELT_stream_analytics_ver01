"""Secret-safe local S3 diagnostics; network probes and test-bucket creation are opt-in."""
import argparse
import json
import logging
import os
from pathlib import Path
import sys
from urllib.parse import urlsplit

from storage.config import Settings
from storage.objects import Objects


def mask(value):
    return value[:2] + '***' + value[-2:] if len(value) > 8 else '***'


def matches(access, secret, credentials):
    return bool(access and secret) and any(
        access == c.get('accessKey') and secret == c.get('secretKey') for c in credentials)


def inspect_local(settings, path, environ):
    data = json.loads(path.read_text())
    admins = [i for i in data.get('identities', []) if i.get('name') == 'admin']
    credentials = [c for i in admins for c in i.get('credentials', [])]
    endpoint = urlsplit(settings.endpoint)
    report = {
        'endpoint': endpoint.scheme + '://' + str(endpoint.hostname)
                    + (':' + str(endpoint.port) if endpoint.port else ''),
        'host_config': str(path.resolve()),
        'container_config_expected': '/etc/seaweedfs/s3.json',
        'server_loaded_config': 'UNKNOWN: inspect container mount, arguments and startup logs',
        'admin_identity_count': len(admins),
        'admin_has_global_Admin': any('Admin' in i.get('actions', []) for i in admins),
        'admin_access_masked': [mask(c.get('accessKey', '')) for c in credentials],
        'admin_environment_matches_file': matches(environ.get('M04_ADMIN_ACCESS_KEY'),
            environ.get('M04_ADMIN_SECRET_KEY'), credentials),
        'aws_environment_matches_admin': matches(environ.get('AWS_ACCESS_KEY_ID'),
            environ.get('AWS_SECRET_ACCESS_KEY'), credentials),
        'aws_session_token_present': bool(environ.get('AWS_SESSION_TOKEN') or environ.get('AWS_SECURITY_TOKEN')),
    }
    return report, credentials


def probe(client, credentials, create_test=False):
    # boto3 has no public client credential accessor; inspect this client's actual signer.
    active = client._request_signer._credentials
    frozen = active.get_frozen_credentials() if active else None
    matched = bool(frozen and matches(frozen.access_key, frozen.secret_key, credentials))
    report = {'resolved_credentials_match_admin': matched,
              'credential_provider': getattr(active, 'method', 'unknown'),
              'signature_version': client.meta.config.signature_version,
              'addressing_style': (client.meta.config.s3 or {}).get('addressing_style')}
    if create_test and (not matched or frozen.token):
        report['create_test'] = 'REFUSED: select configured static ADMIN credentials without a session token'
        return report

    def call(operation, **kwargs):
        try:
            result = getattr(client, operation)(**kwargs)
        except Exception as exc:
            response = getattr(exc, 'response', {})
            code = response.get('Error', {}).get('Code', '')
            known = {'AccessDenied', 'InvalidAccessKeyId', 'SignatureDoesNotMatch', 'InvalidToken',
                     'ExpiredToken', 'RequestTimeTooSkewed', 'NoSuchBucket', '404', '403',
                     'BucketAlreadyOwnedByYou', 'BucketAlreadyExists', 'NotImplemented'}
            report[operation] = {'ok': False, 'error_type': type(exc).__name__,
                                 'code': code if code in known else 'OTHER',
                                 'http_status': response.get('ResponseMetadata', {}).get('HTTPStatusCode')}
            return None
        report[operation] = {'ok': True}
        return result

    listed = call('list_buckets')
    buckets = listed.get('Buckets', []) if listed else []
    report['visible_bucket_count'] = len(buckets) if listed else None
    if buckets:
        call('head_bucket', Bucket=buckets[0]['Name'])
    if create_test:
        if any(b['Name'] == 'gdelt-test' for b in buckets):
            call('head_bucket', Bucket='gdelt-test')
            report['create_test'] = 'SKIPPED: gdelt-test already exists'
        else:
            call('create_bucket', Bucket='gdelt-test')  # one attempt, no other bucket mutations
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', type=Path, default=Path('.local-data/m04-s3.json'))
    parser.add_argument('--probe', action='store_true', help='List buckets and HEAD one visible bucket')
    parser.add_argument('--create-test', action='store_true', help='With --probe, create only gdelt-test')
    parser.add_argument('--scan-logs', action='store_true', help='Summarize stdin logs without echoing lines')
    args = parser.parse_args(argv)
    if args.create_test and not args.probe:
        parser.error('--create-test requires --probe')
    previous_logging = logging.root.manager.disable
    logging.disable(logging.CRITICAL)  # prevent SDK debug logging of signed requests
    try:
        if args.scan_logs:
            patterns = ('loading static config file', 'fail to load config file',
                        'loaded no identities', 'authentication enabled', 'authentication disabled',
                        'access denied', 'accessdenied', 'signature', 'invalidaccesskey',
                        'internalerror', 'puttofiler', 'assign volume',
                        'failed to find writable volumes', 'no writable volumes',
                        'no free volumes left', 'no space left on device',
                        'permission denied', 'connection refused', 'deadline exceeded',
                        'checksum', 'chunked upload failed')
            counts = dict.fromkeys(patterns, 0)
            for line in sys.stdin:
                for pattern in patterns:
                    counts[pattern] += pattern in line.lower()
            report = {'log_marker_counts': counts,
                      'note': 'Zero counts do not prove absence; startup/verbosity/time range may omit messages'}
        else:
            settings = Settings.environment()
            report, credentials = inspect_local(settings, args.config, os.environ)
            if args.probe:
                report['probe'] = probe(Objects(settings).client, credentials, args.create_test)
        print(json.dumps(report, indent=2))
    except Exception as exc:
        # Exception messages can contain credentials, response bodies or signed URLs.
        print(json.dumps({'diagnostic_error_type': type(exc).__name__}))
        raise SystemExit(1)
    finally:
        logging.disable(previous_logging)


if __name__ == '__main__':
    main()
