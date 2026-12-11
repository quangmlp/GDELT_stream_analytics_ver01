"""Offline diagnostic safety tests; no S3 authorization guarantee is inferred."""
import io
import json
import tempfile
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from storage.config import Settings
from storage.diagnose_s3 import inspect_local, main, probe


class DiagnosticTests(unittest.TestCase):
    def test_local_mismatch_and_stale_credentials_are_secret_safe(self):
        key, secret = 'fixture-admin-key-123', 'fixture-sensitive-secret'
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 's3.json'
            path.write_text(json.dumps({'identities': [{'name': 'admin', 'actions': ['Admin'],
                              'credentials': [{'accessKey': key, 'secretKey': secret}]}]}))
            report, _ = inspect_local(Settings(), path, {'M04_ADMIN_ACCESS_KEY': key,
                'M04_ADMIN_SECRET_KEY': secret, 'AWS_ACCESS_KEY_ID': 'worker',
                'AWS_SECRET_ACCESS_KEY': 'worker-secret'})
            self.assertTrue(report['admin_environment_matches_file'])
            self.assertFalse(report['aws_environment_matches_admin'])
            encoded = json.dumps(report)
            self.assertNotIn(secret, encoded)
            self.assertNotIn(key, encoded)
            with patch('storage.diagnose_s3.Objects') as objects, patch('sys.stdout', new_callable=io.StringIO):
                main(['--config', str(path)])
                objects.assert_not_called()

    def client(self, access='admin'):
        from unittest.mock import Mock
        client = Mock()
        client._request_signer._credentials.get_frozen_credentials.return_value = SimpleNamespace(
            access_key=access, secret_key='secret', token=None)
        client._request_signer._credentials.method = 'env'
        client.meta.config.signature_version = 's3v4'
        client.meta.config.s3 = {'addressing_style': 'path'}
        client.list_buckets.return_value = {'Buckets': []}
        return client

    def test_creation_is_opt_in_admin_only_and_test_bucket_only(self):
        credentials = [{'accessKey': 'admin', 'secretKey': 'secret'}]
        client = self.client('worker')
        probe(client, credentials, create_test=True)
        client.create_bucket.assert_not_called()
        client = self.client()
        probe(client, credentials)
        client.create_bucket.assert_not_called()
        probe(client, credentials, create_test=True)
        client.create_bucket.assert_called_once_with(Bucket='gdelt-test')
        client.list_buckets.return_value = {'Buckets': [{'Name': 'gdelt-test'}]}
        probe(client, credentials, create_test=True)
        self.assertEqual(client.create_bucket.call_count, 1)
        client.head_bucket.assert_called_with(Bucket='gdelt-test')

    def test_service_errors_and_log_lines_do_not_expose_credentials(self):
        client = self.client()
        error = RuntimeError('private-secret in response')
        error.response = {'Error': {'Code': 'AccessDenied', 'Message': 'private-secret'},
                          'ResponseMetadata': {'HTTPStatusCode': 403}}
        client.list_buckets.side_effect = error
        report = probe(client, [{'accessKey': 'admin', 'secretKey': 'secret'}])
        self.assertEqual(report['list_buckets']['code'], 'AccessDenied')
        self.assertNotIn('private-secret', json.dumps(report))
        with patch('sys.stdin', io.StringIO('access denied: private-secret\n')), patch(
                'sys.stdout', new_callable=io.StringIO) as output:
            main(['--scan-logs'])
        self.assertNotIn('private-secret', output.getvalue())
        self.assertEqual(json.loads(output.getvalue())['log_marker_counts']['access denied'], 1)

    def test_log_scan_reports_allocation_failures_without_echoing_lines(self):
        line = ('putToFiler: chunked upload failed: assign volume: failed to find writable volumes; '
                'No writable volumes and no free volumes left; private-secret\n')
        with patch('sys.stdin', io.StringIO(line)), patch('sys.stdout', new_callable=io.StringIO) as output:
            main(['--scan-logs'])
        report = json.loads(output.getvalue())['log_marker_counts']
        for marker in ('puttofiler', 'assign volume', 'failed to find writable volumes',
                       'no writable volumes', 'no free volumes left', 'chunked upload failed'):
            self.assertEqual(report[marker], 1)
        self.assertNotIn('private-secret', output.getvalue())


if __name__ == '__main__':
    unittest.main()
