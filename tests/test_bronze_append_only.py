"""Prototype append-only/handoff tests; doubles do not prove backend immutability."""
from dataclasses import replace
from datetime import datetime, timezone
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from ingestion.downloader.sources import expected_source
from ingestion.publisher import KafkaPublisher, KafkaSettings
from storage.bronze.remote import Bronze
from storage.config import Settings
from storage.control import Control
from storage.manifests import artifact, sha256
from storage.objects import Objects
from storage.publication import publish
from storage.silver import archive_rows
from test_events import fields
from test_storage import MemoryControl, S3Double, zip_data
from kafka_helpers import FakeProducer


class PlainStore(S3Double):
    """Allows upserts deliberately; normal application reuse must still be safe."""
    def __init__(self):
        super().__init__()
        self.puts = []
        self.lose_response = False

    def put_object(self, **request):
        self.puts.append((request['Bucket'], request['Key']))
        body = request['Body']
        raw = body.read() if hasattr(body, 'read') else body
        assert len(raw) == request['ContentLength']
        self.data[request['Bucket'], request['Key']] = raw
        if self.lose_response:
            self.lose_response = False
            raise TimeoutError('Stored, but response lost')


class AppendOnlyTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.settings = replace(Settings(), scratch=self.temp.name)
        self.store = PlainStore()
        self.objects = Objects(self.settings, self.store)
        self.control = MemoryControl()
        self.bronze = Bronze(self.settings, self.objects, self.control)
        self.source = expected_source('events', 'main', '20261106000000')

    def archive(self, change=False):
        row = fields()
        if change:
            row[6] = 'Different source content'
        raw = zip_data('\t'.join(row).encode() + b'\n')
        path = Path(self.temp.name) / (sha256(raw) + '.zip')
        path.write_bytes(raw)
        return path, {'source': vars(self.source), 'sha256': sha256(raw),
                      'compressed_size': len(raw), 'downloaded_at': '2026-11-06T00:01:00+00:00',
                      'retrieval_transport': 'synthetic fixture'}

    def test_matching_duplicate_never_sends_another_put(self):
        self.objects.create('s3://fixture/key', b'one', sha256(b'one'), 3)
        self.objects.create('s3://fixture/key', b'one', sha256(b'one'), 3)
        self.assertEqual(len(self.store.puts), 1)

    def test_conflicting_duplicate_is_rejected_before_put(self):
        self.objects.create('s3://fixture/key', b'one', sha256(b'one'), 3)
        with self.assertRaises(ValueError):
            self.objects.create('s3://fixture/key', b'two', sha256(b'two'), 3)
        self.assertEqual(self.objects.read('s3://fixture/key'), b'one')
        self.assertEqual(len(self.store.puts), 1)

    def test_unknown_outcome_reuses_verified_object_without_another_put(self):
        self.store.lose_response = True
        with self.assertRaises(TimeoutError):
            self.objects.create('s3://fixture/key', b'one', sha256(b'one'), 3)
        self.objects.create('s3://fixture/key', b'one', sha256(b'one'), 3)
        self.assertEqual(len(self.store.puts), 1)

    def test_read_denial_or_uncertainty_is_not_interpreted_as_absence(self):
        class Denied(Exception):
            response = {'Error': {'Code': 'AccessDenied'}}
        for error in (Denied(), TimeoutError('Uncertain GET')):
            with self.subTest(error=type(error).__name__), patch.object(self.store, 'get_object', side_effect=error):
                with self.assertRaises(type(error)):
                    self.objects.create('s3://fixture/key', b'one', sha256(b'one'), 3)
        self.assertEqual(self.store.puts, [])

    def test_new_content_uses_another_key_and_preserves_original_bytes(self):
        path, metadata = self.archive()
        first = self.bronze.promote(metadata, path)
        original = self.objects.read(first['object_uri'])
        changed, changed_metadata = self.archive(change=True)
        second = self.bronze.promote(changed_metadata, changed)
        self.assertNotEqual(first['id'], second['id'])
        self.assertNotEqual(first['object_uri'], second['object_uri'])
        self.assertEqual(self.objects.read(first['object_uri']), original)
        self.assertEqual(self.objects.read(second['object_uri']), changed.read_bytes())

    def test_manifest_gap_blocks_publication_then_recovers_and_reads_downstream(self):
        path, metadata = self.archive()
        def crash(state):
            if state == 'MANIFEST_WRITTEN':
                raise RuntimeError('Before SQL registration')
        with self.assertRaises(RuntimeError):
            self.bronze.promote(metadata, path, fault=crash)
        pending = self.control.rows('sources')[0]
        puts = len(self.store.puts)
        publisher = KafkaPublisher(KafkaSettings(), FakeProducer())
        with self.assertRaises(ValueError):
            publish(self.bronze, pending['id'], publisher, 'fixture', incarnation={})
        self.assertEqual(publisher.producer.messages, [])
        registered = self.bronze.promote(metadata, path)
        self.assertEqual(registered['state'], 'REGISTERED')
        self.assertEqual(len(self.store.puts), puts)
        batch = self.bronze.freeze('fixture_batch', [registered['id']], *artifact())
        self.assertEqual(batch['state'], 'READY')
        with patch('storage.objects.Objects', return_value=self.objects) as factory:
            rows = list(archive_rows([self.bronze.registered(registered['id'])], self.settings,
                                     datetime(2026, 11, 6, tzinfo=timezone.utc)))
        factory.assert_called_once_with(self.settings, role='OWNER')
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]['event_id'], 123456789)
        self.assertIsNone(rows[0]['rejection_reason'])
        result = publish(self.bronze, registered['id'], publisher, 'fixture', incarnation={})
        self.assertEqual(result['state'], 'COMPLETE')
        self.assertEqual(result['cursor'], 1)

    def test_explicit_role_overrides_ambient_and_missing_role_fails(self):
        env = {'AWS_ACCESS_KEY_ID': 'ambient-fixture', 'AWS_SECRET_ACCESS_KEY': 'ambient-fixture',
               'M04_BRONZE_ACCESS_KEY': 'bronze-fixture', 'M04_BRONZE_SECRET_KEY': 'bronze-secret-fixture'}
        with patch.dict(os.environ, env, clear=True), patch('boto3.client') as client:
            Objects(self.settings, role='BRONZE')
            self.assertEqual(client.call_args.kwargs['aws_access_key_id'], env['M04_BRONZE_ACCESS_KEY'])
            self.assertEqual(client.call_args.kwargs['aws_secret_access_key'], env['M04_BRONZE_SECRET_KEY'])
        with patch.dict(os.environ, {}, clear=True), patch('boto3.client') as client:
            with self.assertRaisesRegex(ValueError, 'no identity fallback'):
                Objects(self.settings, role='BRONZE')
            client.assert_not_called()

    def test_legacy_strict_probe_is_disabled_before_any_service_operation(self):
        from storage.acceptance import run, Blocked
        with patch('storage.acceptance.Objects') as objects, patch('storage.acceptance.Control') as control, patch(
                'storage.acceptance.session') as spark:
            with self.assertRaises(Blocked):
                run('C06', self.settings, None)
            objects.assert_not_called()
            control.assert_not_called()
            spark.assert_not_called()


@unittest.skipUnless(os.environ.get('M04_TEST_BRONZE_HANDOFF') == '1',
                     'Opt-in existing PostgreSQL/SeaweedFS; creates new synthetic records and objects')
class BronzeHandoffIntegrationTests(unittest.TestCase):
    def test_real_registration_freeze_duplicate_conflict_and_owner_read(self):
        import json
        import uuid
        from storage.acceptance import synthetic_source
        settings = Settings.environment('INGESTION')
        control = Control(settings.control_dsn)
        self.addCleanup(control.close)
        objects = Objects(settings, role='BRONZE')
        bronze = Bronze(settings, objects, control)
        key = uuid.uuid4().hex
        row = fields()
        row[6] = 'Synthetic prototype fixture ' + key
        path, metadata = synthetic_source(bronze, '\t'.join(row).encode() + b'\n')
        with patch.object(objects.client, 'put_object', wraps=objects.client.put_object) as puts:
            source = bronze.promote(metadata, path)
            self.assertEqual(source['state'], 'REGISTERED')
            batch = bronze.freeze('m04b_prototype_' + key, [source['id']], *artifact())
            self.assertEqual(batch['state'], 'READY')
            self.assertEqual(puts.call_count, 3)  # archive, source manifest, batch manifest
            bronze.promote(metadata, path)
            bronze.freeze(batch['id'], [source['id']], *artifact())
            objects.create(source['object_uri'], path.read_bytes(), metadata['sha256'], metadata['compressed_size'])
            with self.assertRaises(ValueError):
                objects.create(source['object_uri'], b'conflict', sha256(b'conflict'), 8)
            self.assertEqual(puts.call_count, 3)
        downstream = list(archive_rows([bronze.registered(source['id'])], settings,
                                      datetime.now(timezone.utc)))
        self.assertEqual(len(downstream), 1)
        self.assertEqual(downstream[0]['event_id'], 123456789)
        self.assertIsNone(downstream[0]['rejection_reason'])
        report = {'result': 'PASS', 'source_version': source['id'], 'archive_uri': source['object_uri'],
                  'archive_sha256': metadata['sha256'], 'batch_id': batch['id'],
                  'artifact_digest': batch['bound']['artifact_digest'], 'manifest_ref': batch['manifest_ref'],
                  'puts': 3, 'duplicate_or_conflicting_puts': 0, 'downstream_rows': 1,
                  'source_identity': 'BRONZE', 'downstream_identity': 'OWNER',
                  'limitation': 'Application convention; no storage immutability or Spark/Iceberg claim'}
        evidence = Path('.local-data/m04b-prototype')
        evidence.mkdir(parents=True, exist_ok=True)
        target = evidence / ('handoff-' + key + '.json')
        target.write_text(json.dumps(report, indent=2))
        print('Bronze handoff evidence: ' + str(target))


if __name__ == '__main__':
    unittest.main()
