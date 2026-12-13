"""Offline boundary tests; doubles are not S3/PostgreSQL/Iceberg compatibility evidence."""
import copy
from contextlib import contextmanager
from dataclasses import replace
import hashlib
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import zipfile

from ingestion.downloader.sources import expected_source
from ingestion.publisher import KafkaPublisher, KafkaSettings
from storage.bronze.remote import Bronze, validate
from storage.config import Settings
from storage.manifests import serialize, sha256, file_version
from storage.normalize import normalize, typed_fields
from storage.objects import Objects
from storage.publication import publish
from storage.silver import Silver
from storage.silver import activate_rebuild, archive_rows
from storage.local import atomic_json, dumps
from test_events import fields
from kafka_helpers import FakeProducer


class MemoryControl:
    def __init__(self):
        self.tables = {}

    def get(self, table, key):
        return copy.deepcopy(self.tables.get(table, {}).get(key))

    def put(self, table, key, value):
        self.tables.setdefault(table, {})[key] = copy.deepcopy(value)

    def update(self, table, key, value):
        if key not in self.tables.get(table, {}):
            raise ValueError('No existing row to update')
        self.put(table, key, value)

    def rows(self, table):
        return copy.deepcopy(list(self.tables.get(table, {}).values()))

    @contextmanager
    def lock(self, key):
        yield

    @contextmanager
    def transaction(self):
        yield

    @contextmanager
    def owner(self, key):
        old = self.get('owners', key)
        if old and old['state'] == 'RUNNING':
            raise RuntimeError('Owner not confirmed stopped')
        self.put('owners', key, {'state': 'RUNNING'})
        yield
        self.put('owners', key, {'state': 'STOPPED'})

    def stopped(self):
        for key in self.tables.get('owners', {}):
            self.put('owners', key, {'state': 'STOPPED'})


class Precondition(Exception):
    response = {'Error': {'Code': 'PreconditionFailed'}}


class MissingObject(Exception):
    response = {'Error': {'Code': 'NoSuchKey'}}


class S3Double:
    def __init__(self):
        self.data = {}

    def put_object(self, Bucket, Key, Body, ContentLength, IfNoneMatch, Metadata):
        if (Bucket, Key) in self.data:
            raise Precondition()
        assert IfNoneMatch == '*'
        raw = Body.read() if hasattr(Body, 'read') else Body
        assert len(raw) == ContentLength
        self.data[Bucket, Key] = raw

    def get_object(self, Bucket, Key):
        if (Bucket, Key) not in self.data:
            raise MissingObject()
        return {'Body': io.BytesIO(self.data[Bucket, Key])}


def zip_data(raw, member='source.CSV'):
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, 'w') as archive:
        archive.writestr(member, raw)
    return buffer.getvalue()


class StorageTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.settings = replace(Settings(), scratch=self.temp.name)
        self.control = MemoryControl()
        self.s3 = S3Double()
        self.objects = Objects(self.settings, self.s3)
        self.bronze = Bronze(self.settings, self.objects, self.control)
        self.source = expected_source('events', 'main', '20261106000000')

    def source_archive(self, raw=None):
        if raw is None:
            raw = '\t'.join(fields()).encode() + b'\n'
        zipped = zip_data(raw)
        path = Path(self.temp.name) / 'source.zip'
        path.write_bytes(zipped)
        metadata = {'source': vars(self.source), 'sha256': sha256(zipped),
                    'compressed_size': len(zipped), 'downloaded_at': '2026-11-06T00:01:00+00:00',
                    'retrieval_transport': 'synthetic fixture'}
        return path, metadata

    def promoted(self, raw=None):
        path, metadata = self.source_archive(raw)
        return self.bronze.promote(metadata, path)

    def test_manifest_exact_encoding_fixture(self):
        # Literal independent byte fixture and digest, not a mirrored serializer.
        expected = b'{"a":1,"b":"x"}\n'
        self.assertEqual(serialize({'b': 'x', 'a': 1}), expected)
        self.assertEqual(sha256(expected), '2ab52f950a71d1e5f94d20b173018ba634a1eea2e9ea6803af994a20158fc247')
        with self.assertRaises(ValueError):
            serialize({'bad': float('nan')})

    def test_promotion_repeat_integrity_and_original_bytes(self):
        path, metadata = self.source_archive()
        first = self.bronze.promote(metadata, path)
        second = self.bronze.promote(metadata, path)
        self.assertEqual(first['manifest_ref'], second['manifest_ref'])
        self.assertEqual(first['state'], 'REGISTERED')
        self.assertEqual(self.objects.read(first['object_uri']), path.read_bytes())
        self.assertNotIn('parser_version', first['manifest'])

    def test_every_acquisition_transition_retry(self):
        for boundary in ('DISCOVERED', 'DOWNLOADING', 'LOCAL_VERIFIED', 'UPLOADING',
                         'REMOTE_PRESENT', 'REMOTE_VERIFIED', 'MANIFEST_WRITTEN', 'REGISTERED'):
            with self.subTest(boundary=boundary):
                control = MemoryControl()
                bronze = Bronze(self.settings, Objects(self.settings, S3Double()), control)
                path, metadata = self.source_archive()
                def fail(state):
                    if state == boundary:
                        raise RuntimeError('injected interruption')
                with self.assertRaises(RuntimeError):
                    bronze.promote(metadata, path, fault=fail)
                result = bronze.promote(metadata, path)
                self.assertEqual(result['state'], 'REGISTERED')
                bronze.registered(result['id'])

    def test_remote_existing_different_bytes_rejected(self):
        raw = b'original'
        self.objects.create('s3://x/key', raw, sha256(raw), len(raw))
        with self.assertRaises(ValueError):
            self.objects.create('s3://x/key', b'changed!', sha256(b'changed!'), 8)
        self.assertEqual(self.objects.read('s3://x/key'), raw)

    def test_fixed_batch_identity_and_recovery(self):
        source = self.promoted()
        first = self.bronze.freeze('batch', [source['id']], 'rev', 'digest')
        self.assertEqual(self.bronze.load_batch('batch')['batch_id'], 'batch')
        self.assertEqual(first, self.bronze.freeze('batch', [source['id']], 'rev', 'digest'))
        with self.assertRaises(ValueError):
            self.bronze.freeze('batch', [source['id']], 'changed', 'digest')

    def test_freeze_retry_returns_reconciled_ready_state(self):
        source = self.promoted()
        row = self.bronze.freeze('interrupted_batch', [source['id']], 'rev', 'digest')
        # Simulate object creation succeeding before its READY SQL receipt persists.
        row['state'] = 'PLANNED'
        self.control.put('batches', 'interrupted_batch', row)
        recovered = self.bronze.freeze('interrupted_batch', [source['id']], 'rev', 'digest')
        self.assertEqual(self.control.get('batches', 'interrupted_batch')['state'], 'READY')
        self.assertEqual(recovered['state'], 'READY')

    def test_durable_before_publish(self):
        publisher = KafkaPublisher(KafkaSettings(), FakeProducer())
        with self.assertRaises(ValueError):
            publish(self.bronze, 'unregistered', publisher, 'epoch', incarnation={})
        self.assertEqual(publisher.producer.messages, [])
        from ingestion.publisher.archives import publish_archive
        with patch.dict('os.environ', {'M04_REQUIRE_DURABLE': '1'}):
            with self.assertRaisesRegex(RuntimeError, 'durable mode'):
                publish_archive(None, None, None, publisher, None, None)

    def test_empty_completion_and_partial_publish(self):
        row = self.promoted(b'')
        p = KafkaPublisher(KafkaSettings(), FakeProducer())
        progress = publish(self.bronze, row['id'], p, 'epoch', incarnation={})
        self.assertEqual(progress['state'], 'COMPLETE')
        self.assertEqual(progress['barriers'], {})
        self.assertTrue(progress['valid_empty'])

    def test_publication_persists_parser_reject_identities(self):
        # ADR-004 D1.3: rejected source rows keep their identity (row number, reason) in the bound.
        good = '\t'.join(fields()).encode()
        row = self.promoted(good + b'\n' + b'\xff\xfe broken\n' + good + b'\n')
        progress = publish(self.bronze, row['id'], KafkaPublisher(KafkaSettings(), FakeProducer()), 'epoch', incarnation={})
        self.assertEqual(progress['bound']['counts'], {'total': 3, 'accepted': 2, 'rejected': 1})
        self.assertEqual(progress['bound']['rejected'], [[2, 'INVALID_UTF8']])
        self.assertEqual(progress['state'], 'COMPLETE')

    def test_publish_repeat_and_acknowledgement_gap(self):
        row = self.promoted()
        publisher = KafkaPublisher(KafkaSettings(), FakeProducer())
        def crash(point):
            raise RuntimeError('lost acknowledgement receipt')
        with self.assertRaises(RuntimeError):
            publish(self.bronze, row['id'], publisher, 'epoch', incarnation={}, fault=crash)
        self.control.stopped()
        with self.assertRaises(RuntimeError):
            publish(self.bronze, row['id'], publisher, 'epoch', incarnation={})
        progress = publish(self.bronze, row['id'], publisher, 'recovery-epoch', incarnation={})
        self.assertEqual(progress['cursor'], 1)
        self.assertEqual(progress['state'], 'COMPLETE')
        sends = len(publisher.producer.messages)
        publish(self.bronze, row['id'], publisher, 'recovery-epoch', incarnation={})
        self.assertEqual(len(publisher.producer.messages), sends)

    def test_source_conflict_blocks_and_explicit_selection(self):
        first = self.promoted()
        f = fields(); f[0] = '789'
        second = self.promoted('\t'.join(f).encode())
        with self.assertRaises(ValueError):
            self.bronze.registered(first['id'])
        self.bronze.resolve(second['id'], 'reviewed fixture correction')
        self.assertEqual(self.bronze.registered(second['id'])['file_version_id'], second['id'])

    def test_invalid_empty_classification_and_quarantine(self):
        path, _ = self.source_archive(b'')
        self.assertTrue(validate(path, self.source).empty)
        for zipped in (b'', b'broken', zip_data(b'row', '../source.CSV'),
                       zip_data(b'', 'notes.txt'), zip_data(b'GLOBALEVENTID\tSQLDATE\n')):
            path.write_bytes(zipped)
            with self.assertRaises(ValueError):
                validate(path, self.source)
        manifest = self.promoted()['manifest']
        bad = normalize(b'bad\xff\n', manifest, 9, None)
        self.assertEqual(bad['rejection_reason'], 'INVALID_UTF8')
        self.assertEqual(bad['row_number'], 9)
        self.assertIsNotNone(bad['raw_b64'])

    def test_normalization_identity_geography_and_equality(self):
        manifest = self.promoted()['manifest']
        f = fields(); f[53] = 'US'; f[56] = '38.5'; f[57] = '-77.1'
        row = normalize('\t'.join(f).encode(), manifest, 1, None)
        self.assertIsNone(row['rejection_reason'])
        self.assertEqual(row['action_country'], 'US')
        self.assertEqual(row['action_latitude'], 38.5)
        f[56] = '138.5'
        self.assertIsNotNone(normalize('\t'.join(f).encode(), manifest, 1, None)['rejection_reason'])
        f = fields();f[30] = '1.00'; g = fields();g[30] = '1'
        self.assertEqual(typed_fields('events', f), typed_fields('events', g))

    def test_partial_and_out_of_order_receipts_do_not_advance(self):
        row = self.promoted()
        producer = FakeProducer(fail_rows=(1,))
        publisher = KafkaPublisher(KafkaSettings(), producer)
        with self.assertRaises(RuntimeError):
            publish(self.bronze, row['id'], publisher, 'epoch', incarnation={})
        progress = self.control.rows('publications')[0]
        self.assertEqual(progress['cursor'], 0)
        self.assertNotEqual(progress['state'], 'COMPLETE')
        self.assertEqual(progress['barriers'], {})

    def test_unresolved_delivery_cannot_finalize(self):
        row = self.promoted()
        publisher = KafkaPublisher(KafkaSettings(), FakeProducer())
        def unresolved(records, **kwargs):
            publisher.closed = True
            return [{'error': None, 'topic': 'gdelt.events', 'partition': 0, 'offset': 99}]
        publisher.publish_batch = unresolved
        with self.assertRaises(RuntimeError):
            publish(self.bronze, row['id'], publisher, 'epoch', incarnation={})
        progress = self.control.rows('publications')[0]
        self.assertTrue(progress['unresolved'])
        self.assertEqual(progress['cursor'], 0)

    def test_unknown_iceberg_response_reconciles_snapshot_not_append(self):
        silver = Silver(self.settings, self.bronze, object())
        self.control.put('operations', 'op', {'id': 'op', 'state': 'PENDING',
                                             'input_digest': 'input', 'receipts': {}})
        durable = {'table_uuid': 'table', 'snapshot_id': 17}
        with patch('storage.silver.committed_step', return_value=None), patch(
                'storage.silver.table_identity', return_value={'table_uuid': 'table', 'snapshot_id': 16}), patch(
                'storage.silver.execute', side_effect=ConnectionError('response lost')):
            with self.assertRaises(ConnectionError):
                silver._step('op', 'observations', 'MERGE fixture', lambda: True)
        self.assertEqual(self.control.get('operations', 'op')['state'], 'UNRESOLVED')
        with patch('storage.silver.committed_step', return_value=durable), patch(
                'storage.silver.execute') as write:
            silver._step('op', 'observations', 'MERGE fixture', lambda: True)
            write.assert_not_called()
        self.assertEqual(self.control.get('operations', 'op')['receipts']['observations'], durable)

    def test_receipt_table_identity_mismatch_fails_closed(self):
        silver = Silver(self.settings, self.bronze, object())
        self.control.put('operations', 'op', {'id': 'op', 'input_digest': 'input',
            'receipts': {'observations': {'table_uuid': 'original', 'snapshot_id': 17}}})
        with patch('storage.silver.table_identity', return_value={'table_uuid': 'replacement'}):
            with self.assertRaisesRegex(RuntimeError, 'UUID'):
                silver._step('op', 'observations', 'MERGE fixture', lambda: True)

    def test_atomic_json_preserves_encoding_and_failed_replace(self):
        path = Path(self.temp.name) / 'metadata.json'
        value = {'text': 'Việt Nam', 'raw': b'abc'}
        atomic_json(path, value)
        original = (dumps(value) + '\n').encode()
        self.assertEqual(path.read_bytes(), original)
        with patch('storage.local.os.replace', side_effect=OSError('interrupted')):
            with self.assertRaises(OSError):
                atomic_json(path, {'different': True})
        self.assertEqual(path.read_bytes(), original)
        self.assertEqual(list(path.parent.glob('.pending-*')), [])

    def test_archive_execution_keeps_provenance_and_normalization(self):
        manifest = self.promoted()['manifest']
        with patch('storage.objects.Objects', return_value=self.objects):
            rows = list(archive_rows([manifest], self.settings, None))
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]['source_uri'], manifest['object_uri'])
        self.assertEqual(rows[0]['member'], manifest['zip_member'])
        self.assertEqual(rows[0]['row_number'], 1)
        self.assertIsNone(rows[0]['rejection_reason'])

    def test_rebuild_activation_selects_completed_vector(self):
        version = self.promoted()['id']
        self.bronze.freeze('candidate_batch', [version], 'fixture-revision', 'fixture-artifact')
        self.control.put('operations', 'op', {'id': 'op', 'state': 'COMPLETE', 'batch_id': 'candidate_batch'})
        vector = {'events': {'table_uuid': 'fixture', 'snapshot_id': 19}}
        self.control.put('heads', 'silver_candidate', {'operation_id': 'op', 'snapshot_vector': vector})
        self.control.put('dirty', 'correction', {'id': 'correction', 'requires_rebuild': True})
        selected = activate_rebuild(self.control, self.bronze, 'silver_candidate', 'NONE')
        self.assertEqual(selected['snapshot_vector'], vector)
        self.assertEqual(self.control.get('heads', 'active-silver')['namespace'], 'silver_candidate')
        self.assertFalse(self.control.get('dirty', 'correction')['requires_rebuild'])
        with self.assertRaisesRegex(ValueError, 'Active head changed'):
            activate_rebuild(self.control, self.bronze, 'silver_candidate', 'NONE')
        self.assertEqual(self.control.get('heads', 'active-silver'), selected)

    def test_rebuild_activation_blocks_unresolved_operation(self):
        self.control.put('operations', 'op', {'id': 'op', 'state': 'UNRESOLVED', 'batch_id': 'batch'})
        self.control.put('heads', 'silver_candidate', {'operation_id': 'op', 'snapshot_vector': {}})
        with self.assertRaisesRegex(RuntimeError, 'not complete'):
            activate_rebuild(self.control, self.bronze, 'silver_candidate', 'NONE')
        self.assertIsNone(self.control.get('heads', 'active-silver'))


if __name__ == '__main__':
    unittest.main()
