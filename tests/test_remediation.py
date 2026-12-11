"""Focused reassessment regressions; Spark checks do not require external services."""
from datetime import datetime, timezone
from dataclasses import asdict
import json
import os
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import test_processing_envelopes as envelope_fixtures
from ingestion.parsers import RejectedRow
from ingestion.publisher.parsing import PARSERS
from ingestion.publisher.kafka import message
from ingestion.downloader.sources import Source
from processing.streaming.envelopes import decode
from processing.streaming.runtime import validate_source
from storage.normalize import normalize
from storage.local import dumps


def collection_rows():
    for dataset, position in (('mentions', 3), ('gkg', 2)):
        m, original, _ = envelope_fixtures.EnvelopeTests().fixture(dataset)
        for token in ('1', '2147483647', '2147483648', '9223372036854775807',
                      '9223372036854775808', '0', '-1', '1.5', ''):
            fields = original.decode().removesuffix('\n').split('\t')
            fields[position] = token
            raw = '\t'.join(fields).encode()
            stamp = datetime(2026, 11, 29, tzinfo=timezone.utc)
            row = normalize(raw, m, 1, stamp)
            parsed = PARSERS[dataset](raw, source_id='version', row_number=1)
            if not isinstance(parsed, RejectedRow):
                source = Source(dataset, 'main', m['source_slot_utc'], m['source_filename'], m['source_url'])
                record = dict(schema_version='local-v1', dataset=dataset, feed='main',
                              file_id=m['file_id'], file_version_id='version', source_url=source.url,
                              source_sha256=m['sha256'], record=json.loads(dumps(asdict(parsed))))
                assert decode(message(record, source, 'test')[1], {'version': m}, stamp)['rejection_reason'] == row['rejection_reason']
            yield token, row


class RemediationTests(unittest.TestCase):
    def test_collection_normalization_boundaries_and_quarantine(self):
        for token, row in collection_rows():
            with self.subTest(token=token, dataset=row['dataset']):
                if token in ('1', '2147483647'):
                    self.assertIsNone(row['rejection_reason'])
                    self.assertEqual(row['collection_id'], int(token))
                else:
                    self.assertIsNotNone(row['rejection_reason'])
                    self.assertIsNone(row['collection_id'])
                    self.assertIsNotNone(row['raw_b64'])

    def test_topic_identity_guard_before_offset_access(self):
        contract = {'bootstrap':'fixture', 'cluster_id':'cluster', 'initial_offsets':{'topic':{'0':0}},
                    'destination':{'epoch':'managed-one','topics':{'topic':{'id':'original'}}}}
        metadata = SimpleNamespace(cluster_id='cluster', topics={'topic':SimpleNamespace(partitions={0:None})})
        with patch('processing.streaming.runtime.AdminClient') as admin:
            admin.return_value.list_topics.return_value = metadata
            admin.return_value.list_offsets.side_effect = lambda query: {
                tp: SimpleNamespace(result=lambda timeout: SimpleNamespace(offset=0)) for tp in query}
            for expected, actual, valid in [('original','original',True), ('original','replacement',False),
                    ('original','unavailable',False), ('unavailable','original',False),
                    ('unavailable','unavailable',True), (None,'original',False)]:
                contract['destination']['topics']['topic']['id'] = expected
                with patch('ingestion.publisher.kafka.topic_ids',return_value={'topic':actual}):
                    if valid:self.assertIsNone(validate_source(contract, '/unused'))
                    else:
                        with self.assertRaises(ValueError):validate_source(contract, '/unused')
            contract['destination'].pop('epoch')
            contract['destination']['topics']['topic']['id']='unavailable'
            with patch('ingestion.publisher.kafka.topic_ids',return_value={'topic':'unavailable'}):
                with self.assertRaisesRegex(ValueError,'managed epoch'):validate_source(contract,'/unused')


@unittest.skipUnless(os.environ.get('RUN_REMEDIATION_SPARK') == '1', 'Opt-in isolated Spark schema/diagnostic checks')
class SparkRemediationTests(unittest.TestCase):
    def test_physical_schema_and_source_name_classification(self):
        from pyspark.sql import SparkSession
        from storage.silver import SCHEMA
        from storage.gold import missing_source_names
        with tempfile.TemporaryDirectory() as scratch:
            spark = (SparkSession.builder.master('local[1]').appName('remediation')
                     .config('spark.driver.memory','512m').config('spark.ui.enabled','false')
                     .config('spark.local.dir',scratch).getOrCreate())
            try:
                rows = [r for _,r in collection_rows()]
                self.assertEqual(spark.createDataFrame(rows, SCHEMA).count(), 18)
                names = [None, '', ' ', '\t\r\n', '\u00a0\u2003', 'publisher', ' publisher ', ' x\t']
                values = [(1,'VALID',name) for name in names] + [(2,'VALID',''), (1,'DISPUTED','')]
                frame = spark.createDataFrame(values, 'collection_id INT, status STRING, source_name STRING')
                self.assertEqual(missing_source_names(frame), 5)
                self.assertEqual([tuple(r) for r in frame.collect()], values)
            finally:spark.stop()
