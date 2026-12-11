from dataclasses import asdict
from datetime import datetime,timezone
import json
import unittest

from ingestion.downloader.sources import Source
from ingestion.publisher.kafka import message
from ingestion.publisher.parsing import PARSERS
from ingestion.parsers import PARSER_VERSION
from processing.fixtures import rows
from processing.streaming.envelopes import decode
from storage.normalize import normalize
from storage.local import dumps


class EnvelopeTests(unittest.TestCase):
    def fixture(self,dataset):
        source=Source(dataset,'main','20261101000000','fixture.zip','https://fixture.invalid/input')
        m={'dataset':dataset,'feed':'main','file_version_id':'version','file_id':source.file_id,
           'source_slot_utc':source.slot,'source_filename':source.filename,'source_url':source.url,
           'sha256':'checksum','object_uri':'s3://fixture/input','zip_member':'source.CSV'}
        raw=next(rows(dataset));parsed=PARSERS[dataset](raw,source_id='version',row_number=1)
        record={'schema_version':PARSER_VERSION,'dataset':dataset,'feed':'main','file_id':source.file_id,
                'file_version_id':'version','source_url':source.url,'source_sha256':'checksum',
                'record':json.loads(dumps(asdict(parsed)))}
        _,value=message(record,source,'test')
        return m,raw,value

    def test_all_dataset_projection_parity_and_provenance(self):
        stamp=datetime(2026,11,22,tzinfo=timezone.utc)
        for dataset in ('events','mentions','gkg'):
            m,raw,value=self.fixture(dataset)
            self.assertEqual(decode(value,{'version':m},stamp),normalize(raw,m,1,stamp))
            wrong=json.loads(value);wrong['record_id']='changed'
            with self.assertRaises(ValueError):decode(json.dumps(wrong).encode(),{'version':m},stamp)

    def test_altered_projection_and_incompatible_schema_rejected(self):
        m,raw,value=self.fixture('gkg');value=json.loads(value)
        value['record']['themes']=['ALTERED']
        with self.assertRaises(ValueError):decode(json.dumps(value).encode(),{'version':m},datetime.now(timezone.utc))
        with self.assertRaises(ValueError):decode(b'{}',{'version':m},datetime.now(timezone.utc))

    def test_typed_rejection_preserves_bronze_reference_without_inventing_bytes(self):
        m,raw,value=self.fixture('events')
        fields=raw.decode().removesuffix('\n').split('\t');fields[56]='999'
        raw='\t'.join(fields).encode()
        source=Source(m['dataset'],m['feed'],m['source_slot_utc'],m['source_filename'],m['source_url'])
        parsed=PARSERS['events'](raw,source_id='version',row_number=1)
        record=json.loads(value)
        record={k:record[k] for k in ('schema_version','dataset','feed','file_id','file_version_id','source_url','source_sha256')}
        record['record']=json.loads(dumps(asdict(parsed)))
        _,value=message(record,source,'test')
        stamp=datetime.now(timezone.utc)
        result=decode(value,{'version':m},stamp)
        expected=normalize(raw,m,1,stamp)
        self.assertEqual(result['rejection_reason'],expected['rejection_reason'])
        self.assertEqual(result['source_fields'],fields)
        self.assertEqual(result['source_uri'],'s3://fixture/input')
        self.assertIsNone(result['raw_b64'])
