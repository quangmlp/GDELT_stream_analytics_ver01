"""Publisher contracts, replay pacing, failure accounting and restart checkpoints."""
from datetime import timedelta
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from ingestion.coordinator import run
from ingestion.downloader.sources import expected_source
from ingestion.publisher import KafkaPublisher, KafkaSettings, message
from ingestion.replay import RateLimiter
from ingestion.validator import inspect_archive
from storage.bronze import archive_source
from test_events import fields
from test_ingestion import Network, START, END, STAMP, zip_bytes
from kafka_helpers import FakeProducer, fake_publisher


class PublicationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.network = Network()

    def archive_many(self):
        source = expected_source('events', 'main', STAMP)
        rows = []
        for i in range(4):
            f = fields()
            f[0] = str(100+i)
            rows.append('\t'.join(f).encode()+b'\n')
        raw = b''.join(rows)+b'invalid\xff\n'
        self.network.data[source.url] = zip_bytes(raw)
        metadata, _ = archive_source(self.root, self.network.client(), source)
        return source, metadata

    def replay(self, publisher, **kwargs):
        return run(self.root, self.network.client(), operation='replay', start=START, end=END,
                   datasets=('events',), feeds=('main',), publisher=publisher,
                   kafka=publisher.settings, **kwargs)

    def test_message_identity_routing_and_provenance(self):
        source = expected_source('events','translingual',STAMP)
        parsed = {'row_number':7,'event_id':123,'event_code':'010'}
        record = {'record':parsed,'source_sha256':'abc','dataset':'events','feed':'translingual'}
        key, value = message(record,source,'run1')
        decoded = json.loads(value)
        identity = ['gdelt-row-v1','events','translingual',STAMP,source.filename,'abc',7]
        self.assertEqual(decoded['record_id'],hashlib.sha256(json.dumps(identity,separators=(',',':')).encode()).hexdigest())
        self.assertEqual((key,decoded['record']['event_code']),(b'123','010'))
        self.assertEqual(decoded['file_update_time_utc'],'2026-11-06T00:00:00+00:00')
        self.assertEqual((key,value),message(record,source,'run1'))
        self.assertEqual(decoded['record_id'],json.loads(message(record,source,'another')[1])['record_id'])
        self.assertTrue(KafkaSettings().producer_config()['enable.idempotence'])
        self.assertEqual(KafkaSettings().producer_config()['acks'],'all')

    def test_rate_limiter_with_monotonic_clock(self):
        clock = [0.0]
        sleeps = []
        def sleep(seconds):
            sleeps.append(seconds)
            clock[0] += seconds
        limiter = RateLimiter(4,clock=lambda:clock[0],sleep=sleep)
        for _ in range(5):
            limiter.wait()
        self.assertAlmostEqual(clock[0],1.0)
        self.assertEqual(sleeps,[.25]*4)
        RateLimiter(0,clock=lambda:clock[0],sleep=sleep).wait()
        self.assertEqual(clock[0],1)
        for rate in (-1,float('nan'),float('inf')):
            with self.assertRaises(ValueError):
                RateLimiter(rate)

    def test_partial_batch_failure_does_not_advance_checkpoint(self):
        self.archive_many()
        failed = self.replay(fake_publisher(fail_rows=(2,)))
        self.assertEqual(failed['state'],'incomplete')
        self.assertEqual(failed['rows'],{'total':5,'accepted':4,'rejected':1})
        self.assertEqual(failed['publication'],{'acknowledged_this_execution':1,'failed_this_execution':1,'committed':0})
        progress = failed['items'][0]['publication']
        self.assertFalse(progress['complete'])
        resumed = run(self.root,self.network.client(),resume=failed['run_id'],publisher=fake_publisher())
        self.assertEqual(resumed['state'],'complete')
        self.assertEqual(resumed['publication']['committed'],4)
        self.assertEqual(resumed['publication']['acknowledged_this_execution'],4)
        self.assertEqual(resumed['items'][0]['publication']['acknowledged'],5)  # duplicate after partially acknowledged batch
        self.assertEqual(resumed['items'][0]['publication']['failed'],1)
        receipts = list((self.root/'manifests'/'publication').rglob('deliveries-*.jsonl'))
        self.assertEqual(len(receipts),2)
        self.assertTrue(any(json.loads(row)['error'] for p in receipts for row in p.read_text().splitlines()))

    def test_interruption_after_committed_batch_resumes_suffix(self):
        self.archive_many()
        publisher = fake_publisher()
        real = publisher.publish_batch
        calls = [0]
        def interrupt(records,**kwargs):
            calls[0] += 1
            if calls[0] == 2:
                raise KeyboardInterrupt()
            return real(records,**kwargs)
        publisher.publish_batch = interrupt
        with self.assertRaises(KeyboardInterrupt):
            self.replay(publisher)
        report = json.loads(next((self.root/'manifests'/'runs').glob('*/report.json')).read_text())
        self.assertEqual(report['state'],'interrupted')
        checkpoint = next((self.root/'manifests'/'publication').rglob('progress.json'))
        self.assertEqual(json.loads(checkpoint.read_text())['committed'],2)
        after = fake_publisher()
        sdk = after.producer
        resumed = run(self.root,self.network.client(),resume=report['run_id'],publisher=after)
        self.assertEqual(resumed['state'],'complete')
        self.assertEqual(resumed['publication']['acknowledged_this_execution'],2)
        self.assertEqual([json.loads(v)['row_number'] for _,_,v in sdk.messages],[3,4])

    def test_missing_replay_intervals_and_deterministic_order(self):
        self.archive_many()
        report = run(self.root,self.network.client(),operation='replay',start=START,end=END+timedelta(minutes=15),publisher=fake_publisher())
        self.assertEqual(report['statuses'],{'missing':11,'published':1})
        keys = [(i['source']['slot'],i['source']['dataset'],i['source']['feed']) for i in report['items']]
        self.assertEqual(keys,sorted(keys))
        self.assertFalse(self.network.calls[-1].endswith('masterfilelist.txt'))

    def test_invalid_archives_retained_and_empty_data_explicit(self):
        source = self.network.sources[0]
        self.network.data[source.url] = b'broken ZIP bytes'
        with self.assertRaises(ValueError):
            archive_source(self.root,self.network.client(),source)
        bad = next((self.root/'bronze'/'_invalid').rglob('*.zip'))
        self.assertEqual(bad.read_bytes(),b'broken ZIP bytes')
        self.assertFalse(inspect_archive(bad,source).valid)
        diagnostic = next((self.root/'manifests'/'invalid').rglob('*.json'))
        self.assertIn('not a zip',json.loads(diagnostic.read_text())['error'])
        empty = self.root/'empty.zip'
        empty.write_bytes(zip_bytes(b''))
        result = inspect_archive(empty,source)
        self.assertTrue(result.valid)
        self.assertTrue(result.empty)
        self.assertEqual(result.reason,'VALID_EMPTY')
        empty.write_bytes(b'')
        self.assertFalse(inspect_archive(empty,source).valid)
        import io
        import zipfile
        for name in ('notes.txt','../source.CSV'):
            data = io.BytesIO()
            with zipfile.ZipFile(data,'w') as archive:
                archive.writestr(name,b'row')
            empty.write_bytes(data.getvalue())
            self.assertFalse(inspect_archive(empty,source).valid)
