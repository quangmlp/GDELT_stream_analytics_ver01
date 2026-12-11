"""Opt-in real Kafka integration/E2E. Source retrieval always uses fixed local fixtures."""
import base64
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
import uuid

from ingestion.config import REPOSITORY_ROOT, RuntimePaths
from ingestion.coordinator import run
from ingestion.downloader.fixtures import fixture_client
from ingestion.publisher import KafkaPublisher, KafkaSettings
from test_ingestion import START, END
from test_runtime import write_fixtures


@unittest.skipUnless(os.environ.get('KAFKA_BOOTSTRAP_SERVERS'), 'opt-in real local Kafka broker required')
class KafkaIntegration(unittest.TestCase):
    def setUp(self):
        from confluent_kafka.admin import AdminClient, NewTopic
        self.bootstrap = os.environ['KAFKA_BOOTSTRAP_SERVERS']
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        artifact_root = Path(os.environ.get('KAFKA_TEST_ARTIFACT_ROOT', self.temp.name)).resolve()
        self.root = artifact_root / self._testMethodName / uuid.uuid4().hex[:8]
        self.root.mkdir(parents=True)
        self.fixture = self.root/'fixtures'
        write_fixtures(self.fixture)
        self.prefix = 'gdelt-test-' + uuid.uuid4().hex[:12]
        self.topics = [self.prefix+'.'+d for d in ('events','mentions','gkg')]
        self.admin = AdminClient({'bootstrap.servers':self.bootstrap})
        self.cluster = self.admin.list_topics(timeout=10).cluster_id
        for future in self.admin.create_topics([NewTopic(t,3,1) for t in self.topics]).values():
            future.result(10)
        # Delete only these isolated test topics; retained receipts/consumer artifacts remain inspectable.
        self.addCleanup(self.delete_topics)
        self.paths = RuntimePaths.create(self.root/'data',logs=self.root/'logs')
        self.commands = []

    def delete_topics(self):
        for future in self.admin.delete_topics(self.topics,operation_timeout=10).values():
            future.result(15)

    def cli(self,args):
        command = [sys.executable,'-m','ingestion','--root',str(self.paths.root),
                   '--log-dir',str(self.paths.logs),'--fixture-dir',str(self.fixture),'--retries','0'] + args
        self.commands.append(command)
        result = subprocess.run(command,cwd=REPOSITORY_ROOT,capture_output=True,text=True,timeout=40)
        self.assertEqual(result.returncode,0,result.stderr)
        brief = json.loads(result.stdout)
        return json.loads((self.paths.manifests/'runs'/brief['run_id']/'report.json').read_text())

    def historical(self):
        report = self.cli(['historical','--start',START.isoformat(),'--end',END.isoformat()])
        self.assertEqual(report['statuses'],{'archived':6})
        self.assertEqual(report['publication']['acknowledged_this_execution'],0)
        self.assertFalse(list(self.paths.intermediate.rglob('*.jsonl')))
        for p in self.paths.manifests.glob('sources/*/*/*/source.json'):
            metadata = json.loads(p.read_text())
            source = metadata['source']
            archived = self.paths.bronze/source['dataset']/source['feed']/source['slot']/metadata['archive']
            self.assertEqual(archived.read_bytes(),(self.fixture/source['filename']).read_bytes())
        return report

    def consume_all(self):
        from confluent_kafka import Consumer, TopicPartition
        consumer = Consumer({'bootstrap.servers':self.bootstrap,'group.id':'verify-'+uuid.uuid4().hex,
                             'enable.auto.commit':False,'auto.offset.reset':'earliest'})
        records = []
        try:
            # Populate this new client's metadata before querying fresh topic partitions.
            metadata = consumer.list_topics(timeout=10)
            self.assertTrue(all(t in metadata.topics for t in self.topics))
            partitions = [TopicPartition(t,p,0) for t in self.topics for p in range(3)]
            highs = {(p.topic,p.partition):consumer.get_watermark_offsets(p,timeout=10)[1] for p in partitions}
            total = sum(highs.values())
            consumer.assign(partitions)
            deadline = time.monotonic()+15
            while len(records)<total and time.monotonic()<deadline:
                msg = consumer.poll(.2)
                if msg is None:
                    continue
                self.assertIsNone(msg.error(),str(msg.error()))
                records.append({'topic':msg.topic(),'partition':msg.partition(),'offset':msg.offset(),
                                'key':msg.key().decode(),'value':json.loads(msg.value())})
            self.assertEqual(len(records),total)
            return records
        finally:
            consumer.close()

    def evidence(self,records,reports,extra=None):
        (self.root/'consumed.jsonl').write_text(''.join(json.dumps(r,sort_keys=True)+'\n' for r in records))
        evidence = {'broker_cluster_id':self.cluster,'bootstrap_servers':self.bootstrap,
                    'source_transport':'fixed local fixtures (no GDELT retrieval)', 'topics':self.topics,
                    'consumed':len(records),'run_reports':[str(self.paths.manifests/'runs'/r['run_id']/'report.json') for r in reports],
                    'commands':self.commands,**(extra or {})}
        (self.root/'evidence.json').write_text(json.dumps(evidence,indent=2)+'\n')
        print('KAFKA_EVIDENCE '+str(self.root/'evidence.json'),flush=True)

    def test_fixture_cli_replay_and_incremental(self):
        historical = self.historical()
        self.assertEqual(self.consume_all(),[])
        began = time.monotonic()
        replay = self.cli(['replay','--start',START.isoformat(),'--end',END.isoformat(),'--rate','4',
                           '--bootstrap-servers',self.bootstrap,'--topic-prefix',self.prefix,'--batch-size','2'])
        elapsed = time.monotonic()-began
        self.assertGreaterEqual(elapsed,1.1)  # six records need >=1.25s pacing, with scheduling tolerance
        self.assertLess(elapsed,30)
        self.assertEqual(replay['rows'],{'total':12,'accepted':6,'rejected':6})
        self.assertEqual(replay['publication']['acknowledged_this_execution'],6)
        self.assertEqual(replay['publication']['failed_this_execution'],0)
        consumed = self.consume_all()
        self.assertEqual(len(consumed),6)
        self.assertEqual({(r['value']['dataset'],r['value']['feed']) for r in consumed},
                         {(d,f) for d in ('events','mentions','gkg') for f in ('main','translingual')})
        self.assertEqual(len({r['value']['record_id'] for r in consumed}),6)
        for r in consumed:
            self.assertEqual(r['value']['row_number'],1)
            self.assertTrue(r['value']['file_version_id'])
            if r['value']['dataset']=='events':
                self.assertEqual(r['value']['record']['event_code'],'0251')
        for path in self.paths.intermediate.rglob('rejected.jsonl'):
            self.assertEqual(base64.b64decode(json.loads(path.read_text())['record']['raw_row']),b'invalid\xff\n')
        resumed = self.cli(['resume',replay['run_id']])
        self.assertEqual(resumed['publication']['acknowledged_this_execution'],0)
        self.assertEqual(len(self.consume_all()),6)
        # A new incremental namespace publishes the same archives once, then skips them across runs.
        args = ['incremental','--start',START.isoformat(),'--end',END.isoformat(),
                '--bootstrap-servers',self.bootstrap,'--topic-prefix',self.prefix,'--batch-size','2']
        first = self.cli(args)
        second = self.cli(args)
        self.assertEqual(first['publication']['acknowledged_this_execution'],6)
        self.assertEqual(second['publication']['acknowledged_this_execution'],0)
        self.assertEqual(second['source_counts']['downloaded_this_execution'],0)
        all_records = self.consume_all()
        self.assertEqual(len(all_records),12)
        self.assertEqual(len({r['value']['record_id'] for r in all_records}),6)
        maximum = self.cli(['replay','--start',START.isoformat(),'--end',END.isoformat(),'--rate','0',
                            '--datasets','events','--feeds','main',
                            '--bootstrap-servers',self.bootstrap,'--topic-prefix',self.prefix])
        self.assertEqual(maximum['publication']['acknowledged_this_execution'],1)
        all_records = self.consume_all()
        self.assertEqual(len(all_records),13)
        summary = self.cli(['summary',replay['run_id']])
        self.assertEqual(summary['run_id'],replay['run_id'])
        self.evidence(all_records,[historical,replay,resumed,first,second,maximum],
                      {'paced_cli_elapsed_seconds':elapsed,'replay_metrics':replay['metrics'],
                       'replay_published':6,'incremental_published':6,'repeat_incremental_published':0,
                       'maximum_speed_replay_published':1})

    def test_real_producer_interruption_and_resume(self):
        historical = self.historical()
        settings = KafkaSettings(self.bootstrap,self.prefix,batch_size=1)
        producer = KafkaPublisher(settings)
        original = producer.publish_batch
        calls = [0]
        def interrupt(records,**kwargs):
            calls[0] += 1
            if calls[0] == 2:
                raise KeyboardInterrupt()
            return original(records,**kwargs)
        producer.publish_batch = interrupt
        before = set((self.paths.manifests/'runs').iterdir())
        with self.assertRaises(KeyboardInterrupt):
            run(self.paths,fixture_client(self.fixture),operation='replay',start=START,end=END,
                kafka=settings,publisher=producer)
        new_dir = next(iter(set((self.paths.manifests/'runs').iterdir())-before))
        interrupted = json.loads((new_dir/'report.json').read_text())
        self.assertEqual(interrupted['state'],'interrupted')
        self.assertEqual(len(self.consume_all()),1)
        resumed = self.cli(['resume',interrupted['run_id']])
        self.assertEqual(resumed['publication']['acknowledged_this_execution'],5)
        consumed = self.consume_all()
        self.assertEqual(len(consumed),6)
        self.assertEqual(len({r['value']['record_id'] for r in consumed}),6)
        self.evidence(consumed,[historical,interrupted,resumed],{'resumed_published':5})

    def test_delivery_failure_is_not_completed_progress(self):
        historical = self.historical()
        settings = KafkaSettings('localhost:1',self.prefix,batch_size=1,delivery_timeout_ms=1000)
        report = run(self.paths,fixture_client(self.fixture),operation='replay',start=START,end=END,
                     datasets=('events',),feeds=('main',),kafka=settings)
        self.assertEqual(report['state'],'incomplete')
        self.assertEqual(report['rows'],{'total':2,'accepted':1,'rejected':1})
        self.assertEqual(report['publication']['acknowledged_this_execution'],0)
        self.assertEqual(report['publication']['failed_this_execution'],1)
        self.assertEqual(report['publication']['committed'],0)
        self.assertFalse(report['items'][0]['publication']['complete'])
        self.assertEqual(self.consume_all(),[])
        self.evidence([],[historical,report],{'failed_publications':1})

    def test_invalid_missing_and_unavailable_sources(self):
        (self.fixture/'20261106000000.export.CSV.zip').write_bytes(b'broken archive evidence')
        (self.fixture/'20261106000000.mentions.CSV.zip').unlink()
        index = self.fixture/'masterfilelist-translation.txt'
        index.write_text(''.join(line for line in index.read_text().splitlines(True) if '.gkg.csv.zip' not in line))
        settings = KafkaSettings(self.bootstrap,self.prefix,batch_size=2)
        report = run(self.paths,fixture_client(self.fixture,retries=0),operation='incremental',
                     start=START,end=END,kafka=settings)
        self.assertEqual(report['state'],'incomplete')
        self.assertEqual(report['statuses'],{'failed':1,'missing':1,'published':3,'unavailable':1})
        self.assertEqual(report['rows'],{'total':6,'accepted':3,'rejected':3})
        self.assertEqual(report['publication']['acknowledged_this_execution'],3)
        invalid = next((self.paths.bronze/'_invalid').rglob('*.zip'))
        self.assertEqual(invalid.read_bytes(),b'broken archive evidence')
        self.assertEqual(len(list(self.paths.manifests.glob('sources/*/*/*/source.json'))),3)
        consumed = self.consume_all()
        self.assertEqual(len(consumed),3)
        self.assertNotIn(('events','main'),{(r['value']['dataset'],r['value']['feed']) for r in consumed})
        self.evidence(consumed,[report],{'invalid':1,'missing':1,'unavailable':1})
