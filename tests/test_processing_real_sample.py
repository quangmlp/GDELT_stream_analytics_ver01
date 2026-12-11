"""Opt-in retained HTTP-source replay, actual streaming and independent Bronze reference."""
from datetime import timedelta
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import unittest
import uuid

from confluent_kafka.admin import AdminClient,NewTopic
from ingestion.parsers.common import timestamp
from ingestion.publisher.kafka import KafkaPublisher,KafkaSettings
from storage.config import Settings
from storage.control import Control
from storage.bronze.remote import Bronze
from storage.objects import Objects
from storage.publication import publish
from storage.manifests import artifact
from storage.local import atomic_json,now
from processing.evidence import snapshot
from processing.batch.reference import run as reference


@unittest.skipUnless(os.environ.get('RUN_PHASE3_REAL_SAMPLE')=='1','Opt-in retained real-source Kafka/Spark/S3/JDBC and batch comparison')
class RealSourceTests(unittest.TestCase):
    def test_retained_real_gkg_full_archive_stream_and_reference(self):
        begun=time.monotonic();started=now();key=uuid.uuid4().hex[:12]
        root=Path(os.environ['PHASE3_REAL_ROOT']).resolve();root.mkdir(parents=True,exist_ok=False)
        version=os.environ['PHASE3_REAL_SOURCE_VERSION'];bootstrap=os.environ.get('KAFKA_BOOTSTRAP_SERVERS','localhost:9092')
        settings=Settings.environment('INGESTION');c=Control(settings.control_dsn)
        bronze=Bronze(settings,Objects(settings,role='BRONZE'),c)
        manifest=bronze.registered(version)
        self.assertEqual(manifest['retrieval_transport'],'http');self.assertEqual(manifest['dataset'],'gkg')
        prefix='p3-real-'+key;admin=AdminClient({'bootstrap.servers':bootstrap})
        topics=[prefix+'.'+d for d in ('events','mentions','gkg')]
        for future in admin.create_topics([NewTopic(t,3,1) for t in topics]).values():future.result(15)
        batch=bronze.freeze('p3_real_'+key,[version],*artifact())
        producer=KafkaPublisher(KafkaSettings(bootstrap_servers=bootstrap,topic_prefix=prefix))
        publication_start=time.monotonic()
        try:publication=publish(bronze,version,producer,key)
        finally:producer.close()
        publication_seconds=time.monotonic()-publication_start
        self.assertEqual(publication['bound']['counts']['rejected'],0,'Use a parser-clean real sample; reject accounting is a separate fixture')
        accepted=publication['bound']['counts']['accepted'];self.assertGreater(accepted,0)
        contract={'schema':'m06-checkpoint-v1','query_epoch':key,'bootstrap':bootstrap,
                  'cluster_id':publication['destination']['cluster_id'],'destination':publication['destination'],
                  'artifact':artifact()[1],'source_artifact':snapshot(),'batch_id':batch['id'],
                  'publications':{version:publication['id']},'silver_namespace':'p3_live_'+key,
                  'gold_namespace':'p3_gold_'+key,'initial_offsets':{t:{str(p):0 for p in range(3)} for t in topics},
                  'ends':[(timestamp(manifest['source_slot_utc'])+timedelta(minutes=15)).isoformat()],
                  'as_of':now(),'max_offsets':max(1,min(1000,accepted//2))}
        path=root/'contract.json';atomic_json(path,contract)
        atomic_json(root/'input.json',{'source_manifest':manifest,'publication':publication,'frozen_batch':batch,
                    'publication_seconds':publication_seconds,'acknowledged_records_per_publication_second':accepted/publication_seconds})
        c.close()
        command=[sys.executable,'-B','-m','processing','run','--contract',str(path),
                 '--directory',str(root/'runtime'),'--ivy','.local-data/phase3/ivy','--available-now']
        with (root/'stream.log').open('w') as out:
            status=subprocess.run(command,stdout=out,stderr=subprocess.STDOUT,timeout=1200).returncode
        self.assertEqual(status,0,'See '+str(root/'stream.log'))
        intents=list((root/'runtime/checkpoint.batches').glob('*.complete.json'))
        self.assertGreaterEqual(len(intents),2)
        reference(path,root/'reference','.local-data/phase3/ivy')
        comparison=json.loads((root/'reference/reference-result.json').read_text())
        self.assertEqual(comparison['result'],'PASS')
        result={'result':'PASS','started_at':started,'finished_at':now(),'duration_seconds':time.monotonic()-begun,
                'command':sys.argv,'runtime_command':command,'exit_status':0,'source_version':version,
                'source_sha256':manifest['sha256'],'source_transport':'http','publication_counts':publication['bound']['counts'],
                'topic_prefix':prefix,'partitions_per_topic':3,'micro_batches':len(intents),
                'checkpoint':str(root/'runtime/checkpoint'),'comparison':comparison,
                'historical_qualification':'Retained single archive; representative historical baseline remains unqualified'}
        atomic_json(root/'result.json',result)
        print('Real source streaming/reference PASS',version,flush=True)
