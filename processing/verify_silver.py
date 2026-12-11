"""Milestone 2 real Kafka/Structured Streaming/S3/JDBC canonical parity gate."""
from ingestion.publisher.security import client_config
from dataclasses import replace
from datetime import datetime
import json
from pathlib import Path
import sys
import time
import uuid

from confluent_kafka.admin import AdminClient,NewTopic
from ingestion.publisher.kafka import KafkaPublisher,KafkaSettings
from storage.bronze.remote import Bronze
from storage.config import Settings
from storage.control import Control
from storage.local import atomic_json,now
from storage.manifests import artifact,identity
from storage.objects import Objects
from storage.publication import publish
from storage.silver import SCHEMA,Silver
from .fixtures import promote_fixture,rows
from .streaming.envelopes import decode_partition
from .streaming.job import spark_session,start


def run(directory,bootstrap,ivy,completion=False):
    begun=time.monotonic();started=now();root=Path(directory).resolve();root.mkdir(parents=True,exist_ok=True)
    if (root/'input.json').exists():
        raise ValueError('Verification uses a fresh directory; retain previous attempts')
    key=uuid.uuid4().hex[:12];prefix='p3-silver-'+key
    canonical=Settings.environment('CANONICAL');ingestion=Settings.environment('INGESTION')
    c=Control(canonical.control_dsn);i=Control(ingestion.control_dsn)
    b=Bronze(canonical,Objects(canonical,role='OWNER'),c)
    writer=Bronze(ingestion,Objects(ingestion,role='BRONZE'),i)
    assert not any(r['state']!='COMPLETE' for r in c.rows('operations'))
    old_heads=c.rows('heads')
    admin=AdminClient(client_config(bootstrap))
    topics=[prefix+'.'+d for d in ('events','mentions','gkg')]
    for f in admin.create_topics([NewTopic(t,3,1) for t in topics]).values():f.result(15)
    count=2 if completion else 1
    versions=[promote_fixture(writer,root/'archives',key,d,'20261101000000',b''.join(rows(d,count=count)))['id']
              for d in ('events','mentions','gkg')]
    batch=writer.freeze('p3_silver_'+key,versions,*artifact())
    manifests={v:b.registered(v) for v in versions}
    publisher=KafkaPublisher(KafkaSettings(bootstrap_servers=bootstrap,topic_prefix=prefix))
    try:
        publications=[publish(writer,v,publisher,'p3_'+key) for v in versions]
    finally:publisher.close()
    # Controlled identical deliveries use the same transport projection as the durable publisher.
    from ingestion.publisher.kafka import message
    from ingestion.downloader.sources import Source
    from ingestion.publisher.parsing import PARSERS
    from dataclasses import asdict
    from storage.local import dumps
    from ingestion.parsers import PARSER_VERSION
    duplicate=KafkaPublisher(KafkaSettings(bootstrap_servers=bootstrap,topic_prefix=prefix))
    try:
        for v,m in manifests.items():
            source=Source(m['dataset'],m['feed'],m['source_slot_utc'],m['source_filename'],m['source_url'])
            parsed=PARSERS[source.dataset](next(rows(source.dataset)),source_id=v,row_number=1)
            record={'schema_version':PARSER_VERSION,'dataset':source.dataset,'feed':source.feed,
                    'file_id':source.file_id,'file_version_id':v,'source_url':source.url,
                    'source_sha256':m['sha256'],'record':json.loads(dumps(asdict(parsed)))}
            routing,value=message(record,source,'controlled-duplicate')
            receipt=duplicate.publish_batch([(prefix+'.'+source.dataset,routing,value,1)])
            assert not any(r['error'] for r in receipt)
    finally:duplicate.close()
    contract={'schema':'m06-checkpoint-v1','query_epoch':key,'bootstrap':bootstrap,
              'cluster_id':admin.list_topics(timeout=10).cluster_id,'artifact':artifact()[1],
              'batch_id':batch['id'],'destination':publications[0]['destination'],
              'initial_offsets':{t:{str(p):0 for p in range(3)} for t in topics}}
    atomic_json(root/'input.json',{'contract':contract,'versions':versions,'batch_id':batch['id'],
                                 'publications':publications,'started_at':started})
    settings=replace(canonical,namespace='p3_stream_'+key)
    reference=replace(canonical,namespace='p3_batch_'+key)
    spark=spark_session(settings,ivy)
    batches=[]
    try:
        stamp=datetime.fromisoformat(batch['manifest']['created_at_utc'])
        engine=Silver(settings,b,spark)
        if completion:
            from .streaming.control import Consumer
            consumer=Consumer(c,contract,manifests,{p['source_version']:p['id'] for p in publications},settings.namespace)
        def handle(frame,plan):
            worker_settings=replace(settings,control_dsn='',catalog_password='')
            evidence=settings.warehouse.rstrip('/')+'/transport-quarantine/'+key
            incoming=spark.createDataFrame(frame.rdd.mapPartitions(lambda part:decode_partition(
                part,manifests,stamp,settings=worker_settings,evidence_prefix=evidence)),SCHEMA)
            if completion:
                with c.owner('canonical') as owner:
                    result=engine.apply(batch['id'],incoming,{'kind':'stream',**plan},identity('m06-silver',key,plan),owner=owner['token'])
                    _,frames=engine.read_head()
                    state=consumer.advance(plan,frames)
                    assert consumer.advance(plan,frames)==state
                    atomic_json(root/f'completion-{plan["batch_id"]}.json',state)
            else:
                result=engine.apply(batch['id'],incoming,{'kind':'stream',**plan},identity('m06-silver',key,plan))
            batches.append({'plan':plan,'operation':result['id'],'counts':result['counts']})
            atomic_json(root/'batches.json',{'batches':batches})
        query=start(spark,bootstrap,root/'checkpoint',contract,handle,max_offsets=3 if completion else 100,available_now=True)
        if not query.awaitTermination(600):query.stop();raise TimeoutError('Silver verification timed out')
        ref=Silver(reference,b,spark);ref.ingest(batch['id'])
        head,actual=engine.read_head();refhead,expected=ref.read_head()
        for name in actual:
            assert not actual[name].exceptAll(expected[name]).limit(1).count(), name
            assert not expected[name].exceptAll(actual[name]).limit(1).count(), name
        assert all(actual[d].count()==count for d in ('events','mentions','gkg'))
        if completion:
            assert len(batches)>=2
            state=c.get('heads',consumer.key)
            assert state['complete_versions']==sorted(versions)
        assert all(c.get('heads',h['id'])==h for h in old_heads)
        result={'result':'PASS','started_at':started,'finished_at':now(),'command':sys.argv,
                'duration_seconds':time.monotonic()-begun,'exit_status':0,'batch_id':batch['id'],
                'topic_prefix':prefix,'partitions_per_topic':3,'published':3*count+3,'canonical_facts':3*count,
                'consumer_completion_verified':completion,
                'checkpoint':str(root/'checkpoint'),'stream_head':head,'reference_head':refhead,
                'canonical_parity':'bidirectional full-row exceptAll, all five tables',
                'original_heads_preserved':True,'batches':batches}
        atomic_json(root/'result.json',result);print(json.dumps(result))
    finally:
        spark.stop();c.close();i.close()
