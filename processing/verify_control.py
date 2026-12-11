"""Real SQL claim/ownership and native zero-input consumer completion fixtures."""
from ingestion.publisher.security import client_config
from dataclasses import replace
from datetime import datetime
import json
from pathlib import Path
import sys
import uuid

from confluent_kafka.admin import AdminClient,NewTopic
from ingestion.publisher.kafka import KafkaPublisher,KafkaSettings
from storage.bronze.remote import Bronze
from storage.config import Settings
from storage.control import Control
from storage.objects import Objects
from storage.manifests import artifact,identity
from storage.local import atomic_json,now
from storage.publication import publish
from storage.silver import Silver,SCHEMA
from .fixtures import promote_fixture
from .streaming.control import Consumer,claim,validate_claim
from .streaming.job import spark_session


def run(directory,bootstrap,ivy):
    root=Path(directory).resolve();root.mkdir(parents=True,exist_ok=False)
    key=uuid.uuid4().hex[:12];settings=replace(Settings.environment('CANONICAL'),namespace='p3_empty_'+key)
    ingestion=Settings.environment('INGESTION');c=Control(settings.control_dsn);other=Control(settings.control_dsn)
    i=Control(ingestion.control_dsn);b=Bronze(settings,Objects(settings,role='OWNER'),c)
    writer=Bronze(ingestion,Objects(ingestion,role='BRONZE'),i)
    prefix='p3-empty-'+key;admin=AdminClient(client_config(bootstrap))
    topics=[prefix+'.'+d for d in ('events','mentions','gkg')]
    for f in admin.create_topics([NewTopic(t,3,1) for t in topics]).values():f.result(15)
    sources=[promote_fixture(writer,root/'archives',key,'events','20261101000000',b''),
             promote_fixture(writer,root/'archives',key,'gkg','20261101000000',b'invalid\xff\n')]
    versions=[s['id'] for s in sources];batch=writer.freeze('p3_empty_'+key,versions,*artifact())
    pub=KafkaPublisher(KafkaSettings(bootstrap_servers=bootstrap,topic_prefix=prefix))
    try:publications=[publish(writer,v,pub,key) for v in versions]
    finally:pub.close()
    manifests={v:b.registered(v) for v in versions}
    offsets={t:{str(p):0 for p in range(3)} for t in topics}
    contract={'query_epoch':key,'destination':publications[0]['destination'],'initial_offsets':offsets}
    plan={'query_epoch':key,'batch_id':0,'offsets':{'start':offsets,'end':offsets}}
    consumer=Consumer(c,contract,manifests,{p['source_version']:p['id'] for p in publications},settings.namespace)
    spark=spark_session(settings,ivy)
    checks={}
    try:
        with c.owner('canonical') as owner:
            try:
                with other.owner('canonical'):raise AssertionError('Competing owner accepted')
            except RuntimeError:checks['competing_owner_rejected']=True
            engine=Silver(settings,b,spark)
            engine.apply(batch['id'],spark.createDataFrame([],SCHEMA),{'kind':'stream',**plan},
                         identity('m06-empty',key),owner=owner['token'])
            _,frames=engine.read_head()
            def interrupt(stage):
                if stage=='COMPLETION_PLANNED':raise InterruptedError('fixture after durable intent')
            try:consumer.advance(plan,frames,interrupt)
            except InterruptedError:checks['completion_intent_interruption']=True
            assert c.get('heads',consumer.key) is None
            # New DB connection reads committed intent; runtime continues under the original owner.
            assert any(r.get('query')==consumer.key for r in other.rows('dirty'))
            state=consumer.advance(plan,frames)
            assert state['complete_versions']==sorted(versions)
            assert consumer.advance(plan,frames)==state
            checks['empty_and_all_rejected_accounted_without_facts']=True
            try:consumer.advance({**plan,'query_epoch':'wrong'},frames)
            except ValueError:checks['wrong_epoch_rejected']=True
            missing={**plan,'batch_id':1,'offsets':{'start':{t:{str(p):1 for p in range(3)} for t in topics},'end':offsets}}
            try:consumer.advance(missing,frames)
            except ValueError:checks['missing_earlier_input_rejected']=True
            head=c.get('heads',settings.namespace)
            ref=claim(c,'p3_empty_gold_'+key,key,settings.namespace,['2026-11-01T01:00:00+00:00'],now(),owner['token'])
            validate_claim(c,ref,head)
            newer=claim(c,'p3_empty_gold_'+key,key,settings.namespace,ref['ends'],ref['as_of'],owner['token'])
            try:validate_claim(c,ref,head)
            except ValueError:checks['stale_claim_rejected']=True
            try:validate_claim(c,newer,{**head,'changed':'fixture'})
            except ValueError:checks['stale_input_rejected']=True
        assert len(checks)==7,checks
        result={'result':'PASS','command':sys.argv,'finished_at':now(),'checks':checks,'versions':versions,
                'publications':[p['id'] for p in publications],'exit_status':0,'query':consumer.key,
                'namespace':settings.namespace,'canonical_facts':0,'records_published':0}
        atomic_json(root/'result.json',result);print(json.dumps(result))
    finally:spark.stop();c.close();other.close();i.close()
