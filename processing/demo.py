"""Retained deterministic historical corpus and actual streaming analytical gate."""
from ingestion.publisher.security import client_config
from dataclasses import replace
from datetime import datetime,timedelta,timezone
import json
import math
from pathlib import Path
import sys
import time
import uuid

from confluent_kafka.admin import AdminClient,NewTopic
from ingestion.parsers import PARSER_VERSION
from ingestion.publisher.kafka import KafkaPublisher,KafkaSettings
from storage.bronze.remote import Bronze
from storage.config import Settings
from storage.control import Control
from storage.objects import Objects
from storage.manifests import artifact,identity
from storage.local import atomic_json,now
from storage.publication import publish,destination
from .fixtures import promote_fixture,rows
from .streaming.job import spark_session,start
from .streaming.pipeline import Pipeline

T=datetime(2026,10,9,1,tzinfo=timezone.utc)
HISTORY_X=(0,2,4,0,2,4,2)


def topic_rows(stamp,x,y,key):
    result=[]
    for n,raw in enumerate(rows('gkg',stamp,count=20,theme='',prefix=key)):
        fields=raw.decode().removesuffix('\n').split('\t')
        fields[7]=('X;' if n<x else '')+('Y;' if n<y else '')
        result.append('\t'.join(fields).encode()+b'\n')
    return b''.join(result)


def prepare(directory,bootstrap):
    root=Path(directory).resolve();root.mkdir(parents=True,exist_ok=True)
    statepath=root/'preparation.json'
    state=json.loads(statepath.read_text()) if statepath.exists() else {
        'key':uuid.uuid4().hex[:12],'sources':{},'started_at':now(),'bootstrap':bootstrap}
    if state['bootstrap']!=bootstrap:raise ValueError('Preparation broker changed')
    atomic_json(statepath,state)
    settings=Settings.environment('INGESTION');c=Control(settings.control_dsn)
    writer=Bronze(settings,Objects(settings,role='BRONZE'),c)
    key=state['key'];prefix='p3-history-'+key
    admin=AdminClient(client_config(bootstrap))
    topics=[prefix+'.'+d for d in ('events','mentions','gkg')]
    if not state.get('topics_created'):
        for f in admin.create_topics([NewTopic(t,3,1) for t in topics]).values():f.result(15)
        state['topics_created']=True;atomic_json(statepath,state)
    schedule={ (T-timedelta(days=k,minutes=15)).strftime('%Y%m%d%H%M%S'):(HISTORY_X[k-1],10)
               for k in range(1,8)}
    schedule[(T-timedelta(minutes=15)).strftime('%Y%m%d%H%M%S')]=(15,2)
    try:
        # Eight full days plus the next two slots: verified, physically stored empty archives.
        for step in range(8*96+2):
            stamp=(T-timedelta(days=8)+timedelta(minutes=15*step)).strftime('%Y%m%d%H%M%S')
            for feed in ('main','translingual'):
                sourcekey='gkg/'+feed+'/'+stamp
                if sourcekey in state['sources']:continue
                raw=topic_rows(stamp,*schedule[stamp],key+stamp) if feed=='main' and stamp in schedule else b''
                late=feed=='main' and stamp==T.strftime('%Y%m%d%H%M%S')
                if late:
                    # A later update carries a genuinely old observation; it is published after M4.
                    old=(T-timedelta(hours=3)).strftime('%Y%m%d%H%M%S')
                    raw=next(rows('gkg',old,theme='X',prefix=key+'late'))
                row=promote_fixture(writer,root/'archives',key,'gkg',stamp,raw,feed)
                state['sources'][sourcekey]=row['id']
                if late:state['late_version']=row['id']
            if step%32==0:
                atomic_json(statepath,state);print('registered slots',step+1,flush=True)
        stamp=(T-timedelta(minutes=15)).strftime('%Y%m%d%H%M%S')
        for dataset in ('events','mentions'):
            sourcekey=dataset+'/main/'+stamp
            if sourcekey not in state['sources']:
                state['sources'][sourcekey]=promote_fixture(writer,root/'archives',key,dataset,stamp,
                    b''.join(rows(dataset,stamp,prefix=key)))['id']
        atomic_json(statepath,state)
        batch=writer.freeze('p3_history_'+key,sorted(state['sources'].values()),*artifact())
        publisher=KafkaPublisher(KafkaSettings(bootstrap_servers=bootstrap,topic_prefix=prefix))
        try:
            dest=destination(publisher,key)
            pubs={}
            for n,v in enumerate(batch['bound']['versions']):
                pubs[v]=identity('m04-publication-v1',v,PARSER_VERSION,bootstrap,prefix,key)
                if v!=state['late_version']:publish(writer,v,publisher,key,incarnation=dest)
                if n%100==0:print('published source inventories',n,flush=True)
        finally:publisher.close()
        contract={'schema':'m06-checkpoint-v1','query_epoch':key,'bootstrap':bootstrap,
                  'cluster_id':dest['cluster_id'],'destination':dest,'artifact':artifact()[1],
                  'batch_id':batch['id'],'publications':pubs,'gold_namespace':'p3_gold_'+key,
                  'silver_namespace':'p3_live_'+key,'initial_offsets':{t:{str(p):0 for p in range(3)} for t in topics},
                  'ends':[T.isoformat()],'as_of':now(),'late_version':state['late_version']}
        atomic_json(root/'contract.json',contract)
        atomic_json(root/'fixture.json',{'kind':'synthetic','history_x':HISTORY_X,'documents_per_window':20,
            'current_x':15,'current_y':2,'current_end':T.isoformat(),'sources':len(pubs),
            'archives':[{'version':v,'sha256':c.get('sources',v)['sha256']} for v in pubs],
            'prepared_at':now(),'artifact':artifact()[1],'command':sys.argv,'exit_status':0})
        print('prepared',root/'contract.json',flush=True)
    finally:c.close()


def assert_numerical(manifest,frames,late=False,training=False):
    """Independent fixture arithmetic, not a call to the metric implementation."""
    samples=[x/20 for x in HISTORY_X]
    if training:samples[0]=1/21
    mean=sum(samples)/7
    std=math.sqrt(sum((p-mean)**2 for p in samples)/6)
    result=[]
    rows=frames['bursts'].filter("dimension_kind='theme' AND dimension='X'").collect()
    for row in rows:
        if row.window_end.replace(tzinfo=timezone.utc)!=T:continue
        n=21 if late and row.width_minutes==1440 else 20
        x=16 if late and row.width_minutes==1440 else 15
        assert row.support==7 and row['count']==x and row.denominator==n
        expected={'expected':n*mean,'excess':x-n*mean,'share':x/n,
                  'lift':(x/n+.0001)/(mean+.0001)-1,'score':(x/n-mean)/max(std,.0001)}
        for column,value in expected.items():assert abs(row[column]-value)<1e-10,(column,row[column],value)
        assert row.eligibility=='RANKED' and row.rank==1
        result.append({'width':row.width_minutes,'count':x,'denominator':n,'support':row.support,'score':row.score,
                       'expected':row.expected,'excess':row.excess,'lift':row.lift,'rank':row.rank})
    assert len(result)==3,result
    return result


def run(directory,ivy):
    root=Path(directory).resolve();contract=json.loads((root/'contract.json').read_text())
    begun=time.monotonic();started=now()
    settings=replace(Settings.environment('CANONICAL'),namespace=contract['silver_namespace'])
    spark=spark_session(settings,ivy);pipeline=Pipeline(settings,spark,contract)
    try:
        query=start(spark,contract['bootstrap'],root/'checkpoint',contract,pipeline.process,max_offsets=1000,available_now=True)
        if not query.awaitTermination(1200):query.stop();raise TimeoutError('Historical stream timed out')
        manifest,frames=pipeline.gold.read()
        numerical=assert_numerical(manifest,frames)
        result={'result':'PASS','command':sys.argv,'started_at':started,'finished_at':now(),'exit_status':0,
                'duration_seconds':time.monotonic()-begun,'generation':manifest['generation_id'],
                'checkpoint':str(root/'checkpoint'),'scope':contract['ends'],'numerical':numerical,
                'consumer_completed':len(pipeline.c.get('heads',pipeline.consumer.key)['complete_versions']),
                'source_count':len(contract['publications']),'late_source_not_published':contract['late_version']}
        atomic_json(root/'m4-result.json',result);print(json.dumps(result))
    finally:pipeline.close();spark.stop()


def check(directory,ivy,late=False,training=False):
    """Read and independently verify an accepted fixture without rewriting its inputs."""
    from storage.gold import Gold
    root=Path(directory).resolve();contract=json.loads((root/'contract.json').read_text())
    settings=replace(Settings.environment('CANONICAL'),namespace=contract['silver_namespace'])
    c=Control(settings.control_dsn);spark=spark_session(settings,ivy)
    try:
        gold=Gold(settings,Bronze(settings,Objects(settings,role='OWNER'),c),spark,contract['gold_namespace'])
        manifest,frames=gold.read()
        numerical=assert_numerical(manifest,frames,late,training)
        result={'result':'PASS','mode':'read-only independent numerical check','command':sys.argv,
                'checked_at':now(),'exit_status':0,'generation':manifest['generation_id'],
                'numerical':numerical,'execution_evidence':str(root/'runtime/runs' if late else root.parent/'history-m4.log'),
                'pending_correction':manifest['pending_correction']}
        assert not result['pending_correction']
        atomic_json(root/('late-check-result.json' if late else 'm4-check-result.json'),result);print(json.dumps(result))
    finally:spark.stop();c.close()
