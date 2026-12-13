"""Real query lifecycle, bounded timer submission, and retained failure evidence."""
from dataclasses import replace
import json
import os
from pathlib import Path
import signal
from threading import Event
import time
import uuid

from confluent_kafka import TopicPartition
from confluent_kafka.admin import AdminClient,OffsetSpec
from storage.config import Settings
from storage.local import atomic_json,locked,now
from .checkpoints import offsets
from .dispatcher import Dispatcher
from .job import spark_session,start
from .pipeline import Pipeline


def validate_source(contract,checkpoint):
    from ingestion.publisher.security import client_config
    admin=AdminClient(client_config(contract['bootstrap']))
    md=admin.list_topics(timeout=10)
    if md.cluster_id!=contract['cluster_id']:raise ValueError('Kafka cluster incarnation changed')
    from ingestion.publisher.kafka import topic_ids
    actual_ids = topic_ids(admin, list(contract['initial_offsets']))
    for t,parts in contract['initial_offsets'].items():
        if t not in md.topics or sorted(md.topics[t].partitions)!=sorted(map(int,parts)):
            raise ValueError('Kafka topic/partition inventory changed')
        expected_id = contract.get('destination',{}).get('topics',{}).get(t,{}).get('id')
        actual_id = actual_ids[t]
        if expected_id not in (None, 'unavailable'):
            if actual_id != expected_id:
                raise ValueError('Kafka topic incarnation changed or cannot be verified')
        elif actual_id != 'unavailable':
            raise ValueError('Legacy topic identity is unbound; freeze a reviewed new epoch')
        elif not contract.get('destination', {}).get('epoch'):
            raise ValueError('Topic IDs unavailable; explicit managed epoch required')
    committed=Path(checkpoint)/'commits'
    ids=[int(p.name) for p in committed.iterdir() if p.name.isdecimal()] if committed.exists() else []
    needed=offsets(checkpoint,max(ids)) if ids else contract['initial_offsets']
    for t,parts in needed.items():
        for p,value in parts.items():
            tp=TopicPartition(t,int(p))
            low=admin.list_offsets({tp:OffsetSpec.earliest()})[tp].result(10).offset
            high=admin.list_offsets({tp:OffsetSpec.latest()})[tp].result(10).offset
            if value<low or value>high:raise ValueError('Checkpoint offsets expired/truncated; explicit Bronze replay required')


def run(contract_path,directory,ivy,*,seconds=None,available_now=False,clock_file=None,
        timer_interval=60,fault_stage=None,gold_mode='per-batch'):
    import sys
    contract=json.loads(Path(contract_path).read_text());root=Path(directory).resolve();root.mkdir(parents=True,exist_ok=True)
    from storage.manifests import artifact
    if contract.get('schema')!='m06-checkpoint-v1' or contract['artifact']!=artifact()[1]:
        raise ValueError('Unsupported execution contract or changed artifact')
    checkpoint=root/'checkpoint';validate_source(contract,checkpoint)
    runid=uuid.uuid4().hex;begun=time.monotonic();started=now();stop=Event()
    old_handlers={s:signal.signal(s,lambda *_:stop.set()) for s in (signal.SIGINT,signal.SIGTERM)}
    settings=replace(Settings.environment('CANONICAL'),namespace=contract['silver_namespace'])
    spark=None;pipeline=None;dispatcher=None;query=None;failed=True;error=None;owner=None
    lease=None;lease_held=False
    result={'run_id':runid,'started_at':started,'command':sys.argv,'checkpoint':str(checkpoint),
            'contract':str(Path(contract_path).resolve()),'pid':os.getpid(),'fault_stage':fault_stage,'gold_mode':gold_mode}
    try:
        lease=locked(root/'query-lock');lease.__enter__();lease_held=True
        spark=spark_session(settings,ivy);pipeline=Pipeline(settings,spark,contract,gold_mode=gold_mode)
        dispatcher=Dispatcher(initializer=lambda:spark._jvm.org.apache.spark.sql.SparkSession.setActiveSession(spark._jsparkSession))
        def inject(stage):
            if fault_stage==stage:
                marker=root/('injected-'+stage.replace(':','_')+'.json')
                if not marker.exists():
                    atomic_json(marker,{'stage':stage,'run_id':runid,'at':now()})
                    raise InterruptedError('Controlled fixture interruption: '+stage)
        def handle(frame,plan):return dispatcher.call(pipeline.process,frame,plan,inject)
        query=start(spark,contract['bootstrap'],checkpoint,contract,handle,
                    max_offsets=contract.get('max_offsets',1000),available_now=available_now,trigger='1 second')
        deadline=time.monotonic()+seconds if seconds is not None else None
        tick=None;next_tick=time.monotonic()
        while query.isActive and not stop.is_set():
            if deadline is not None and time.monotonic()>=deadline:break
            if tick is not None and tick.done():tick.result();tick=None
            if time.monotonic()>=next_tick and tick is None:
                clock=(json.loads(Path(clock_file).read_text())['clock'] if clock_file else
                       contract.get('initial_clock',max(contract['ends'])))
                tick=dispatcher.submit(pipeline.tick,clock,inject);next_tick=time.monotonic()+timer_interval
            query.awaitTermination(.2)
        if tick is not None:tick.result()
        # Stop submission, drain canonical work, then stop the query and its source tasks.
        dispatcher.call(lambda:None)
        if query.isActive:query.stop()
        if query.exception() is not None:raise RuntimeError(str(query.exception()))
        result['progress']=[json.loads(p.json) for p in query.recentProgress]
        if gold_mode=='epoch':
            result['epoch_gold']=pipeline.epoch_gold()
            if available_now and result['epoch_gold']['state']!='ACCEPTED':
                raise RuntimeError('Frozen epoch drained without an accepted Gold generation over complete Silver')
        failed=False
    except BaseException as exc:
        error=type(exc).__name__;result['error_type']=error
        raise
    finally:
        if query is not None and query.isActive:query.stop()
        if dispatcher is not None:dispatcher.close();result['dispatcher']=dispatcher.events
        if pipeline is not None:
            owner=pipeline.c.get('owners','canonical')
            result['owner']=owner;result['query_epoch']=contract['query_epoch']
            result['silver_namespace']=settings.namespace
            result['gold_namespace']=contract['gold_namespace']
            pipeline.close()
        if spark is not None:spark.stop();result['spark_stopped']=True
        result.update(finished_at=now(),duration_seconds=time.monotonic()-begun,exit_status=1 if failed else 0)
        atomic_json(root/'runs'/f'{runid}.json',result)
        if failed and owner and owner['state']=='RUNNING':
            atomic_json(root/'runs'/f'{runid}.stopped-proof.json',result)
        if lease_held:lease.__exit__(None,None,None)
        for s,h in old_handlers.items():signal.signal(s,h)


def recover_fixture(proof_path):
    """Explicit test recovery after a recorded stopped process, never automatic failover."""
    from storage.control import Control
    proof=json.loads(Path(proof_path).read_text())
    if not proof.get('spark_stopped') or not proof.get('fault_stage') or proof['exit_status']!=1:
        raise ValueError('Recovery requires a controlled-fault stopped-task proof')
    try:os.kill(proof['pid'],0)
    except ProcessLookupError:pass
    else:raise ValueError('Old driver process is still alive')
    c=Control(Settings.environment('CANONICAL').control_dsn)
    try:
        if not proof['silver_namespace'].startswith('p3_') or not proof['gold_namespace'].startswith('p3_'):
            raise ValueError('Fixture recovery is restricted to isolated p3 namespaces')
        for op in c.rows('operations'):
            if op['state']!='COMPLETE' and op.get('namespace',op.get('plan',{}).get('namespace')) not in (
                    proof['silver_namespace'],proof['gold_namespace']):
                raise ValueError('Unrelated unfinished operation prevents fixture recovery')
        c.release_owner('canonical',proof['owner']['token'],previous_owner_stopped=True)
        atomic_json(Path(proof_path).with_suffix('.recovered.json'),{'at':now(),'token':proof['owner']['token'],
                    'result':'RELEASED_FOR_EXPLICIT_FIXTURE_RETRY','proof':str(proof_path)})
    finally:c.close()
