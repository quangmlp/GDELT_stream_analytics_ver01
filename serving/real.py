"""Retained real HTTP-source Events/Mentions/GKG replay through unchanged M06."""
from ingestion.publisher.security import client_config
import argparse
from datetime import timedelta
import json
from pathlib import Path
import subprocess
import sys
import time
import uuid
from confluent_kafka.admin import AdminClient,NewTopic
from ingestion.parsers.common import timestamp
from ingestion.publisher.kafka import KafkaPublisher,KafkaSettings
from storage.bronze.remote import Bronze
from storage.config import Settings as StorageSettings
from storage.control import Control
from storage.objects import Objects
from storage.publication import publish,destination
from storage.manifests import artifact
from storage.local import atomic_json,now
from processing.evidence import snapshot
from serving.config import Settings
from serving.clickhouse.client import Client
from serving.projection import digest


DATASETS=('events','mentions','gkg')


def select_slot(control,bronze,slot):
    """Exactly one verified HTTP archive per dataset and feed for one real slot."""
    selected=[]
    for row in control.rows('sources'):
        source=row.get('source',{})
        if row['state']=='REGISTERED' and source.get('slot')==slot and 'data.gdeltproject.org' in source.get('url',''):
            m=bronze.registered(row['id'])
            if m.get('retrieval_transport')=='http':selected.append(m)
    keys={(m['dataset'],m['feed']) for m in selected}
    if len(selected)!=6 or keys!={(d,f) for d in DATASETS for f in ('main','translingual')}:
        raise ValueError('Require exactly one verified HTTP archive for all three datasets and both feeds at the selected slot')
    return selected


def end_offsets(admin,topics,partitions):
    """Latest (high-watermark) offset of EVERY partition: the offset the next record receives.

    Used as Spark's inclusive startingOffsets, so no partition may be omitted.
    """
    from confluent_kafka import TopicPartition
    from confluent_kafka.admin import OffsetSpec
    requests={TopicPartition(t,p):OffsetSpec.latest() for t in topics for p in range(partitions)}
    futures=admin.list_offsets(requests,request_timeout=15)
    result={t:{} for t in topics}
    for tp,future in futures.items():result[tp.topic][str(tp.partition)]=future.result(30).offset
    if any(set(v)!={str(p) for p in range(partitions)} for v in result.values()):
        raise ValueError('Offset inventory is incomplete')
    return result


def provisioned_topics(admin,c):
    """The deployment's pre-created topics; this path never creates or alters topics."""
    topics=[c['topic_prefix']+'.'+d for d in DATASETS]
    meta=admin.list_topics(timeout=15)
    if meta.cluster_id!=c['kafka_cluster_id']:raise ValueError('Kafka cluster identity differs from deployment configuration')
    for t in topics:
        found=meta.topics.get(t)
        if found is None or found.error or set(found.partitions)!=set(range(c['topic_partitions'])):
            raise ValueError('Provisioned topic missing or partition inventory differs: '+t+' (the initializer owns topic creation)')
    return topics


def exclusive_range(start,end,publications):
    """Prove [start,end) holds exactly this epoch's acknowledged records, nothing foreign or duplicated.

    Offsets are contiguous without transactions or compaction, and every acknowledged
    record of these publications lies inside the range; equal totals therefore mean the
    range contains no other producer's record and no duplicate send.
    """
    written=sum(end[t][p]-start[t][p] for t in start for p in start[t])
    accepted=sum(x['bound']['counts']['accepted'] for x in publications)
    for x in publications:
        for key,barrier in x['barriers'].items():
            topic,partition=key.rsplit(':',1)
            first=x.get('first_offsets',{}).get(key)
            if topic not in start or first is None or first<start[topic][partition] or barrier>end[topic][partition]:
                raise ValueError('Publication offsets fall outside the frozen range')
    if any(end[t][p]<start[t][p] for t in start for p in start[t]):raise ValueError('Kafka offset regression')
    if written!=accepted:
        raise ValueError(f'Frozen range holds {written} records but this epoch acknowledged {accepted}: '
                         'another producer or a duplicate send interleaved; the epoch is not usable')
    return {'records_in_range':written,'acknowledged':accepted,'result':'EXCLUSIVE'}


TERMINAL=('COMPLETE','ABANDONED')


def prepare_deployment(c,slot,root='/work/prepared',*,supersede=None,validate=None):
    """B1: freeze, publish to PROVISIONED topics and emit a validated M06 contract.

    Fail-closed epoch lifecycle under root/<key>/state.json: PREPARING -> PUBLISHING ->
    COMPLETE, or FAILED. Any non-terminal or FAILED earlier epoch blocks a new one until
    the operator explicitly supersedes it (recorded as ABANDONED). A new epoch always
    captures fresh offsets, so records of an abandoned partial publication are excluded;
    an existing partial epoch is never resumed with new offsets.
    """
    from confluent_kafka.admin import AdminClient
    from storage.local import locked
    root=Path(root);root.mkdir(parents=True,exist_ok=True)
    with locked(root):
        if supersede and not (root/supersede/'state.json').is_file():raise ValueError('Unknown epoch to supersede')
        for state_file in sorted(root.glob('*/state.json')):
            state=json.loads(state_file.read_text());key=state_file.parent.name
            if state['state'] in TERMINAL:continue
            if supersede!=key:
                raise ValueError(f'Prepared epoch {key} is {state["state"]}; inspect it, then rerun with --supersede {key} '
                                 'to abandon it explicitly (its records stay outside any new frozen range)')
            atomic_json(state_file,{**state,'state':'ABANDONED','abandoned_at':now(),'previous_state':state['state']})
        key=uuid.uuid4().hex[:12];directory=root/key;directory.mkdir()
        state={'key':key,'slot':slot,'state':'PREPARING','started_at':now()}
        atomic_json(directory/'state.json',state)
        try:
            return _prepare_deployment(c,slot,directory,key,state,validate)
        except BaseException as exc:
            atomic_json(directory/'state.json',{**json.loads((directory/'state.json').read_text()),
                        'state':'FAILED','failed_at':now(),'error_type':type(exc).__name__})
            raise


def _prepare_deployment(c,slot,directory,key,state,validate):
    from confluent_kafka.admin import AdminClient
    from storage.manifests import sha256
    begun=time.monotonic()
    bootstrap=f'kafka.{c["namespace"]}.svc.{c["cluster_dns"]}:9093'
    admin=AdminClient(client_config(bootstrap))
    topics=provisioned_topics(admin,c)
    settings=StorageSettings.environment('INGESTION');control=Control(settings.control_dsn)
    bronze=Bronze(settings,Objects(settings,role='BRONZE'),control)
    try:
        selected=select_slot(control,bronze,slot)
        batch=bronze.freeze('p4_real_'+key,[m['file_version_id'] for m in selected],*artifact())
        producer=KafkaPublisher(KafkaSettings(bootstrap_servers=bootstrap,topic_prefix=c['topic_prefix']))
        publications=[]
        try:
            dest=destination(producer,key)
            if dest['cluster_id']!=c['kafka_cluster_id'] or set(dest['topics'])!=set(topics):
                raise ValueError('Publication destination differs from the provisioned deployment topics')
            # Captured after freeze and destination binding, immediately before the first send.
            start=end_offsets(admin,topics,c['topic_partitions'])
            state.update(state='PUBLISHING',start_offsets=start,batch_id=batch['id'])
            atomic_json(directory/'state.json',state)
            for m in selected:
                result=publish(bronze,m['file_version_id'],producer,key,incarnation=dest);publications.append(result)
                print('Published',m['dataset'],m['feed'],result['bound']['counts'],flush=True)
        finally:producer.close()
        end=end_offsets(admin,topics,c['topic_partitions'])
        exclusivity=exclusive_range(start,end,publications)
        accepted=sum(p['bound']['counts']['accepted'] for p in publications)
        stop=timestamp(slot)+timedelta(minutes=15)
        contract={'schema':'m06-checkpoint-v1','query_epoch':key,'bootstrap':bootstrap,
                  'cluster_id':dest['cluster_id'],'destination':dest,'artifact':artifact()[1],
                  'source_artifact':snapshot(str(directory/'artifacts')),'batch_id':batch['id'],
                  'publications':{p['source_version']:p['id'] for p in publications},
                  'silver_namespace':'p4_live_'+key,'gold_namespace':'p4_real_'+key,
                  'initial_offsets':start,'ends':[stop.isoformat()],'as_of':now(),
                  'max_offsets':max(1,min(2000,accepted//2))}
        if validate is not None:validate(contract)
        atomic_json(directory/'contract.json',contract)
        atomic_json(directory/'input.json',{'started_at':state['started_at'],'finished_at':now(),'command':sys.argv,
            'duration_seconds':time.monotonic()-begun,'source_manifests':selected,'frozen_batch':batch,
            'publications':publications,'accepted_transport_records':accepted,
            'offsets':{'start_inclusive':start,'end_exclusive':end,'semantics':'latest offsets captured before the first send '
                       'and after the last acknowledgement; contract initial_offsets = start'},
            'exclusivity':exclusivity,
            'historical_qualification':'One retained quarter-hour of real source data, both feeds; no eligible 28-day historical qualification'})
        checksums={name:sha256((directory/name).read_bytes()) for name in ('contract.json','input.json')}
        atomic_json(directory/'checksums.json',checksums)
        atomic_json(directory/'state.json',{**state,'state':'COMPLETE','completed_at':now(),'end_offsets':end,
                                             'contract_sha256':checksums['contract.json']})
        # Operator output: identity and digest of the contract, never credentials.
        print(json.dumps({'prepared_epoch':key,'directory':str(directory),'contract_sha256':checksums['contract.json'],
                          'contract_json':(directory/'contract.json').read_text()},sort_keys=True),flush=True)
        return {'key':key,'directory':directory,'contract':contract,'contract_sha256':checksums['contract.json']}
    finally:control.close()


def prepare(root,slot):
    root=Path(root).resolve();root.mkdir(parents=True,exist_ok=False);started=now();begun=time.monotonic()
    settings=StorageSettings.environment('INGESTION');c=Control(settings.control_dsn)
    bronze=Bronze(settings,Objects(settings,role='BRONZE'),c)
    try:
        selected=select_slot(c,bronze,slot)
        key=uuid.uuid4().hex[:12];prefix='p4-real-'+key;bootstrap='localhost:9092'
        import os
        bootstrap=os.environ.get('KAFKA_BOOTSTRAP_SERVERS',bootstrap)
        topics=[prefix+'.'+name for name in ('events','mentions','gkg')]
        admin=AdminClient(client_config(bootstrap))
        for future in admin.create_topics([NewTopic(t,3,1) for t in topics]).values():future.result(15)
        batch=bronze.freeze('p4_real_'+key,[m['file_version_id'] for m in selected],*artifact())
        producer=KafkaPublisher(KafkaSettings(bootstrap_servers=bootstrap,topic_prefix=prefix))
        publications=[]
        try:
            dest=destination(producer,key)
            for m in selected:
                result=publish(bronze,m['file_version_id'],producer,key,incarnation=dest);publications.append(result)
                print('Real published',m['dataset'],m['feed'],result['bound']['counts'],flush=True)
        finally:producer.close()
        accepted=sum(p['bound']['counts']['accepted'] for p in publications)
        end=timestamp(slot)+timedelta(minutes=15)
        contract={'schema':'m06-checkpoint-v1','query_epoch':key,'bootstrap':bootstrap,
                  'cluster_id':dest['cluster_id'],'destination':dest,'artifact':artifact()[1],
                  'source_artifact':snapshot(),'batch_id':batch['id'],
                  'publications':{p['source_version']:p['id'] for p in publications},
                  'silver_namespace':'p4_live_'+key,'gold_namespace':'p4_real_'+key,
                  'initial_offsets':{t:{str(p):0 for p in range(3)} for t in topics},
                  'ends':[end.isoformat()],'as_of':now(),'max_offsets':max(1,min(2000,accepted//2))}
        atomic_json(root/'contract.json',contract)
        atomic_json(root/'input.json',{'started_at':started,'finished_at':now(),'command':sys.argv,
            'duration_seconds':time.monotonic()-begun,'source_manifests':selected,'frozen_batch':batch,
            'publications':publications,'accepted_transport_records':accepted,
            'historical_qualification':'One retained quarter-hour of real source data, both feeds; no eligible 28-day historical qualification'})
        print('Prepared real-data contract',root/'contract.json',flush=True)
    finally:c.close()


def layout(root,paths=None):
    """Local single-directory defaults; a deployment passes its split Job layout explicitly."""
    root=Path(root).resolve()
    value={'contract':root/'contract.json','input':root/'input.json','runtime':root/'runtime',
           'publication':root/'publication','output':root}
    value.update({k:Path(v) for k,v in (paths or {}).items()})
    if set(value)!={'contract','input','runtime','publication','output'}:raise ValueError('Unknown verification path')
    return value


def run(root,*,verify_only=False,paths=None,identities=None):
    """Run (local) or verify the real-slot M06/M07/M08 result.

    Verify-only uses the local harness's commands.json when present. Split deployment
    Jobs have no subprocess record: they pass `identities` gathered from the actual
    execution evidence instead; nothing is synthesized when neither exists.
    """
    path=layout(root,paths);root=path['output'];root.mkdir(parents=True,exist_ok=True)
    contract=json.loads(path['contract'].read_text());commands=[];started=now();begun=time.monotonic()
    def execute(label,args):
        cmd=[sys.executable,'-B','-m',*args];stamp=now();start=time.monotonic()
        with (root/(label+'.log')).open('x') as log:status=subprocess.run(cmd,stdout=log,stderr=subprocess.STDOUT,timeout=1800).returncode
        commands.append({'command':cmd,'started_at':stamp,'duration_seconds':time.monotonic()-start,
                         'exit_status':status,'log':str(root/(label+'.log'))})
        atomic_json(root/'commands.json',{'commands':commands})
        if status!=0:raise AssertionError(label+' failed; see retained log')
    if not verify_only:
        execute('m06-real',['processing','run','--contract',str(path['contract']),'--directory',str(path['runtime']),'--available-now'])
        execute('m07-real',['serving','publish','--gold-namespace',contract['gold_namespace'],'--directory',str(path['publication'])])
    elif identities is not None:commands=None
    elif (root/'commands.json').is_file():commands=json.loads((root/'commands.json').read_text())['commands']
    else:raise ValueError('No commands.json: split-Job verification must pass the actual execution identities')
    c=Control(StorageSettings.environment('CANONICAL').control_dsn);ch=Client(Settings.environment('reader'))
    try:
        scope={'scope':contract['gold_namespace']};release=ch.query('SELECT * FROM active_releases WHERE scope={scope:String}',scope)[0]
        head=c.get('heads','gold:'+contract['gold_namespace']);assert release['source_generation']==head['generation_id']
        plan=c.get('operations',head['operation_id'])['plan'];silver=c.get('heads',contract['silver_namespace'])
        assert len(silver['complete_source_versions'])==6
        receipt=next(r for r in c.rows('heads') if r.get('plan',{}).get('publication_id')==release['publication_id'])
        counts={}
        for name,inventory in receipt['plan']['inventory'].items():
            rows=ch.query('SELECT * FROM active_'+name+' WHERE scope={scope:String}',scope)
            assert digest(rows)==(inventory['count'],inventory['sha256']);counts[name]=len(rows)
        bursts=ch.query("SELECT eligibility,count() AS rows,max(support) AS max_support FROM active_bursts WHERE scope={scope:String} GROUP BY eligibility ORDER BY eligibility",scope)
        assert not any(row['eligibility']=='RANKED' for row in bursts),'One quarter-hour must not qualify a historical burst'
        from serving.dashboard.verify import run as verify_dashboard
        endpoint=(timestamp(json.loads(path['input'].read_text())['source_manifests'][0]['source_slot_utc'])+timedelta(minutes=15)).strftime('%Y-%m-%d %H:%M:%S.000000')
        dashboard=verify_dashboard(contract['gold_namespace'],release['publication_id'],endpoint,expect_ranked=False)
        atomic_json(root/'dashboard-result.json',dashboard)
        result={'result':'PASS','started_at':started,'finished_at':now(),'command':sys.argv,'commands':commands,
                **({'execution_identities':identities} if identities is not None else {}),
                'duration_seconds':time.monotonic()-begun,'verification_only':verify_only,'scope':contract['gold_namespace'],
                'publication_id':release['publication_id'],'source_generation':release['source_generation'],
                'topic_inventory':contract['destination'],'checkpoint':str(path['runtime']/'checkpoint'),
                'micro_batches':len(list((path['runtime']/'checkpoint.batches').glob('*.complete.json'))),
                'counts':counts,'canonical_counts':silver['canonical_counts'],'input':str(path['input']),
                'baseline_eligibility':bursts,'dashboard':dashboard,'endpoint':endpoint,
                'historical_qualification':'Real single-slot replay; 15-minute source scope complete, 1h/24h and historical training incomplete; no live-news or eligible burst claim'}
        atomic_json(root/('verification-result.json' if verify_only else 'result.json'),result);print('Real-data M06/M07/M08 PASS',root,flush=True)
        return result
    finally:c.close()


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('mode',choices=['prepare','run','verify'])
    p.add_argument('--directory',required=True,type=Path);p.add_argument('--slot',default='20261106001500')
    args=p.parse_args()
    if args.mode=='prepare':prepare(args.directory,args.slot)
    else:run(args.directory,verify_only=args.mode=='verify')
