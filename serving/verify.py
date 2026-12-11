"""Reproducible real Kafka -> M06 -> M07 -> Grafana local acceptance experiment."""
from dataclasses import replace
import argparse
import json
import os
from pathlib import Path
import statistics
import subprocess
import sys
import time
from storage.local import atomic_json,now
from storage.config import Settings as StorageSettings
from storage.control import Control
from storage.objects import Objects
from storage.repairs import Repairs
from serving.config import Settings
from serving.clickhouse.client import Client
from serving.publisher import Publisher


def prepare(source,directory):
    from processing.experiments import clone,duplicate_current
    path=clone(source,directory,training=True)
    contract=json.loads(path.read_text());contract['max_offsets']=60
    atomic_json(path,contract);duplicate_current(path)
    atomic_json(Path(directory)/'prepared.json',{'at':now(),'command':sys.argv,'contract':str(path),
                'input':'retained deterministic Bronze corpus, fresh three-partition replay topics, two controlled duplicates; late inputs held'})
    print(path)


def run(root):
    root=Path(root).resolve();path=root/'contract.json';contract=json.loads(path.read_text())
    if (root/'result.json').exists():raise ValueError('Retain completed evidence; use a fresh experiment directory')
    begun=time.monotonic();started=now();commands=[]
    def execute(label,args,expected=0):
        command=[sys.executable,'-B','-m',*args];stamp=now();start=time.monotonic()
        with (root/(label+'.log')).open('x') as out:
            status=subprocess.run(command,stdout=out,stderr=subprocess.STDOUT,timeout=1200).returncode
        item={'command':command,'started_at':stamp,'duration_seconds':time.monotonic()-start,'exit_status':status,'log':str(root/(label+'.log'))}
        commands.append(item);atomic_json(root/'commands.json',{'commands':commands})
        if status!=expected:raise AssertionError(label+' returned '+str(status)+'; see '+item['log'])
    runtime=['processing','run','--contract',str(path),'--directory',str(root/'runtime')]
    publishing=['serving','publish','--gold-namespace',contract['gold_namespace'],'--directory',str(root/'publication')]
    ch=Client(Settings.environment());c=Control(StorageSettings.environment('CANONICAL').control_dsn)
    objects=Objects(StorageSettings.environment('CANONICAL'),role='OWNER')
    p=Publisher(c,ch,objects,contract['gold_namespace'])
    scope={'scope':contract['gold_namespace']}
    def active():return ch.query('SELECT * FROM active_releases WHERE scope={scope:String}',scope)
    def inspect(label):
        head=c.get('heads','gold:'+contract['gold_namespace']);act=active()
        data={'at':now(),'accepted_head':head,'active':act,'repair':c.get('repairs','repair:gold:'+contract['gold_namespace'])}
        atomic_json(root/(label+'.json'),data);return head,act
    try:
        execute('m06-initial',runtime+['--available-now'])
        batches=list((root/'runtime/checkpoint.batches').glob('*.complete.json'))
        assert len(batches)>=2
        execute('m07-stage-interruption',publishing+['--fault','STAGED:windows'],1)
        assert active()==[]
        execute('m07-first',publishing);head_a,act_a=inspect('first-release')
        assert act_a[0]['source_generation']==head_a['generation_id']
        execute('m07-identical-retry',publishing)
        assert active()==act_a
        expected=ch.query('''SELECT count,denominator,expected,rank FROM active_bursts WHERE scope={scope:String}
          AND window_end=parseDateTime64BestEffort({end:String},6,'UTC') AND dimension_kind='theme' AND dimension='X' AND width_minutes=15''',
          {**scope,'end':contract['ends'][-1]})
        assert expected[0]['count']==15 and expected[0]['denominator']==20 and expected[0]['rank']==1
        assert abs(expected[0]['expected']-2)<1e-10
        Repairs(c).plan(contract['gold_namespace'],'phase4-pending-'+contract['query_epoch'],'Verify visible last-good serving status before late correction')
        with c.lock('m07-writer:'+p.target):status=p.refresh()
        assert status['pending_correction'] and active()==act_a
        atomic_json(root/'pending-correction.json',{'status':status,'active':act_a})
        from processing.experiments import publish_late
        publish_late(path)
        execute('m06-late-repair',runtime+['--available-now'])
        execute('m07-authorization-interruption',publishing+['--fault','AUTHORIZED'],1)
        assert active()==act_a
        execute('m07-authorization-restart',['serving','resume','--gold-namespace',contract['gold_namespace']])
        head_b,act_b=inspect('late-release')
        assert act_b[0]['source_generation']==head_b['generation_id'] and act_b[0]['sequence']>act_a[0]['sequence']
        assert c.get('repairs','repair:gold:'+contract['gold_namespace'])['state']=='COMPLETE'
        # An idle timer produces the next complete declared scope without new Kafka rows.
        clock=root/'clock.json';atomic_json(clock,{'clock':contract['scheduled_ends'][0]})
        execute('m06-quiet-endpoint',runtime+['--seconds','5','--clock-file',str(clock),'--timer-interval','1'])
        execute('m07-marker-response-interruption',publishing+['--fault','ACTIVATED'],1)
        execute('m07-marker-response-restart',['serving','resume','--gold-namespace',contract['gold_namespace']])
        head_c,act_c=inspect('final-release')
        assert act_c[0]['source_generation']==head_c['generation_id'] and act_c[0]['sequence']>act_b[0]['sequence']
        # Mirror a previously authorized older marker; sequence selection must not roll back.
        old=next(r for r in c.rows('heads') if r.get('plan',{}).get('publication_id')==act_a[0]['publication_id'])
        ch.insert('activations',[old['activation']]);assert active()==act_c
        # Full value equality against the immutable verified plan inventory for all outputs.
        record=next(r for r in c.rows('heads') if r.get('plan',{}).get('publication_id')==act_c[0]['publication_id'])
        from serving.projection import digest
        counts={}
        for name,inventory in record['plan']['inventory'].items():
            rows=ch.query('SELECT * FROM active_'+name+' WHERE scope={scope:String}',scope)
            assert digest(rows)==(inventory['count'],inventory['sha256']);counts[name]=len(rows)
        with c.lock('m07-writer:'+p.target):p.refresh()
        from serving.dashboard.verify import run as verify_dashboard
        dashboard=verify_dashboard(contract['gold_namespace'],act_c[0]['publication_id'],contract['ends'][-1].replace('T',' ').replace('+00:00','')+'.000000')
        atomic_json(root/'dashboard-result.json',dashboard)
        reader=Client(Settings.environment('reader'));times=[]
        for _ in range(20):
            start=time.monotonic();reader.query('SELECT dimension,count,score,rank FROM active_bursts WHERE scope={scope:String} AND dimension_kind=\'theme\' ORDER BY window_end,width_minutes,rank',scope);times.append(time.monotonic()-start)
        assert c.get('owners','canonical')['state']=='STOPPED'
        result={'result':'PASS','started_at':started,'finished_at':now(),'command':sys.argv,
                'duration_seconds':time.monotonic()-begun,'commands':commands,'contract':str(path),
                'topic_inventory':contract['destination'],'initial_micro_batches':len(batches),
                'checkpoint':str(root/'runtime/checkpoint'),'scope':contract['gold_namespace'],
                'generations':[head_a['generation_id'],head_b['generation_id'],head_c['generation_id']],
                'sequences':[act_a[0]['sequence'],act_b[0]['sequence'],act_c[0]['sequence']],
                'counts':counts,'dashboard':dashboard,'query_benchmark':{'iterations':20,
                 'median_seconds':statistics.median(times),'p95_seconds':sorted(times)[18],'max_seconds':max(times)},
                'limitations':'Local single-node services; controlled publisher exceptions, not hard-kill/host loss; no multi-node or representative historical accuracy claim'}
        atomic_json(root/'result.json',result);print('Phase 4 E2E PASS',root)
    finally:c.close()


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode',choices=['prepare','run']);parser.add_argument('--directory',required=True,type=Path)
    parser.add_argument('--source-contract',type=Path)
    args=parser.parse_args()
    if args.mode=='prepare':
        if not args.source_contract:parser.error('--source-contract required for prepare')
        prepare(args.source_contract,args.directory)
    else:run(args.directory)
