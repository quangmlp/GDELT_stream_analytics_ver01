"""Real idle Kafka, serialized timer, late correction and interrupted-plan experiment."""
from datetime import timedelta
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

from storage.config import Settings
from storage.control import Control
from storage.local import atomic_json,now
from .demo import T,check
from .experiments import clone,publish_late,duplicate_current
from .streaming.runtime import recover_fixture


def run(source_contract,directory,ivy):
    contract_path=clone(source_contract,directory,training=True);root=Path(directory).resolve()
    contract=json.loads(contract_path.read_text());duplicate_current(contract_path)
    clock=root/'clock.json';atomic_json(clock,{'clock':T.isoformat()})
    observer=Control(Settings.environment('CANONICAL').control_dsn)
    processes=[];commands=[]
    def launch(extra=()):
        log=root/f'process-{len(processes)}.log'
        command=[sys.executable,'-B','-m','processing','run','--contract',str(contract_path),
                 '--directory',str(root/'runtime'),'--ivy',ivy,'--clock-file',str(clock),'--timer-interval','1',*extra]
        out=log.open('w');p=subprocess.Popen(command,stdout=out,stderr=subprocess.STDOUT);out.close()
        processes.append(p);commands.append({'command':command,'log':str(log),'pid':p.pid,'started_at':now()})
        return p
    def wait(p,predicate,limit=600):
        deadline=time.monotonic()+limit
        while time.monotonic()<deadline:
            value=predicate()
            if value:return value
            if p.poll() is not None:raise RuntimeError('Runtime exited before expected state; inspect '+str(root))
            time.sleep(1)
        raise TimeoutError('Timer experiment state timed out')
    def scope():return observer.get('heads','m06:scope:'+contract['gold_namespace'])
    try:
        p=launch();initial=wait(p,scope)
        atomic_json(root/'initial-scope.json',initial)
        atomic_json(clock,{'clock':(T+timedelta(minutes=30)).isoformat()})
        expected=sorted(set(contract['ends']+contract['scheduled_ends']))
        advanced=wait(p,lambda:(v if (v:=scope()) and v['ends']==expected else None))
        atomic_json(root/'idle-advanced-scope.json',advanced)
        time.sleep(2);assert scope()['generation_id']==advanced['generation_id']
        publication=publish_late(contract_path)
        repair_seen=None
        def completed():
            nonlocal repair_seen
            repair=observer.get('repairs','repair:gold:'+contract['gold_namespace'])
            if repair and repair['state']!='COMPLETE':repair_seen=repair;atomic_json(root/'pending-late-repair.json',repair)
            query=observer.get('heads','m06:query:'+contract['query_epoch'])
            v=scope()
            return v if (query and len(query['complete_versions'])==len(contract['publications']) and
                         repair and repair['state']=='COMPLETE' and v['generation_id']!=advanced['generation_id']) else None
        final=wait(p,completed)
        assert repair_seen and repair_seen['dependencies']['training_days']==28
        p.send_signal(signal.SIGTERM);assert p.wait(90)==0
        runfiles=[f for f in (root/'runtime/runs').glob('*.json') if 'proof' not in f.name]
        records=[json.loads(f.read_text()) for f in runfiles]
        events=[e for r in records for e in r['dispatcher']]
        assert any(t['function']=='tick' and b['function']=='process' and
                   b['started']<t['submitted']<b['finished'] for t in events for b in events)
        assert all(events[n]['finished']<=events[n+1]['started'] for n in range(len(events)-1))
        check(root,ivy,late=True,training=True)
        interruption=interrupted_timer(contract_path,root/'interruption',ivy)
        result={'result':'PASS','finished_at':now(),'commands':commands,'exit_status':0,
                'initial':initial,'idle_advanced':advanced,'final':final,'late_records':sum(x['bound']['counts']['accepted'] for x in publication),
                'timer_during_batch_serialized':True,'pause_resume':True,'orderly_stop':True,
                'interrupted_timer_recovery':interruption,
                'older_windows_queued':repair_seen['ends'],'baseline_dependency_days':28}
        atomic_json(root/'timer-result.json',result)
        print(json.dumps(result))
    finally:
        for p in processes:
            if p.poll() is None:p.send_signal(signal.SIGTERM);p.wait(90)
        observer.close()


def interrupted_timer(source_contract,directory,ivy):
    path=clone(source_contract,directory);root=Path(directory).resolve();contract=json.loads(path.read_text())
    clock=root/'clock.json';atomic_json(clock,{'clock':T.isoformat()})
    c=Control(Settings.environment('CANONICAL').control_dsn);children=[]
    def launch(fault=False):
        command=[sys.executable,'-B','-m','processing','run','--contract',str(path),'--directory',str(root/'runtime'),
                 '--ivy',ivy,'--clock-file',str(clock),'--timer-interval','1']
        if fault:command+=['--fault','TIMER_PLANNED']
        out=(root/('failure.log' if fault else 'resume.log')).open('w')
        p=subprocess.Popen(command,stdout=out,stderr=subprocess.STDOUT);out.close();children.append(p);return p
    def wait(p,predicate):
        deadline=time.monotonic()+600
        while time.monotonic()<deadline:
            if value:=predicate():return value
            if p.poll() is not None:raise RuntimeError('Interrupted timer child exited unexpectedly')
            time.sleep(1)
        raise TimeoutError('Interrupted timer state timeout')
    try:
        p=launch(True);key='m06:scope:'+contract['gold_namespace']
        wait(p,lambda:c.get('heads',key))
        atomic_json(clock,{'clock':(T+timedelta(minutes=30)).isoformat()})
        assert p.wait(300)!=0
        proof=next((root/'runtime/runs').glob('*.stopped-proof.json'))
        recover_fixture(proof)
        p=launch();expected=sorted(set(contract['ends']+contract['scheduled_ends']))
        final=wait(p,lambda:(v if (v:=c.get('heads',key)) and v['ends']==expected else None))
        p.send_signal(signal.SIGTERM);assert p.wait(90)==0
        result={'result':'PASS','proof':str(proof),'final_scope':final,'checkpoint':str(root/'runtime/checkpoint')}
        atomic_json(root/'timer-recovery-result.json',result);return result
    finally:
        for p in children:
            if p.poll() is None:p.send_signal(signal.SIGTERM);p.wait(90)
        c.close()
