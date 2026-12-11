"""Opt-in real stopped-driver/receipt recovery against a retained independent reference.

No Docker, schema changes, original-head updates or automatic production takeover.
Each failure/resume pair runs in separate processes and keeps its checkpoint/logs.
"""
from dataclasses import replace
from datetime import datetime
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import unittest

from processing.experiments import clone
from processing.streaming.runtime import recover_fixture
from processing.streaming.job import spark_session
from processing.comparison import compare,GOLD_EXCLUSIONS
from storage.config import Settings
from storage.control import Control
from storage.objects import Objects
from storage.bronze.remote import Bronze
from storage.silver import Silver
from storage.gold import Gold
from storage.local import atomic_json,now


@unittest.skipUnless(os.environ.get('RUN_PHASE3_RECOVERY')=='1','Opt-in real Kafka/Spark/S3/JDBC failure and restart experiments')
class RecoveryTests(unittest.TestCase):
    def test_actual_failures_resume_and_match_independent_reference(self):
        base=Path(os.environ['PHASE3_REFERENCE_CONTRACT']).resolve()
        reference=json.loads(Path(os.environ['PHASE3_REFERENCE_RESULT']).read_text())
        source=json.loads(base.read_text())
        self.assertEqual(reference['result'],'PASS')
        self.assertEqual(reference['input_batch'],source['batch_id'])
        root=Path(os.environ['PHASE3_RECOVERY_ROOT']).resolve();root.mkdir(parents=True,exist_ok=False)
        stages=['SILVER:COMMITTED:observations','AFTER_SILVER','COMPLETION_PLANNED','GOLD:windows','GOLD:accepted']
        results=[]
        for stage in stages:
            with self.subTest(stage=stage):
                begun=time.monotonic();started=now();directory=root/stage.replace(':','_')
                contract_path=clone(base,directory);contract=json.loads(contract_path.read_text())
                self.assertEqual(contract['batch_id'],reference['input_batch'],'Recovery must use identical frozen source/artifact/timestamp')
                runtime=directory/'runtime'
                command=[sys.executable,'-B','-m','processing','run','--contract',str(contract_path),
                         '--directory',str(runtime),'--ivy','.local-data/phase3/ivy','--available-now']
                commands=[]
                def execute(suffix,args):
                    log=directory/(suffix+'.log')
                    with log.open('w') as out:
                        result=subprocess.run(command+args,stdout=out,stderr=subprocess.STDOUT,timeout=600)
                    commands.append({'command':command+args,'log':str(log),'exit_status':result.returncode})
                    return result.returncode
                self.assertNotEqual(execute('failure',['--fault',stage]),0)
                proofs=list((runtime/'runs').glob('*.stopped-proof.json'));self.assertEqual(len(proofs),1)
                proof=json.loads(proofs[0].read_text());self.assertTrue(proof['spark_stopped'])
                self.assertEqual(proof['fault_stage'],stage)
                c=Control(Settings.environment('CANONICAL').control_dsn)
                before=c.get('heads','gold:'+contract['gold_namespace'])
                staged=[r['id'] for r in c.rows('operations') if r['state']!='COMPLETE' and
                        r.get('plan',{}).get('namespace')==contract['gold_namespace']]
                c.close()
                recover_fixture(proofs[0])
                self.assertEqual(execute('resume',[]),0)
                self.assertTrue((runtime/'checkpoint/commits/0').exists())
                settings=replace(Settings.environment('CANONICAL'),namespace=contract['silver_namespace'])
                c=Control(settings.control_dsn);bronze=Bronze(settings,Objects(settings,role='OWNER'),c)
                spark=spark_session(settings,'.local-data/phase3/ivy')
                try:
                    _,actual=Silver(settings,bronze,spark).read_head()
                    _,expected=Silver(settings,bronze,spark).read_head(reference['reference_namespace'])
                    counts={}
                    for name in actual:
                        self.assertFalse(actual[name].exceptAll(expected[name]).limit(1).count(),name)
                        self.assertFalse(expected[name].exceptAll(actual[name]).limit(1).count(),name)
                        counts[name]=actual[name].count()
                    manifest,frames=Gold(settings,bronze,spark,contract['gold_namespace']).read()
                    refsettings=replace(settings,namespace=reference['reference_namespace'])
                    _,ref_frames=Gold(refsettings,bronze,spark,'p3_refgold_'+source['query_epoch'][:12]).read()
                    scope=c.get('heads','m06:scope:'+contract['gold_namespace'])
                    from pyspark.sql import functions as F
                    ends=[datetime.fromisoformat(e).replace(tzinfo=None) for e in scope['ends']]
                    checks={name:compare(frame,ref_frames[name].filter(F.col('window_end').isin(ends)),GOLD_EXCLUSIONS)
                            for name,frame in frames.items()}
                    self.assertFalse(manifest['pending_correction'])
                    self.assertEqual(c.get('owners','canonical')['state'],'STOPPED')
                    if stage=='GOLD:accepted':self.assertEqual(before['generation_id'],manifest['generation_id'])
                    if stage=='GOLD:windows':self.assertEqual(staged,[manifest['generation_id']])
                    intent=json.loads((runtime/'checkpoint.batches/0.intent.json').read_text())
                    bounds=intent['offsets']
                    records=sum(end-bounds['start'][t][p] for t,parts in bounds['end'].items() for p,end in parts.items())
                    result={'stage':stage,'result':'PASS','started_at':started,'finished_at':now(),
                            'duration_seconds':time.monotonic()-begun,'commands':commands,'proof':str(proofs[0]),
                            'checkpoint':str(runtime/'checkpoint'),'canonical_counts':counts,'gold':checks,
                            'planned_transport_records':records,'source_epoch':contract['destination']['epoch'],
                            'stream_generation':manifest['generation_id'],'reference_result':os.environ['PHASE3_REFERENCE_RESULT']}
                    atomic_json(directory/'result.json',result);results.append(result)
                    print('Recovery PASS',stage,flush=True)
                finally:spark.stop();c.close()
        self.assertEqual(len(results),len(stages))
        atomic_json(root/'result.json',{'result':'PASS','cases':results,'reference':reference,'finished_at':now()})
