"""Serialized canonical processing; bounded scope replacement and durable retry plans."""
from dataclasses import replace
from datetime import datetime,timedelta

from storage.control import Control
from storage.bronze.remote import Bronze
from storage.objects import Objects
from storage.silver import Silver,SCHEMA
from storage.normalize import POLICY
from storage.gold import Gold,utc
from storage.manifests import identity,artifact
from .envelopes import decode_partition
from .control import Consumer,claim


GOLD_MODES=('per-batch','epoch')


class Pipeline:
    def __init__(self,settings,spark,contract,*,gold_mode='per-batch'):
        # 'per-batch' (default): a Gold generation after every micro-batch (existing M06 behaviour).
        # 'epoch' (frozen epochs): every micro-batch applies Silver, then the existing Gold computation runs once
        # against the final Silver of the complete frozen population. Same Gold formulas; no partial-epoch Gold.
        if gold_mode not in GOLD_MODES:raise ValueError('Unknown Gold mode')
        self.gold_mode=gold_mode
        self.settings,self.spark,self.contract=settings,spark,contract
        if contract['artifact']!=artifact()[1]:raise ValueError('Pipeline artifact differs from frozen execution')
        self.c=Control(settings.control_dsn)
        self.bronze=Bronze(settings,Objects(settings,role='OWNER'),self.c)
        self.batch=self.bronze.load_batch(contract['batch_id'])
        if self.batch['artifact_digest']!=contract['artifact'] or self.batch['identity_policy_version']!=POLICY:
            raise ValueError('Frozen source inventory artifact/policy differs from execution')
        self.manifests={v:self.bronze.registered(v) for v in self.batch['versions']}
        self.silver=Silver(settings,self.bronze,spark)
        self.gold=Gold(settings,self.bronze,spark,contract['gold_namespace'])
        self.consumer=Consumer(self.c,contract,self.manifests,contract['publications'],settings.namespace)
        self.scope_key='m06:scope:'+self.gold.namespace
        scope=self.c.get('heads',self.scope_key)
        self.clock=utc(scope['clock'] if scope else contract.get('initial_clock',max(contract['ends'])))

    def epoch_silver_complete(self):
        """Every frozen source version is completely and digest-verifiably in Silver (consumer completion head)."""
        query=self.c.get('heads',self.consumer.key)
        return bool(query) and set(query.get('complete_versions',[]))==set(self.manifests)

    def epoch_gold(self):
        """Final state for an 'epoch' run: the scope generation is the accepted Gold head over complete Silver."""
        scope=self.c.get('heads',self.scope_key);head=self.c.get('heads',self.gold.head_key)
        complete=self.epoch_silver_complete()
        accepted=bool(scope and head and scope.get('generation_id')==head.get('generation_id') and complete)
        return {'state':'ACCEPTED' if accepted else 'INCOMPLETE','silver_complete':complete,
                'generation_id':(scope or {}).get('generation_id')}

    def ends(self,clock):
        prior=self.c.get('heads',self.scope_key)
        return sorted(set(self.contract['ends'])|set((prior or {}).get('ends',[]))|
                      {e for e in self.contract.get('scheduled_ends',[]) if utc(e)<=clock})

    def _plan(self,key,kind,clock,source=None):
        old=self.c.get('dirty',key)
        if old:return old
        ends=self.ends(clock)
        value={'id':key,'kind':kind,'query_epoch':self.contract['query_epoch'],'state':'PENDING',
               'clock':clock.isoformat(),'source':source,'ends':ends,'as_of':self.contract['as_of'],
               'hot_ends':[e for e in ends if clock-timedelta(hours=2)<utc(e)<=clock],
               'repair_ends':[e for e in ends if utc(e)<=clock-timedelta(hours=2)]}
        self.c.put('dirty',key,value)
        return value

    def _publish(self,plan,owner,fault):
        key=plan['id'];reference=plan.get('claim')
        if reference is None:
            reference=claim(self.c,self.gold.namespace,self.contract['query_epoch'],self.settings.namespace,
                            plan['ends'],plan['as_of'],owner['token'])
            plan={**plan,'claim':reference};self.c.put('dirty',key,plan)
        repair=self.c.get('repairs','repair:'+self.gold.head_key)
        repair_ref=None
        if repair and repair['state']!='COMPLETE':
            repair_ref={'id':repair['id'],'revision':repair['revision']}
            if not any(a['revision']==repair['revision'] for a in repair['attempts']):
                repair['attempts'].append({'revision':repair['revision'],'as_of':plan['as_of'],'state':'RUNNING'})
                repair['state']='RUNNING';self.c.put('repairs',repair['id'],repair)
        accepted=self.c.get('heads',self.gold.head_key)
        recovered=self.c.get('operations',accepted['operation_id']) if accepted else None
        generation=(recovered if recovered and recovered['plan'].get('claim')==reference else
            self.gold.run(plan['ends'],plan['as_of'],self.settings.namespace,
                owner=owner['token'],claim=reference,repair=repair_ref,fault=lambda s:fault('GOLD:'+s)))
        if generation['generation_state']!='ACCEPTED':raise RuntimeError('Hot generation not accepted; plan retained')
        value={**plan,'state':'COMPLETE','generation_id':generation['id']}
        with self.c.transaction():
            self.c.put('dirty',key,value)
            self.c.put('heads',self.scope_key,{'id':self.scope_key,'kind':'m06-scope','ends':plan['ends'],
                'clock':plan['clock'],'generation_id':generation['id']})
        return value

    def _pending(self,kind):
        return [r for r in self.c.rows('dirty') if r.get('query_epoch')==self.contract['query_epoch'] and
                r.get('kind')==kind and r.get('state')!='COMPLETE']

    def process(self,frame,source_plan,fault=lambda stage:None):
        key=identity('m06-batch-plan',self.contract['query_epoch'],source_plan)
        old=self.c.get('dirty',key)
        if old and old.get('state')=='COMPLETE':return old
        pending=self._pending('m06-timer-plan')
        if pending:
            with self.c.owner('canonical') as owner:
                for timer in pending:
                    self._publish(timer,owner,fault)
                    self.clock=max(self.clock,utc(timer['clock']))
        plan=self._plan(key,'m06-batch-plan',self.clock,source_plan)
        stamp=datetime.fromisoformat(self.batch['created_at_utc']);manifests=self.manifests
        worker=replace(self.settings,control_dsn='',catalog_password='')
        evidence=self.settings.warehouse.rstrip('/')+'/transport-quarantine/'+self.contract['query_epoch']
        incoming=self.spark.createDataFrame(frame.rdd.mapPartitions(lambda p:decode_partition(
            p,manifests,stamp,settings=worker,evidence_prefix=evidence)),SCHEMA)
        with self.c.owner('canonical') as owner:
            operation=identity('m06-silver',key)
            input_plan={'kind':'stream',**source_plan}
            previous=self.c.get('operations',operation)
            if previous and previous['state']=='COMPLETE':
                # Resume this batch's interrupted Gold before entering Silver's global
                # unfinished-operation guard. Completed Silver is already receipted.
                if (previous['batch_id']!=self.batch['batch_id'] or previous['namespace']!=self.settings.namespace or
                        previous['input_digest']!=identity('silver-normalized-input-v1',self.batch['batch_id'],input_plan,self.settings.namespace)):
                    raise ValueError('Completed Silver operation does not match this immutable batch')
                result=previous
            else:
                result=self.silver.apply(self.batch['batch_id'],incoming,input_plan,
                    operation,owner=owner['token'],fault=lambda s:fault('SILVER:'+s))
            fault('AFTER_SILVER')
            _,frames=self.silver.read_head()
            self.consumer.advance(source_plan,frames,fault)
            plan={**plan,'silver_operation':result['id']};self.c.put('dirty',key,plan)
            if self.gold_mode=='epoch' and not self.epoch_silver_complete():
                # Frozen epoch: Silver for this micro-batch is receipted; Gold waits for the complete population.
                plan={**plan,'state':'COMPLETE','gold':'DEFERRED_TO_EPOCH'};self.c.put('dirty',key,plan)
                return plan
            return self._publish(plan,owner,fault)

    def tick(self,clock,fault=lambda stage:None):
        clock=utc(clock)
        if clock>utc(self.contract['as_of']):raise ValueError('Observation clock exceeds frozen availability clock')
        if clock<self.clock:raise ValueError('Observation clock regressed')
        self.clock=clock
        if self._pending('m06-batch-plan'):return {'state':'WAITING_FOR_SOURCE_RETRY'}
        head=self.c.get('heads',self.settings.namespace)
        if head is None:
            publications=self.consumer.publications_snapshot()
            if (len(publications)!=len(self.contract['publications']) or
                    any(p['state']!='COMPLETE' or p['bound']['counts']['accepted'] for p in publications.values())):
                return {'state':'WAITING_FOR_FIRST_BATCH'}
            with self.c.owner('canonical') as owner:
                empty={'query_epoch':self.contract['query_epoch'],'batch_id':-1,
                       'offsets':{'start':self.contract['initial_offsets'],'end':self.contract['initial_offsets']}}
                self.silver.apply(self.batch['batch_id'],self.spark.createDataFrame([],SCHEMA),{'kind':'stream',**empty},
                    identity('m06-zero-initialization',self.contract),owner=owner['token'])
                _,frames=self.silver.read_head();self.consumer.advance(empty,frames)
            head=self.c.get('heads',self.settings.namespace)
        if self.gold_mode=='epoch' and not self.epoch_silver_complete():
            return {'state':'WAITING_FOR_EPOCH_SILVER'}  # never compute Gold over a partial frozen epoch
        scope=self.c.get('heads',self.scope_key)
        pending=self._pending('m06-timer-plan')
        query=self.c.get('heads',self.consumer.key)
        changed_publication=query and query.get('publication_revision')!=self.consumer.publication_revision()
        repair=self.c.get('repairs','repair:'+self.gold.head_key)
        if (not pending and scope and scope['ends']==self.ends(clock) and
                not changed_publication and (not repair or repair['state']=='COMPLETE')):
            return {'state':'IDLE','clock':clock.isoformat()}
        with self.c.owner('canonical') as owner:
            if changed_publication:
                _,frames=self.silver.read_head()
                self.consumer.advance(query['last_plan'],frames,reconcile=True)
            if pending:return self._publish(pending[0],owner,fault)
            key=identity('m06-timer-plan',self.contract['query_epoch'],clock.isoformat(),
                         self.c.get('heads',self.settings.namespace),self.ends(clock),repair)
            plan=self._plan(key,'m06-timer-plan',clock)
            fault('TIMER_PLANNED')
            return self._publish(plan,owner,fault)

    def close(self):self.c.close()
