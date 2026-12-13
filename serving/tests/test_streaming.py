"""Streaming two-pass publication: digest compatibility, chunk independence, faults and retries (no services)."""
from copy import deepcopy
import random
import unittest
from types import SimpleNamespace
from unittest.mock import patch
from serving.publisher import Publisher
from serving.projection import digest,project,project_row,row_hash,Inventory,digest_sorted,encoded
from serving.clickhouse.client import Unavailable
from serving.tests.test_publication import ControlFixture,ObjectsFixture,accepted_fixture


def gold_rows(generation,n,seed=1):
    """Realistic typed rows for all three outputs (floats incl. integral values, nulls, arrays, unicode)."""
    r=random.Random(seed);windows,baselines,bursts=[],[],[]
    for i in range(n):
        end=f'2026-12-10 {i%24:02d}:{(i//24)%4*15:02d}:00.000000'
        windows.append({'generation_id':generation,'window_end':end,'width_minutes':[15,60,1440][i%3],'metric':'A03',
            'dimension_kind':'theme','dimension':f'THEME_{i}_ü','count':r.randint(0,99),'denominator':100,
            'share':r.choice([0.0,1.0,r.random()]),'hhi':None,'coverage':r.random(),'latitude':None,'longitude':-1.52472,
            'sources':[f'src{j}' for j in range(i%4)],'evidence':[f'https://e.example/{i}/{j}' for j in range(i%3)],
            'missing_sources':0,'source_complete':True,'quality_complete':i%2==0,'population':'web_documents_v1'})
        baselines.append({'generation_id':generation,'window_end':end,'width_minutes':15,'dimension_kind':'theme',
            'dimension':f'THEME_{i}_ü','support':r.randint(0,28),'mean_share':r.random(),'stddev_share':None,
            'training_cutoff':end,'training_ends':[end]})
        bursts.append({'generation_id':generation,'window_end':end,'width_minutes':15,'dimension_kind':'theme',
            'dimension':f'THEME_{i}_ü','count':1,'denominator':2,'share':0.5,'support':0,'expected':None,'excess':None,
            'lift':None,'score':None,'eligibility':'INSUFFICIENT_HISTORY','rank':None})
    return {'windows':windows,'baselines':baselines,'bursts':bursts}


class StatefulClickHouse:
    """ReplacingMergeTree FINAL semantics (last row per (scope, publication_id, row_key)), physical rows counted,
    deterministic insert failures: before the insert commits or after it committed."""
    def __init__(self):
        self.settings=SimpleNamespace(url='http://stateful',database='fixture');self.tables={};self.inserts=0
        self.fail_on_insert=None;self.fail_after_commit=False

    def insert(self,table,rows):
        self.inserts+=1
        if self.fail_on_insert==self.inserts and not self.fail_after_commit:raise Unavailable('injected before commit')
        self.tables.setdefault(table,[]).extend(deepcopy(rows))
        if self.fail_on_insert==self.inserts:raise Unavailable('injected after commit')

    def final(self,table,scope,pub=None):
        if table=='activations':
            last={}
            for r in self.tables.get(table,[]):
                if r['scope']==scope:last[r['sequence']]=r
            return list(last.values())
        last={}
        for r in self.tables.get(table,[]):
            if r['scope']==scope and (pub is None or r['publication_id']==pub):last[(r['publication_id'],r['row_key'])]=r
        return [deepcopy(v) for v in last.values()]

    def query(self,sql,params):
        table=sql.split('FROM ')[1].split()[0]
        rows=self.final(table,params['scope'],params.get('pub'))
        return [r for r in rows if 'seq' not in params or r['sequence']==params['seq']]

    def stream(self,sql,params):yield from self.query(sql,params)

    def physical(self,table):return len(self.tables.get(table,[]))

    def active(self,scope):
        acts=self.final('activations',scope)
        return max(acts,key=lambda r:r['sequence']) if acts else None


class Fixture(unittest.TestCase):
    def setUp(self):
        self.c=ControlFixture();self.o=ObjectsFixture();self.ch=StatefulClickHouse()

    def publisher(self,chunk=7):
        with patch.dict('os.environ',{'M07_INSERT_CHUNK_ROWS':str(max(100,chunk))}):p=Publisher(self.c,self.ch,self.o,'fixture')
        p.chunk_rows=chunk  # small chunks to exercise boundaries (production bounds 100..20000 are tested separately)
        return p

    def generation(self,name='g1',n=40):
        head,manifest,_=accepted_fixture(self.c,self.o,name)
        return head,manifest,gold_rows(name,n)


class Compatibility(Fixture):
    def test_streaming_inventory_equals_the_existing_digest_definition(self):
        rows=gold_rows('g',257)
        for name,data in rows.items():
            inv=Inventory()
            for v in data:inv.add(project_row(name,v,'s','p'))
            self.assertEqual(inv.finalize(),digest(project(name,data,'s','p')),name)
        self.assertEqual(digest_sorted([]),digest([]))

    def test_plan_and_staged_content_are_independent_of_chunk_boundaries(self):
        results=[]
        for chunk in (1,7,100,5000):
            self.setUp();head,manifest,rows=self.generation(n=63)
            record=self.publisher(chunk).publish(head,manifest,rows)
            staged={n:sorted(encoded(r) for r in self.ch.final(n,'fixture')) for n in rows}
            results.append((record['plan']['inventory'],record['plan']['publication_id'],staged))
        self.assertTrue(all(r==results[0] for r in results))

    def test_inventory_matches_the_legacy_publisher_plan(self):
        head,manifest,rows=self.generation(n=50)
        record=self.publisher().publish(head,manifest,rows)
        legacy={n:dict(zip(('count','sha256'),digest(project(n,d,'fixture',record['plan']['publication_id'])))) for n,d in rows.items()}
        self.assertEqual(record['plan']['inventory'],legacy)
        self.assertEqual(record['state'],'ACTIVE');self.assertEqual(self.ch.active('fixture')['publication_id'],record['plan']['publication_id'])

    def test_duplicate_dimensional_keys_are_refused_before_any_staging(self):
        head,manifest,rows=self.generation(n=5);rows['bursts'].append(deepcopy(rows['bursts'][0]))
        with self.assertRaisesRegex(ValueError,'Duplicate Gold dimensional key'):self.publisher().publish(head,manifest,rows)
        self.assertEqual([self.ch.physical(n) for n in rows],[0,0,0]);self.assertIsNone(self.ch.active('fixture'))

    def test_chunk_size_bounds(self):
        for bad in ('99','20001'):
            with patch.dict('os.environ',{'M07_INSERT_CHUNK_ROWS':bad}),self.assertRaises(ValueError):Publisher(self.c,self.ch,self.o,'fixture')


class Faults(Fixture):
    def assert_nothing_new_active(self,before,stage=None):
        self.assertEqual(self.ch.active('fixture'),before)  # the visible release never changes on failure
        reserved=(self.c.get('heads',self.p.key+':sequence') or {}).get('sequence')
        # Authorization durably reserves the next sequence before ClickHouse visibility (existing contract);
        # every earlier failure leaves the sequence untouched.
        self.assertEqual(reserved,(before or {}).get('sequence')+(1 if stage=='AUTHORIZED' else 0))

    def crash_at(self,stage):
        def fault(s):
            if s==stage:raise InterruptedError(s)
        return fault

    def run_fault_then_retry(self,stage=None,insert=None,after_commit=False):
        self.p=self.publisher()
        first=self.p.publish(*self.generation('g0',10))  # an existing active release that must stay untouched
        head,manifest,rows=self.generation('g1')  # the newer accepted generation being published
        before=self.ch.active('fixture')
        self.ch.fail_on_insert=None if insert is None else self.ch.inserts+insert;self.ch.fail_after_commit=after_commit
        with self.assertRaises((InterruptedError,Unavailable)):
            self.p.publish(head,manifest,rows,self.crash_at(stage) if stage else (lambda s:None))
        self.assert_nothing_new_active(before,stage)
        self.ch.fail_on_insert=None
        retry=self.p.publish(head,manifest,rows)
        self.assertEqual(retry['state'],'ACTIVE');self.assertEqual(retry['activation']['sequence'],first['activation']['sequence']+1)
        for name in rows:
            got=sorted(row_hash(r) for r in self.ch.final(name,'fixture',retry['plan']['publication_id']))
            self.assertEqual(digest_sorted(got),(retry['plan']['inventory'][name]['count'],retry['plan']['inventory'][name]['sha256']))
        again=self.p.publish(head,manifest,rows)  # repeated execution: same activation, no new sequence
        self.assertEqual(again['activation'],retry['activation'])
        return retry

    def test_failure_during_inventory_pass(self):self.run_fault_then_retry(stage='EXPORT:baselines')
    def test_failure_during_staging_after_a_chunk(self):self.run_fault_then_retry(stage='CHUNK:windows:2')
    def test_failure_inside_insert_before_commit(self):self.run_fault_then_retry(insert=3)
    def test_failure_inside_insert_after_commit(self):self.run_fault_then_retry(insert=3,after_commit=True)
    def test_failure_after_staging_before_activation(self):
        for stage in ('STAGED:bursts','VALIDATED','AUTHORIZED'):
            with self.subTest(stage=stage):self.setUp();self.run_fault_then_retry(stage=stage)

    def test_retry_after_partial_staging_inserts_only_missing_rows(self):
        head,manifest,rows=self.generation(n=40);self.p=self.publisher(chunk=7)
        with self.assertRaises(InterruptedError):self.p.publish(head,manifest,rows,self.crash_at('CHUNK:windows:2'))
        staged_before=self.ch.physical('windows')
        self.p.publish(head,manifest,rows)
        self.assertEqual(self.ch.physical('windows'),40)  # 14 staged earlier + 26 missing; nothing inserted twice
        self.assertEqual(staged_before,14)

    def test_retry_when_all_rows_exist_inserts_nothing(self):
        head,manifest,rows=self.generation(n=30);self.p=self.publisher()
        with self.assertRaises(InterruptedError):self.p.publish(head,manifest,rows,self.crash_at('VALIDATED'))
        physical=[self.ch.physical(n) for n in rows];record=self.p.publish(head,manifest,rows)
        self.assertEqual([self.ch.physical(n) for n in rows],physical)  # no Gold row inserted again
        self.assertEqual(record['state'],'ACTIVE')

    def test_missing_staged_rows_fail_verification_without_activation(self):
        head,manifest,rows=self.generation(n=20);self.p=self.publisher()
        real=self.ch.insert
        def lossy(table,batch):real(table,batch[:-1] if table=='baselines' else batch)  # a row silently lost
        self.ch.insert=lossy
        with self.assertRaisesRegex(ValueError,'Serving content/count mismatch: baselines'):self.p.publish(head,manifest,rows)
        self.assertIsNone(self.ch.active('fixture'))

    def test_extra_or_changed_staged_rows_are_refused(self):
        for case in ('extra','changed'):
            with self.subTest(case=case):
                self.setUp();head,manifest,rows=self.generation(n=12);self.p=self.publisher()
                with self.assertRaises(InterruptedError):self.p.publish(head,manifest,rows,self.crash_at('STAGED:windows'))
                staged=self.ch.final('windows','fixture')[0]
                foreign={**staged,'row_key':'f'*64} if case=='extra' else {**staged,'count':staged['count']+1}
                self.ch.tables['windows'].append(foreign)
                with self.assertRaisesRegex(ValueError,'conflicts with immutable payload'):self.p.publish(head,manifest,rows)
                self.assertIsNone(self.ch.active('fixture'))

    def test_rows_changing_between_passes_are_refused(self):
        head,manifest,rows=self.generation(n=10);self.p=self.publisher()
        class Flaky:
            def __init__(self,data):self.data=data;self.reads=0
            def __iter__(self):
                self.reads+=1
                for i,v in enumerate(self.data):yield {**v,'count':v['count']+1} if self.reads==2 and i==3 else v
        rows['windows']=Flaky(rows['windows'])
        with self.assertRaisesRegex(ValueError,'changed between inventory and staging'):self.p.publish(head,manifest,rows)
        self.assertIsNone(self.ch.active('fixture'))

    def test_publication_activates_only_after_complete_verification(self):
        head,manifest,rows=self.generation(n=25);self.p=self.publisher()
        seen=[]
        def watch(stage):seen.append((stage,self.ch.active('fixture') is not None))
        record=self.p.publish(head,manifest,rows,watch)
        self.assertTrue(all(not active for stage,active in seen if stage!='ACTIVATED'))
        self.assertEqual(record['state'],'ACTIVE')


class TryLockControl(ControlFixture):
    """pg_try_advisory_lock semantics: a held lock is refused, never waited for."""
    def __init__(self):
        super().__init__();import threading;self.locks={};self.guard=threading.Lock()
    def lock(self,key):
        import threading
        from contextlib import contextmanager
        with self.guard:lock=self.locks.setdefault(key,threading.Lock())
        @contextmanager
        def held():
            if not lock.acquire(blocking=False):raise RuntimeError('Another operation owns this scope')
            try:yield
            finally:lock.release()
        return held()
    def put(self,table,key,value):
        with self.guard:super().put(table,key,value)


class PublicationGuard(Fixture):
    """One accepted Gold generation is released under at most one publication per target and scope."""
    def publish_as(self,digest_value,head,manifest,rows,fault=lambda s:None):
        with patch('serving.publisher.artifact',return_value=digest_value):return self.p.publish(head,manifest,rows,fault)

    def crash(self,stage):
        def fault(s):
            if s==stage:raise InterruptedError(s)
        return fault

    def release_count(self):return len(self.ch.final('activations','fixture'))

    def test_either_publication_may_authorize_first_and_the_other_is_refused(self):
        for first,second in (('old-digest','new-digest'),('new-digest','old-digest')):
            with self.subTest(first=first):
                self.setUp();head,manifest,rows=self.generation(n=12);self.p=self.publisher()
                with self.assertRaises(InterruptedError):self.publish_as(second,head,manifest,rows,self.crash('STAGED:windows'))
                winner=self.publish_as(first,head,manifest,rows)
                self.assertEqual((winner['state'],winner['activation']['sequence']),('ACTIVE',1))
                with self.assertRaisesRegex(ValueError,'already ACTIVE under publication '+winner['plan']['publication_id']):
                    self.publish_as(second,head,manifest,rows)
                self.assertEqual(self.release_count(),1)
                self.assertEqual(self.ch.active('fixture')['publication_id'],winner['plan']['publication_id'])
                self.assertEqual(self.c.get('heads',self.p.key+':sequence')['sequence'],1)

    def test_an_authorized_publication_blocks_another_and_still_resumes(self):
        head,manifest,rows=self.generation(n=10);self.p=self.publisher()
        with self.assertRaises(InterruptedError):self.publish_as('a',head,manifest,rows,self.crash('AUTHORIZED'))
        with self.assertRaisesRegex(ValueError,'already AUTHORIZED'):self.publish_as('b',head,manifest,rows)
        self.assertEqual(len(self.p.resume_authorized()),1)
        self.assertEqual((self.release_count(),self.c.get('heads',self.p.key+':sequence')['sequence']),(1,1))

    def test_refusal_happens_before_any_staging_of_the_second_plan(self):
        head,manifest,rows=self.generation(n=10);self.p=self.publisher()
        winner=self.publish_as('a',head,manifest,rows);physical=[self.ch.physical(n) for n in rows]
        with self.assertRaises(ValueError):self.publish_as('b',head,manifest,rows)
        self.assertEqual([self.ch.physical(n) for n in rows],physical)
        self.assertEqual(self.publish_as('a',head,manifest,rows)['activation'],winner['activation'])  # same-publication retry

    def test_a_new_generation_is_not_blocked_by_an_older_release(self):
        self.p=self.publisher();self.publish_as('a',*self.generation('g1',5))
        newer=self.publish_as('a',*self.generation('g2',5))
        self.assertEqual(newer['activation']['sequence'],2)

    def test_abandoned_publication_never_stages_or_authorizes_and_does_not_block(self):
        head,manifest,rows=self.generation(n=10);self.p=self.publisher()
        with self.assertRaises(InterruptedError):self.publish_as('old',head,manifest,rows,self.crash('STAGED:windows'))
        old=[v for (t,k),v in self.c.data.items() if t=='heads' and ':publication:' in k][0]['plan']['publication_id']
        with self.assertRaisesRegex(ValueError,'reason is required'):self.p.abandon(old,' ')
        record=self.p.abandon(old,'superseded by bounded-memory serving')
        self.assertEqual((record['state'],record['abandoned_from']),('ABANDONED','PLANNED'))
        self.assertEqual(self.p.abandon(old,'again')['abandon_reason'],'superseded by bounded-memory serving')  # idempotent
        staged=self.ch.physical('windows')
        with self.assertRaisesRegex(ValueError,'was abandoned'):self.publish_as('old',head,manifest,rows)
        self.assertEqual(self.ch.physical('windows'),staged)  # nothing staged after abandonment
        new=self.publish_as('new',head,manifest,rows)
        self.assertEqual((new['state'],new['activation']['sequence']),('ACTIVE',1))
        self.assertTrue(self.ch.final('windows','fixture',old))  # old staging retained, never released
        self.assertEqual(self.ch.active('fixture')['publication_id'],new['plan']['publication_id'])

    def test_authorized_or_active_publications_cannot_be_abandoned(self):
        head,manifest,rows=self.generation(n=5);self.p=self.publisher()
        with self.assertRaises(InterruptedError):self.publish_as('a',head,manifest,rows,self.crash('AUTHORIZED'))
        pub=[v for (t,k),v in self.c.data.items() if t=='heads' and ':publication:' in k][0]['plan']['publication_id']
        with self.assertRaisesRegex(ValueError,'Only a PLANNED or VALIDATED'):self.p.abandon(pub,'x')
        self.p.resume_authorized()
        with self.assertRaisesRegex(ValueError,'Only a PLANNED or VALIDATED'):self.p.abandon(pub,'x')
        with self.assertRaisesRegex(ValueError,'Unknown publication'):self.p.abandon('0'*64,'x')

    def test_concurrent_publishers_release_the_generation_exactly_once(self):
        import threading
        for trial in range(5):
            with self.subTest(trial=trial):
                self.c=TryLockControl();self.o=ObjectsFixture();self.ch=StatefulClickHouse()
                head,manifest,rows=self.generation(n=30)
                start=threading.Barrier(2);results={}
                def run(name):
                    p=self.publisher()
                    try:
                        start.wait()
                        with patch('serving.publisher.artifact',return_value=name):results[name]=p.publish(head,manifest,rows)['state']
                    except Exception as exc:results[name]=type(exc).__name__+': '+str(exc)[:60]
                threads=[threading.Thread(target=run,args=(n,)) for n in ('x','y')]
                for t in threads:t.start()
                for t in threads:t.join()
                self.assertEqual(sorted(results.values()).count('ACTIVE'),1,results)
                self.assertEqual(self.release_count(),1)
                loser=[n for n,v in results.items() if v!='ACTIVE'][0]
                self.p=self.publisher()
                with self.assertRaisesRegex(ValueError,'second publication of the same generation is refused'):
                    self.publish_as(loser,head,manifest,rows)  # retried after the race: still refused

    def test_authorization_section_rechecks_inside_the_lock(self):
        """Both publishers pass every check before authorization; only the first authorization succeeds."""
        head,manifest,rows=self.generation(n=8);self.p=self.publisher()
        def interleave(stage):
            if stage=='VALIDATED':
                with patch('serving.publisher.artifact',return_value='other'):self.p.publish(head,manifest,rows)
        with patch('serving.publisher.artifact',return_value='first'):
            with self.assertRaisesRegex(ValueError,'already ACTIVE under publication'):self.p.publish(head,manifest,rows,interleave)
        self.assertEqual(self.release_count(),1)


if __name__=='__main__':
    unittest.main()
