"""Protocol contract tests; mocked Gold authority is never E2E evidence."""
from contextlib import nullcontext
from copy import deepcopy
import json
import unittest
from types import SimpleNamespace
from serving.publisher import Publisher
from serving.projection import encoded
from storage.manifests import serialize,sha256


class ControlFixture:
    def __init__(self):self.data={}
    def lock(self,key):return nullcontext()
    def transaction(self):return nullcontext()
    def get(self,table,key):return deepcopy(self.data.get((table,key)))
    def put(self,table,key,value):self.data[table,key]=deepcopy(value)
    def rows(self,table):return [deepcopy(v) for (t,k),v in self.data.items() if t==table]


class ObjectsFixture:
    def __init__(self):self.values={}
    def read(self,uri):return self.values[uri]


def accepted_fixture(c,objects,generation,namespace='fixture',empty=False):
    plan={'source_versions':[],'silver_head':'silver_fixture','silver_input':{'id':'silver_fixture'},
          'ends':['2026-11-23T00:00:00+00:00'],'as_of':'2026-11-23T00:00:00+00:00'}
    manifest={'manifest_schema_version':'gdelt-gold-v1','generation_id':generation,'plan':plan,
              'required_outputs':['windows','baselines','bursts'],'outputs':{},'baseline_policy':{'days':28}}
    raw=serialize(manifest);ref={'uri':'fixture://'+generation,'sha256':sha256(raw)};objects.values[ref['uri']]=raw
    head={'id':'gold:'+namespace,'generation_id':generation,'operation_id':generation,'manifest_ref':ref}
    c.put('heads',head['id'],head);c.put('heads','silver_fixture',plan['silver_input'])
    c.put('operations',generation,{'state':'COMPLETE','generation_state':'ACCEPTED','completed_at':'2026-11-23T00:00:00+00:00'})
    row={'generation_id':generation,'window_end':'2026-11-23 00:00:00.000000','width_minutes':15,
         'dimension_kind':'theme','dimension':generation,'metric':'A03'}
    return head,manifest,{'windows':[] if empty else [row],'baselines':[],'bursts':[]}


class ClickHouseFixture:
    def __init__(self):
        self.settings=SimpleNamespace(url='http://fixture',database='fixture');self.tables={}
    def insert(self,table,rows):self.tables.setdefault(table,[]).extend(deepcopy(rows))
    def query(self,sql,params):
        table=sql.split('FROM ')[1].split()[0];rows=self.tables.get(table,[])
        found=[r for r in rows if r['scope']==params['scope'] and
               ('pub' not in params or r['publication_id']==params['pub']) and
               ('seq' not in params or r['sequence']==params['seq'])]
        return list({encoded(r):deepcopy(r) for r in found}.values())
    def stream(self,sql,params):yield from self.query(sql,params)


class PublicationTests(unittest.TestCase):
    def setUp(self):
        self.c=ControlFixture();self.o=ObjectsFixture();self.ch=ClickHouseFixture()
        self.p=Publisher(self.c,self.ch,self.o,'fixture')

    def test_unresolved_owner_after_lock_loss_blocks_new_authorization(self):
        current=accepted_fixture(self.c,self.o,'owner-test')
        # Session lock is available (fixture lock succeeds), but durable marker
        # deliberately survives the lost canonical connection.
        self.c.put('owners','canonical',{'state':'RUNNING','token':'lost-session'})
        with self.assertRaisesRegex(ValueError,'owner is unresolved'):self.p.publish(*current)
        self.assertIsNone(self.c.get('heads',self.p.key+':sequence'))
        self.assertFalse(self.ch.tables.get('activations'))
        self.c.put('owners','canonical',{'state':'STOPPED','token':'lost-session'})
        self.assertEqual(self.p.publish(*current)['state'],'ACTIVE')

    def test_authorized_recovery_does_not_allocate_authority_under_running_owner(self):
        current=accepted_fixture(self.c,self.o,'authorized-owner-test')
        def crash(stage):
            if stage=='AUTHORIZED':raise InterruptedError(stage)
        with self.assertRaises(InterruptedError):self.p.publish(*current,crash)
        sequence=self.c.get('heads',self.p.key+':sequence')
        self.c.put('owners','canonical',{'state':'RUNNING','token':'later-session'})
        self.assertEqual(len(self.p.resume_authorized()),1)
        self.assertEqual(self.c.get('heads',self.p.key+':sequence'),sequence)

    def test_partial_stage_hidden_then_retry_deduplicates_and_orders_empty_release(self):
        first=accepted_fixture(self.c,self.o,'one')
        def crash(stage):
            if stage=='STAGED:windows':raise InterruptedError(stage)
        with self.assertRaises(InterruptedError):self.p.publish(*first,crash)
        self.assertFalse(self.ch.tables.get('activations'))
        a=self.p.publish(*first);again=self.p.publish(*first)
        self.assertEqual(a['activation'],again['activation'])
        second=accepted_fixture(self.c,self.o,'two',empty=True)
        b=self.p.publish(*second)
        self.assertEqual(b['activation']['sequence'],2)
        self.p.publish(*first)  # Authorized older retry can mirror only its original sequence.
        self.assertEqual(max(self.ch.tables['activations'],key=lambda r:r['sequence'])['source_generation'],'two')
        self.assertEqual(b['plan']['inventory']['windows']['count'],0)

    def test_superseded_or_pending_cannot_allocate_sequence(self):
        old=accepted_fixture(self.c,self.o,'one')
        accepted_fixture(self.c,self.o,'two')
        with self.assertRaisesRegex(ValueError,'Superseded'):self.p.publish(*old)
        self.assertIsNone(self.c.get('heads',self.p.key+':sequence'))
        current=accepted_fixture(self.c,self.o,'three')
        self.c.put('repairs','repair:gold:fixture',{'id':'repair:gold:fixture','gold_head':'gold:fixture','state':'PENDING'})
        with self.assertRaisesRegex(ValueError,'Pending correction'):self.p.publish(*current)
        self.assertTrue(self.ch.tables['status'][-1]['pending_correction'])

    def test_authorization_and_lost_marker_response_resume(self):
        for boundary in ('AUTHORIZED','ACTIVATED'):
            with self.subTest(boundary=boundary):
                current=accepted_fixture(self.c,self.o,boundary)
                def crash(stage):
                    if stage==boundary:raise InterruptedError(stage)
                with self.assertRaises(InterruptedError):self.p.publish(*current,crash)
                recovered=self.p.resume_authorized();self.assertEqual(len(recovered),1)
                receipt=self.p.publish(*current)
                self.assertEqual(receipt['activation'],recovered[0])
        self.assertEqual(len({r['sequence'] for r in self.ch.tables['activations']}),2)

    def test_manifest_cannot_be_substituted_under_an_accepted_head(self):
        head,manifest,rows=accepted_fixture(self.c,self.o,'one')
        manifest['generation_id']='substituted'
        with self.assertRaisesRegex(ValueError,'accepted Gold binding'):self.p.publish(head,manifest,rows)

    def test_unaccepted_candidate_rejected_before_source_read_and_activation(self):
        values=accepted_fixture(self.c,self.o,'candidate')
        row=self.c.get('operations','candidate');row['generation_state']='VALIDATED'
        self.c.put('operations','candidate',row)
        with self.assertRaisesRegex(ValueError,'unaccepted'):self.p.publish(*values)
        self.assertIsNone(self.c.get('heads',self.p.key+':sequence'))
        from unittest.mock import patch
        from serving.source import Source
        with patch('serving.source.Control',return_value=self.c),patch('serving.source.spark_session') as spark:
            with self.assertRaisesRegex(ValueError,'not accepted'):Source('fixture')
            spark.assert_not_called()
