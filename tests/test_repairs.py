"""Bounded repair journaling/revisions; native Spark parity lives in the opt-in fixture."""
from contextlib import ExitStack
from copy import deepcopy
from datetime import timedelta
import unittest
from unittest.mock import patch

from storage.coverage import Coverage
from storage.gold import Gold
from storage.repairs import Repairs,invalidate
import test_gold as helper
from test_gold import T
from test_storage import MemoryControl


class RepairTests(unittest.TestCase):
    def setUp(self):
        self.engine,self.control,self.head,self.frames=helper.GoldPublicationTests().fixture()
        self.stack=ExitStack();self.addCleanup(self.stack.close)
        self.stack.enter_context(patch('storage.gold.Silver')).return_value.read_head.side_effect=lambda key:(self.control.get('heads',key),self.frames)
        self.stack.enter_context(patch('storage.gold.artifact',return_value=('revision','artifact')))
        self.stack.enter_context(patch('storage.gold.logical_digest',return_value=(1,'digest')))
        self.stack.enter_context(patch('storage.gold.committed_step',return_value={'snapshot_id':17,'table_uuid':'uuid'}))
        self.stack.enter_context(patch('storage.gold.missing_source_names',return_value=0))
        self.initial=self.engine.run([T],T)
        self.repairs=Repairs(self.control)

    def correct(self):
        self.control.put('operations','silver-corrected',{'id':'silver-corrected','state':'COMPLETE','batch_id':'batch'})
        self.control.put('heads','silver',{**self.head,'operation_id':'silver-corrected'})
        return self.repairs.plan('gold','correction-1','late correction')

    def test_dependency_invalidation_and_idempotent_whole_range_recompute(self):
        self.engine.run([T+timedelta(minutes=15)],T+timedelta(minutes=15))
        work=self.correct()
        self.assertEqual(work['ends'],[T.isoformat(),(T+timedelta(minutes=15)).isoformat()])
        self.assertEqual(len(work['dependencies']['generations']),2)
        self.assertEqual(work['dependencies']['training_days'],28)
        self.assertEqual(self.repairs.plan('gold','correction-1','late correction')['revision'],work['revision'])
        before=deepcopy(self.control.get('operations',self.initial['id']))
        result=self.repairs.run(work['id'],self.engine,T+timedelta(minutes=15))
        self.assertEqual(result['generation_state'],'ACCEPTED')
        self.assertEqual(result,self.repairs.run(work['id'],self.engine,T+timedelta(minutes=15)))
        self.assertEqual(self.control.get('operations',self.initial['id']),before)
        self.assertEqual(self.control.get('repairs',work['id'])['state'],'COMPLETE')

    def test_interruption_after_planning_survives_restart_without_new_clock(self):
        work=self.correct()
        def stopped(stage):
            if stage=='PLANNED':raise ConnectionError('process stopped before Spark writes')
        with self.assertRaises(ConnectionError):self.repairs.run(work['id'],self.engine,T,fault=stopped)
        durable=deepcopy(self.control.tables)
        restarted=MemoryControl();restarted.tables=durable
        self.engine.control=restarted
        retry=Repairs(restarted)
        self.assertEqual(restarted.get('repairs',work['id'])['state'],'RUNNING')
        with self.assertRaises(ValueError):retry.run(work['id'],self.engine,T+timedelta(minutes=15))
        result=retry.run(work['id'],self.engine,T)
        self.assertEqual(result['generation_state'],'ACCEPTED')
        self.assertEqual(len(restarted.get('repairs',work['id'])['attempts']),1)

    def test_interrupted_output_reuses_same_plan_after_approved_fixture_stop(self):
        work=self.correct()
        def crash(stage):
            if stage=='windows':raise ConnectionError('after verified table')
        with self.assertRaises(ConnectionError):self.repairs.run(work['id'],self.engine,T,fault=crash)
        self.assertEqual(self.control.get('repairs',work['id'])['state'],'RUNNING')
        self.assertEqual(self.control.get('owners','canonical')['state'],'RUNNING')
        self.control.stopped()  # Isolated double only: models explicit approved stopped-task recovery.
        result=self.repairs.run(work['id'],self.engine,T)
        self.assertEqual(result['generation_state'],'ACCEPTED')
        self.assertEqual(len(self.control.get('repairs',work['id'])['attempts']),1)

    def test_new_invalidation_during_computation_rejects_and_preserves_pending(self):
        work=self.correct();old_head=self.control.get('heads','gold:gold')
        def changed(stage):
            if stage=='manifest':invalidate(self.control,'correction-2',silver_head='silver')
        result=self.repairs.run(work['id'],self.engine,T,fault=changed)
        self.assertEqual(result['generation_state'],'REJECTED')
        self.assertEqual(self.control.get('heads','gold:gold'),old_head)
        self.assertEqual(self.control.get('owners','canonical')['state'],'STOPPED')
        pending=self.control.get('repairs',work['id'])
        self.assertEqual(pending['state'],'PENDING')
        self.assertEqual(pending['revision'],work['revision']+1)
        accepted=self.repairs.run(work['id'],self.engine,T)
        self.assertEqual(accepted['generation_state'],'ACCEPTED')
        self.assertEqual(self.control.get('repairs',work['id'])['completed_revision'],pending['revision'])

    def test_stale_source_quality_rejected_without_changing_silver_head(self):
        self.control.put('sources','version',{'id':'version','file_id':'file','state':'REGISTERED','quality':{'rejected':0},
            'registered_at':'2026-11-06T00:00:00Z','source':{'dataset':'events','feed':'main','slot':'20261106000000'}})
        self.control.put('batches','batch',{'bound':{'versions':['version']}})
        previous=self.control.get('heads','gold:gold')
        def changed(stage):
            if stage=='manifest':
                row=self.control.get('sources','version');row['quality']={'rejected':1};self.control.put('sources','version',row)
        result=self.engine.run([T+timedelta(minutes=15)],T+timedelta(minutes=15),fault=changed)
        self.assertEqual(result['generation_state'],'REJECTED')
        self.assertEqual(self.control.get('heads','gold:gold'),previous)

    def test_coverage_revision_invalidates_without_any_fact_change(self):
        coverage=Coverage(self.control)
        coverage.create('selection','2026-11-06T00:00:00Z','2026-11-06T01:00:00Z')
        selected=self.engine.run([T],T,selection_id='selection')
        previous=self.control.get('heads','gold:gold')
        coverage.record('selection','gkg','main','20261106000000','MISSING',{'reason':'not listed'})
        pending=self.control.get('repairs','repair:gold:gold')
        self.assertEqual(pending['state'],'PENDING')
        def changed(stage):
            if stage=='manifest':coverage.record('selection','gkg','main','20261106001500','UNAVAILABLE',{'reason':'404'})
        result=self.repairs.run(pending['id'],self.engine,T,fault=changed)
        self.assertEqual(result['generation_state'],'REJECTED')
        self.assertEqual(self.control.get('heads','gold:gold'),previous)
        self.assertGreater(self.control.get('repairs',pending['id'])['revision'],pending['revision'])

    def test_new_source_version_resolution_invalidates_old_consumers_and_requires_rebuild(self):
        from storage.bronze.remote import Bronze
        for version in ('old','new'):
            self.control.put('sources',version,{'id':version,'file_id':'same-file','state':'REGISTERED'})
        record=self.control.get('operations',self.initial['id'])
        record['plan']['source_versions']=['old']
        self.control.put('operations',record['id'],record)
        Bronze(self.engine.settings,self.engine.objects,self.control).resolve('new','reviewed replacement')
        self.assertEqual(self.control.get('repairs','repair:gold:gold')['state'],'PENDING')
        before=deepcopy(self.control.tables)
        self.engine.compute.reset_mock()
        with self.assertRaisesRegex(RuntimeError,'Silver rebuild'):
            self.engine.run([T],T)
        self.engine.compute.assert_not_called()
        self.assertEqual(self.control.tables,before)

    def test_distinct_correction_events_keep_independent_reason_evidence(self):
        self.repairs.plan('gold','event-1','first correction')
        second=self.repairs.plan('gold','event-2','different correction')
        self.assertEqual(second['revision'],2)
        self.assertEqual(second['event_reasons'],{'event-1':'first correction','event-2':'different correction'})
        with self.assertRaisesRegex(ValueError,'different reason'):
            self.repairs.plan('gold','event-2','changed meaning')


if __name__=='__main__':unittest.main()
