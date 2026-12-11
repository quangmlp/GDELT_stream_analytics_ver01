"""Durable coverage contract: no local files or consumer offsets are authoritative."""
from copy import deepcopy
from dataclasses import asdict
from datetime import datetime,timezone
from pathlib import Path
import shutil
import tempfile
import unittest
from unittest.mock import Mock

from ingestion.downloader.sources import expected_source
from storage.coverage import Coverage
from test_storage import MemoryControl


class CoverageTests(unittest.TestCase):
    def setUp(self):
        self.control=MemoryControl();self.coverage=Coverage(self.control)
        self.coverage.create('selection','2026-11-06T00:00:00Z','2026-11-06T00:30:00Z', ['events'], ['main','translingual'])

    def registered(self, feed='main',slot='20261106000000',empty=False):
        source=expected_source('events',feed,slot)
        version='version-'+source.key
        manifest={'object_uri':'s3://bronze/'+version,'sha256':'sha-'+version,'compressed_size_bytes':20,
                  'valid_empty':empty}
        row={'id':version,'file_id':source.file_id,'source':asdict(source),'state':'REGISTERED',
             'manifest':manifest,'manifest_ref':{'uri':'s3://bronze/manifest/'+version,'sha256':'manifest-sha'},
             'registered_at':'2026-11-06T02:00:00+00:00'}
        self.control.put('sources',version,row)
        return row

    def bronze(self):
        b=Mock()
        b.registered.side_effect=lambda version: self.control.get('sources',version)['manifest']
        return b

    def publication(self, source, empty=False):
        p={'id':'publication','source_version':source['id'],'state':'COMPLETE', 'cursor':0 if empty else 2,
           'destination':{'epoch':'epoch','cluster_id':'cluster','topics':{'gdelt.events':{'partitions':[0]}}},
           'bound':{'counts':{'accepted':0 if empty else 2,'rejected':0,'total':0 if empty else 2}},
           'barriers':{} if empty else {'gdelt.events:0':42},'first_offsets':{} if empty else {'gdelt.events:0':40},
           'in_flight':False,'unresolved':False,'valid_empty':empty}
        self.control.put('publications',p['id'],p)
        return p

    def test_loss_reconstructs_every_expected_disposition_binding_and_barrier(self):
        with tempfile.TemporaryDirectory() as directory:
            landing=Path(directory)/'landing';landing.mkdir();(landing/'discovery.json').write_text('disposable')
            self.coverage.record('selection','events','translingual','20261106000000','UNAVAILABLE',{'reason':'HTTP 404','http_status':404})
            self.coverage.record('selection','events','main','20261106001500','REJECTED',{'reason':'bad ZIP','checksum':'invalid-sha'})
            self.coverage.record('selection','events','translingual','20261106001500','MISSING',{'reason':'not listed'})
            row=self.registered();self.publication(row)
            before=self.coverage.reconcile('selection',self.bronze(),['publication'])
            shutil.rmtree(landing)  # Only this test-owned temporary directory is destroyed.
            durable=deepcopy(self.control.tables)
        restarted=MemoryControl();restarted.tables=durable
        after=Coverage(restarted).reconstruct('selection')
        self.assertEqual(before,after)
        self.assertEqual({r['disposition'] for r in after['slots']},{'PUBLISHED','UNAVAILABLE','REJECTED','MISSING'})
        published=next(r for r in after['slots'] if r['disposition']=='PUBLISHED')
        self.assertEqual(published['binding']['source_version'],row['id'])
        self.assertEqual(published['publication']['barriers'],{'gdelt.events:0':42})
        self.assertEqual(after['barrier_scope'],'producer-only')
        self.assertFalse(any('consumer' in k for k in published))

    def test_empty_and_registered_are_distinct_from_missing_and_publication(self):
        self.registered(empty=True);self.registered('translingual')
        result=self.coverage.reconcile('selection',self.bronze())
        self.assertEqual({r['disposition'] for r in result['slots']},{'EMPTY','REGISTERED','EXPECTED'})
        source=self.control.rows('sources')[0];self.publication(source,empty=True)
        result=self.coverage.reconcile('selection',self.bronze(),['publication'])
        row=next(r for r in result['slots'] if r['disposition']=='PUBLISHED')
        self.assertTrue(row['binding']['valid_empty'])
        self.assertEqual(row['publication']['barriers'],{})

    def test_retries_do_not_change_revision_or_frozen_selection(self):
        original=self.control.get('selections','selection')
        self.assertEqual(original['state'],'FROZEN')
        self.assertEqual(self.coverage.create('selection','2026-11-06T00:00:00Z','2026-11-06T00:30:00Z',['events'],['translingual','main']),original)
        with self.assertRaises(ValueError):self.coverage.create('selection','2026-11-06T00:00:00Z','2026-11-06T00:15:00Z',['events'],['main'])
        self.registered();one=self.coverage.reconcile('selection',self.bronze())
        self.assertEqual(one,self.coverage.reconcile('selection',self.bronze()))
        before=self.coverage.snapshot('selection')['revision']
        self.coverage.record('selection','events','main','20261106001500','MISSING',{'reason':'not listed'})
        self.assertNotEqual(before,self.coverage.snapshot('selection')['revision'])

    def test_legacy_selection_is_preserved_without_inventing_expected_slots(self):
        self.control.put('selections','legacy',{'id':'legacy','state':'FROZEN','sources':[]})
        before=deepcopy(self.control.tables)
        with self.assertRaisesRegex(ValueError,'Legacy selection'):
            self.coverage.reconstruct('legacy')
        self.assertEqual(before,self.control.tables)

    def test_unknown_outcome_and_invalid_completion_never_become_published(self):
        row=self.registered();p=self.publication(row)
        for field,value in (('unresolved',True),('in_flight',True),('cursor',1),('barriers',{})):
            bad={**p,field:value};self.control.put('publications',p['id'],bad)
            with self.subTest(field=field),self.assertRaises(ValueError):self.coverage.reconcile('selection',self.bronze(),[p['id']])
        self.control.put('publications',p['id'],{**p,'state':'PUBLISHING','in_flight':True})
        result=self.coverage.reconcile('selection',self.bronze(),[p['id']])
        self.assertNotIn('PUBLISHED',{r['disposition'] for r in result['slots']})

    def test_missing_ledger_row_does_not_invent_coverage(self):
        self.control.tables['coverage'].pop(next(iter(self.control.tables['coverage'])))
        with self.assertRaises(RuntimeError):self.coverage.reconstruct('selection')

    def test_failed_remote_verification_cannot_bind_or_register(self):
        self.registered();b=self.bronze();b.objects.verify.side_effect=ValueError('checksum')
        before=deepcopy(self.control.tables)
        with self.assertRaises(ValueError):self.coverage.reconcile('selection',b)
        self.assertEqual(before,self.control.tables)

    def test_discovery_is_frozen_and_does_not_require_original_file(self):
        source=expected_source('gkg','main','20261106000000')
        plan=self.coverage.create('discovered','2026-11-06T00:00:00Z','2026-11-06T00:15:00Z',['gkg'],['main'],[{'source':asdict(source),'status':'missing'}])
        self.assertTrue(plan['bound']['discovery_sha256'])
        self.assertEqual(self.coverage.reconstruct('discovered')['slots'][0]['disposition'],'MISSING')

    def test_freeze_binds_verified_selection_and_preserves_historical_manifest(self):
        import test_storage as fixtures
        fixture=fixtures.StorageTests();fixture.setUp();self.addCleanup(fixture.doCleanups)
        source=fixture.promoted()
        ledger=Coverage(fixture.control)
        ledger.create('selection','2026-11-06T00:00:00Z','2026-11-06T00:30:00Z',['events'],['main','translingual'])
        ledger.reconcile('selection',fixture.bronze)
        snapshot=ledger.snapshot('selection')
        batch=fixture.bronze.freeze('batch',[source['id']],'revision','artifact',selection_id='selection')
        self.assertEqual(batch['state'],'READY')
        self.assertEqual(batch['manifest']['coverage'],snapshot)
        self.assertEqual(batch['bound']['coverage_revision'],snapshot['revision'])
        self.assertEqual(batch['manifest']['sources'][0]['uri'],source['manifest_ref']['uri'])
        original_objects=deepcopy(fixture.s3.data)
        ledger.record('selection','events','main','20261106001500','MISSING',{'reason':'not listed'})
        with self.assertRaisesRegex(ValueError,'different inputs'):
            fixture.bronze.freeze('batch',[source['id']],'revision','artifact',selection_id='selection')
        self.assertEqual(fixture.s3.data,original_objects)
        self.assertEqual(fixture.control.get('batches','batch'),batch)


if __name__=='__main__':unittest.main()
