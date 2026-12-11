"""M05 independent arithmetic/coverage fixtures; Spark computation is opt-in."""
from datetime import datetime, timedelta, timezone
import os
import tempfile
import unittest
from unittest.mock import patch

from storage.gold import Gold, aligned, affected_ends, burst_values, coverage_rows, logical_digest, utc

T = datetime(2026, 11, 6, 1, tzinfo=timezone.utc)


class GoldContractTests(unittest.TestCase):
    def test_independent_baseline_arithmetic_and_thresholds(self):
        result = burst_values(50, 1000, [.005]*3+[.01]+[.015]*3)
        self.assertAlmostEqual(result['mean_share'], .01)
        self.assertAlmostEqual(result['stddev_share'], .005)
        self.assertAlmostEqual(result['expected'], 10)
        self.assertAlmostEqual(result['excess'], 40)
        self.assertAlmostEqual(result['score'], 8)
        self.assertAlmostEqual(result['lift'], .0501/.0101-1)
        self.assertEqual(result['eligibility'], 'RANKED')
        self.assertIsNone(burst_values(0, 0, [0]*7)['score'])
        self.assertIsNone(burst_values(10, 100, [0]*6)['score'])
        self.assertIsNone(burst_values(10, 100, [0]*7, False)['score'])
        self.assertEqual(burst_values(1, 100, [0]*7)['eligibility'], 'BELOW_THRESHOLD')

    def test_alignment_and_old_new_late_contribution_union(self):
        self.assertEqual(aligned('2026-11-06T08:00:00+07:00'), T)
        with self.assertRaises(ValueError):aligned('2026-11-06T01:01:00Z')
        with self.assertRaises(ValueError):utc('2026-11-06T01:00:00')
        self.assertEqual(affected_ends([T], 15), [T+timedelta(minutes=15)])
        self.assertEqual(len(affected_ends([T, T+timedelta(minutes=15)], 60)), 5)
        self.assertEqual(len(affected_ends([T], 1440)), 96)

    def test_coverage_missing_empty_conflicting_and_as_of_availability(self):
        sources=[]
        for feed in ('main','translingual'):
            sources.append({'id':feed,'state':'REGISTERED','registered_at':(T-timedelta(minutes=1)).isoformat(),
                            'source':{'dataset':'gkg','feed':feed,'slot':'20261106004500'},
                            'manifest':{'valid_empty':True},'quality':{'rejected':0}})
        def result(values, versions, clock=T):
            return next(r for r in coverage_rows([T],clock,values,versions) if r[1:3]==(15,'gkg'))
        self.assertEqual(result(sources,{'main','translingual'})[3:], (0,True,True))
        self.assertEqual(result(sources,{'main'})[3:], (1,False,True))
        self.assertEqual(result(sources,{'main','translingual'},T-timedelta(minutes=2))[3:],(2,False,True))
        sources[0]['quality']['rejected']=1
        self.assertFalse(result(sources,{'main','translingual'})[-1])
        duplicate={**sources[0],'id':'conflicting'}
        self.assertFalse(result(sources+[duplicate],{'main','translingual','conflicting'})[-2])


@unittest.skipUnless(os.environ.get('RUN_M05_SPARK')=='1', 'Opt-in isolated local Spark numerical reference')
class GoldSparkTests(unittest.TestCase):
    def test_hand_calculated_windows_distinct_baselines_and_empty_release(self):
        from pyspark.sql import SparkSession
        from pyspark.sql.types import StructType,StructField,StringType,LongType,TimestampType,ArrayType,DoubleType
        with tempfile.TemporaryDirectory(prefix='m05-reference-') as scratch:
            spark=(SparkSession.builder.master('local[1]').appName('m05-reference')
                   .config('spark.ui.enabled','false').config('spark.sql.shuffle.partitions','1')
                   .config('spark.sql.session.timeZone','UTC').config('spark.local.dir',scratch)
                   .config('spark.driver.memory','512m').getOrCreate())
            try:
                import hashlib
                payload=spark.createDataFrame([('a',),('b',)],'value STRING')
                expected=hashlib.sha256(b''.join((v+'\n').encode() for v in sorted(hashlib.sha256(s.encode()).hexdigest() for s in ('{"value":"a"}','{"value":"b"}')))).hexdigest()
                self.assertEqual(logical_digest(payload),(2,expected))
                self.assertEqual(logical_digest(payload.repartition(2)),(2,expected))
                fields=[('observed_at',TimestampType()),('status',StringType()),('event_id',LongType()),
                        ('collection_id',LongType()),('document_identifier',StringType()),('source_name',StringType()),
                        ('themes',ArrayType(StringType())),('persons',ArrayType(StringType())),('organizations',ArrayType(StringType())),
                        ('action_country',StringType()),('event_root_code',StringType()),('event_base_code',StringType()),
                        ('event_code',StringType()),('action_latitude',DoubleType()),('action_longitude',DoubleType())]
                schema=StructType([StructField(n,t,True) for n,t in fields])
                def row(minutes,**values):
                    result={n:None for n,_ in fields}
                    result.update(observed_at=T-timedelta(minutes=minutes),status='VALID',collection_id=1,
                                  themes=[],persons=[],organizations=[])
                    result.update(values)
                    return result
                events=[row(60,event_id=1,action_country='US',event_root_code='01'),
                        row(45,event_id=2,action_country='US',event_root_code='14'),
                        row(15,event_id=3,event_root_code='14'),row(0,event_id=4,action_country='US'),
                        row(10,event_id=5,status='DISPUTED')]
                mentions=[row(60,event_id=1,document_identifier='A'),row(45,event_id=1,document_identifier='A'),
                          row(45,event_id=2,document_identifier='A'),row(15,event_id=2,document_identifier='B'),
                          row(10,event_id=5,document_identifier='excluded'),row(5,event_id=2,document_identifier='offline',collection_id=2)]
                gkg=[row(60,document_identifier='A',themes=['X'],persons=['P']),row(45,document_identifier='A',themes=['X'],persons=['P']),
                     row(15,document_identifier='B',themes=['X','Y'],persons=['P'],organizations=['O']),row(15,document_identifier='C')]
                for day in range(1,8):
                    gkg.append(row(day*1440+15,document_identifier='historical-'+str(day),themes=['X']))
                frames={name:spark.createDataFrame(values,schema) for name,values in dict(events=events,mentions=mentions,gkg=gkg,quarantine=[]).items()}
                engine=object.__new__(Gold);engine.spark=spark
                # Explicit complete source fixture; disputed events must degrade strict event/mention outputs.
                coverage=[(T-timedelta(days=k),w,d,0,True,True) for k in range(29) for w in (15,60,1440) for d in ('events','mentions','gkg')]
                outputs=engine.compute(frames,[T],T,'reference',coverage)
                windows=[r.asDict() for r in outputs['windows'].collect()]
                def find(metric,kind,dim,width=60):
                    return next(r for r in windows if (r['metric'],r['dimension_kind'],r['dimension'],r['width_minutes'])==(metric,kind,dim,width))
                self.assertEqual(find('A01','total','ALL')['count'],3)
                self.assertEqual(find('A01','country','US')['count'],2)
                self.assertAlmostEqual(find('A02','root','14')['share'],2/3)
                self.assertEqual(find('A04','pairs','ALL')['count'],3)
                self.assertEqual(find('A04','documents','ALL')['count'],2)
                self.assertEqual(find('A03','total','ALL')['count'],3)
                self.assertEqual(find('A03','theme','X')['count'],2)
                self.assertEqual(find('A03','theme','Y')['count'],1)
                self.assertEqual(find('A03','person','P')['count'],2)
                self.assertEqual(find('A03','organization','O')['count'],1)
                self.assertAlmostEqual(find('A05','concentration','ALL')['hhi'],1)
                self.assertAlmostEqual(find('A05','concentration','ALL')['coverage'],2/3)
                self.assertIsNone(find('A05','concentration','ALL',15)['hhi'])
                self.assertEqual(find('A03','total','ALL',15)['count'],2)
                self.assertFalse(find('A01','total','ALL')['quality_complete'])
                baseline=next(r for r in outputs['baselines'].collect() if r.width_minutes==60 and r.dimension=='Y')
                self.assertEqual(baseline.support,7)
                self.assertEqual(baseline.mean_share,0)
                self.assertEqual(baseline.stddev_share,0)
                self.assertEqual(len(baseline.training_ends),7)
                burst=next(r for r in outputs['bursts'].collect() if r.width_minutes==60 and r.dimension=='Y')
                self.assertEqual(burst.eligibility,'BELOW_THRESHOLD')
                self.assertAlmostEqual(burst.score,(1/3)/.0001)
                # Full empty release retains totals with unavailable denominator shares; no old dimensions.
                empty={name:spark.createDataFrame([],schema) for name in frames}
                outputs=engine.compute(empty,[T],T,'empty',coverage)
                empty_rows=outputs['windows'].collect()
                self.assertTrue(all(r['count']==0 for r in empty_rows))
                self.assertFalse(any(r.dimension_kind=='theme' for r in empty_rows))
                self.assertEqual(outputs['baselines'].count(),0)
                self.assertEqual(outputs['bursts'].count(),0)
            finally:spark.stop()

class GoldPublicationTests(unittest.TestCase):
    def fixture(self):
        from unittest.mock import MagicMock
        from test_storage import MemoryControl
        from storage.config import Settings
        ctl=MemoryControl()
        head={'id':'silver','operation_id':'silver-operation','snapshot_vector':{}}
        ctl.put('heads','silver',head)
        ctl.put('operations','silver-operation',{'id':'silver-operation','state':'COMPLETE','batch_id':'batch'})
        ctl.put('batches','batch',{'bound':{'versions':[]}})
        engine=object.__new__(Gold)
        engine.settings=Settings()
        engine.control=ctl;engine.bronze=MagicMock();engine.spark=MagicMock()
        engine.namespace='gold';engine.prefix='lake.gold';engine.head_key='gold:gold'
        engine.objects=MagicMock()
        stored={}
        engine.objects.create.side_effect=lambda uri,raw,*args:stored.setdefault(uri,raw)
        engine.objects.read.side_effect=lambda uri:stored[uri]
        frame=MagicMock();frame.persist.return_value=frame
        frame.groupBy.return_value.count.return_value.filter.return_value.limit.return_value.count.return_value=0
        engine.compute=MagicMock(return_value={n:frame for n in ('windows','baselines','bursts')})
        frames={name:MagicMock() for name in ('observations','events','mentions','gkg','quarantine')}
        for value in frames.values():
            value.groupBy.return_value.count.return_value.toLocalIterator.return_value=[]
            value.filter.return_value.count.return_value=0
            value.count.return_value=0
        frames['observations'].select.return_value.distinct.return_value.toLocalIterator.return_value=[]
        return engine,ctl,head,frames

    def run_case(self,stage=None,stale=False):
        from contextlib import ExitStack
        engine,ctl,head,frames=self.fixture()
        previous={'id':'gold:gold','generation_id':'old'}
        ctl.put('heads','gold:gold',previous)
        def fault(value):
            if stale and value=='manifest':ctl.put('heads','silver',{**head,'changed':True})
            if value==stage:raise RuntimeError('injected '+value)
        with ExitStack() as stack:
            stack.enter_context(patch('storage.gold.missing_source_names', return_value=0))
            stack.enter_context(patch('storage.gold.Silver')).return_value.read_head.return_value=(head,frames)
            stack.enter_context(patch('storage.gold.artifact',return_value=('revision','artifact')))
            stack.enter_context(patch('storage.gold.logical_digest',return_value=(1,'digest')))
            stack.enter_context(patch('storage.gold.committed_step',return_value={'snapshot_id':17,'table_uuid':'uuid'}))
            if stale:
                rejected=engine.run([T],T,fault=fault)
                self.assertEqual(rejected['generation_state'],'REJECTED')
                self.assertEqual(ctl.get('heads','gold:gold'),previous)
                self.assertEqual(ctl.get('owners','canonical')['state'],'STOPPED')
            elif stage:
                with self.assertRaises(RuntimeError):engine.run([T],T,fault=fault)
                if stage!='accepted':self.assertEqual(ctl.get('heads','gold:gold'),previous)
                self.assertEqual(ctl.get('owners','canonical')['state'],'RUNNING')
                # Simulate explicitly approved stopped-task recovery in the isolated double only.
                ctl.stopped()
            else:
                first=engine.run([T],T)
                self.assertEqual(first['generation_state'],'ACCEPTED')
                self.assertEqual(first['state'],'COMPLETE')
                second=engine.run([T],T)
                self.assertEqual(first,second)
                engine.compute.assert_called_once()
            if stage=='accepted':
                record=engine.run([T],T)
                self.assertEqual(record['generation_state'],'ACCEPTED')
                engine.compute.assert_called_once()
        return engine,ctl

    def test_partial_outputs_and_manifest_never_advance_head(self):
        for stage in ('windows','baselines','bursts','manifest'):
            with self.subTest(stage=stage):self.run_case(stage=stage)

    def test_stale_input_rejects_acceptance(self):
        self.run_case(stale=True)

    def test_acceptance_response_loss_resolves_without_republishing(self):
        self.run_case(stage='accepted')

    def test_complete_retry_is_idempotent(self):
        self.run_case()


if __name__=='__main__':unittest.main()
