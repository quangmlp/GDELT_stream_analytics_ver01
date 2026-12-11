"""Real SQL + native file-backed Iceberg repair fixture; never active Bronze/Silver/Gold."""
from dataclasses import asdict,replace
from datetime import datetime,timedelta,timezone
import json
import os
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch
import uuid

from ingestion.downloader.sources import expected_source
from storage.config import ROOT,Settings,check_jvm
from storage.gold import Gold,logical_digest
from storage.manifests import sha256
from storage.repairs import Repairs,invalidate
from storage.silver import SCHEMA,Silver
from storage.spark import execute,table_identity
from prerequisite_helpers import PostgresFixture


class FixtureManifests:
    def __init__(self,path):self.path=path;path.mkdir()
    def create(self,uri,raw,digest,size):
        target=self.path/(sha256(uri.encode())+'.json')
        if target.exists():
            if target.read_bytes()!=raw:raise ValueError('Fixture manifest overwrite')
        else:target.write_bytes(raw)
        if sha256(target.read_bytes())!=digest or target.stat().st_size!=size:raise ValueError('Fixture manifest integrity')
    def read(self,uri):return (self.path/(sha256(uri.encode())+'.json')).read_bytes()


@unittest.skipUnless(os.environ.get('RUN_PHASE2_CONTRACT_NATIVE')=='1','Opt-in PostgreSQL isolated schema and retained native local Iceberg fixtures')
class NativePrerequisiteTests(unittest.TestCase):
    def test_restart_stale_repair_dependency_propagation_and_clean_parity(self):
        from pyspark.sql import SparkSession
        fixture=PostgresFixture();self.addCleanup(lambda: fixture.control.close())
        key=uuid.uuid4().hex[:12]
        directory=ROOT/'.local-data/phase2-prerequisites'/('native-'+key);directory.mkdir()
        runtime=ROOT/'.local-data/dependencies/iceberg-spark-runtime-4.1_2.13-1.12.0.jar'
        bridge=Path(os.environ['M04_COMMIT_JAR'])
        self.assertTrue(runtime.is_file() and bridge.is_file())
        spark=(SparkSession.builder.master('local[1]').appName('phase2-contract-reference')
            .config('spark.driver.memory','768m').config('spark.ui.enabled','false')
            .config('spark.sql.shuffle.partitions','1').config('spark.sql.session.timeZone','UTC')
            .config('spark.local.dir',str(directory/'scratch'))
            .config('spark.jars',str(runtime)+','+str(bridge))
            .config('spark.sql.extensions','org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions')
            .config('spark.sql.catalog.lake','org.apache.iceberg.spark.SparkCatalog')
            .config('spark.sql.catalog.lake.type','hadoop')
            .config('spark.sql.catalog.lake.warehouse',str(directory/'warehouse')).getOrCreate())
        try:
            check_jvm(spark.version,spark._jvm.scala.util.Properties.versionNumberString(),spark._jvm.java.lang.System.getProperty('java.runtime.version'))
            c=fixture.control;settings=replace(Settings(),namespace='silver_fixture')
            bronze=SimpleNamespace(control=c)
            Silver(settings,bronze,spark).initialize()
            empty_schema=spark.createDataFrame([],SCHEMA).schema
            T=datetime(2026,11,6,1,tzinfo=timezone.utc);clock=T+timedelta(days=2)
            versions=[];gkg=[]
            def source(dataset,feed,end,empty=False):
                slot=(end-timedelta(minutes=15)).strftime('%Y%m%d%H%M%S')
                s=expected_source(dataset,feed,slot);version=dataset+'-'+feed+'-'+slot
                c.put('sources',version,{'id':version,'file_id':s.file_id,'source':asdict(s),'state':'REGISTERED',
                    'registered_at':(T-timedelta(days=10)).isoformat(),'quality':{'rejected':0},
                    'manifest_ref':{'uri':'s3://fixture/'+version,'sha256':'fixture'},'manifest':{'valid_empty':empty}})
                versions.append(version);return version
            def row(dataset,version,at,identity,**extra):
                value={field.name:None for field in empty_schema.fields}
                value.update(row_id=identity,business_key=identity,dataset=dataset,feed='main',file_version_id=version,
                    source_uri='fixture://native',source_sha256='fixture',member='source.CSV',row_number=1,
                    observed_at=at.replace(tzinfo=None),themes=[],persons=[],organizations=[],source_fields=[],quality_flags=[])
                value.update(extra);return value
            for k in range(-1,8):
                end=T-timedelta(days=k);version=source('gkg','main',end);source('gkg','translingual',end,True)
                gkg.append(row('gkg',version,end-timedelta(minutes=15),'gkg-'+str(k),collection_id=1,
                               document_identifier='doc-'+str(k),source_name='fixture-source',themes=['Y'] if k==-1 else ['X']))
            events=[row('events',source('events','main',T),T-timedelta(minutes=15),'event',event_id=1,action_country='US',event_root_code='14')]
            mentions=[row('mentions',source('mentions','main',T),T-timedelta(minutes=15),'mention',event_id=1,collection_id=1,document_identifier='doc-0')]
            for name,rows in {'gkg':gkg,'events':events,'mentions':mentions,'observations':gkg+events+mentions,'quarantine':[]}.items():
                schema=SCHEMA if name in ('observations','quarantine') else SCHEMA+',status STRING,source_occurrences BIGINT'
                data=rows if name in ('observations','quarantine') else [{**r,'status':'VALID','source_occurrences':1} for r in rows]
                if data:
                    spark.createDataFrame(data,schema).createOrReplaceTempView('seed')
                    execute(spark,'INSERT INTO lake.silver_fixture.'+name+' SELECT * FROM seed','seed',name,'seed')
            c.put('batches','batch',{'bound':{'versions':versions}})
            def head(operation):
                c.put('operations',operation,{'id':operation,'state':'COMPLETE','batch_id':'batch'})
                value={'id':'silver_fixture','operation_id':operation,'source_versions':versions,
                       'snapshot_vector':{n:table_identity(spark,'lake.silver_fixture.'+n) for n in ('observations','quarantine','events','mentions','gkg')}}
                c.put('heads','silver_fixture',value)
            head('seed')
            objects=FixtureManifests(directory/'manifests')
            with patch('storage.gold.Objects',return_value=objects):
                engine=Gold(settings,bronze,spark,'gold_fixture')
                initial=engine.run([T,T+timedelta(days=1)],clock)
                original_manifest,original=engine.read()
                old_baseline=original['baselines'].filter("width_minutes=15 AND dimension='Y'").orderBy('window_end').collect()[-1]
                self.assertEqual(old_baseline.support,8);self.assertEqual(old_baseline.mean_share,0)
                # Model an already accepted upstream canonical correction, using native writes in TEST tables only.
                execute(spark,"UPDATE lake.silver_fixture.gkg SET themes=array('Y') WHERE business_key='gkg-0'",'correction','gkg','correction')
                execute(spark,"UPDATE lake.silver_fixture.events SET action_country='CA' WHERE event_id=1",'correction','events','correction')
                with c.transaction():
                    head('corrected')
                    invalidate(c,'silver:corrected',silver_head='silver_fixture')
                key='repair:gold:gold_fixture';work=c.get('repairs',key)
                self.assertEqual(work['state'],'PENDING')
                self.assertEqual(len(work['ends']),2)
                def interrupted(stage):
                    if stage=='PLANNED':raise ConnectionError('simulated driver exit before compute')
                with self.assertRaises(ConnectionError):Repairs(c).run(key,engine,clock,fault=interrupted)
                c=fixture.reconnect();engine.control=c;bronze.control=c
                self.assertEqual(c.get('repairs',key)['state'],'RUNNING')
                previous=c.get('heads','gold:gold_fixture')
                def stale(stage):
                    if stage=='manifest':invalidate(c,'coverage-or-quality-correction-2',silver_head='silver_fixture')
                rejected=Repairs(c).run(key,engine,clock,fault=stale)
                self.assertEqual(rejected['generation_state'],'REJECTED')
                self.assertEqual(c.get('heads','gold:gold_fixture'),previous)
                self.assertEqual(c.get('repairs',key)['state'],'PENDING')
                self.assertEqual(c.get('owners','canonical')['state'],'STOPPED')
                repaired=Repairs(c).run(key,engine,clock)
                manifest,actual=engine.read()
                self.assertFalse(manifest['pending_correction'])
                self.assertEqual(c.get('repairs',key)['completed_revision'],2)
                before=c.get('heads','gold:gold_fixture')
                self.assertEqual(Repairs(c).run(key,engine,clock)['id'],repaired['id'])
                self.assertEqual(c.get('heads','gold:gold_fixture'),before)
                clean=Gold(settings,bronze,spark,'gold_clean_fixture');clean.run([T,T+timedelta(days=1)],clock)
                _,reference=clean.read()
                for name,frame in actual.items():
                    one=frame.drop('generation_id');two=reference[name].drop('generation_id')
                    self.assertEqual(one.exceptAll(two).limit(1).count(),0)
                    self.assertEqual(two.exceptAll(one).limit(1).count(),0)
                current=actual['windows'].filter("metric='A03' AND dimension_kind='theme' AND width_minutes=15").orderBy('window_end').collect()
                self.assertEqual(current[0].dimension,'Y')
                new_baseline=actual['baselines'].filter("width_minutes=15 AND dimension='Y'").orderBy('window_end').collect()[-1]
                self.assertEqual(new_baseline.support,8);self.assertAlmostEqual(new_baseline.mean_share,1/8)
                # Old accepted generation remains available at its original as-of view.
                self.assertEqual(original['windows'].filter("metric='A03' AND dimension='X' AND width_minutes=15").count(),1)
                self.assertEqual(c.get('operations',initial['id'])['generation_state'],'ACCEPTED')
                evidence={'result':'PASS','schema':fixture.schema,'directory':str(directory),'initial':initial['id'],
                    'rejected':rejected['id'],'repaired':repaired['id'],'corrected_support':new_baseline.support,
                    'corrected_Y_baseline_mean':new_baseline.mean_share,'full_row_clean_parity':True,
                    'committed_SQL_reconnect':True,'idempotent_retry':True,'owner_state':c.get('owners','canonical')['state'],
                    'counts':{n:f.count() for n,f in actual.items()},
                    'limit':'Native file-backed Iceberg and real isolated PostgreSQL; active S3/JDBC/canonical resources untouched'}
                (directory/'evidence.json').write_text(json.dumps(evidence,indent=2))
                print('Native prerequisite evidence:',directory/'evidence.json')
        finally:spark.stop()


if __name__=='__main__':unittest.main()
