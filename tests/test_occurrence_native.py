"""Opt-in native occurrence regression, real SQL/Iceberg and separate JVM processes."""
import unittest, tempfile, subprocess
"""Isolated real PostgreSQL/native Iceberg/ClickHouse boundary cases; no E2E."""
import sys,json,uuid,os
from pathlib import Path
from datetime import datetime,timezone
from types import SimpleNamespace
from dataclasses import replace
sys.path[:0]=[str(Path.cwd()),str(Path.cwd()/'tests')]
from prerequisite_helpers import PostgresFixture,FixtureConnection
from storage.control import Control
from storage.config import Settings,check_jvm
from storage.manifests import artifact,serialize,sha256
from storage.normalize import POLICY

def native_case(mode, ROOT):
    kind='silver';state=ROOT/'silver-state.json'
    def control():
     if mode.endswith('first'):
      f=PostgresFixture();state.write_text(json.dumps({'schema':f.schema,'key':uuid.uuid4().hex[:12]}));return f.control
     import psycopg
     c=object.__new__(Control);c.connection=FixtureConnection(psycopg.connect(os.environ['M04_CONTROL_ADMIN_DSN'],autocommit=True,row_factory=psycopg.rows.dict_row),json.loads(state.read_text())['schema']);return c
    c=control();info=json.loads(state.read_text());key=info['key'];result={'mode':mode,'schema':info['schema'],'checks':[]}
    try:
     if kind=='silver':
      from pyspark.sql import SparkSession
      from storage.silver import Silver,SCHEMA
      from storage.normalize import normalize
      from test_processing_envelopes import EnvelopeTests
      runtime=Path('.local-data/dependencies/iceberg-spark-runtime-4.1_2.13-1.12.0.jar').resolve()
      builder=(SparkSession.builder.master('local[1]').appName('native-occurrence-check')
       .config('spark.driver.memory','512m').config('spark.ui.enabled','false').config('spark.sql.shuffle.partitions','1')
       .config('spark.sql.session.timeZone','UTC').config('spark.sql.optimizer.runtime.rowLevelOperationGroupFilter.enabled','false')
       .config('spark.jars',str(runtime)+','+os.environ['M04_COMMIT_JAR'])
       .config('spark.sql.extensions','org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions')
       .config('spark.sql.catalog.lake','org.apache.iceberg.spark.SparkCatalog').config('spark.sql.catalog.lake.type','hadoop')
       .config('spark.sql.catalog.lake.warehouse',str(ROOT/'silver-warehouse')))
      if os.environ.get('OCCURRENCE_JDBC')=='1':
       settings=Settings.environment('CANONICAL')
       jdbc=Path('.local-data/phase3/ivy/jars/org.postgresql_postgresql-42.7.8.jar').resolve()
       if not jdbc.is_file():raise ValueError('Existing pinned JDBC driver required')
       builder=(builder.config('spark.jars',str(runtime)+','+os.environ['M04_COMMIT_JAR']+','+str(jdbc))
        .config('spark.sql.catalog.lake.type','jdbc').config('spark.sql.catalog.lake.uri',settings.catalog_uri)
        .config('spark.sql.catalog.lake.jdbc.user',settings.catalog_user)
        .config('spark.sql.catalog.lake.jdbc.password',settings.catalog_password))
      spark=builder.getOrCreate()
      try:
       java=spark._jvm.java.lang.System.getProperty('java.runtime.version');check_jvm(spark.version,spark._jvm.scala.util.Properties.versionNumberString(),java);result['java']=java
       manifest={'artifact_digest':artifact()[1],'identity_policy_version':POLICY,'versions':['version']}
       bronze=SimpleNamespace(control=c,load_batch=lambda batch:manifest)
       engine=Silver(replace(Settings(),namespace='native_'+key),bronze,spark)
       m,raw,_=EnvelopeTests().fixture('events');row=normalize(raw,m,1,datetime(2026,11,29,tzinfo=timezone.utc))
       def apply(value,op):return engine.apply('synthetic-batch',spark.createDataFrame([value],SCHEMA),{'kind':'stream','fixture_operation':op},op)
       if mode.endswith('first'):
        first=apply(row,'first');again=apply(row,'first');assert first==again
        result['checks'].append('same-operation retry returns identical native receipts')
       else:
        head,frames=engine.read_head();assert frames['observations'].count()==frames['events'].count()==1
        assert frames['observations'].first().equality_payload==row['equality_payload'];result['checks'].append('separate-process persisted pinned row read')
        apply(row,'consistent-second');assert engine.read_head()[1]['observations'].count()==1
        result['checks'].append('consistent cross-batch occurrence remains one observation')
        f=raw.decode().removesuffix('\n').split('\t');f[53]='VN' if f[53]!='VN' else 'US'
        changed=normalize('\t'.join(f).encode(),m,1,datetime(2026,11,29,tzinfo=timezone.utc));assert changed['row_id']==row['row_id'] and changed['equality_payload']!=row['equality_payload']
        try:engine.apply('synthetic-batch',spark.createDataFrame([row,changed],SCHEMA),{'kind':'stream'},'same-batch-conflict')
        except ValueError:result['checks'].append('same-batch unequal occurrences rejected before commit')
        else:raise AssertionError('same-batch conflict accepted')
        previous_head=engine.read_head()[0]
        rejected=False
        try:apply(changed,'conflicting-third')
        except ValueError as e:rejected=True;result['conflict_error']=str(e)
        _,frames=engine.read_head();persisted=frames['observations'].first().equality_payload
        result['conflict']={'expected':'reject unequal occurrence payload','rejected':rejected,'persisted_original':persisted==row['equality_payload'],'observations':frames['observations'].count(),'assessment':'VERIFIED' if rejected else 'CONFIRMED DEFECT'}
        assert rejected, 'Cross-batch conflict was not rejected'
        assert engine.read_head()[0]==previous_head
        assert c.get('operations','conflicting-third') is None
        assert c.get('owners','canonical')['state']=='STOPPED'
        try:apply(changed,'conflicting-third')
        except ValueError:pass
        else:raise AssertionError('Conflicting retry accepted')
        # Reprocessing identical source content at a different ingestion clock is valid.
        later={**row,'ingested_at':datetime(2026,11,30,tzinfo=timezone.utc)}
        apply(later,'reprocessed');assert engine.read_head()[1]['observations'].count()==1
        result['checks'].append('conflict retry rejects without writes; later-clock reprocessing preserves original')

        # A completed operation ID cannot bypass the same persisted-content check.
        try:apply(changed,'consistent-second')
        except ValueError:pass
        else:raise AssertionError('Completed-operation conflict bypassed validation')
        before=engine.read_head()[0]
        bad_fields=raw.decode().removesuffix('\n').split('\t');bad_fields[56]='999'
        bad=normalize('\t'.join(bad_fields).encode(),m,1,datetime(2026,11,29,tzinfo=timezone.utc))
        try:apply(bad,'valid-to-quarantine-conflict')
        except ValueError:pass
        else:raise AssertionError('Occurrence moved from observations to quarantine')
        assert engine.read_head()[0]==before
        quarantined=normalize('\t'.join(bad_fields).encode(),m,2,datetime(2026,11,29,tzinfo=timezone.utc))
        apply(quarantined,'quarantine-first')
        apply({**quarantined,'raw_b64':None,'ingested_at':later['ingested_at']},'quarantine-transport-retry')
        assert engine.read_head()[1]['quarantine'].count()==1
        try:apply({**quarantined,'raw_b64':'ZGlmZmVyZW50'},'conflicting-known-raw')
        except ValueError:pass
        else:raise AssertionError('Conflicting known rejected bytes accepted')
        assert engine.read_head()[1]['quarantine'].first().raw_b64==quarantined['raw_b64']
        assert engine.read_head()[1]['events'].first().status=='VALID'
        result['checks'].append('completed-operation bypass and valid/quarantine conflicts reject; absent raw evidence replays without changing stored bytes')

       result['head']=engine.read_head()[0];result['operations']=c.rows('operations');result['owner']=c.get('owners','canonical')
      finally:spark.stop()
     result['finished_utc']=datetime.now(timezone.utc).isoformat();(ROOT/(mode+'-result.json')).write_text(json.dumps(result,indent=2,default=str))
    finally:c.close()

@unittest.skipUnless(os.environ.get('RUN_OCCURRENCE_NATIVE')=='1','Opt-in existing PostgreSQL and exact pinned Spark/Iceberg')
class OccurrenceNativeTests(unittest.TestCase):
    def test_cross_batch_rejection_persistence_and_reprocessing(self):
        parent=Path('.local-data/audits/identity-fix-20261129');parent.mkdir(parents=True,exist_ok=True)
        root=Path(tempfile.mkdtemp(prefix='occurrence-',dir=parent)).resolve()
        for phase in ('silver-first','silver-restart'):
            with (root/(phase+'.log')).open('w') as log:
                result=subprocess.run([sys.executable,'-B',__file__,'--child',phase,str(root)],stdout=log,stderr=subprocess.STDOUT)
            self.assertEqual(result.returncode,0,str(root/(phase+'.log')))
        result=json.loads((root/'silver-restart-result.json').read_text())
        self.assertTrue(result['conflict']['rejected'])
        self.assertTrue(result['conflict']['persisted_original'])
        self.assertEqual(result['conflict']['observations'],1)
        print('Native occurrence evidence:',root)

if __name__=='__main__':
    if len(sys.argv)>1 and sys.argv[1]=='--child':native_case(sys.argv[2],Path(sys.argv[3]))
    else:unittest.main()
