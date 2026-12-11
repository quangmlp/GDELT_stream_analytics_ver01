"""Opt-in real ClickHouse boundary; authority fixtures are not M06 E2E evidence."""
import os
import unittest
import uuid
from dataclasses import replace
from serving.clickhouse.client import Client,Unavailable
from serving.config import Settings
from serving.publisher import Publisher
from serving.projection import digest
from serving.tests.test_publication import ControlFixture,ObjectsFixture,accepted_fixture


@unittest.skipUnless(os.environ.get('RUN_M07_CLICKHOUSE')=='1','Opt-in isolated ClickHouse publication protocol')
class ClickHouseTests(unittest.TestCase):
    def test_actual_staging_retry_empty_release_dimensions_and_ordering(self):
        c=ControlFixture();o=ObjectsFixture();scope='p4_contract_'+uuid.uuid4().hex[:12]
        from serving.clickhouse.schema import initialize
        initialize(replace(Settings.environment('admin'),database=scope))
        ch=Client(replace(Settings.environment(),database=scope));p=Publisher(c,ch,o,scope)
        first=list(accepted_fixture(c,o,'one',scope))
        # Use complete typed rows matching M05 schemas, with empty other relations.
        from serving.clickhouse.schema import columns
        row={k:[] if typ.startswith('Array') else None for k,typ in columns('windows')}
        row.update(first[2]['windows'][0]);row.update(count=3,denominator=5,population='web_documents_v1',
          source_complete=True,quality_complete=True,missing_sources=0,longitude=-1.52472,share=3/5)
        first[2]['windows']=[row]
        def fail(stage):
            if stage=='STAGED:windows':raise InterruptedError(stage)
        with self.assertRaises(InterruptedError):p.publish(*first,fail)
        self.assertEqual(ch.query('SELECT * FROM active_releases WHERE scope={scope:String}',{'scope':scope}),[])
        a=p.publish(*first);self.assertEqual(p.publish(*first)['activation'],a['activation'])
        got=ch.query('SELECT * FROM active_windows WHERE scope={scope:String}',{'scope':scope})
        self.assertEqual(len(got),1);self.assertEqual(got[0]['count'],3)
        self.assertEqual(got[0]['longitude'],-1.52472)
        self.assertEqual(got[0]['share'],3/5)
        second=accepted_fixture(c,o,'two',scope,empty=True)
        b=p.publish(*second)
        self.assertEqual(ch.query('SELECT * FROM active_windows WHERE scope={scope:String}',{'scope':scope}),[])
        self.assertEqual(len(ch.query('SELECT * FROM active_releases WHERE scope={scope:String}',{'scope':scope})),1)
        p.publish(*first)
        self.assertEqual(ch.query('SELECT source_generation FROM active_releases WHERE scope={scope:String}',{'scope':scope})[0]['source_generation'],'two')
        reader=Client(replace(Settings.environment('reader'),database=scope))
        self.assertEqual(reader.query('SELECT * FROM active_windows WHERE scope={scope:String}',{'scope':scope}),[])
        with self.assertRaises(Unavailable):reader.query('SELECT * FROM windows LIMIT 1')
        with self.assertRaises(Unavailable):reader.execute("INSERT INTO status VALUES ('forbidden',1,'x',0,'x','x')")
        print('ClickHouse isolated contract scope:',scope,flush=True)
