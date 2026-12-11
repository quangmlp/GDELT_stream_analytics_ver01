"""CLI routing/read-only reconstruction/missing-migration boundary regressions."""
from contextlib import redirect_stdout
from io import StringIO
import json
import unittest
from unittest.mock import Mock,patch

from storage.cli import main
from storage.config import Settings
from storage.coverage import Coverage
from test_storage import MemoryControl


class PrerequisiteCliTests(unittest.TestCase):
    def test_reconstruction_requires_neither_local_files_nor_storage_or_spark(self):
        c=MemoryControl();c.close=Mock();c.require_prerequisites=Mock()
        Coverage(c).create('selection','2026-11-06T00:00:00Z','2026-11-06T00:15:00Z',['events'],['main'])
        output=StringIO()
        with patch('storage.cli.Control',return_value=c),patch('storage.cli.Settings.environment',return_value=Settings()), \
             patch('storage.cli.Objects') as objects,patch('storage.spark.session') as spark,redirect_stdout(output):
            main(['coverage-show','selection'])
        result=json.loads(output.getvalue())
        self.assertEqual(result['barrier_scope'],'producer-only')
        self.assertEqual(result['slots'][0]['disposition'],'EXPECTED')
        objects.assert_not_called();spark.assert_not_called();c.close.assert_called_once()

    def test_missing_migration_stops_ingestion_before_spark_and_object_writes(self):
        c=Mock();c.require_prerequisites.side_effect=RuntimeError('migration required')
        with patch('storage.cli.Control',return_value=c),patch('storage.cli.Objects') as objects, \
             patch('storage.spark.session') as spark, self.assertRaises(RuntimeError):
            main(['ingest','batch'])
        spark.assert_not_called();objects.return_value.create.assert_not_called()
        c.put.assert_not_called();c.release_owner.assert_not_called()
        c.close.assert_called_once()

    def test_selection_cli_routes_ingestion_and_admin_setup_never_falls_back(self):
        from os import environ
        c=MemoryControl();c.close=Mock();c.require_prerequisites=Mock()
        env={'M04_CONTROL_DSN':'generic','M04_INGESTION_DSN':'ingestion','M04_CONTROL_ADMIN_DSN':'admin'}
        with patch.dict(environ,env,clear=True),patch('storage.cli.Control',return_value=c) as control,redirect_stdout(StringIO()):
            main(['coverage-plan','selection','--start','2026-11-06T00:00:00Z','--end','2026-11-06T00:15:00Z','--datasets','events','--feeds','main'])
        control.assert_called_once_with('ingestion')
        with patch.dict(environ,env,clear=True),patch('storage.cli.Control') as control,redirect_stdout(StringIO()):
            main(['init-prerequisites'])
        control.assert_called_once_with('generic')
        control.return_value.initialize_prerequisites.assert_called_once()

    def test_repair_plan_is_sql_only_and_routes_canonical_identity(self):
        c=MemoryControl();c.close=Mock();c.require_prerequisites=Mock()
        op={'id':'generation','plan':{'namespace':'gold','silver_head':'silver','silver_input':{},'ends':['2026-11-06T01:00:00+00:00']},'generation_state':'ACCEPTED'}
        c.put('operations','generation',op);c.put('heads','gold:gold',{'id':'gold:gold','kind':'gold-generation','operation_id':'generation','generation_id':'generation'})
        with patch('storage.cli.Control',return_value=c),patch('storage.cli.Objects') as objects, \
             patch('storage.spark.session') as spark,redirect_stdout(StringIO()):
            main(['repair-plan','gold','--event-id','correction','--reason','reviewed correction'])
        objects.assert_not_called();spark.assert_not_called()
        self.assertEqual(c.get('repairs','repair:gold:gold')['state'],'PENDING')


if __name__=='__main__':unittest.main()
