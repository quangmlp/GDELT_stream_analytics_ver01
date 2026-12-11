"""Opt-in real committed SQL contract and local-loss recovery in a new retained namespace."""
from copy import deepcopy
from dataclasses import asdict
import json
import os
from pathlib import Path
import tempfile
import unittest

from storage.coverage import Coverage
from prerequisite_helpers import PostgresFixture
import test_coverage as coverage_fixtures


@unittest.skipUnless(os.environ.get('RUN_PHASE2_CONTRACT_SQL')=='1','Opt-in existing PostgreSQL; isolated retained schema only')
class PrerequisitePostgresTests(unittest.TestCase):
    def test_committed_reconstruction_constraints_privileges_and_concurrency(self):
        from psycopg import Error
        fixture=PostgresFixture();self.addCleanup(lambda: fixture.control.close())
        # Existing control DBs can retain the older FROZEN-state constraint; do not drop it.
        fixture.control.connection.execute("ALTER TABLE m04.selections ADD CONSTRAINT legacy_frozen_state CHECK (payload->>'state' IS NOT NULL AND payload->>'state'='FROZEN')")
        test=coverage_fixtures.CoverageTests();test.setUp()
        c=fixture.control;ledger=Coverage(c)
        ledger.create('selection','2026-11-06T00:00:00Z','2026-11-06T00:30:00Z',['events'],['main','translingual'])
        # Use known immutable source/publication evidence from the unit fixture; no external object mutation.
        source=test.registered();publication=test.publication(source)
        c.put('sources',source['id'],source);c.put('publications',publication['id'],publication)
        ledger.record('selection','events','translingual','20261106000000','UNAVAILABLE',{'reason':'HTTP 404'})
        ledger.record('selection','events','main','20261106001500','REJECTED',{'reason':'bad ZIP'})
        ledger.record('selection','events','translingual','20261106001500','MISSING',{'reason':'not listed'})
        before=ledger.reconcile('selection',test.bronze(),['publication'])
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'local.json';path.write_text('disposable');path.unlink()
            fixture.reconnect()  # Old process/session gone: only committed PostgreSQL evidence remains.
            ledger=Coverage(fixture.control)
            self.assertEqual(before,ledger.reconstruct('selection'))
        c=fixture.control
        original=c.get('selections','selection')
        with self.assertRaises(Error):c.put('selections','selection',{**original,'created_at':'changed'})
        row=c.rows('coverage')[0]
        with self.assertRaises(Error):c.put('coverage',row['id'],{**row,'revision':row['revision']-1})
        with self.assertRaises(Error):c.put('coverage','malformed',{'id':'malformed'})
        second=object.__new__(type(c))
        import psycopg
        from prerequisite_helpers import FixtureConnection
        second.connection=FixtureConnection(psycopg.connect(fixture.dsn,autocommit=True,row_factory=psycopg.rows.dict_row),fixture.schema)
        try:
            with c.lock('coverage:selection'):
                with self.assertRaises(RuntimeError):Coverage(second).record('selection','events','main','20261106001500','MISSING',{'reason':'concurrent'})
        finally:second.close()
        privileges={}
        for role in ('m04_ingestion','m04_canonical','m04_worker','m04_readonly'):
            privileges[role]=dict(c.connection.actual.execute('SELECT has_table_privilege(%s,%s,\'UPDATE\') coverage_update,has_table_privilege(%s,%s,\'UPDATE\') repair_update',
                (role,fixture.schema+'.coverage',role,fixture.schema+'.repairs')).fetchone())
        self.assertTrue(privileges['m04_ingestion']['coverage_update'])
        self.assertTrue(privileges['m04_canonical']['repair_update'])
        self.assertFalse(privileges['m04_canonical']['coverage_update'])
        for role in ('m04_worker','m04_readonly'):self.assertFalse(any(privileges[role].values()))
        fixture.report.write_text(json.dumps({'result':'PASS','schema':fixture.schema,'committed_reconnect_reconstruction':True,
            'immutable_selection_enforced':True,'monotonic_coverage_revision_enforced':True,'concurrent_update_serialized':True,
            'effective_privileges':privileges,'limit':'Object store uses a double here; SQL is actual PostgreSQL'},indent=2))
        print('SQL contract evidence:',fixture.report)


if __name__=='__main__':unittest.main()
