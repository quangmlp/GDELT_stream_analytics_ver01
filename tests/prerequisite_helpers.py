"""Isolated PostgreSQL test namespace, never the active m04 schema; fixtures are retained."""
import json
import os
from pathlib import Path
import uuid

from storage.config import ROOT
from storage.control import Control


class FixtureConnection:
    def __init__(self, connection, schema):
        self.actual, self.schema = connection, schema

    def execute(self, statement, params=None):
        # Only namespace substitution. SQL, transactions, locks and constraints execute on PostgreSQL.
        return self.actual.execute(statement.replace('m04.', self.schema+'.'), params)

    def transaction(self):
        return self.actual.transaction()

    def close(self):
        self.actual.close()


class PostgresFixture:
    def __init__(self):
        import psycopg
        self.dsn=os.environ['M04_CONTROL_ADMIN_DSN']
        self.schema='p2_contract_'+uuid.uuid4().hex[:16]
        connection=psycopg.connect(self.dsn,autocommit=True,row_factory=psycopg.rows.dict_row)
        with connection.transaction():
            connection.execute('CREATE SCHEMA '+self.schema)
            connection.execute((ROOT/'storage/sql/control.sql').read_text().replace('CREATE SCHEMA IF NOT EXISTS m04;','').replace('m04.',self.schema+'.'))
            connection.execute('GRANT USAGE ON SCHEMA '+self.schema+' TO m04_ingestion,m04_canonical,m04_worker,m04_readonly')
        self.control=object.__new__(Control)
        self.control.connection=FixtureConnection(connection,self.schema)
        self.control.initialize_prerequisites()
        self.control.require_prerequisites()
        directory=ROOT/'.local-data/phase2-prerequisites'
        directory.mkdir(parents=True,exist_ok=True)
        self.report=directory/('postgres-'+self.schema+'.json')
        self.report.write_text(json.dumps({'schema':self.schema,'purpose':'retained isolated contract fixture; active m04 untouched'}))

    def reconnect(self):
        import psycopg
        self.control.close()
        connection=psycopg.connect(self.dsn,autocommit=True,row_factory=psycopg.rows.dict_row)
        self.control=object.__new__(Control)
        self.control.connection=FixtureConnection(connection,self.schema)
        return self.control
