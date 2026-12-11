"""Offline routing tests and opt-in PostgreSQL RLS tests with rolled-back writes."""
from contextlib import contextmanager
import os
from pathlib import Path
import unittest
from unittest.mock import patch
import uuid

from storage.cli import main
from storage.config import Settings
from storage.control import Control


class ControlRoutingTests(unittest.TestCase):
    def test_workflow_dsn_precedence_never_uses_admin_fallback(self):
        env = {'M04_CONTROL_DSN': 'generic', 'M04_CANONICAL_DSN': 'canonical',
               'M04_INGESTION_DSN': 'ingestion', 'M04_CONTROL_ADMIN_DSN': 'admin'}
        with patch.dict(os.environ, env, clear=True):
            self.assertEqual(Settings.environment('CANONICAL').control_dsn, 'canonical')
            self.assertEqual(Settings.environment('INGESTION').control_dsn, 'ingestion')
            self.assertEqual(Settings.environment().control_dsn, 'generic')
        with patch.dict(os.environ, {'M04_CONTROL_ADMIN_DSN': 'admin'}, clear=True):
            self.assertEqual(Settings.environment('CANONICAL').control_dsn, '')
        with patch.dict(os.environ, {'M04_CONTROL_DSN': 'explicit-legacy'}, clear=True):
            self.assertEqual(Settings.environment('CANONICAL').control_dsn, 'explicit-legacy')

    def test_ingest_cli_passes_canonical_control_to_silver(self):
        with patch.dict(os.environ, {'M04_CONTROL_DSN': 'ingestion',
                                    'M04_CANONICAL_DSN': 'canonical'}, clear=True), patch(
                'storage.cli.Control') as control, patch('storage.cli.Objects'), patch(
                'storage.spark.session'), patch('storage.silver.Silver') as silver, patch('builtins.print'):
            silver.return_value.ingest.return_value = {'state': 'COMPLETE'}
            main(['ingest', 'history_001'])
            control.assert_called_once_with('canonical')
            bronze = silver.call_args.args[1]
            self.assertIs(bronze.control, control.return_value)
            silver.return_value.ingest.assert_called_once_with('history_001', None)

    def test_owner_release_routes_by_scope(self):
        for command in (['release-owner', 'publication:fixture', 'token', '--previous-owner-stopped'],
                        ['release-owner', 'canonical', 'token', '--previous-owner-stopped']):
            with self.subTest(command=command), patch.dict(os.environ, {
                    'M04_CONTROL_DSN': 'generic', 'M04_CANONICAL_DSN': 'canonical',
                    'M04_INGESTION_DSN': 'ingestion'}, clear=True), patch('storage.cli.Control') as control, patch('builtins.print'):
                main(command)
                control.assert_called_once_with('canonical' if command[1] == 'canonical' else 'ingestion')


@unittest.skipUnless(os.environ.get('M04_TEST_POSTGRES_RLS') == '1', 'opt-in existing PostgreSQL and role credentials required')
class PostgresOwnerTests(unittest.TestCase):
    @contextmanager
    def session(self, role):
        import psycopg
        dsns = {'m04_canonical': 'M04_CANONICAL_DSN', 'm04_ingestion': 'M04_INGESTION_DSN',
                'm04_worker': 'M04_WORKER_CONTROL_DSN', 'm04_control': 'M04_CONTROL_ADMIN_DSN'}
        if role in ('m04_canonical', 'm04_ingestion'):
            dsn = Settings.environment('CANONICAL' if role == 'm04_canonical' else 'INGESTION').control_dsn
        else:
            dsn = os.environ[dsns[role]] if role in dsns else os.environ['M04_TEST_POSTGRES_ADMIN_DSN']
        ctl = Control(dsn)
        try:
            with ctl.connection.transaction(force_rollback=True):
                if role not in dsns:
                    ctl.connection.execute(psycopg.sql.SQL('SET LOCAL ROLE {}').format(psycopg.sql.Identifier(role)))
                self.assertEqual(ctl.connection.execute('SELECT current_user').fetchone()['current_user'], role)
                yield ctl
        finally:
            ctl.close()

    def test_canonical_owner_registration_update_and_stop(self):
        with self.session('m04_canonical') as ctl, ctl.lock('canonical'):
            if ctl.get('owners', 'canonical') is not None:
                self.skipTest('Preserve existing canonical owner marker; use a disposable database for this fixture')
            with ctl.owner('canonical'):
                row = ctl.get('owners', 'canonical')
                self.assertEqual(row['state'], 'RUNNING')
                ctl.put('owners', 'canonical', {**row, 'fixture_updated': True})
                self.assertTrue(ctl.get('owners', 'canonical')['fixture_updated'])
            self.assertEqual(ctl.get('owners', 'canonical')['state'], 'STOPPED')

    def test_ingestion_can_upsert_only_publication_scope(self):
        import psycopg
        key = 'publication:rls-test-' + uuid.uuid4().hex
        with self.session('m04_ingestion') as ctl:
            ctl.put('owners', key, {'id': key, 'state': 'RUNNING'})
            ctl.put('owners', key, {'id': key, 'state': 'STOPPED'})
            self.assertEqual(ctl.get('owners', key)['state'], 'STOPPED')
            with self.assertRaises(psycopg.errors.InsufficientPrivilege), ctl.connection.transaction():
                ctl.put('owners', 'canonical', {'state': 'RUNNING'})

    def test_canonical_cannot_create_publication_owner(self):
        import psycopg
        with self.session('m04_canonical') as ctl:
            with self.assertRaises(psycopg.errors.InsufficientPrivilege):
                ctl.put('owners', 'publication:forbidden', {'state': 'RUNNING'})

    def test_worker_readonly_and_catalog_cannot_write(self):
        import psycopg
        for role in ('m04_worker', 'm04_readonly', 'm04_catalog'):
            with self.subTest(role=role), self.session(role) as ctl:
                with self.assertRaises(psycopg.errors.InsufficientPrivilege), ctl.connection.transaction():
                    ctl.put('owners', 'canonical', {'state': 'RUNNING'})
                with self.assertRaises(psycopg.errors.InsufficientPrivilege), ctl.connection.transaction():
                    ctl.connection.execute('ALTER TABLE m04.owners DISABLE ROW LEVEL SECURITY')

    def test_unauthorized_upsert_cannot_modify_existing_owner(self):
        import psycopg
        with self.session('postgres') as ctl, ctl.lock('canonical'):
            if ctl.get('owners', 'canonical') is not None:
                self.skipTest('Preserve existing canonical owner marker')
            ctl.put('owners', 'canonical', {'state': 'fixture'})
            ctl.connection.execute('SET LOCAL ROLE m04_ingestion')
            with self.assertRaises(psycopg.errors.InsufficientPrivilege), ctl.connection.transaction():
                ctl.put('owners', 'canonical', {'state': 'forbidden-update'})
            ctl.connection.execute('RESET ROLE')
            self.assertEqual(ctl.get('owners', 'canonical'), {'state': 'fixture'})

    def test_fresh_policy_install_reapply_and_live_rls(self):
        from psycopg import sql
        text = Path('storage/sql/owner-access.sql').read_text()
        schema = 'm04_rls_fixture_' + uuid.uuid4().hex
        with self.session('m04_control') as ctl:
            live = ctl.connection.execute("SELECT relrowsecurity FROM pg_class WHERE oid='m04.owners'::regclass").fetchone()
            self.assertTrue(live['relrowsecurity'])
            ctl.connection.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(schema)))
            ctl.connection.execute(sql.SQL('CREATE TABLE {}.owners (id text primary key,payload jsonb,updated_at timestamptz default now())').format(sql.Identifier(schema)))
            statement = text.replace('m04.owners', sql.Identifier(schema).as_string(ctl.connection) + '.owners')
            ctl.connection.execute(statement)
            ctl.connection.execute(statement)
            policies = ctl.connection.execute('SELECT policyname,cmd,qual,with_check FROM pg_policies WHERE schemaname=%s', (schema,)).fetchall()
            self.assertEqual(len(policies), 3)
            canonical = next(p for p in policies if p['policyname'] == 'canonical_owners')
            self.assertEqual(canonical['cmd'], 'ALL')
            self.assertIn('canonical', canonical['qual'])
            self.assertIn('canonical', canonical['with_check'])


if __name__ == '__main__':
    unittest.main()
