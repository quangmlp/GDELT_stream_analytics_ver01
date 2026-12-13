"""B′ local incremental path: ledger marker/consumption rules, slot completeness, stream configuration.

Default: pure tests (no services). Opt-in:
- RUN_BPRIME_LEDGER_PG=1: the PostgreSQL triggers of the current storage/sql/bprime-ledger.sql and bprime-stream.sql,
  in a disposable database created for the test class (`processing.bprime_local.stream_database`: the local PostgreSQL
  server via M04_CONTROL_ADMIN_DSN / M04_POSTGRES_ADMIN_PASSWORD) and dropped afterwards. The shared control
  database is never used. BPRIME_KEEP_TEST_DB=1 keeps the database for inspection.
- The end-to-end scenarios A–F run through `python -m processing.bprime_local RESULT_DIR IVY` (docs/verification/m3_local_incremental_qualification.md).
"""
import hashlib
import json
import os
import tempfile
import unittest
import uuid
from pathlib import Path

from dataclasses import asdict

from ingestion.downloader.sources import expected_source
from processing.bprime_local import TRIGGERS, require_schema
from processing.streaming.incremental import consumable, load_config
from storage.ledger import STATES, TERMINAL, Ledger, LedgerConflict, ingest, marker
from storage.manifests import file_version


def publication(**over):
    value = {'id': 'pub', 'source_version': 'v1', 'state': 'COMPLETE', 'cursor': 3,
             'destination': {'epoch': 'e1'}, 'valid_empty': False,
             'bound': {'counts': {'total': 4, 'accepted': 3, 'rejected': 1}, 'output_sha256': 'abc',
                       'rejected': [[2, 'INVALID_COLUMN_COUNT']]},
             'barriers': {'t.events:0': 12, 't.events:2': 5}, 'first_offsets': {'t.events:0': 10, 't.events:2': 4}}
    value.update(over)
    return value


class MarkerTests(unittest.TestCase):
    def test_marker_from_complete_publication(self):
        m = marker(publication())
        self.assertEqual(m['ranges'], {'t.events:0': [10, 12], 't.events:2': [4, 5]})
        self.assertEqual(m['expected_records'], 4)
        self.assertEqual(m['rejected'], [[2, 'INVALID_COLUMN_COUNT']])

    def test_marker_refuses_incomplete_or_unresolved(self):
        for over in ({'state': 'PUBLISHING'}, {'in_flight': True}, {'unresolved': True}, {'cursor': 2},
                     {'barriers': {}, 'first_offsets': {}}):
            with self.subTest(over=over), self.assertRaises(ValueError):
                marker(publication(**over))

    def test_valid_empty_marker_has_no_ranges(self):
        empty = publication(cursor=0, barriers={}, first_offsets={}, valid_empty=True,
                            bound={'counts': {'total': 0, 'accepted': 0, 'rejected': 0},
                                   'output_sha256': hashlib.sha256().hexdigest(), 'rejected': []})
        self.assertEqual(marker(empty)['ranges'], {})


class ConsumableTests(unittest.TestCase):
    m = marker(publication())
    covered = {'t.events': {'0': 12, '1': 0, '2': 5}}

    def test_consumed_only_when_offsets_and_rows_match(self):
        self.assertEqual(consumable((3, 'abc', 0), self.m, self.covered), 'CONSUMED')

    def test_offsets_below_any_marker_range_keep_pending(self):
        self.assertEqual(consumable((3, 'abc', 0), self.m, {'t.events': {'0': 11, '2': 5}}), 'PENDING')
        self.assertEqual(consumable((3, 'abc', 0), self.m, {'t.events': {'0': 12}}), 'PENDING')

    def test_missing_rows_keep_pending(self):
        self.assertEqual(consumable((2, 'x', 0), self.m, self.covered), 'PENDING')

    def test_contradictions_fail_closed(self):
        for rows in ((3, 'other', 0), (4, 'abc', 0), (3, 'abc', 1)):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                consumable(rows, self.m, self.covered)

    def test_valid_empty_source_is_consumed_without_offsets(self):
        empty = {'ranges': {}, 'counts': {'accepted': 0}, 'output_sha256': hashlib.sha256().hexdigest()}
        self.assertEqual(consumable((0, hashlib.sha256().hexdigest(), 0), empty, {}), 'CONSUMED')


class FakeLedger(Ledger):
    def __init__(self, rows):
        self.id, self._rows = 'L', rows

    def rows(self, state=None):
        return [r for r in self._rows if state in (None, r['state'])]


class SlotTests(unittest.TestCase):
    def rows(self, slot, states):
        return [{'slot': slot, 'dataset': d, 'feed': f, 'state': s} for (d, f), s in states.items()]

    def test_complete_requires_every_expected_source_terminal(self):
        full = {(d, f): 'CONSUMED' for d in ('events', 'mentions', 'gkg') for f in ('main', 'translingual')}
        full[('mentions', 'translingual')] = 'MISSING'
        self.assertEqual(FakeLedger(self.rows('s1', full)).slots()['s1']['state'], 'COMPLETE')

    def test_absent_or_nonterminal_source_keeps_slot_incomplete(self):
        partial = {('events', 'main'): 'CONSUMED', ('mentions', 'main'): 'CONSUMED'}
        slot = FakeLedger(self.rows('s1', partial)).slots()['s1']
        self.assertEqual(slot['state'], 'INCOMPLETE')
        self.assertEqual(slot['sources']['gkg/translingual'], 'ABSENT')
        for state in ('ACQUIRED', 'PUBLISHED'):
            states = {(d, f): 'CONSUMED' for d in ('events', 'mentions', 'gkg') for f in ('main', 'translingual')}
            states[('gkg', 'main')] = state
            self.assertEqual(FakeLedger(self.rows('s', states)).slots()['s']['state'], 'INCOMPLETE')

    def test_historical_committed_is_terminal(self):
        self.assertIn('HISTORICAL_COMMITTED', STATES)
        self.assertEqual(set(TERMINAL), {'MISSING', 'CONSUMED', 'HISTORICAL_COMMITTED'})
        mixed = {(d, f): 'HISTORICAL_COMMITTED' for d in ('events', 'mentions', 'gkg') for f in ('main', 'translingual')}
        mixed[('events', 'translingual')] = 'MISSING'
        mixed[('gkg', 'main')] = 'CONSUMED'
        self.assertEqual(FakeLedger(self.rows('s1', mixed)).slots()['s1']['state'], 'COMPLETE')
        only = {(d, f): 'HISTORICAL_COMMITTED' for d in ('events', 'mentions', 'gkg') for f in ('main', 'translingual')}
        self.assertEqual(FakeLedger(self.rows('s1', only)).slots()['s1']['state'], 'COMPLETE')

    def test_historical_committed_does_not_hide_pending_or_absent_sources(self):
        for state in ('ACQUIRED', 'PUBLISHED', None):
            states = {(d, f): 'HISTORICAL_COMMITTED' for d in ('events', 'mentions', 'gkg') for f in ('main', 'translingual')}
            if state is None:
                del states[('mentions', 'main')]
            else:
                states[('mentions', 'main')] = state
            with self.subTest(state=state):
                slot = FakeLedger(self.rows('s', states)).slots()['s']
                self.assertEqual(slot['state'], 'INCOMPLETE')
                self.assertEqual(slot['sources']['mentions/main'], state or 'ABSENT')


class Refused(Exception):
    """Raised by the fakes below where `ingest` must not reach."""


class IngestLedger:
    def __init__(self, recorded):
        self.recorded = recorded

    def row(self, dataset, feed, slot):
        return self.recorded

    def acquired(self, *args):
        raise Refused('ledger.acquired')


class RefusingBronze:
    def promote(self, metadata, path):
        raise Refused('bronze.promote')


class RefusingPublisher:
    def __getattr__(self, name):
        raise Refused('publisher.' + name)


class IngestEarlyReturnTests(unittest.TestCase):
    metadata = {'source': asdict(expected_source('events', 'main', '20310101000000')), 'sha256': 'a' * 64}
    version = file_version(metadata)

    def run_ingest(self, recorded):
        return ingest(RefusingBronze(), IngestLedger(recorded), RefusingPublisher(), 'e1', self.metadata, '/nonexistent',
                      fault=lambda point: self.fail('reached fault point ' + point))

    def test_historical_committed_same_version_returns_recorded_without_any_write(self):
        recorded = {'state': 'HISTORICAL_COMMITTED', 'file_version_id': self.version}
        self.assertIs(self.run_ingest(recorded), recorded)

    def test_historical_committed_other_version_is_a_conflict_before_bronze(self):
        with self.assertRaises(LedgerConflict):
            self.run_ingest({'state': 'HISTORICAL_COMMITTED', 'file_version_id': 'other'})

    def test_other_states_still_reach_bronze(self):
        for recorded in (None, {'state': 'MISSING', 'file_version_id': None},
                         {'state': 'ACQUIRED', 'file_version_id': self.version},
                         {'state': 'CONSUMED', 'file_version_id': self.version}):
            with self.subTest(recorded=recorded), self.assertRaisesRegex(Refused, 'bronze.promote'):
                self.run_ingest(recorded)


class FakeCatalog:
    def __init__(self, row):
        self.row = row

    @property
    def connection(self):
        return self

    def execute(self, sql):
        return self

    def fetchone(self):
        return self.row


class RequireSchemaTests(unittest.TestCase):
    good = {'ledger': True, 'batches': True, 'triggers': list(TRIGGERS),
            'states': "CHECK ((state = ANY (ARRAY['MISSING'::text, 'HISTORICAL_COMMITTED'::text])))"}

    def test_current_schema_passes(self):
        require_schema(FakeCatalog(self.good))

    def test_each_missing_part_is_refused_and_named(self):
        for over, name in (({'batches': False}, 'm04.stream_batches'), ({'ledger': False}, 'm04.slot_ledger'),
                           ({'states': "CHECK ((state = ANY (ARRAY['MISSING'::text])))"}, 'HISTORICAL_COMMITTED'),
                           ({'states': None}, 'HISTORICAL_COMMITTED'),
                           ({'triggers': TRIGGERS[:2]}, 'triggers')):
            with self.subTest(name=name), self.assertRaisesRegex(RuntimeError, name):
                require_schema(FakeCatalog({**self.good, **over}))


class ConfigTests(unittest.TestCase):
    def test_config_requires_identity_and_offsets_for_every_topic(self):
        good = {'schema': 'bprime-stream-v1', 'stream_id': 's', 'ledger_id': 'l', 'namespace': 'n',
                'topics': ['a', 'b'], 'starting_offsets': {'a': {'0': 0}, 'b': {'0': 0}}, 'bootstrap': 'k:9092'}
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / 'c.json'
            path.write_text(json.dumps(good))
            self.assertEqual(load_config(path)['stream_id'], 's')
            for bad in ({**good, 'starting_offsets': {'a': {'0': 0}}}, {**good, 'schema': 'x'},
                        {k: v for k, v in good.items() if k != 'bootstrap'}):
                path.write_text(json.dumps(bad))
                with self.subTest(bad=bad), self.assertRaises(ValueError):
                    load_config(path)


@unittest.skipUnless(os.environ.get('RUN_BPRIME_LEDGER_PG') == '1', 'Opt-in PostgreSQL trigger tests (disposable database)')
class LedgerTriggerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from processing.bprime_local import stream_database
        cls.db, cls.superuser, cls.dsns = stream_database('bpunit_' + uuid.uuid4().hex[:8])

    @classmethod
    def tearDownClass(cls):
        from processing.bootstrap_local import drop_database
        if os.environ.get('BPRIME_KEEP_TEST_DB') != '1':
            drop_database(cls.superuser, cls.db)

    def setUp(self):
        from storage.control import Control
        self.c = Control(self.dsns['M04_INGESTION_DSN'])
        self.assertEqual(self.c.connection.execute('SELECT current_database() AS d').fetchone()['d'], self.db)
        self.ledger = Ledger(self.c, 'bp-unit-' + uuid.uuid4().hex[:10])
        self.manifest = {'dataset': 'events', 'feed': 'main', 'source_slot_utc': '20310102000000',
                         'source_filename': '20310102000000.export.CSV.zip', 'source_url': 'https://fixture.invalid/x',
                         'file_version_id': 'v-' + uuid.uuid4().hex, 'object_uri': 's3://b/o', 'sha256': 'f' * 64,
                         'compressed_size_bytes': 1, 'valid_empty': False}
        self.row = {'manifest_ref': {'uri': 's3://b/m', 'sha256': 'e' * 64}}

    def tearDown(self):
        self.c.close()

    def sql(self, statement):
        self.c.connection.execute(statement + ' WHERE ledger_id=%s', (self.ledger.id,))

    def test_lifecycle_and_guards(self):
        r = self.ledger.acquired(self.manifest, self.row)
        self.assertEqual(r['state'], 'ACQUIRED')
        self.assertEqual(self.ledger.acquired(self.manifest, self.row)['state'], 'ACQUIRED')   # identical repeat
        with self.assertRaises(LedgerConflict):
            self.ledger.acquired({**self.manifest, 'file_version_id': 'other'}, self.row)
        with self.assertRaises(Exception):                                                     # skip a state
            self.sql("UPDATE m04.slot_ledger SET state='CONSUMED', marker='{}', consumed='{}'")
        m = marker(publication(source_version=self.manifest['file_version_id']))
        self.assertEqual(self.ledger.published(self.manifest, m)['state'], 'PUBLISHED')
        self.assertEqual(self.ledger.published(self.manifest, m)['state'], 'PUBLISHED')        # identical marker
        with self.assertRaises(LedgerConflict):
            self.ledger.published(self.manifest, {**m, 'output_sha256': 'changed'})
        with self.assertRaises(Exception):                                                     # marker rewrite in SQL
            self.sql("UPDATE m04.slot_ledger SET marker='{}'")
        with self.assertRaises(Exception):                                                     # version change
            self.sql("UPDATE m04.slot_ledger SET file_version_id='x'")
        with self.assertRaises(Exception):                                                     # backwards
            self.sql("UPDATE m04.slot_ledger SET state='ACQUIRED'")
        with self.assertRaises(Exception):                                                     # never deleted
            self.c.connection.execute('DELETE FROM m04.slot_ledger WHERE ledger_id=%s', (self.ledger.id,))
        self.assertEqual(self.ledger.version_row(self.manifest['file_version_id'])['state'], 'PUBLISHED')

    def test_missing_then_late_arrival(self):
        row = self.ledger.missing('events', 'main', '20310102000000', {'kind': 'unit'})
        self.assertEqual((row['state'], row['file_version_id']), ('MISSING', None))
        self.assertEqual(self.ledger.missing('events', 'main', '20310102000000', {'kind': 'unit'})['state'], 'MISSING')
        late = self.ledger.acquired(self.manifest, self.row)
        self.assertEqual(late['state'], 'ACQUIRED')
        self.assertTrue(late['history'][-1].get('late'))

    def test_schema_is_current(self):
        require_schema(self.c)

    def test_historical_committed_is_insert_only_and_terminal(self):
        slot = '20310103000000'
        file_id = expected_source('events', 'main', slot).file_id
        with self.assertRaises(Exception):                                                     # not an insert state
            self.c.connection.execute(
                """INSERT INTO m04.slot_ledger(ledger_id,file_id,dataset,feed,slot,file_version_id,state,marker)
                   VALUES (%s,%s,'events','main',%s,'v','PUBLISHED','{}')""", (self.ledger.id, file_id, slot))
        version = 'v-' + uuid.uuid4().hex
        self.c.connection.execute(
            """INSERT INTO m04.slot_ledger(ledger_id,file_id,dataset,feed,slot,file_version_id,state,acquisition,consumed)
               VALUES (%s,%s,'events','main',%s,%s,'HISTORICAL_COMMITTED','{"sha256":"f"}','{"bootstrap_id":"b"}')""",
            (self.ledger.id, file_id, slot, version))
        for state in ('MISSING', 'ACQUIRED', 'PUBLISHED', 'CONSUMED'):
            with self.subTest(state=state), self.assertRaises(Exception):
                self.sql(f"UPDATE m04.slot_ledger SET state='{state}', marker='{{}}', consumed='{{}}'")
        with self.assertRaises(Exception):                                                     # evidence rewrite
            self.sql("UPDATE m04.slot_ledger SET consumed='{}'")
        with self.assertRaises(LedgerConflict):                                                # stream never consumes it
            self.ledger.consume(version, {'batch_id': 0})
        self.assertEqual(self.ledger.version_row(version)['state'], 'HISTORICAL_COMMITTED')

    def test_stream_batch_markers_are_immutable(self):
        from storage.control import Control
        canonical = Control(self.dsns['M04_CANONICAL_DSN'])
        try:
            key = ('bp-unit-stream-' + uuid.uuid4().hex[:10], 0)
            canonical.connection.execute(
                """INSERT INTO m04.stream_batches(stream_id,batch_id,plan,result) VALUES (%s,%s,'{"a":1}','{"b":2}')""", key)
            with self.assertRaises(Exception):                                                 # repeated batch id
                canonical.connection.execute(
                    """INSERT INTO m04.stream_batches(stream_id,batch_id,plan,result) VALUES (%s,%s,'{}','{}')""", key)
            for statement in ("UPDATE m04.stream_batches SET result='{}'", 'DELETE FROM m04.stream_batches'):
                with self.subTest(statement=statement), self.assertRaises(Exception):
                    canonical.connection.execute(statement + ' WHERE stream_id=%s AND batch_id=%s', key)
            with self.assertRaises(Exception):                                                 # ingestion role cannot write
                self.c.connection.execute(
                    """INSERT INTO m04.stream_batches(stream_id,batch_id,plan,result) VALUES (%s,1,'{}','{}')""", key[:1])
            with self.assertRaises(Exception):                                                 # negative batch id
                canonical.connection.execute(
                    """INSERT INTO m04.stream_batches(stream_id,batch_id,plan,result) VALUES (%s,-1,'{}','{}')""", key[:1])
            row = canonical.connection.execute('SELECT plan, result FROM m04.stream_batches WHERE stream_id=%s AND batch_id=%s',
                                               key).fetchone()
            self.assertEqual((row['plan'], row['result']), ({'a': 1}, {'b': 2}))
        finally:
            canonical.close()


if __name__ == '__main__':
    unittest.main()
