"""Offline CLI presentation regressions; never connect to services or start Spark."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
import unittest
from unittest.mock import call, patch

from storage.cli import main
from storage.config import Settings
from storage.control import TABLES
from storage.manifests import serialize


SCHEMA = '{"fields":[{"name":"large_schema","type":"string"}]}'
RECEIPT = {'snapshot_id': 17, 'table_uuid': 'table-uuid', 'schema_json': SCHEMA,
           'schema_id': 0, 'location': 's3://curated/warehouse/table'}
RECORDS = {
    'sources': {'id': 'source-' + 'a' * 64, 'state': 'REGISTERED',
                'source': {'dataset': 'events', 'feed': 'main', 'slot': '20261106000000',
                           'url': 'https://example.test/source.zip'},
                'object_uri': 's3://bronze/archive.zip',
                'manifest_ref': {'uri': 's3://bronze/source.json', 'sha256': 'checksum'},
                'manifest': {'source': 'duplicated metadata'}, 'state_history': ['verbose'],
                'quality': {'rejected': 0, 'artifact_digest': 'old-digest'},
                'selected_by_resolution': False},
    'batches': {'id': 'batch-1', 'state': 'PLANNED',
                'bound': {'versions': ['version-1'], 'artifact_digest': 'f' * 64,
                          'parser_version': 'v1', 'selection_id': 'selection-1'},
                'manifest_ref': {'uri': 's3://bronze/batch.json', 'sha256': 'checksum'},
                'manifest': {'versions': ['version-1'], 'artifact_digest': 'f' * 64}},
    'publications': {'id': 'publication-1', 'state': 'PUBLISHING', 'source_version': 'version-1',
                     'cursor': 1, 'in_flight': True, 'unresolved': True, 'valid_empty': False,
                     'quality': 'DEGRADED', 'bound': {'counts': {'accepted': 2, 'rejected': 1},
                                                    'output_sha256': 'checksum'},
                     'destination': {'epoch': 'epoch-1', 'cluster_id': 'cluster-1',
                                     'topics': {'gdelt.events': {'partitions': [0]}}},
                     'first_offsets': {'gdelt.events:0': 10}, 'barriers': {'gdelt.events:0': 11},
                     'attempts': [{'id': 'attempt-1', 'state': 'PUBLISHING',
                                   'batches': [{'receipts': [RECEIPT] * 100}]}],
                     'last_receipts': [{'error': 'delivery timeout'}, {'error': 'delivery timeout'},
                                       {'error': None}]},
    'operations': {'id': 'operation-1', 'state': 'UNRESOLVED', 'batch_id': 'batch-1',
                   'namespace': 'silver', 'active_step': 'events', 'error': 'Unknown commit',
                   'counts': {'ACCEPTED': 1}, 'canonical_counts': {'events': {'status_counts': {'VALID': 1}}},
                   'receipts': {'events': RECEIPT}, 'base_snapshots': {'events': RECEIPT},
                   'recovery_history': ['verbose']},
    'heads': {'id': 'active-silver', 'namespace': 'candidate', 'operation_id': 'operation-1',
              'counts': {'ACCEPTED': 1}, 'snapshot_vector': {'events': RECEIPT},
              'previous': {'snapshot_vector': {'events': RECEIPT}}},
    'owners': {'id': 'canonical', 'state': 'RUNNING', 'token': 't' * 32, 'epoch': 2,
               'started_at': '2026-11-21T00:00:00+00:00'},
    'dirty': {'id': 'dirty-1', 'kind': 'source-resolution', 'batch_id': 'batch-1',
              'scope': 'all dependent windows', 'requires_rebuild': True,
              'selected_version': 'version-1', 'reason': 'Reviewed correction',
              'receipts': {'events': RECEIPT}, 'old_snapshot_vector': {'events': RECEIPT}},
}

RECORDS.update(selections={'id':'selection','bound':{'expected':[]}}, coverage={'id':'slot','selection_id':'selection','revision':0,'acquisition':'MISSING'}, repairs={'id':'repair','state':'PENDING','revision':1})


class InspectPresentationTests(unittest.TestCase):
    def invoke(self, table, rows, *options):
        before = deepcopy(rows)
        output = StringIO()
        with patch('storage.cli.Settings.environment', return_value=Settings(control_dsn='test-only')), \
                patch('storage.cli.Control') as control, patch('storage.cli.Objects') as objects, \
                patch('storage.cli.Bronze') as bronze, patch('storage.spark.session') as spark, \
                redirect_stdout(output):
            control.return_value.rows.return_value = rows
            main(['inspect', table, *options])
            control.assert_called_once_with('test-only')
            self.assertEqual(control.return_value.method_calls, [call.rows(table), call.close()])
            objects.assert_not_called()
            bronze.assert_not_called()
            spark.assert_not_called()
        self.assertEqual(rows, before, 'Presentation must not mutate any source record')
        return output.getvalue()

    def test_every_inspection_defaults_to_actionable_summary(self):
        expected = {
            'sources': {'state': 'REGISTERED', 'dataset': 'events', 'feed': 'main',
                        'slot': '20261106000000', 'selected_by_resolution': False},
            'batches': {'state': 'PLANNED', 'versions': ['version-1'], 'artifact_digest': 'f' * 64},
            'publications': {'state': 'PUBLISHING', 'cursor': 1, 'in_flight': True,
                             'unresolved': True, 'valid_empty': False, 'attempt_count': 1,
                             'delivery_errors': ['delivery timeout']},
            'operations': {'state': 'UNRESOLVED', 'error': 'Unknown commit', 'active_step': 'events'},
            'heads': {'namespace': 'candidate', 'operation_id': 'operation-1'},
            'owners': {'state': 'RUNNING', 'token': 't' * 32, 'epoch': 2},
            'dirty': {'requires_rebuild': True, 'selected_version': 'version-1'},
            'selections': {'expected_slots':0}, 'coverage':{'acquisition':'MISSING','revision':0},
            'repairs':{'state':'PENDING','revision':1},
        }
        for table in TABLES:
            with self.subTest(table=table):
                text = self.invoke(table, [deepcopy(RECORDS[table])])
                row, = json.loads(text)
                self.assertEqual(row['id'], RECORDS[table]['id'])
                for key, value in expected[table].items():
                    self.assertEqual(row[key], value)
                for omitted in ('schema_json', 'base_snapshots', 'state_history', 'recovery_history',
                                'last_receipts', 'output_sha256', 'parser_version'):
                    self.assertNotIn('"' + omitted + '"', text)
                self.assertNotIn('"manifest":', text)

    def test_gold_terminal_disposition_is_not_hidden_as_success(self):
        row, = json.loads(self.invoke('operations', [{'id': 'failed-gold',
            'kind': 'gold-generation', 'state': 'COMPLETE', 'generation_state': 'SUPERSEDED'}]))
        self.assertEqual(row['kind'], 'gold-generation')
        self.assertEqual(row['generation_state'], 'SUPERSEDED')

    def test_snapshot_summary_retains_exact_identity_and_empty_snapshot(self):
        for table, vector in (('operations', 'receipts'), ('heads', 'snapshot_vector')):
            with self.subTest(table=table):
                record = deepcopy(RECORDS[table])
                record[vector]['empty'] = {**RECEIPT, 'snapshot_id': None}
                row, = json.loads(self.invoke(table, [record]))
                self.assertEqual(row[vector]['events'], {'snapshot_id': 17, 'table_uuid': 'table-uuid'})
                self.assertIsNone(row[vector]['empty']['snapshot_id'])

    def test_json_restores_original_exact_complete_output_for_every_table(self):
        for table in TABLES:
            with self.subTest(table=table):
                rows = [deepcopy(RECORDS[table])]
                self.assertEqual(self.invoke(table, rows, '--json'), serialize(rows).decode())

    def test_verbose_is_complete_indented_json_for_every_table(self):
        for table in TABLES:
            with self.subTest(table=table):
                rows = [deepcopy(RECORDS[table])]
                text = self.invoke(table, rows, '--verbose')
                self.assertEqual(json.loads(text), rows)
                self.assertIn('\n  {', text)

    def test_empty_results_are_empty_arrays_in_all_modes(self):
        for table in TABLES:
            for options in ((), ('--json',), ('--verbose',)):
                with self.subTest(table=table, options=options):
                    self.assertEqual(self.invoke(table, [], *options), '[]\n')

    def test_sparse_legacy_records_do_not_fabricate_success(self):
        for table in TABLES:
            with self.subTest(table=table):
                row, = json.loads(self.invoke(table, [{'id': 'legacy'}]))
                self.assertEqual(row['id'], 'legacy')
                self.assertNotIn('state', row)
                self.assertNotIn('counts', row)

    def test_format_options_are_mutually_exclusive_before_connection(self):
        with patch('storage.cli.Control') as control, redirect_stdout(StringIO()), \
                patch('sys.stderr', new_callable=StringIO):
            with self.assertRaises(SystemExit) as raised:
                main(['inspect', 'sources', '--json', '--verbose'])
            self.assertEqual(raised.exception.code, 2)
            control.assert_not_called()

    def test_connection_is_closed_even_if_summary_cannot_be_rendered(self):
        with patch('storage.cli.Control') as control, patch('storage.cli._inspect_summary', side_effect=ValueError):
            control.return_value.rows.return_value = [{'id': 'example'}]
            with self.assertRaises(ValueError):
                main(['inspect', 'heads'])
            control.return_value.close.assert_called_once_with()


if __name__ == '__main__':
    unittest.main()
