"""M09 telemetry: accounting rules, identities, provenance and rendering (no services)."""
import json
import re
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from deployment import telemetry as t

UTC = timezone.utc
CONFIG = json.loads((Path(__file__).parent / 'fixtures' / 'telemetry-config.json').read_text()) \
    if (Path(__file__).parent / 'fixtures' / 'telemetry-config.json').is_file() else None


def offsets(e, m, g):
    return {'gdelt.events': {'0': e}, 'gdelt.mentions': {'0': m}, 'gdelt.gkg': {'0': g}}


INFO = {'domain': 'cdx', 'epoch': 'k2', 'gold_namespace': 'p5_g_cdx', 'silver_namespace': 'p5_s_k2', 'admitted_at': '2026-12-10T12:18:20+00:00'}


class Identity(unittest.TestCase):
    def test_event_ids_are_deterministic_and_distinct(self):
        a = t.event('silver', 'microbatch', ('op1',));b = t.event('silver', 'microbatch', ('op1',))
        self.assertEqual(a['event_id'], b['event_id'])
        self.assertNotEqual(a['event_id'], t.event('silver', 'microbatch', ('op2',))['event_id'])
        self.assertNotEqual(a['event_id'], t.event('gold', 'microbatch', ('op1',))['event_id'])

    def test_rows_are_identical_across_recollection_except_collection_time(self):
        e = [t.event('gold', 'computation', ('g',), started_at='2026-12-10T12:36:59+00:00', finished_at='2026-12-10T12:38:47.8+00:00')]
        r1 = t.to_rows(e, 'd', datetime(2026, 12, 10, 13, tzinfo=UTC), 'r1')[0]
        r2 = t.to_rows(e, 'd', datetime(2026, 12, 10, 14, tzinfo=UTC), 'r2')[0]
        strip = lambda r: {k: v for k, v in r.items() if k not in ('collected_at', 'collector_run')}
        self.assertEqual(strip(r1), strip(r2))
        self.assertAlmostEqual(r1['duration_s'], 108.8)

    def test_samples_bucket_to_the_interval(self):
        a = t.sample('m', 's', 1, 'count', '2026-12-10T12:00:59+00:00', source='x')
        b = t.sample('m', 's', 2, 'count', '2026-12-10T12:00:01+00:00', source='x')
        self.assertEqual((a['sample_id'], a['ts']), (b['sample_id'], b['ts']))

    def test_views_read_final_for_logical_uniqueness(self):
        self.assertIn('FINAL', t.VIEWS['events']);self.assertIn('FINAL', t.VIEWS['resource_samples'])
        for name, body in t.VIEWS.items():
            if name not in ('events', 'resource_samples'):
                self.assertNotIn('stage_events', body, name)  # every other view goes through the FINAL views
        self.assertTrue(all('ReplacingMergeTree(collected_at)' in ddl for ddl in t.TABLES[1:]))


class Accounting(unittest.TestCase):
    def test_offset_distance_counts_records_and_refuses_regression(self):
        self.assertEqual(t.offsets_distance(offsets(0, 0, 0), offsets(10474, 23175, 16347)), 49996)
        with self.assertRaises(ValueError):
            t.offsets_distance(offsets(5, 0, 0), offsets(4, 0, 0))

    def test_kafka_source_rows_split_into_accepted_and_rejects_and_match_offsets(self):
        rows = [{'id': 'p1', 'source_version': 'v1', 'state': 'COMPLETE', 'destination': {'epoch': 'k2'},
                 'bound': {'counts': {'total': 1310, 'accepted': 1309, 'rejected': 1}},
                 'first_offsets': {'gdelt.gkg:0': 100, 'gdelt.gkg:1': 50}, 'barriers': {'gdelt.gkg:0': 700, 'gdelt.gkg:1': 759},
                 'attempts': [{'started_at': '2026-12-10T12:18:22+00:00'}], 'completed_at': '2026-12-10T12:18:23+00:00'}]
        e = t.publication_events(rows, {'k2': INFO})[0]
        self.assertEqual((e['input_items'], e['accepted'], e['rejected'], e['output_items']), (1310, 1309, 1, 1309))
        self.assertEqual(e['domain'], 'cdx')

    def test_silver_separates_replayed_rows_from_canonical_duplicates(self):
        op = {'id': 'op1', 'namespace': 'p5_s_k2', 'state': 'COMPLETE', 'counts': {'ACCEPTED': 5821, 'INVALID_UTF8': 2},
              'input_plan': {'batch_id': 1, 'offsets': {'start': offsets(10, 20, 30), 'end': offsets(10 + 1220, 20 + 2698, 30 + 1905)}},
              'receipts': {'observations': {'snapshot_id': 9}, 'quarantine': {'snapshot_id': 8}},
              'created_at': '2026-12-10T12:34:59+00:00', 'completed_at': '2026-12-10T12:36:47+00:00',
              'canonical_counts': {'mentions': {'status_counts': {'VALID': 25873}, 'duplicate_occurrences': 1}}}
        summary = lambda ns, table, r: {'records': 5800 if table == 'observations' else 2, 'bytes': 1000}
        events, latest = t.silver_events([op], {'p5_s_k2': INFO}, summary)
        e = events[0]
        self.assertEqual(e['input_items'], 5823)                       # checkpoint offset distance
        self.assertEqual((e['accepted'], e['quarantined']), (5821, 2))  # consumed = observations in + quarantined in
        self.assertEqual((e['output_items'], e['already_present']), (5800, 21))  # replay, not canonical duplicates
        self.assertIsNone(e['canonical_duplicates'])
        out = t.silver_outcome(INFO, latest['k2'], 25874, 0)
        self.assertEqual((out['output_items'], out['accepted'], out['canonical_duplicates']), (25874, 25873, 1))

    def test_missing_iceberg_evidence_is_unavailable_not_zero(self):
        op = {'id': 'op1', 'namespace': 'p5_s_k2', 'state': 'COMPLETE', 'counts': {'ACCEPTED': 3},
              'input_plan': {'batch_id': 0, 'offsets': {'start': offsets(0, 0, 0), 'end': offsets(1, 1, 1)}},
              'receipts': {'observations': {'snapshot_id': 9}}, 'created_at': '2026-12-10T11:59:00+00:00', 'completed_at': '2026-12-10T12:00:00+00:00'}
        e = t.silver_events([op], {'p5_s_k2': INFO}, lambda *a: None)[0][0]
        self.assertIsNone(e['output_items']);self.assertIsNone(e['already_present']);self.assertIsNone(e['output_bytes'])

    def test_gold_and_reference_gold_are_separate_and_counted_per_computation(self):
        ops = [{'id': f'g{i}', 'kind': 'gold-generation', 'state': 'COMPLETE', 'generation_state': 'ACCEPTED',
                'plan': {'namespace': ns, 'silver_head': 'p5_s_k2', 'ends': ['a']}, 'counts': {'windows': 211116, 'baselines': 251160, 'bursts': 251160},
                'receipts': {}, 'created_at': '2026-12-10T12:36:59+00:00', 'completed_at': '2026-12-10T12:38:47+00:00'}
               for i, ns in enumerate(('p5_g_cdx', 'p4_refgold_k2'))]
        events = t.gold_events(ops, {'p5_s_k2': INFO}, lambda *a: None)
        self.assertEqual([e['stage'] for e in events], ['gold', 'reference_gold'])
        self.assertEqual(events[0]['output_items'], 713436)

    def test_supervisor_categories_are_exclusive_and_sum_to_expected(self):
        s = t.supervisor_summary({'eligible': {'a': 1, 'b': 1}, 'missing': {'c': 1}, 'blocked': {}, 'backlog': {'d': 1}, 'cursor': '20261210040000'})
        self.assertEqual((s['expected'], s['registered'], s['missing'], s['backlog'], s['overlap']), (4, 2, 1, 1, 0))
        overlap = t.supervisor_summary({'eligible': {'a': 1}, 'backlog': {'a': 1}})
        self.assertEqual((overlap['overlap'], overlap['expected']), (1, 1))

    def test_serving_distinguishes_logical_physical_and_reinserted_rows(self):
        rec = lambda f: {'result': 'PASS', 'publication_id': 'P', 'counts': {'windows': 2, 'baselines': 3, 'bursts': 3},
                         'started_at': '2026-12-10T12:46:50+00:00', 'finished_at': f,
                         'activation': {'sequence': 2, 'exported_at': '2026-12-10T12:50:35+00:00'}}
        events = t.serving_events(INFO, [('a.json', rec('2026-12-10T12:50:37+00:00')), ('b.json', rec('2026-12-10T13:00:00+00:00')),
                                         ('failure-1.json', {'result': 'FAIL', 'finished_at': '2026-12-10T12:40:00+00:00'})], {'P': 9})
        attempts = [e for e in events if e['event_type'] == 'attempt'];pub = [e for e in events if e['event_type'] == 'publication'][0]
        self.assertEqual(len(attempts), 3)
        self.assertEqual((pub['output_items'], pub['details']['physical_rows_inserted_inferred'], pub['details']['rows_reinserted_inferred']), (8, 16, 8))
        self.assertEqual(pub['finished_at'], '2026-12-10T12:50:35+00:00')

    def test_failed_driver_attempt_stays_visible_after_successful_retry(self):
        attempts = [{'attempt_id': 'a1', 'state': 'FAILED', 'started_at': '2026-12-10T12:21:24+00:00', 'failed_at': '2026-12-10T12:24:58+00:00'},
                    {'attempt_id': 'a2', 'state': 'FINISHED', 'started_at': '2026-12-10T12:33:45+00:00', 'finished_at': '2026-12-10T12:38:48+00:00', 'run_id': 'r'}]
        runs = [{'run_id': 'r', 'exit_status': 0, 'started_at': '2026-12-10T12:33:50+00:00', 'finished_at': '2026-12-10T12:38:48+00:00',
                 'duration_seconds': 303.18, 'gold_mode': 'epoch', 'progress': [{'batchId': 1, 'numInputRows': 11642, 'durationMs': {'triggerExecution': 283361}}]}]
        events = t.driver_events(INFO, runs, attempts, {'a1': {'resolved_at': '2026-12-10T12:31:15+00:00', 'owner_released': False}})
        kinds = sorted((e['stage'], e['event_type'], e['status']) for e in events)
        self.assertEqual(kinds, [('driver', 'attempt', 'FAILED'), ('driver', 'attempt', 'FINISHED'), ('driver', 'run', 'SUCCEEDED'), ('recovery', 'resolution', 'RESOLVED')])
        self.assertEqual([e for e in events if e['event_type'] == 'run'][0]['duration_s'], 303.18)

    def test_freshness_uses_the_microbatch_that_covers_the_source_offsets(self):
        source = {'id': 'v', 'source': {'slot': '20261210034500', 'dataset': 'gkg', 'feed': 'english'},
                  'state_history': [{'state': 'DISCOVERED', 'at': '2026-12-10T04:36:55+00:00'}, {'state': 'REGISTERED', 'at': '2026-12-10T04:36:56+00:00'}]}
        pub = {'completed_at': '2026-12-10T12:19:04+00:00', 'first_offsets': {'gdelt.gkg:0': 100}, 'barriers': {'gdelt.gkg:0': 600}}
        op = lambda end, at: {'state': 'COMPLETE', 'completed_at': at, 'input_plan': {'offsets': {'end': {'gdelt.gkg': {'0': end}}}}}
        events = t.freshness_events(INFO, ['v'], {'v': source}, {'v': pub}, [op(500, '2026-12-10T12:24:45+00:00'), op(600, '2026-12-10T12:36:47+00:00')],
                                    {'completed_at': '2026-12-10T12:38:47+00:00'}, {'exported_at': '2026-12-10T12:50:35+00:00'},
                                    {'at': '2026-12-10T12:51:00+00:00', 'uncertainty_s': 60, 'provenance': 'OBSERVED'})
        at = {e['event_type']: e['finished_at'] for e in events}
        self.assertEqual(at['silver_committed'], '2026-12-10T12:36:47+00:00')
        self.assertEqual(t.ts(at['slot_end']), datetime(2026, 12, 10, 3, 45, tzinfo=UTC))
        self.assertEqual(set(at), set(t.MILESTONES))
        visible = [e for e in events if e['event_type'] == 'grafana_visible'][0]
        self.assertEqual((visible['provenance'], visible['details']['uncertainty_s']), ('OBSERVED', 60))

    def test_reference_reports_source_rows_rejects_and_mismatches(self):
        r = {'result': 'PASS', 'checks': {'a': True, 'b': True}, 'duration_seconds': 325.0,
             'accounting': {'v1': {'total': 55820, 'parser_rejects': 3, 'silver_rows': 55817}},
             'gold': {'windows': {'mismatch_count': 0}}, 'renormalization': {'mismatch_count': 0}, 'canonical': {}}
        e = t.reference_event(INFO, r)
        self.assertEqual((e['input_items'], e['rejected'], e['accepted'], e['details']['checks_passed']), (55820, 3, 55817, 2))


class Probe(unittest.TestCase):
    def test_publications_visible_before_probing_are_not_first_observations(self):
        from unittest.mock import patch
        c = t.Collector.__new__(t.Collector);c.visible, c.baseline, c.domain = {}, None, 'd'
        frames = lambda pubs: json.dumps({'results': {'A': {'frames': [{'schema': {'fields': [{'name': 'scope'}, {'name': 'publication_id'}]},
                                          'data': {'values': [['s'] * len(pubs), pubs]}}]}}}).encode()
        class R:
            def __init__(self, body):self.body = body
            def __enter__(self):return self
            def __exit__(self, *a):return False
            def read(self):return self.body
        with patch.object(t, 'read', lambda p: 'x'), patch.object(t.Path, 'is_file', lambda self: True), \
                patch.object(t.ssl, 'create_default_context', lambda **k: None):
            with patch.object(t.urllib.request, 'urlopen', lambda *a, **k: R(frames(['old']))):
                c.probe(datetime(2026, 12, 10, 15, tzinfo=UTC), 60)
            with patch.object(t.urllib.request, 'urlopen', lambda *a, **k: R(frames(['old', 'new']))):
                c.probe(datetime(2026, 12, 10, 15, 1, tzinfo=UTC), 60)
        self.assertEqual(set(c.visible), {'new'})
        self.assertEqual((c.visible['new']['uncertainty_s'], c.visible['new']['provenance']), (60, 'OBSERVED'))


class Provenance(unittest.TestCase):
    def test_reconstruction_never_downgrades_observed(self):
        e = t.event('gold', 'computation', ('g',))
        t.preserve_provenance([e], {e['event_id']: 'OBSERVED'})
        self.assertEqual(e['provenance'], 'OBSERVED')

    def test_live_collection_marks_recent_events_observed_and_old_ones_reconstructed(self):
        since = datetime(2026, 12, 10, 12, tzinfo=UTC)
        old = t.event('gold', 'computation', ('a',), finished_at='2026-12-10T11:00:00+00:00')
        new = t.event('gold', 'computation', ('b',), finished_at='2026-12-10T12:30:00+00:00')
        timeless = t.event('acquisition', 'admitted_source', ('c',))
        t.mark_observed([old, new, timeless], since)
        self.assertEqual((old['provenance'], new['provenance'], timeless['provenance']), ('RECONSTRUCTED', 'OBSERVED', 'RECONSTRUCTED'))

    def test_query_statistics(self):
        rows = [{'user': 'm08_reader', 'query_duration_ms': d, 'read_rows': 10, 'type': 'QueryFinish'} for d in range(1, 101)]
        rows.append({'user': 'm08_reader', 'query_duration_ms': 5, 'read_rows': 0, 'type': 'ExceptionWhileProcessing'})
        s = t.query_stats(rows)['m08_reader']
        self.assertEqual((s['queries'], s['errors'], s['read_rows']), (101, 1, 1000))
        self.assertEqual((s['p50_ms'], s['p95_ms']), (50.0, 95.0))


def config():
    from deployment.settings import example
    c = example()
    c.update(context='ctx', kubernetes_version='1.35.8-gke.1', storage_class='standard-rwo', kafka_cluster_id='A' * 22,
             application_artifact='a' * 64, images={k: f'r/{k}:{tag}@sha256:' + 'b' * 64 for k, tag in
                                                     [('application', 'x'), ('kafka', '3.9.1'), ('postgres', '16.10-bookworm'), ('seaweedfs', '4.53'),
                                                      ('clickhouse', '25.8.4.13'), ('grafana', '12.2.0')]})
    c['bronze_store'] = {'scheme': 'gs', 'bucket': 'gdelt-bronze-x', 'project': 'proj-12345', 'writer_gsa': 'writer-x@proj-12345.iam.gserviceaccount.com',
                         'reader_gsa': 'reader-x@proj-12345.iam.gserviceaccount.com', 'google_apis': 'private'}
    return c


class Rendering(unittest.TestCase):
    def setUp(self):
        from deployment.kubernetes import render
        self.c = config();self.r = render(self.c)
        self.items = {(i['kind'], i['metadata']['name']): i for i in self.r['foundation']['items']}

    def test_telemetry_job_is_read_only_least_privilege(self):
        spec = self.r['jobs']['telemetry']['spec']['template']['spec']
        vol = [v for v in spec['volumes'] if v['name'] == 'data'][0]
        mount = [m for m in spec['containers'][0]['volumeMounts'] if m['name'] == 'data'][0]
        self.assertTrue(vol['persistentVolumeClaim']['readOnly'] and mount['readOnly'])
        secrets = {v['secret']['secretName'] for v in spec['volumes'] if 'secret' in v}
        self.assertFalse(secrets & {'gdelt-postgres-admin', 'gdelt-clickhouse-admin', 'gdelt-canonical', 'gdelt-object-owner', 'gdelt-spark'})
        self.assertEqual(spec['serviceAccountName'], 'gdelt-telemetry')
        self.assertEqual(spec['containers'][0]['resources']['limits'], {'cpu': '500m', 'memory': '768Mi'})
        self.assertNotIn('gdelt.io/spark-driver', self.r['jobs']['telemetry']['spec']['template']['metadata']['labels'])

    def test_m08_dashboard_and_datasource_are_unchanged(self):
        root = Path(__file__).resolve().parents[1]
        self.assertEqual(self.items[('ConfigMap', 'gdelt-dashboard')]['data']['gdelt.json'], (root / 'serving/dashboard/gdelt.json').read_text())
        ds = json.loads(self.items[('ConfigMap', 'gdelt-grafana-datasource')]['data']['clickhouse.yaml'])
        self.assertEqual([d['uid'] for d in ds['datasources']], ['gdelt-clickhouse'])
        self.assertEqual(self.items[('ConfigMap', 'gdelt-grafana-provisioning')]['data']['gdelt.yaml'],
                         (root / 'serving/dashboard/provisioning/dashboards/gdelt.yaml').read_text())

    def test_grafana_uses_workload_identity_without_keys(self):
        sa = self.items[('ServiceAccount', 'gdelt-grafana')]
        self.assertEqual(sa['metadata']['annotations']['iam.gke.io/gcp-service-account'], 'gdelt-grafana-monitor@proj-12345.iam.gserviceaccount.com')
        ops = json.loads(self.items[('ConfigMap', 'gdelt-grafana-datasource')]['data']['operations.yaml'])
        gcm = [d for d in ops['datasources'] if d['uid'] == 'gdelt-gcm'][0]
        self.assertEqual(gcm['jsonData']['authenticationType'], 'gce');self.assertNotIn('secureJsonData', gcm)
        egress = self.items[('NetworkPolicy', 'gdelt-grafana-metadata')]['spec']['egress']
        self.assertEqual(egress, [{'to': [{'ipBlock': {'cidr': '169.254.169.254/32'}}], 'ports': [{'port': 80, 'protocol': 'TCP'}]}])

    def test_network_policies_admit_telemetry_only_where_needed(self):
        allowed = lambda name: self.items[('NetworkPolicy', 'gdelt-' + name)]['spec']['ingress'][0]['from'][0]['podSelector']['matchExpressions'][0]['values']
        for name in ('postgres', 'seaweedfs', 'kafka', 'clickhouse', 'grafana'):
            self.assertIn('gdelt-telemetry', allowed(name), name)
        self.assertIn('gdelt-telemetry-setup', allowed('postgres'));self.assertIn('gdelt-telemetry-setup', allowed('clickhouse'))
        self.assertNotIn('gdelt-telemetry-setup', allowed('kafka'))
        policies = [i for i in self.r['foundation']['items'] if i['kind'] == 'NetworkPolicy']
        self.assertFalse(any('gdelt-telemetry' in json.dumps(p['spec'].get('egress', [])) and 'ipBlock' in json.dumps(p['spec'].get('egress', []))
                             for p in policies), 'telemetry has no external egress')

    def test_secret_inventory_is_consistent(self):
        from deployment.material import inventory
        report = inventory(self.c)
        self.assertEqual((report['referenced_but_undefined'], report['defined_but_unused'], report['undefined_keys']), ([], [], []))


class Dashboards(unittest.TestCase):
    def test_three_operational_dashboards_in_utc_with_safe_refresh_and_no_data_states(self):
        from deployment.ops_dashboards import build, UIDS
        boards = build('proj-12345', 'gdelt-a9')
        self.assertEqual(sorted(b['uid'] for b in boards.values()), sorted(UIDS))
        self.assertNotIn('gdelt-phase4', UIDS)
        for b in boards.values():
            self.assertEqual((b['timezone'], b['refresh']), ('utc', '1m'))
            for p in b['panels']:
                self.assertEqual(p['fieldConfig']['defaults']['noValue'], 'No data for selection', p['title'])
                for target in p['targets']:
                    self.assertIn(target['datasource']['uid'], ('gdelt-ops', 'gdelt-gcm'))
                    if 'promQLQuery' in target:
                        self.assertEqual((target['queryType'], target['timeSeriesList']), ('promQL', {}))  # Grafana 12.2 legacy migration
                    sql = target.get('rawSql') or target['promQLQuery']['expr']
                    # No hard-coded validation references in queries.
                    self.assertFalse(re.search(r'\b(55820|55817|49996|5821|55816)\b', sql), p['title'])
                    if 'rawSql' in target:
                        self.assertNotIn('gdelt_serving', sql)  # operational dashboards never read analytics tables


if __name__ == '__main__':
    unittest.main()
