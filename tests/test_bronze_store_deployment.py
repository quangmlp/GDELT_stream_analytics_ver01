"""ADR-005 (proposed) deployment support: Bronze on GCS through Workload Identity, new deployments only."""
import copy
import json
import os
import unittest
from unittest.mock import patch

from test_deployment_foundation import configuration
from deployment.settings import validate, canonical
from deployment.kubernetes import render
from deployment.initialize import buckets
from deployment import node

STORE = {'scheme': 'gs', 'bucket': 'gdelt-a9-bronze', 'project': 'example-project',
         'writer_gsa': 'gdelt-bronze-writer@example-project.iam.gserviceaccount.com',
         'reader_gsa': 'gdelt-bronze-reader@example-project.iam.gserviceaccount.com', 'google_apis': 'private'}


def with_store(**changes):
    c = configuration();c['bronze_store'] = {**STORE, **changes};return c


def items(r, kind):
    return {i['metadata']['name']: i for i in r['foundation']['items'] if i['kind'] == kind}


class ConfigTests(unittest.TestCase):
    def test_valid_store_and_absent_store(self):
        validate(with_store());validate(configuration())

    def test_invalid_stores_refused(self):
        cases = [dict(scheme='s3'), dict(bucket='Bad_Bucket'), dict(bucket='goog-x'), dict(project='X'),
                 dict(writer_gsa='someone@gmail.com'), dict(reader_gsa=STORE['writer_gsa']), dict(google_apis='nat')]
        for change in cases:
            with self.subTest(change=change), self.assertRaises(ValueError):validate(with_store(**change))
        c = with_store();c['bronze_store'].pop('project')
        with self.assertRaisesRegex(ValueError, 'bronze_store requires'):validate(c)
        c = configuration();c['unexpected'] = 1
        with self.assertRaisesRegex(ValueError, 'Configuration keys differ'):validate(c)


class RenderTests(unittest.TestCase):
    def test_absent_store_renders_no_gcs_objects(self):
        r = render(configuration())
        self.assertNotIn('gdelt-google-apis', items(r, 'NetworkPolicy'))
        self.assertFalse(any('annotations' in s['metadata'] for s in items(r, 'ServiceAccount').values()))
        self.assertEqual(r['jobs']['prepare']['spec']['template']['spec']['serviceAccountName'], 'gdelt-driver')

    def test_workload_identity_bindings_are_least_privilege(self):
        r = render(with_store())
        bound = {n: s['metadata'].get('annotations', {}).get('iam.gke.io/gcp-service-account')
                 for n, s in items(r, 'ServiceAccount').items()}
        self.assertEqual({n: v for n, v in bound.items() if v}, {'gdelt-ingestion': STORE['writer_gsa'],
                         'gdelt-driver': STORE['reader_gsa'], 'gdelt-worker': STORE['reader_gsa'],
                         'gdelt-grafana': f"gdelt-grafana-monitor@{STORE['project']}.iam.gserviceaccount.com"})  # M09 monitoring.viewer
        sa = {m: j['spec']['template']['spec']['serviceAccountName'] for m, j in r['jobs'].items()}
        writers = {m for m, s in sa.items() if s == 'gdelt-ingestion'}
        self.assertEqual(writers, {'ingestion', 'prepare'})  # the only Jobs that write Bronze

    def test_egress_allows_only_metadata_and_google_apis(self):
        policy = items(render(with_store()), 'NetworkPolicy')['gdelt-google-apis']['spec']
        self.assertEqual(policy['policyTypes'], ['Egress'])
        selected = policy['podSelector']['matchExpressions'][0]['values']
        self.assertEqual(sorted(selected), sorted(['gdelt-ingestion', 'gdelt-prepare', 'driver', 'spark-worker', 'gdelt-reference']))
        rules = {(r['to'][0]['ipBlock']['cidr'], tuple(p['port'] for p in r['ports'])) for r in policy['egress']}
        self.assertEqual(rules, {('169.254.169.254/32', (80,)), ('199.36.153.8/30', (443,))})
        public = items(render(with_store(google_apis='public')), 'NetworkPolicy')['gdelt-google-apis']['spec']['egress'][-1]
        self.assertIn('169.254.0.0/16', public['to'][0]['ipBlock']['except'])

    def test_no_key_material_or_credential_file_rendered(self):
        text = canonical(render(with_store())['foundation']).decode() + canonical(render(with_store())['jobs']).decode()
        for marker in ('GOOGLE_APPLICATION_CREDENTIALS', 'private_key', 'service_account.json'):
            self.assertNotIn(marker, text)

    def test_store_changes_only_gcs_related_objects(self):
        base, gcs = render(configuration()), render(with_store())
        def flat(r):
            out = {(i['kind'], i['metadata']['name']): i for i in copy.deepcopy(r['foundation']['items'])}
            for i in out.values():
                i['metadata'].pop('annotations', None)
            out.pop(('Namespace', 'gdelt-cloud'), None)  # carries the config fingerprint
            return out
        b, g = flat(base), flat(gcs)
        # M09: Grafana reads Cloud Monitoring through Workload Identity (metadata-server egress only).
        self.assertEqual(set(g) - set(b), {('NetworkPolicy', 'gdelt-google-apis'), ('NetworkPolicy', 'gdelt-grafana-metadata')})
        # The mounted configuration itself (which now includes bronze_store) differs; with a GCP project, M09 adds the
        # Cloud Monitoring datasource and its project in the operations dashboards.
        self.assertEqual([k for k in b if b[k] != g[k]], [('ConfigMap', 'gdelt-config'), ('ConfigMap', 'gdelt-grafana-datasource'),
                                                          ('ConfigMap', 'gdelt-ops-dashboards')])


class RuntimeTests(unittest.TestCase):
    def test_seaweedfs_holds_no_bronze_bucket_with_gcs(self):
        self.assertIn('gdelt-bronze', buckets(configuration()))
        self.assertEqual(buckets(with_store()), ('gdelt-curated', 'gdelt-staging'))

    def test_node_environment_selects_gcs_bronze(self):
        with patch.dict(os.environ, {}, clear=False), patch.object(node, 'Path') as path:
            path.return_value.is_dir.return_value = False
            node.configure(with_store())
            self.assertEqual((os.environ['M04_BRONZE_SCHEME'], os.environ['M04_BRONZE_BUCKET'], os.environ['M04_GCS_PROJECT']),
                             ('gs', STORE['bucket'], STORE['project']))
        with patch.dict(os.environ, {}, clear=False), patch.object(node, 'Path') as path:
            path.return_value.is_dir.return_value = False
            os.environ.pop('M04_BRONZE_SCHEME', None)
            node.configure(configuration())
            self.assertNotIn('M04_BRONZE_SCHEME', os.environ)


if __name__ == '__main__':
    unittest.main()
