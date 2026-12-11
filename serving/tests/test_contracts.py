from datetime import datetime,timezone
import json
from pathlib import Path
import unittest
from serving.config import Settings,identifier
from serving.projection import canonical,digest,project
from serving.clickhouse.schema import columns
from serving.dashboard.build import build


class ProjectionTests(unittest.TestCase):
    def test_timestamp_nullable_and_arrays_preserved(self):
        row={'at':datetime(2026,11,23,tzinfo=timezone.utc),'x':None,'values':['a','b'],'zero':0}
        expected={'at':'2026-11-23 00:00:00.000000','x':None,'values':['a','b'],'zero':0}
        self.assertEqual(canonical(row),expected)
        self.assertEqual(digest([row]),digest([expected]))
        self.assertNotEqual(digest([row]),digest([row,row]))

    def test_duplicate_dimensions_and_nan_fail_closed(self):
        row={'window_end':datetime(2026,11,23),'width_minutes':15,'dimension_kind':'theme','dimension':'X'}
        with self.assertRaises(ValueError):project('bursts',[row,row],'scope','p')
        with self.assertRaises(ValueError):canonical({'value':float('nan')})

    def test_configuration_and_typed_projection(self):
        for s in ('x; DROP TABLE x','Mixed','x-y',''):
            with self.assertRaises(ValueError):identifier(s)
        self.assertNotIn('private',repr(Settings(password='private')))
        self.assertIn(('count','Nullable(Int64)'),columns('windows'))
        self.assertIn(('training_ends',"Array(DateTime64(6, 'UTC'))"),columns('baselines'))

    def test_service_outage_is_an_error_without_secret_diagnostics(self):
        from unittest.mock import patch
        from urllib.error import URLError
        from serving.clickhouse.client import Client,Unavailable
        with patch('serving.clickhouse.client.urlopen',side_effect=URLError('private diagnostic')):
            with self.assertRaises(Unavailable) as result:Client(Settings(password='private')).query('SELECT 1')
        self.assertNotIn('private',str(result.exception))


class DashboardTests(unittest.TestCase):
    def test_provisioned_dashboard_matches_builder_and_release_is_pinned(self):
        built=build();stored=json.loads(Path('serving/dashboard/gdelt.json').read_text())
        self.assertEqual(built,stored)
        self.assertEqual(built['timezone'],'utc')
        for panel in built['panels']:
            sql=panel['targets'][0]['rawSql']
            self.assertIn('${publication:sqlstring}',sql)
            self.assertNotRegex(sql,r'\b(?:INSERT|ALTER|DELETE|UPDATE)\b')
        titles=' '.join(p['title'] for p in built['panels'])
        for requirement in ('A01','A02','A03','A04','A05','A06','A07'):self.assertIn(requirement,titles)
        self.assertEqual(next(v for v in built['templating']['list'] if v['name']=='width')['query'],'15,60,1440')
