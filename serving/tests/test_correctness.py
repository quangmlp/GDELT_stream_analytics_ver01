"""Focused Phase 4 correctness regressions; no service writes."""
from copy import deepcopy
from datetime import datetime,timezone
import os
import struct
import time
import unittest
from serving.clickhouse.binary import value
from serving.dashboard.verify import check_series,check_filter


class DashboardVerificationTests(unittest.TestCase):
    def series(self):
        return [{'schema':{'fields':[{'name':'time','type':'time'},
            {'name':'value','type':'number','labels':{'series':'A03:total:web_documents_v1'}}]},
            'data':{'values':[[1793925000000],[20.0]]}}]

    def test_series_rejects_wrong_time_label_value_and_multiplicity(self):
        expected=[{'time':'2026-11-06 00:30:00.000000','series':'A03:total:web_documents_v1','value':20.0}]
        check_series(self.series(),expected)
        for change in ('time','label','value','duplicate','missing'):
            frames=self.series()
            if change=='time':frames[0]['data']['values'][0][0]+=3600000
            if change=='label':frames[0]['schema']['fields'][1]['labels']['series']='wrong population'
            if change=='value':frames[0]['data']['values'][1][0]=21
            if change=='duplicate':frames.append(deepcopy(frames[0]))
            if change=='missing':frames=[]
            with self.subTest(change=change),self.assertRaises(AssertionError):check_series(frames,expected)
        check_series([],[])

    def test_filter_must_return_selected_subset_with_original_values(self):
        base=[{'dimension':'A','count':3},{'dimension':'B','count':5}]
        def frames(rows):return [{'schema':{'fields':[{'name':'dimension'},{'name':'count'}]},
                                 'data':{'values':[[r['dimension'] for r in rows],[r['count'] for r in rows]]}}]
        check_filter(frames(base[:1]),base,'dimension','A')
        for rows in (base,[],[{'dimension':'A','count':99}]):
            with self.assertRaises(AssertionError):check_filter(frames(rows),base,'dimension','A')


class DashboardRowComparisonTests(unittest.TestCase):
    """Panel rows: positional under an ORDER BY contract, bag-matched (multiplicity kept) without one."""
    rows=[{'latitude':1.5,'longitude':2.0,'event_id':'1','count':3,'coverage':None},
          {'latitude':1.5,'longitude':2.0,'event_id':'2','count':3,'coverage':0.5},
          {'latitude':-7.25,'longitude':110.0,'event_id':'3','count':1,'coverage':1.0}]

    def check(self,actual,expected,ordered):
        from serving.dashboard.verify import check_rows
        check_rows('panel',actual,expected,ordered)

    def test_unordered_rows_match_in_any_order(self):
        for order in ([0,1,2],[2,1,0],[1,2,0]):
            self.check([self.rows[i] for i in order],self.rows,ordered=False)

    def test_unordered_rows_keep_duplicate_multiplicity(self):
        a,b,c=self.rows
        self.check([b,a,a],[a,a,b],ordered=False)
        for actual in ([a,b,b],[a,a,c],[a,b],[a,a,b,b]):
            with self.subTest(actual=actual),self.assertRaises(AssertionError):self.check(actual,[a,a,b],ordered=False)

    def test_different_content_fails_in_both_modes(self):
        changed=[dict(r) for r in self.rows];changed[2]['count']=2
        missing=[dict(r) for r in self.rows];del missing[1]['event_id']
        for ordered in (True,False):
            for actual in (changed,missing,self.rows[:2]):
                with self.subTest(ordered=ordered),self.assertRaises(AssertionError):self.check(actual,self.rows,ordered)

    def test_ordered_contract_keeps_order_sensitive_comparison(self):
        self.check(list(self.rows),self.rows,ordered=True)
        with self.assertRaises(AssertionError):self.check(self.rows[::-1],self.rows,ordered=True)

    def test_empty_results_and_nulls(self):
        for ordered in (True,False):
            self.check([],[],ordered)
            with self.assertRaises(AssertionError):self.check([],self.rows[:1],ordered)
            with self.assertRaises(AssertionError):self.check(self.rows[:1],[],ordered)
            self.check([{'a':None,'b':1}],[{'a':None,'b':1}],ordered)
            for got in ({'a':0,'b':1},{'a':'','b':1},{'b':1}):
                with self.subTest(ordered=ordered,got=got),self.assertRaises(AssertionError):self.check([got],[{'a':None,'b':1}],ordered)

    def test_existing_field_rules_apply_in_both_modes(self):
        want={'count':3,'share':0.5,'sources':['x'],'window_end':'2026-12-10 03:45:00.000000','exported_at':'t0',
              'status_age_seconds':10,'state':'ACCEPTED'}
        same={'count':3.0,'share':0.5,'sources':['y'],'window_end':1793925000000,'exported_at':'t1','status_age_seconds':12,'state':'ACCEPTED'}
        for ordered in (True,False):
            self.check([same],[want],ordered)  # numeric equality, skipped presentation fields, ±2 s age
            for key,value in (('status_age_seconds',13),('state','PENDING'),('count',4)):
                with self.subTest(ordered=ordered,key=key),self.assertRaises(AssertionError):
                    self.check([{**same,key:value}],[want],ordered)

    def test_order_contract_comes_from_the_outermost_query(self):
        from serving.dashboard.verify import has_order_contract,build
        flags=[has_order_contract(p['targets'][0]['rawSql']) for p in build()['panels']]
        self.assertEqual([i for i,f in enumerate(flags) if not f],[0,9])  # status row and geomap only
        self.assertFalse(has_order_contract("SELECT * FROM (SELECT x FROM t ORDER BY x) WHERE s='ORDER BY'"))
        self.assertTrue(has_order_contract("SELECT x FROM (SELECT x FROM t) ORDER BY x"))
        self.assertFalse(has_order_contract('SELECT border_bytes FROM t'))

    def test_panel9_geomap_rows_in_another_order_pass_and_a_changed_multiset_fails(self):
        import random
        from serving.dashboard.verify import build,check_rows,has_order_contract
        sql=build()['panels'][9]['targets'][0]['rawSql'];self.assertFalse(has_order_contract(sql))
        expected=[{'latitude':round(-60+i*0.1,4),'longitude':round(100-i*0.07,4),'event_id':str(10**9+i),'count':1+i%7,'coverage':(i%4)/4}
                  for i in range(1250)]
        shuffled=list(expected);random.Random(9).shuffle(shuffled)
        with self.assertRaises(AssertionError):check_rows('A05',shuffled,expected,True)  # the observed false failure
        check_rows('A05',shuffled,expected,has_order_contract(sql))
        duplicated=shuffled[:-1]+[shuffled[0]]
        with self.assertRaises(AssertionError):check_rows('A05',duplicated,expected,False)


class DashboardRunCoverageTests(unittest.TestCase):
    """run() compares every provisioned panel; unordered panels may come back in another order."""
    def test_all_panels_are_checked_with_the_right_order_mode(self):
        from unittest.mock import patch
        from serving.dashboard import verify
        panels=verify.build()['panels']
        variables={'scope':'p','publication':'q','width':'15','endpoint':'2026-12-10 03:45:00.000000','kind':'theme',
                   'dimension':'ALL','country':'ALL','category_level':'root'}
        stamp=1797000000000
        rows={}
        for i,p in enumerate(panels):
            if p['type']=='timeseries':rows[i]=[{'time':'2026-12-10 03:45:00.000000','series':'s','value':float(i)}]
            else:rows[i]=[{'dimension':f'd{i}-{n}','action_country':f'c{n}','count':n,'status_age_seconds':5} for n in range(3)]
        by_sql={verify.substitute(p['targets'][0]['rawSql'],variables):i for i,p in enumerate(panels)}
        def frames(i,reverse):
            data=rows[i][::-1] if reverse else rows[i]
            if panels[i]['type']=='timeseries':
                return [{'schema':{'fields':[{'name':'time','type':'time'},{'name':'value','type':'number','labels':{'series':'s'}}]},
                         'data':{'values':[[stamp],[r['value'] for r in data]]}}]
            keys=list(data[0]);return [{'schema':{'fields':[{'name':k} for k in keys]},'data':{'values':[[r[k] for r in data] for k in keys]}}]
        def api(path,body=None):
            if path=='/api/health':return {'version':'test'}
            if path.startswith('/api/dashboards/'):return {'dashboard':verify.build()}
            if path.startswith('/api/datasources/'):return {'status':'OK'}
            i=by_sql.get(body['queries'][0]['rawSql'])
            return {'results':{'A':{'frames':[] if i is None else frames(i,reverse=i in (0,9))}}}
        class Reader:
            def __init__(self,settings):pass
            def query(self,sql):i=by_sql.get(sql);return [] if i is None else [dict(r) for r in rows[i]]
        from datetime import datetime,timezone
        rows[next(i for i,p in enumerate(panels) if p['type']=='timeseries')][0]['time']=datetime.fromtimestamp(stamp/1000,timezone.utc)
        seen=[]
        real=verify.check_rows
        def spy(title,actual,expected,ordered):seen.append((title,ordered));return real(title,actual,expected,ordered)
        with patch.object(verify,'api',api),patch('serving.clickhouse.client.Client',Reader),patch('serving.config.Settings.environment',lambda *_:None),\
             patch.object(verify,'check_rows',spy),patch.object(verify,'check_filter',lambda *a:None):
            result=verify.run('p','q','2026-12-10 03:45:00.000000',expect_ranked=True)
        self.assertEqual(result['result'],'PASS')
        tables=[p['title'] for p in panels if p['type']!='timeseries']
        self.assertEqual([t for t,_ in seen],tables)  # every non-timeseries panel compared, none skipped
        self.assertEqual([t for t,o in seen if not o],[panels[0]['title'],panels[9]['title']])


class BinaryTimezoneTests(unittest.TestCase):
    def test_explicit_offset_and_microseconds_preserved(self):
        expected=1793925000123456
        for stamp in ('2026-11-06 00:30:00.123456','2026-11-06T07:30:00.123456+07:00'):
            self.assertEqual(struct.unpack('<q',value("DateTime64(6, 'UTC')",stamp))[0],expected)


@unittest.skipUnless(os.environ.get('RUN_M07_SPARK_UTC')=='1','Opt-in local Spark UTC conversion regression, no external services')
class SparkTimezoneTests(unittest.TestCase):
    def test_export_is_host_timezone_independent_for_scalars_arrays_and_nulls(self):
        from pyspark.sql import SparkSession
        from serving.source import export_frame
        spark=SparkSession.builder.master('local[1]').appName('m07-utc-regression').config('spark.ui.enabled','false').config('spark.sql.session.timeZone','UTC').getOrCreate()
        old=os.environ.get('TZ')
        try:
            frame=spark.sql("SELECT TIMESTAMP '2026-11-06 00:30:00.123456' stamp, array(TIMESTAMP '2026-11-05 00:30:00.654321',cast(null as timestamp)) training_ends, cast(null as timestamp) missing")
            exported=[]
            for zone in ('UTC','Asia/Ho_Chi_Minh'):
                os.environ['TZ']=zone;time.tzset()
                row=export_frame(frame).first().asDict();exported.append(row)
                self.assertEqual(row['stamp'],'2026-11-06 00:30:00.123456')
                self.assertEqual(row['training_ends'],['2026-11-05 00:30:00.654321',None])
                self.assertIsNone(row['missing'])
                self.assertEqual(struct.unpack('<q',value("DateTime64(6, 'UTC')",row['stamp']))[0],1793925000123456)
            self.assertEqual(exported[0],exported[1])
            spark.conf.set('spark.sql.session.timeZone','Asia/Ho_Chi_Minh')
            with self.assertRaisesRegex(ValueError,'UTC Spark session'):export_frame(frame)
        finally:
            if old is None:os.environ.pop('TZ',None)
            else:os.environ['TZ']=old
            time.tzset();spark.stop()
