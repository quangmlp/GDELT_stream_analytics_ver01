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
