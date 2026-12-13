"""m05-v3 sparse baselines/bursts (window computation §7, R3). Spark computation is opt-in."""
from datetime import datetime, timedelta, timezone
import gc
import os
import tempfile
import unittest

from processing.comparison import B_PRIME_ATOL, B_PRIME_RTOL, compare_all
from storage.gold import DENSE, WIDTHS, burst_values
from test_gold_quality import run_fixture, LEGACY_GENERATION

T = datetime(2026, 11, 6, 1, tzinfo=timezone.utc)
DATASETS = ('events', 'mentions', 'gkg')


def utc(value):
    """PySpark collects TIMESTAMP as naive local time."""
    return value.astimezone(timezone.utc)


class OutputContractIdentityTests(unittest.TestCase):
    def test_dense_default_keeps_legacy_identity(self):
        record, _, call = run_fixture()
        self.assertNotIn('output_contract', record['plan'])
        self.assertEqual(record['id'], LEGACY_GENERATION)
        self.assertEqual(run_fixture(output_contract=DENSE)[0]['id'], LEGACY_GENERATION)
        self.assertEqual(len(call.args), 5)

    def test_contract_and_policy_are_independent_identities(self):
        ids = {}
        for policy in ('m05-v1', 'm05-v2'):
            for contract in ('dense-v1', 'm05-v3'):
                record, _, call = run_fixture(policy, output_contract=contract)
                ids[policy, contract] = record['id']
                self.assertEqual(call.args[5:], () if (policy, contract) == ('m05-v1', 'dense-v1') else (policy, contract))
                self.assertEqual(record['plan'].get('output_contract', 'dense-v1'), contract)
                self.assertEqual(record['plan']['policy'], policy)
        self.assertEqual(len(set(ids.values())), 4)
        self.assertEqual(ids['m05-v1', 'dense-v1'], LEGACY_GENERATION)
        self.assertEqual(run_fixture('m05-v2', output_contract='m05-v3')[0]['id'], ids['m05-v2', 'm05-v3'])

    def test_unknown_contract_refused(self):
        with self.assertRaises(ValueError):
            run_fixture(output_contract='sparse')


@unittest.skipUnless(os.environ.get('RUN_M05_SPARK') == '1', 'Opt-in isolated local Spark numerical reference')
class SparseEquivalenceSparkTests(unittest.TestCase):
    """One generation fixture exercising every R3 case; dense is the oracle."""
    HISTORY = 9          # training days 1..9 at the same time of day
    INCOMPLETE = 2       # day 2: missing source (all widths) -> excluded, never zero
    DEGRADED = 4         # day 4: quality-ineligible -> excluded
    FIFTEEN_ONLY = 1     # day 1: missing for 15 min only -> 15 min support 6, 60 min support 7

    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        from pyspark.sql.types import StructType, StructField, StringType, LongType, TimestampType, ArrayType, DoubleType
        from storage.gold import Gold
        cls.scratch = tempfile.TemporaryDirectory(prefix='m05-v3-')
        cls.spark = (SparkSession.builder.master('local[1]').appName('m05-v3')
                     .config('spark.ui.enabled', 'false').config('spark.sql.shuffle.partitions', '1')
                     .config('spark.sql.session.timeZone', 'UTC').config('spark.local.dir', cls.scratch.name)
                     .config('spark.driver.memory', '512m').getOrCreate())
        cls.fields = [('observed_at', TimestampType()), ('status', StringType()), ('event_id', LongType()),
                      ('collection_id', LongType()), ('document_identifier', StringType()), ('source_name', StringType()),
                      ('themes', ArrayType(StringType())), ('persons', ArrayType(StringType())),
                      ('organizations', ArrayType(StringType())), ('action_country', StringType()),
                      ('event_root_code', StringType()), ('event_base_code', StringType()), ('event_code', StringType()),
                      ('action_latitude', DoubleType()), ('action_longitude', DoubleType())]
        cls.schema = StructType([StructField(n, t, True) for n, t in cls.fields])
        cls.engine = object.__new__(Gold)
        cls.engine.spark = cls.spark
        cls.results = {}
        for ends in ((T,), (T, T - timedelta(minutes=15))):
            cls.results[ends] = cls.run_contracts(list(ends))

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.scratch.cleanup()

    @classmethod
    def doc(cls, when, name, themes):
        row = {n: None for n, _ in cls.fields}
        row.update(observed_at=when, status='VALID', collection_id=1, document_identifier=name,
                   source_name='src-' + name[-1], themes=themes, persons=[], organizations=[])
        return row

    @classmethod
    def gkg(cls):
        rows = []
        current = T - timedelta(minutes=10)
        for i in range(40):
            labels = []
            labels += ['K10'] if i < 10 else ['K9'] if i < 19 else []       # count 10 vs 9, zero history
            labels += ['TIE_A', 'TIE_B'] if 19 <= i < 31 else []             # identical score and excess
            labels += ['E5'] if i < 10 else ['E4'] if i < 20 else []         # excess exactly 5 vs 4
            labels += ['C'] if i == 31 else []                               # current-only label
            labels += ['X'] if i == 32 else []                               # zero-count history samples
            rows.append(cls.doc(current, 'cur-%d' % i, labels))
        for i in range(3):                                                    # second end T-15m
            rows.append(cls.doc(T - timedelta(minutes=70), 'm-%d' % i, ['M']))
        for day in range(1, cls.HISTORY + 1):
            when = T - timedelta(days=day, minutes=10)
            for i in range(40):
                labels = ['E5'] if i < 5 else ['E4'] if i < 11 else []         # shares 0.125 and 0.15
                labels += ['H'] if i == 39 else []                             # historical-only label
                labels += ['X'] if i == 38 and day % 2 else []                 # X only on odd days
                rows.append(cls.doc(when, 'h%d-%d' % (day, i), labels))
        return rows

    @classmethod
    def coverage(cls, ends):
        rows = []
        for end in sorted({e - timedelta(days=k) for e in ends for k in range(29)}):
            day = (T - end) / timedelta(days=1)
            for width in WIDTHS:
                for dataset in DATASETS:
                    complete = not (day == cls.INCOMPLETE or day == cls.FIFTEEN_ONLY and width == 15)
                    rows.append((end, width, dataset, int(not complete), complete, day != cls.DEGRADED))
        return rows

    @classmethod
    def freeze(cls, frame):
        """Materialize to plain rows so later computations cannot change earlier results."""
        return cls.spark.createDataFrame(frame.collect(), frame.schema)

    @classmethod
    def run_contracts(cls, ends):
        data = dict(events=[], mentions=[], gkg=cls.gkg(), quarantine=[])
        result = {}
        for contract in ('m05-v3', 'dense-v1'):
            frames = {n: cls.spark.createDataFrame(v, cls.schema) for n, v in data.items()}
            outputs = cls.engine.compute(frames, ends, T, 'g', cls.coverage(ends), 'm05-v2', contract)
            result[contract] = {n: cls.freeze(f) for n, f in outputs.items()}
            if contract == 'm05-v3':
                result['densified'] = {n: cls.freeze(f) for n, f in cls.engine.densify(outputs, 'g').items()}
            del outputs, frames
            cls.spark.catalog.clearCache()
            gc.collect()
            cls.spark.sparkContext._jvm.System.gc()
        return result

    def rows(self, ends, contract, name):
        result = {}
        for r in self.results[ends][contract][name].collect():
            value = r.asDict()
            value['window_end'] = utc(value['window_end'])
            if 'training_ends' in value:
                value['training_ends'] = [utc(v) for v in value['training_ends']]
            result[value['window_end'], r.width_minutes, r.dimension_kind, r.dimension] = value
        return result

    def compare(self, actual, expected):
        report = compare_all(actual, expected, atol=B_PRIME_ATOL, rtol=B_PRIME_RTOL)
        self.assertEqual(report['result'], 'PASS', report['mismatches'][:5])
        return report

    def test_densified_sparse_equals_dense_oracle(self):
        for ends, result in self.results.items():
            for name in ('windows', 'baselines', 'bursts'):
                with self.subTest(ends=len(ends), table=name):
                    report = self.compare(result['densified'][name], result['dense-v1'][name])
                    self.assertGreater(report['rows'], 0)

    def test_sparse_rows_are_exactly_the_positive_count_dense_rows(self):
        for ends, result in self.results.items():
            dense_bursts = result['dense-v1']['bursts']
            positive = dense_bursts.filter('count>0')
            with self.subTest(ends=len(ends)):
                self.compare(result['m05-v3']['bursts'], positive)
                keys = ['window_end', 'width_minutes', 'dimension_kind', 'dimension', 'generation_id']
                baselines = result['dense-v1']['baselines']
                self.compare(result['m05-v3']['baselines'],
                             baselines.join(positive.select(*keys), keys, 'left_semi').select(*baselines.columns))
                # Omitted rows are zero-count, never RANKED and unranked; windows are unchanged.
                omitted = dense_bursts.filter('count=0').collect()
                self.assertTrue(omitted)
                self.assertFalse([r for r in omitted if r.eligibility == 'RANKED' or r.rank is not None])
                self.compare(result['m05-v3']['windows'], result['dense-v1']['windows'])

    def test_label_classes(self):
        sparse, dense = self.rows((T,), 'm05-v3', 'bursts'), self.rows((T,), 'dense-v1', 'bursts')
        key = lambda label, width=60: (T, width, 'theme', label)
        self.assertNotIn(key('H'), sparse)                       # historical-only: dense zero row only
        self.assertEqual(dense[key('H')]['count'], 0)
        self.assertEqual(sparse[key('C')]['count'], 1)           # current-only: present, zero history
        self.assertEqual(sparse[key('C')]['support'], 7)
        baseline = self.rows((T,), 'm05-v3', 'baselines')[key('X')]
        self.assertEqual(baseline['support'], 7)                 # zero-count samples are real zeros
        self.assertAlmostEqual(baseline['mean_share'], 5 / 40 / 7, places=15)

    def test_ineligible_training_endpoints_are_excluded_not_zero(self):
        baseline = self.rows((T,), 'm05-v3', 'baselines')[(T, 60, 'theme', 'E5')]
        days = sorted(round((T - e) / timedelta(days=1)) for e in baseline['training_ends'])
        self.assertEqual(days, [1, 3, 5, 6, 7, 8, 9])
        self.assertEqual(baseline['mean_share'], .125)          # zeros were not inserted for days 2 and 4
        self.assertEqual(baseline['stddev_share'], 0)

    def test_support_six_versus_seven(self):
        sparse = self.rows((T,), 'm05-v3', 'bursts')
        self.assertEqual(sparse[(T, 15, 'theme', 'K10')]['support'], 6)
        self.assertEqual(sparse[(T, 15, 'theme', 'K10')]['eligibility'], 'INSUFFICIENT_HISTORY')
        self.assertIsNone(sparse[(T, 15, 'theme', 'K10')]['score'])
        self.assertEqual(sparse[(T, 60, 'theme', 'K10')]['support'], 7)
        self.assertEqual(sparse[(T, 60, 'theme', 'K10')]['eligibility'], 'RANKED')

    def test_count_nine_versus_ten_excess_near_five_and_ties(self):
        sparse = self.rows((T,), 'm05-v3', 'bursts')
        get = lambda label: sparse[(T, 60, 'theme', label)]
        self.assertEqual((get('K10')['count'], get('K10')['eligibility']), (10, 'RANKED'))
        self.assertEqual((get('K9')['count'], get('K9')['eligibility']), (9, 'BELOW_THRESHOLD'))
        self.assertEqual(get('E5')['excess'], 5.0)               # boundary: excess >= 5 is RANKED
        self.assertEqual(get('E5')['eligibility'], 'RANKED')
        self.assertLess(get('E4')['excess'], 5)
        self.assertEqual(get('E4')['eligibility'], 'BELOW_THRESHOLD')
        self.assertEqual(get('TIE_A')['score'], get('TIE_B')['score'])
        self.assertEqual(get('TIE_A')['excess'], get('TIE_B')['excess'])
        ranked = sorted((r['rank'], r['dimension']) for k, r in sparse.items() if k[:3] == (T, 60, 'theme') and r['rank'])
        self.assertEqual(ranked, [(1, 'TIE_A'), (2, 'TIE_B'), (3, 'K10'), (4, 'E5')])
        boundary = [k for k, r in sparse.items() if r['excess'] is not None and abs(r['excess'] - 5) < 1e-9]
        self.assertIn((T, 60, 'theme', 'E5'), boundary)          # reported boundary cases (§9)

    def test_scalar_oracle_cross_check(self):
        sparse = self.rows((T,), 'm05-v3', 'bursts')
        for label, shares in (('E5', [.125] * 7), ('K10', [0.0] * 7), ('X', [1 / 40] * 5 + [0.0] * 2)):
            row = sparse[(T, 60, 'theme', label)]
            expected = burst_values(row['count'], row['denominator'], shares)
            self.assertEqual(row['eligibility'], expected['eligibility'])
            for field in ('expected', 'excess', 'score', 'lift'):
                self.assertAlmostEqual(row[field], expected[field], delta=1e-12 * max(1, abs(expected[field])))

    def test_multiple_endpoint_requests(self):
        ends = (T, T - timedelta(minutes=15))
        sparse, dense = self.rows(ends, 'm05-v3', 'bursts'), self.rows(ends, 'dense-v1', 'bursts')
        earlier = {k[3] for k in sparse if k[0] == ends[1] and k[1] == 60}
        self.assertEqual(earlier, {'M'})                         # sparse is per-endpoint
        self.assertIn((ends[1], 60, 'theme', 'K10'), dense)      # dense carries the generation's label union
        single = self.rows((T,), 'm05-v3', 'bursts')
        for key, row in single.items():                          # an endpoint's sparse rows don't depend on co-requests
            self.assertEqual({k: v for k, v in sparse[key].items() if k not in ('score', 'lift', 'expected', 'excess', 'share')},
                             {k: v for k, v in row.items() if k not in ('score', 'lift', 'expected', 'excess', 'share')})


if __name__ == '__main__':
    unittest.main()
