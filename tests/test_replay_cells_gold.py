"""Gap-cell replay Gold (prototypes/replay/cells_gold.py) equals Gold.compute (m05-v3) on synthetic Silver.

Covers what the real-data comparison cannot afford to repeat:
- every width, on ends at window boundaries;
- non-contiguous occurrences, with gaps 1–120 quarters around the 95-quarter lookback cap;
- duplicate records and several source names per document;
- DISPUTED events excluding their mentions; null countries, codes and coordinates; collection-2 documents;
- incomplete and quality-degraded coverage (training eligibility);
- both quality policies.

Comparison: every column of windows, baselines and bursts as multisets, except the arrays that m05-v3 serves by
reference (A03 labels, A04 events), the same masking the real-data comparison uses.
"""
import os
import tempfile
import unittest
from datetime import timedelta

RUN = os.environ.get('RUN_REPLAY_SPARK')


@unittest.skipUnless(RUN, 'Opt-in local Spark (RUN_REPLAY_SPARK=1, Java 17)')
class CellsGoldEqualsOracleTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        try:
            from tests.test_gold_cells import B, Q, QUARTERS, generate, mutate
        except ImportError:
            from test_gold_cells import B, Q, QUARTERS, generate, mutate
        from pyspark.sql import SparkSession
        from pyspark.sql.types import (ArrayType, DoubleType, LongType, StringType, StructField, StructType,
                                       TimestampType)
        cls.B, cls.Q, cls.QUARTERS = B, Q, QUARTERS
        cls.scratch = tempfile.TemporaryDirectory(prefix='replay-cells-gold-')
        cls.spark = (SparkSession.builder.master('local[2]').appName('replay-cells-gold')
                     .config('spark.ui.enabled', 'false').config('spark.sql.shuffle.partitions', '3')
                     .config('spark.sql.session.timeZone', 'UTC').config('spark.local.dir', cls.scratch.name)
                     .config('spark.driver.memory', '1g').getOrCreate())
        fields = [('observed_at', TimestampType()), ('status', StringType()), ('event_id', LongType()),
                  ('collection_id', LongType()), ('document_identifier', StringType()), ('source_name', StringType()),
                  ('themes', ArrayType(StringType())), ('persons', ArrayType(StringType())),
                  ('organizations', ArrayType(StringType())), ('action_country', StringType()),
                  ('event_root_code', StringType()), ('event_base_code', StringType()), ('event_code', StringType()),
                  ('action_latitude', DoubleType()), ('action_longitude', DoubleType()),
                  ('file_version_id', StringType()), ('dataset', StringType())]
        names = [n for n, _ in fields]
        schema = StructType([StructField(n, t, True) for n, t in fields])
        state = mutate(generate(11), 99)[0]
        base = dict(themes=[], persons=[], organizations=[], collection_id=1)
        cls.frames = {name: cls.spark.createDataFrame(
            [{**{n: None for n in names}, **base, **{k: v for k, v in r.items() if k in names}} for r in rows], schema)
            for name, rows in state.items()}
        cls.frames['quarantine'] = cls.spark.createDataFrame([], schema)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.scratch.cleanup()

    def coverage(self, ends):
        """Complete except a deterministic pattern of missing sources and degraded quality."""
        from storage.gold import WIDTHS
        all_ends = sorted({e - timedelta(days=d) for e in ends for d in range(29)})
        rows = []
        for i, end in enumerate(all_ends):
            for width in WIDTHS:
                for dataset in ('events', 'mentions', 'gkg'):
                    missing = 1 if (i + width) % 7 == 0 else 0
                    rows.append((end, width, dataset, missing, missing == 0, (i + len(dataset)) % 5 != 0))
        return rows

    def compare(self, policy):
        from storage.gold import Gold
        from prototypes.replay import cells_gold
        from prototypes.replay.qualify import diff
        B, Q, N = self.B, self.Q, self.QUARTERS
        ends = [B + k * Q for k in (1, 4, 37, 95, 96, 97, 101, 112, N)]
        coverage = self.coverage(ends)
        engine = object.__new__(Gold)
        engine.spark = self.spark
        oracle = engine.compute(self.frames, ends, ends[-1], 'g', coverage, policy, 'm05-v3')
        oracle = {k: self.spark.createDataFrame(v.collect(), v.schema) for k, v in oracle.items()}  # freeze before views change
        with tempfile.TemporaryDirectory(prefix='cells-gold-work-') as work:
            candidate = cells_gold.compute(engine, self.frames, ends, 'g', coverage, work, quality_policy=policy, store_occ=False)
            results = {k: diff(candidate[k], oracle[k], k) for k in ('windows', 'baselines', 'bursts')}
        for name, result in results.items():
            with self.subTest(policy=policy, table=name):
                self.assertGreater(result['oracle_rows'], 0)
                self.assertEqual((result['only_candidate'], result['only_oracle']), (0, 0), result)
        return results

    def test_quality_policy_m05_v1(self):
        results = self.compare('m05-v1')
        self.assertGreater(results['windows']['oracle_rows'], 500)

    def test_quality_policy_m05_v2(self):
        self.compare('m05-v2')


if __name__ == '__main__':
    unittest.main()
