"""Replay baseline candidate SQL (prototypes/replay/cells_gold.BASELINE_CANDIDATE_SQL) equals the unchanged
reference (storage.gold.BASELINE_SQL with SPARSE_LABELS) on constructed views that reach the boundaries:

- the 28-day lookback: training ends at 1, 2, 27, 28 and 29 days back;
- same time of day only (pmod), so ends a quarter off are excluded;
- `h <= E - width` for every width;
- ineligible training windows (incomplete, degraded, denominator 0) excluded, never zero;
- labels absent at an eligible training end (a true zero share), and labels never seen in history (support 0,
  NULL mean and standard deviation, empty training_ends);
- current and non-current requests; non-current labels ignored;
- duplicate rows in m05_all_windows (multiplicity must match the reference);
- several current ends and all three widths.

Exact multiset equality on every column, both directions.
"""
import os
import random
import tempfile
import unittest
from datetime import datetime, timedelta

RUN = os.environ.get('RUN_REPLAY_SPARK')
WINDOW = ('window_end TIMESTAMP, width_minutes INT, metric STRING, dimension_kind STRING, dimension STRING, '
          'count BIGINT, denominator BIGINT, source_complete BOOLEAN, quality_complete BOOLEAN')


@unittest.skipUnless(RUN, 'Opt-in local Spark (RUN_REPLAY_SPARK=1, Java 17)')
class BaselineCandidateEqualsReferenceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.scratch = tempfile.TemporaryDirectory(prefix='replay-baseline-')
        cls.spark = (SparkSession.builder.master('local[2]').appName('replay-baseline')
                     .config('spark.ui.enabled', 'false').config('spark.sql.shuffle.partitions', '3')
                     .config('spark.sql.session.timeZone', 'UTC').config('spark.local.dir', cls.scratch.name)
                     .config('spark.driver.memory', '1g').getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.scratch.cleanup()

    def build(self, seed, duplicate_rows=False):
        rnd = random.Random(seed)
        ends = [datetime(2026, 12, 7, 23, 15), datetime(2026, 12, 7, 10, 0), datetime(2026, 12, 1, 0, 15)]
        no_history = datetime(2026, 11, 2, 6, 45)  # a current end without any training window: support 0
        labels = [('theme', f'T{i}') for i in range(6)] + [('person', 'P1'), ('organization', 'O1')]
        windows, requests = [], set()
        for end in ends:
            for width in (15, 60, 1440):
                requests.add((end, width, True))
                # Training candidates: days back across the lookback boundary, and a quarter off the time of day.
                for back in [timedelta(days=d) for d in (1, 2, 5, 27, 28, 29)] + [timedelta(days=3, minutes=15)]:
                    h = end - back
                    requests.add((h, width, h in ends))
                    complete, quality = rnd.random() > .15, rnd.random() > .15
                    denominator = rnd.choice((0, 7, 20, 41)) if rnd.random() < .2 else rnd.choice((7, 20, 41))
                    windows.append((h, width, 'A03', 'total', 'ALL', denominator, denominator, complete, quality))
                    for kind, label in labels:
                        if rnd.random() < .6:  # absent label at an eligible end is a true zero share
                            windows.append((h, width, 'A03', kind, label, rnd.randrange(0, denominator + 1), denominator,
                                            complete, quality))
                windows.append((end, width, 'A03', 'total', 'ALL', 30, 30, True, True))
                for kind, label in labels + [('theme', 'NEW_ONLY_NOW')]:
                    if rnd.random() < .8:
                        windows.append((end, width, 'A03', kind, label, rnd.randrange(0, 31), 30, True, True))
                windows.append((end, width, 'A01', 'total', 'ALL', 5, 5, True, True))  # other metrics are ignored
        for width in (15, 60, 1440):
            requests.add((no_history, width, True))
            windows.append((no_history, width, 'A03', 'total', 'ALL', 12, 12, True, True))
            windows += [(no_history, width, 'A03', kind, label, 3, 12, True, True) for kind, label in labels[:3]]
        if duplicate_rows:
            windows += rnd.sample(windows, 15)
        return windows, sorted(requests)

    def run_both(self, windows, requests):
        from pyspark.sql import functions as F
        from storage.gold import BASELINE_SQL, SPARSE_LABELS
        from prototypes.replay.cells_gold import BASELINE_CANDIDATE_SQL
        self.spark.createDataFrame(windows, WINDOW).createOrReplaceTempView('m05_all_windows')
        F.broadcast(self.spark.createDataFrame(requests, 'window_end TIMESTAMP, width_minutes INT, current BOOLEAN')) \
            .createOrReplaceTempView('m05_requests')
        self.spark.sql("SELECT * FROM m05_all_windows WHERE metric='A03' AND dimension_kind='total'").createOrReplaceTempView('m05_document_totals')
        reference = self.spark.sql(BASELINE_SQL.replace('{labels}', SPARSE_LABELS[0]).replace('{label_join}', SPARSE_LABELS[1]))
        candidate = self.spark.sql(BASELINE_CANDIDATE_SQL)
        a = self.spark.createDataFrame(reference.collect(), reference.schema)
        b = self.spark.createDataFrame(candidate.collect(), candidate.schema)
        self.assertEqual(a.schema, b.schema)
        return a, b

    def assert_equal(self, a, b):
        self.assertGreater(a.count(), 50)
        self.assertEqual((a.exceptAll(b).count(), b.exceptAll(a).count()), (0, 0))
        self.assertEqual(a.count(), b.count())

    def test_boundaries_and_eligibility(self):
        for seed in (1, 7, 2026):
            with self.subTest(seed=seed):
                a, b = self.run_both(*self.build(seed))
                self.assert_equal(a, b)
                supports = {r.support for r in a.collect()}
                self.assertIn(0, supports)                     # labels with no eligible history
                self.assertTrue(any(s and s >= 2 for s in supports))
                ends = {d for r in a.collect() for d in r.training_ends}
                self.assertTrue(ends)

    def test_duplicate_window_rows_keep_reference_multiplicity(self):
        a, b = self.run_both(*self.build(5, duplicate_rows=True))
        self.assert_equal(a, b)


if __name__ == '__main__':
    unittest.main()
