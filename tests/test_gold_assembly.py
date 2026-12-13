"""storage.gold_assembly (promoted M1 endpoint assembler).

Default suite: interface checks that need no Spark.
Opt-in (RUN_REPLAY_SPARK=1, Java 17): the module itself, not the replay adapter, equals Gold.compute
(quality policies m05-v1 and m05-v2, contract m05-v3) on the synthetic Silver of tests/test_replay_cells_gold.py:
every shared column of windows, baselines and bursts as multisets in both directions. The m05-v3 windows layout
persists no sources/evidence arrays (A14): the oracle's dropped arrays must be redundant (ARRAYS_NOT_REDUNDANT), and
the A03/A04 arrays rebuilt from evidence_table (with its content-addressed qrev) must equal the oracle's arrays.
"""
import os
import tempfile
import unittest

RUN = os.environ.get('RUN_REPLAY_SPARK')


class InterfaceTests(unittest.TestCase):
    def test_unknown_quality_policy_is_rejected_before_any_work(self):
        from storage import gold_assembly
        with self.assertRaises(ValueError):
            gold_assembly.compute(None, {}, [], [], 'g', quality_policy='m05-v9', store=None)

    def test_quality_policy_is_required(self):
        from storage import gold_assembly
        with self.assertRaises(TypeError):
            gold_assembly.compute(None, {}, [], [], 'g', store=None)

    def test_replay_adapter_and_qualification_use_the_module(self):
        from prototypes.replay import cells_gold, qualify
        from storage import gold_assembly
        self.assertIs(cells_gold.BASELINE_CANDIDATE_SQL, gold_assembly.BASELINE_SQL)
        self.assertEqual(qualify.BY_REFERENCE, gold_assembly.BY_REFERENCE)

    def test_reference_oracle_does_not_import_the_assembler(self):
        import inspect
        from storage import gold
        self.assertNotIn('gold_assembly', inspect.getsource(gold))


@unittest.skipUnless(RUN, 'Opt-in local Spark (RUN_REPLAY_SPARK=1, Java 17)')
class AssemblyEqualsOracleTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        try:
            from tests.test_replay_cells_gold import CellsGoldEqualsOracleTests as Fixture
        except ImportError:
            from test_replay_cells_gold import CellsGoldEqualsOracleTests as Fixture
        Fixture.setUpClass.__func__(cls)
        cls.fixture = Fixture

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.scratch.cleanup()

    def run_policy(self, policy):
        from pyspark.sql import functions as F
        from storage import gold_assembly, gold_cells
        from storage.bootstrap import ARRAYS_NOT_REDUNDANT
        from storage.gold import Gold, SCHEMAS_V3
        B, Q, N = self.B, self.Q, self.QUARTERS
        ends = [B + k * Q for k in (1, 4, 37, 95, 96, 97, 101, 112, N)]
        coverage = self.fixture.coverage(self, ends)
        engine = object.__new__(Gold)
        engine.spark = self.spark
        oracle = engine.compute(self.frames, ends, ends[-1], 'g', coverage, policy, 'm05-v3')
        oracle = {k: self.spark.createDataFrame(v.collect(), v.schema) for k, v in oracle.items()}
        with tempfile.TemporaryDirectory(prefix='gold-assembly-') as work:
            store = gold_assembly.parquet_store(self.spark, work)
            result = gold_assembly.compute(self.spark, self.frames, ends, coverage, 'g', quality_policy=policy, store=store)
            for name in ('windows', 'baselines', 'bursts'):
                with self.subTest(policy=policy, table=name):
                    columns = [f.name for f in self.spark.createDataFrame([], SCHEMAS_V3[name]).schema]
                    self.assertEqual(result[name].columns, columns)
                    candidate, expected = result[name], oracle[name].select(*columns)
                    self.assertGreater(expected.count(), 0)
                    self.assertEqual((candidate.exceptAll(expected).count(), expected.exceptAll(candidate).count()), (0, 0))
            self.assertNotIn('sources', result['windows'].columns)
            self.assertNotIn('evidence', result['windows'].columns)
            self.assertEqual(oracle['windows'].filter(ARRAYS_NOT_REDUNDANT).count(), 0)
            # Drill-down: arrays rebuilt from the evidence table equal the oracle's arrays, row for row.
            quarters = [B + k * Q for k in range(N + 2)]  # includes quarters without evidence rows
            evidence = gold_assembly.evidence_table(self.spark, self.frames, store, quarters)
            evidence = store('evidence', evidence)
            per_quarter = evidence.groupBy('q').agg(F.countDistinct('qrev').alias('n'))
            self.assertEqual(per_quarter.filter('n <> 1').count(), 0)
            revisions = gold_cells.quarter_revisions(evidence.drop('qrev'), quarters)
            self.assertEqual(len(revisions), N + 2)
            self.assertEqual({gold_cells._utc(r.q): r.qrev for r in evidence.select('q', 'qrev').distinct().collect()},
                             {q: v for q, v in revisions.items() if q in {gold_cells._utc(r.q) for r in evidence.select('q').distinct().collect()}})
            rebuilt = gold_cells.window_evidence(evidence, gold_cells.requests(self.spark, ends)).select(
                'window_end', 'width_minutes', F.when(F.col('family') == 'gkg_label', 'A03').otherwise('A04').alias('metric'),
                F.col('kind').alias('dimension_kind'), F.col('label').alias('dimension'), 'sources', 'evidence')
            expected = oracle['windows'].filter(gold_assembly.BY_REFERENCE).select(*rebuilt.columns)
            self.assertGreater(expected.count(), 0)
            self.assertEqual((rebuilt.exceptAll(expected).count(), expected.exceptAll(rebuilt).count()), (0, 0))

    def test_m05_v1(self):
        self.run_policy('m05-v1')

    def test_m05_v2(self):
        self.run_policy('m05-v2')


if __name__ == '__main__':
    unittest.main()
