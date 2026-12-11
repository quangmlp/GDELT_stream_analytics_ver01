"""ADR-004 D2/D3 tests on the production canonical SQL and Gold.compute in local Spark (opt-in)."""
from datetime import datetime, timezone
import os
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from test_adr004 import NOW, gkg_line, manifest
from storage.normalize import normalize


@unittest.skipUnless(os.environ.get('RUN_ADR004_SPARK') == '1', 'Opt-in local Spark (set JAVA_HOME to the pinned JDK)')
class CanonicalIdentityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark = (SparkSession.builder.master('local[2]').config('spark.ui.enabled', 'false')
                     .config('spark.sql.session.timeZone', 'UTC').config('spark.sql.shuffle.partitions', '2').getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def canonical(self, rows, dataset='gkg'):
        from storage.silver import SCHEMA, canonical_sql
        self.spark.createDataFrame(rows, SCHEMA).createOrReplaceTempView('obs')
        return {r['business_key']: r.asDict() for r in self.spark.sql(canonical_sql('obs', dataset)).collect()}

    def row(self, rid, doc, themes='T1;', version='v1', number=1, feed='translingual'):
        return normalize(gkg_line(rid, doc, themes), manifest(feed=feed, version=version), number, NOW)

    def test_a_serial_restart_two_ids_two_documents_each(self):
        rows = [self.row('20261207120000-T0', 'https://a/1', number=1), self.row('20261207120000-T1', 'https://a/2', number=2),
                self.row('20261207120000-T0', 'https://b/1', number=2869), self.row('20261207120000-T1', 'https://b/2', number=2870)]
        canonical = self.canonical(rows)
        self.assertEqual(len(canonical), 4)
        self.assertEqual({r['status'] for r in canonical.values()}, {'VALID'})
        self.assertTrue(all('RECORD_ID_REUSED' in r['quality_flags'] for r in canonical.values()))
        self.assertEqual({r['source_occurrences'] for r in canonical.values()}, {1})

    def test_b_identical_republish_collapses_unflagged(self):
        canonical = self.canonical([self.row('20261207120000-T5', 'https://c/3', version='v1', number=6),
                                    self.row('20261207120000-T5', 'https://c/3', version='v2', number=6)])
        (only,) = canonical.values()
        self.assertEqual((only['status'], only['source_occurrences']), ('VALID', 2))
        self.assertNotIn('RECORD_ID_REUSED', only['quality_flags'])

    def test_c_true_conflict_is_disputed_with_explicit_displayed_variant(self):
        from storage.manifests import identity
        from storage.normalize import POLICY
        # Choose versions whose row_id hash order is the OPPOSITE of the explicit provenance order.
        first, second = 'v1', 'v2'
        for candidate in ('v2', 'v3', 'v4', 'v5', 'v6', 'v7', 'v8', 'v9'):
            if identity('silver-occurrence-v1', candidate, 8, POLICY) < identity('silver-occurrence-v1', first, 8, POLICY):
                second = candidate
                break
        else:
            self.fail('no hash-order counterexample found')
        rows = [self.row('20261207120000-T7', 'https://d/4', themes='T1;', version=first, number=8),
                self.row('20261207120000-T7', 'https://d/4', themes='T9;', version=second, number=8)]
        self.assertGreater(rows[0]['row_id'], rows[1]['row_id'])  # hash order would pick the second
        (only,) = self.canonical(rows).values()
        self.assertEqual(only['status'], 'DISPUTED')
        self.assertEqual(only['source_occurrences'], 2)
        self.assertEqual(only['file_version_id'], first)          # explicit order picks the first
        self.assertNotIn('RECORD_ID_REUSED', only['quality_flags'])

    def test_d_url_change_becomes_two_flagged_documents(self):
        canonical = self.canonical([self.row('20261207120000-T9', 'http://e/5', version='v1', number=10),
                                    self.row('20261207120000-T9', 'https://e/5', version='v2', number=10)])
        self.assertEqual(len(canonical), 2)
        self.assertTrue(all(r['status'] == 'VALID' and 'RECORD_ID_REUSED' in r['quality_flags'] for r in canonical.values()))

    def test_e_reuse_appearing_in_a_later_batch_flags_both_rows(self):
        first = [self.row('20261207120000-T3', 'https://f/1', number=4)]
        (before,) = self.canonical(first).values()
        self.assertNotIn('RECORD_ID_REUSED', before['quality_flags'])
        after = self.canonical(first + [self.row('20261207120000-T3', 'https://g/1', version='v2', number=2871)])
        self.assertEqual(len(after), 2)
        self.assertTrue(all('RECORD_ID_REUSED' in r['quality_flags'] for r in after.values()))

    def test_events_and_mentions_never_get_the_gkg_flag(self):
        from storage.silver import canonical_sql
        self.assertNotIn('RECORD_ID_REUSED', canonical_sql('obs', 'events'))
        self.assertNotIn('RECORD_ID_REUSED', canonical_sql('obs', 'mentions'))

    def test_gold_counts_both_documents_of_a_reused_id(self):
        from storage.config import Settings
        from storage.gold import Gold, WIDTHS
        from storage.silver import SCHEMA
        rows = [self.row('20261207120000-T0', 'https://a/1', themes='ALPHA;', number=1),
                self.row('20261207120000-T0', 'https://b/1', themes='ALPHA;BETA;', number=2869),
                self.row('20261207120000-T1', 'https://a/2', themes='ALPHA;', number=2)]
        from storage.silver import canonical_sql
        self.spark.createDataFrame(rows, SCHEMA).createOrReplaceTempView('obs')
        canonical = self.spark.sql(canonical_sql('obs', 'gkg'))
        empty = self.spark.createDataFrame([], SCHEMA + ', status STRING, source_occurrences BIGINT')
        frames = {'events': empty, 'mentions': empty, 'gkg': canonical, 'quarantine': self.spark.createDataFrame([], SCHEMA)}
        end = datetime(2026, 12, 7, 12, 15, tzinfo=timezone.utc)
        coverage = [(end, w, d, 0, True, True) for w in WIDTHS for d in ('events', 'mentions', 'gkg')]
        with patch('storage.gold.Objects'):
            gold = Gold(Settings(), SimpleNamespace(control=None), self.spark, 'gold_test')
        windows = gold.compute(frames, [end], end, 'generation', coverage)['windows']
        a03 = {(r['dimension_kind'], r['dimension']): r['count'] for r in windows.filter(
            "metric='A03' AND width_minutes=15").collect()}
        self.assertEqual(a03[('total', 'ALL')], 3)       # m04-v1 would give 1: the reused ID was DISPUTED
        self.assertEqual(a03[('theme', 'ALPHA')], 3)
        self.assertEqual(a03[('theme', 'BETA')], 1)


@unittest.skipUnless(os.environ.get('RUN_ADR004_SPARK') == '1', 'Opt-in local Spark (set JAVA_HOME to the pinned JDK)')
class ComparisonReportingTests(unittest.TestCase):
    """V6: every difference is reported; nothing stops at the first mismatch."""

    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark = SparkSession.builder.master('local[1]').config('spark.ui.enabled', 'false').getOrCreate()

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_compare_all_reports_every_mismatch(self):
        from processing.comparison import compare_all
        schema = 'k STRING, n BIGINT, x DOUBLE, generation_id STRING'
        expected = self.spark.createDataFrame([('a', 1, 0.5, 'g1'), ('b', 2, 0.25, 'g1'), ('c', 3, 1.0, 'g1')], schema)
        same = self.spark.createDataFrame([('a', 1, 0.5 + 1e-12, 'g2'), ('b', 2, 0.25, 'g2'), ('c', 3, 1.0, 'g2')], schema)
        result = compare_all(same, expected, {'generation_id': 'execution-specific'})
        self.assertEqual((result['result'], result['mismatch_count']), ('PASS', 0))
        changed = self.spark.createDataFrame([('a', 9, 0.5, 'g2'), ('b', 2, 0.75, 'g2'), ('d', 3, 1.0, 'g2')], schema)
        result = compare_all(changed, expected, {'generation_id': 'execution-specific'})
        self.assertEqual(result['result'], 'FAIL')
        self.assertEqual(result['mismatch_count'], 6)  # a(n), b(x), c missing, d extra: 3 actual-only + 3 expected-only groups
        self.assertTrue(result['mismatches'])


if __name__ == '__main__':
    unittest.main()
