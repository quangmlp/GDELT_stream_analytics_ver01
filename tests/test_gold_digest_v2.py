"""multiset-sha256-sum-v2 (ADR-009 O2) and hash-policy version dispatch.

Checks: independent Python reference; multiplicity (no XOR cancellation); every single-value change; nulls and
typed serialization (shared with v1, including v1's documented blind spots); determinism across partition counts,
AQE, order and repeated runs; UTC enforcement; dispatch for storage and for serving's read verification.
"""
import tempfile
import unittest
from datetime import datetime

from storage.gold import (HASH_V1, HASH_V2, _row_hashes, content_digest, logical_digest, multiset_digest,
                          multiset_lanes, multiset_reference, multiset_value, verify_content)


class MultisetDigestTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.scratch = tempfile.TemporaryDirectory(prefix='digest-v2-')
        cls.spark = (SparkSession.builder.master('local[2]').appName('digest-v2')
                     .config('spark.ui.enabled', 'false').config('spark.sql.shuffle.partitions', '3')
                     .config('spark.sql.session.timeZone', 'UTC').config('spark.local.dir', cls.scratch.name)
                     .config('spark.driver.memory', '768m').getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.scratch.cleanup()

    SCHEMA = 'k STRING, n BIGINT, x DOUBLE, t TIMESTAMP, a ARRAY<STRING>'
    T = datetime(2026, 12, 7, 23, 15)
    R = [('a', 1, 0.1, T, ['u1', 'u2']), ('b', None, None, None, None), ('c', 3, -0.0, T, []),
         ('d', 4, 1e-300, T, ['x', None]), ('é', 5, 2.5, T, ['"q"'])]

    def df(self, rows=None):
        return self.spark.createDataFrame(self.R if rows is None else rows, self.SCHEMA)

    def test_reference_and_definition(self):
        base = multiset_digest(self.df())
        self.assertEqual(base, multiset_reference(r.row for r in _row_hashes(self.df()).collect()))
        big = self.spark.range(0, 20000).selectExpr('id', 'cast(id % 97 as string) s')
        self.assertEqual(multiset_digest(big), multiset_reference(r.row for r in _row_hashes(big).collect()))
        count, sums = multiset_lanes(self.df())
        self.assertEqual(base, (count, multiset_value(count, sums)))

    def test_empty_input(self):
        self.assertEqual(multiset_digest(self.df([])), (0, multiset_value(0, [0] * 8)))
        self.assertEqual(multiset_digest(self.df([])), multiset_reference([]))

    def test_partitioning_aqe_order_and_repeats(self):
        base = multiset_digest(self.df())
        big = self.spark.range(0, 20000).selectExpr('id', 'cast(id % 97 as string) s')
        big_value = multiset_digest(big)
        try:
            for parts in (1, 17, 200):
                for aqe in ('true', 'false'):
                    self.spark.conf.set('spark.sql.shuffle.partitions', str(parts))
                    self.spark.conf.set('spark.sql.adaptive.enabled', aqe)
                    self.assertEqual(multiset_digest(self.df().repartition(parts)), base)
                    self.assertEqual(multiset_digest(big.repartition(parts)), big_value)
        finally:
            self.spark.conf.set('spark.sql.shuffle.partitions', '3')
            self.spark.conf.set('spark.sql.adaptive.enabled', 'true')
        for variant in (self.df().coalesce(1), self.df(list(reversed(self.R)))):
            self.assertEqual(multiset_digest(variant), base)
        self.assertEqual({multiset_digest(self.df()) for _ in range(3)}, {base})

    def test_multiplicity(self):
        A, B, C = self.R[0], self.R[1], self.R[2]
        d = lambda rows: multiset_digest(self.df(rows))
        self.assertNotEqual(d([A, A, B]), d([A, B]))
        self.assertNotEqual(d([A, A, B]), d([B, C, C]))  # equal counts; count + XOR would collide here
        self.assertNotEqual(d([A, A]), d([B, C]))
        self.assertEqual(d([A, A, B]), d([B, A, A]))

    def test_every_change_is_detected(self):
        R, t, base = self.R, self.T, multiset_digest(self.df())
        changes = [R[:-1], R + [R[0]], [R[0][:1] + (2,) + R[0][2:]] + R[1:], [('b', 0, None, None, None)] + [R[0]] + R[2:],
                   [R[0][:4] + (['u2', 'u1'],)] + R[1:], [('b', None, None, None, [])] + [R[0]] + R[2:],
                   [R[0][:2] + (0.1000000001,) + R[0][3:]] + R[1:],
                   [R[0][:3] + (datetime(2026, 12, 7, 23, 15, 0, 1000),) + R[0][4:]] + R[1:],
                   [('a', 3, 0.1, t, ['u1', 'u2']), R[1], ('c', 1, -0.0, t, []), R[3], R[4]]]  # values swapped
        for rows in changes:
            self.assertNotEqual(multiset_digest(self.df(rows)), base, rows)
        self.assertNotEqual(multiset_digest(self.df([('c', 3, 0.0, t, [])])), multiset_digest(self.df([('c', 3, -0.0, t, [])])))
        self.assertNotEqual(multiset_digest(self.df().withColumnRenamed('k', 'key')), base)

    def test_shared_v1_serialization_limits(self):
        """Documented, not fixed by v2: to_json writes milliseconds, and INT/BIGINT identically."""
        micro = [self.R[0][:3] + (datetime(2026, 12, 7, 23, 15, 0, 1),) + self.R[0][4:]] + self.R[1:]
        self.assertEqual(multiset_digest(self.df(micro)), multiset_digest(self.df()))
        self.assertEqual(logical_digest(self.df(micro)), logical_digest(self.df()))
        d = self.df()
        self.assertEqual(multiset_digest(d.withColumn('n', d['n'].cast('int'))), multiset_digest(d))

    def test_utc_is_required(self):
        self.spark.conf.set('spark.sql.session.timeZone', 'Asia/Ho_Chi_Minh')
        try:
            with self.assertRaisesRegex(ValueError, 'UTC'):
                multiset_digest(self.df())
        finally:
            self.spark.conf.set('spark.sql.session.timeZone', 'UTC')

    def test_version_dispatch(self):
        v1, v2 = logical_digest(self.df()), multiset_digest(self.df())
        self.assertEqual(content_digest(self.df(), HASH_V1), v1)
        self.assertEqual(content_digest(self.df(), HASH_V2), v2)
        self.assertTrue(verify_content(self.df(), HASH_V1, *v1))
        self.assertTrue(verify_content(self.df(), HASH_V2, *v2))
        self.assertFalse(verify_content(self.df(), HASH_V1, *v2))
        self.assertFalse(verify_content(self.df(), HASH_V2, *v1))
        for unknown in ('sorted-row-sha256-v9', None, ''):
            with self.assertRaisesRegex(ValueError, 'Unknown hash policy'):
                content_digest(self.df(), unknown)

    def test_serving_read_verification_dispatches_on_the_manifest(self):
        from serving.source import verify_outputs
        frames = {'windows': self.df(), 'baselines': self.df(self.R[:2]), 'bursts': self.df([])}
        for version, fn in ((HASH_V1, logical_digest), (HASH_V2, multiset_digest)):
            outputs = {n: dict(zip(('row_count', 'content_hash'), fn(f))) for n, f in frames.items()}
            verify_outputs({'hash_policy_version': version, 'outputs': outputs}, frames)  # passes
            changed = dict(frames, windows=self.df(self.R[:-1]))
            with self.assertRaisesRegex(ValueError, 'does not match'):
                verify_outputs({'hash_policy_version': version, 'outputs': outputs}, changed)
        for manifest in ({'outputs': outputs}, {'hash_policy_version': 'sorted-row-sha256-v9', 'outputs': outputs}):
            with self.assertRaisesRegex(ValueError, 'Unknown hash policy'):
                verify_outputs(manifest, frames)


if __name__ == '__main__':
    unittest.main()
