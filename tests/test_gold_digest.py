"""Bounded-memory logical_digest: identical value to the reference implementation, same sensitivity."""
import hashlib
import os
import tempfile
import unittest
from datetime import datetime

from storage.gold import _row_hash_bytes, _row_hashes, _sorted_partitions, logical_digest, logical_digest_reference


class DigestTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.scratch = tempfile.TemporaryDirectory(prefix='digest-')
        cls.spark = (SparkSession.builder.master('local[2]').appName('digest')
                     .config('spark.ui.enabled', 'false').config('spark.sql.shuffle.partitions', '3')
                     .config('spark.sql.session.timeZone', 'UTC').config('spark.local.dir', cls.scratch.name)
                     .config('spark.driver.memory', '768m').getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.scratch.cleanup()

    SCHEMA = 'k STRING, n BIGINT, x DOUBLE, t TIMESTAMP, a ARRAY<STRING>'

    def rows(self):
        t = datetime(2026, 12, 7, 23, 15)
        return [('a', 1, 0.1, t, ['u1', 'u2']), ('b', None, None, None, None), ('c', 3, -0.0, t, []),
                ('d', 4, 1e-300, t, ['x', None]), ('é', 5, 2.5, t, ['"q"'])]

    def frame(self, rows=None, schema=SCHEMA):
        return self.spark.createDataFrame(self.rows() if rows is None else rows, schema)

    def both(self, frame, partition_rows=2):
        new = logical_digest(frame, partition_rows=partition_rows)
        self.assertEqual(new, logical_digest_reference(frame))
        for block_rows in (1, 3):  # block boundaries never change the value
            self.assertEqual(logical_digest(frame, partition_rows=partition_rows, block_rows=block_rows), new)
        return new

    def test_definition_and_reference_equality(self):
        payload = self.spark.createDataFrame([('a',), ('b',)], 'value STRING')
        expected = hashlib.sha256(b''.join((v + '\n').encode() for v in sorted(
            hashlib.sha256(s.encode()).hexdigest() for s in ('{"value":"a"}', '{"value":"b"}')))).hexdigest()
        self.assertEqual(self.both(payload, 1), (2, expected))

    def test_empty_output(self):
        empty = self.spark.createDataFrame([], self.SCHEMA)
        self.assertEqual(self.both(empty), (0, hashlib.sha256().hexdigest()))

    def test_partitioning_and_order_do_not_change_the_value(self):
        base = self.both(self.frame())
        for variant in (self.frame().repartition(5), self.frame().coalesce(1), self.frame(list(reversed(self.rows())))):
            self.assertEqual(self.both(variant), base)
        for partition_rows in (1, 3, 10 ** 6):
            self.assertEqual(logical_digest(self.frame(), partition_rows=partition_rows), base)

    def test_every_change_is_detected(self):
        base = self.both(self.frame())
        rows = self.rows()
        variants = {
            'duplicate row': rows + rows[:1],
            'missing row': rows[1:],
            'extra row': rows + [('z', 9, 9.0, None, None)],
            'changed value': [('a', 2, 0.1, rows[0][3], ['u1', 'u2'])] + rows[1:],
            'value to null': [('a', None, 0.1, rows[0][3], ['u1', 'u2'])] + rows[1:],
            'array element order': [('a', 1, 0.1, rows[0][3], ['u2', 'u1'])] + rows[1:],
            'empty array vs null': [rows[0], ('b', None, None, None, [])] + rows[2:],
        }
        seen = {base}
        for name, changed in variants.items():
            with self.subTest(name):
                value = self.both(self.frame(changed))
                self.assertNotIn(value, seen)
                seen.add(value)

    def test_schema_differences(self):
        base = self.both(self.frame())
        renamed = self.frame().withColumnRenamed('n', 'm')
        extra = self.frame().selectExpr('*', 'cast(null as string) z')
        as_double = self.frame().selectExpr('k', 'cast(n as double) n', 'x', 't', 'a')
        for frame in (renamed, extra, as_double):
            self.assertNotEqual(self.both(frame), base)
        # Column order is not part of the logical row (columns are serialized in sorted name order).
        self.assertEqual(self.both(self.frame().select('a', 't', 'x', 'n', 'k')), base)

    def test_empty_partitions_identical_rows_and_repeated_runs(self):
        same = self.spark.createDataFrame([('x', 1)] * 50 + [('y', 2)] * 3, 'k STRING, n BIGINT')
        expected = logical_digest_reference(same)
        for partition_rows in (1, 7, 1000):  # identical hashes cannot be split: other partitions stay empty
            for block_rows in (1, 4, 65536):
                self.assertEqual(logical_digest(same.repartition(6), partition_rows=partition_rows, block_rows=block_rows), expected)
        self.assertEqual({logical_digest(same) for _ in range(3)}, {expected})

    def test_sorted_partitions_are_bounded_and_ordered(self):
        frame = self.spark.range(0, 20000).selectExpr('id', 'cast(id % 97 as string) s')
        hashes = _row_hashes(frame)
        parts = _sorted_partitions(hashes, 20000, 1000).rdd.glom().map(lambda p: [r.row for r in p]).collect()
        self.assertEqual(len(parts), 20)
        self.assertLessEqual(max(len(p) for p in parts), 1500)  # range partitioner is sample-based
        flat = [h for p in parts for h in p]
        self.assertEqual(flat, sorted(flat))
        self.assertEqual(logical_digest(frame, partition_rows=1000), logical_digest_reference(frame))

    def test_binary_intermediates_sort_like_hex(self):
        """32-byte BINARY hashes range-sort in the order of their hex strings (unsigned bytes, both sides of 0x80)."""
        from pyspark.sql import functions as F
        frame = self.spark.range(0, 4000).selectExpr('id')
        binary = _row_hash_bytes(frame)
        parts = (_sorted_partitions(binary, 4000, 100).select(F.lower(F.hex('row')).alias('row'))
                 .rdd.glom().map(lambda p: [r.row for r in p]).collect())
        flat = [h for p in parts for h in p]
        self.assertGreater(len(parts), 30)
        self.assertEqual(flat, sorted(r.row for r in _row_hashes(frame).collect()))
        self.assertTrue(any(h < '80' for h in flat) and any(h >= '80' for h in flat))
        self.assertEqual(logical_digest(frame, partition_rows=100), logical_digest_reference(frame))


@unittest.skipUnless(os.environ.get('RUN_DIGEST_MEMORY'), 'set RUN_DIGEST_MEMORY=1 (≈2 min, 512 MB driver)')
class BoundedDriverMemoryTests(unittest.TestCase):
    """5M rows, one shuffle partition: the reference streams all hashes from one partition, the new one 20."""
    def test_new_digest_completes_where_partition_size_grows(self):
        from pyspark.sql import SparkSession
        with tempfile.TemporaryDirectory(prefix='digest-mem-') as scratch:
            spark = (SparkSession.builder.master('local[2]').appName('digest-mem')
                     .config('spark.ui.enabled', 'false').config('spark.sql.shuffle.partitions', '1')
                     .config('spark.sql.adaptive.enabled', 'false').config('spark.local.dir', scratch)
                     .config('spark.driver.memory', '512m').getOrCreate())
            try:
                frame = spark.range(0, 5_000_000).selectExpr('id', 'cast(id % 1000 as string) s')
                count, _ = logical_digest(frame, partition_rows=250_000)
                self.assertEqual(count, 5_000_000)
            finally:
                spark.stop()


if __name__ == '__main__':
    unittest.main()
