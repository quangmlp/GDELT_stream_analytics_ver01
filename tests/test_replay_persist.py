"""Replay Gold persistence (ADR-009 O1 'lean' and 'full' audit): checks, retries, faults and publication."""
import hashlib
import json
import os
import tempfile
import unittest
from datetime import datetime

RUN = os.environ.get('RUN_REPLAY_SPARK')


class Boom(Exception):
    pass


@unittest.skipUnless(RUN, 'Opt-in local Spark + Iceberg (RUN_REPLAY_SPARK=1, Java 17, local runtime and commit jar)')
class ReplayPersistenceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from prototypes.bulk_silver.spark_common import session
        from prototypes.replay.bench import COMMIT_JAR
        cls.scratch = tempfile.TemporaryDirectory(prefix='replay-persist-')
        cls.spark = session(os.path.join(cls.scratch.name, 'warehouse'), 2, '1g', 'replay-persist', (COMMIT_JAR,))
        cls.n = 0

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.scratch.cleanup()

    def setUp(self):
        type(self).n += 1
        self.ns = f'lake.t{self.n}'
        self.spark.sql(f'CREATE NAMESPACE IF NOT EXISTS {self.ns}')
        self.head = os.path.join(self.scratch.name, f'head{self.n}.json')

    def baselines(self, generation, rows):
        from storage.gold import SCHEMAS
        t = datetime(2026, 12, 7, 23, 15)
        return self.spark.createDataFrame([(generation, t, 15, 'theme', d, s, 0.5, None, t, [t]) for d, s in rows],
                                          SCHEMAS['baselines'])

    def outputs(self, generation, rows=(('A', 7), ('B', None), ('C', 9))):
        return {'baselines': self.baselines(generation, rows)}

    def run_persist(self, generation, mode='lean', **kwargs):
        from prototypes.replay.persist import persist
        return persist(self.spark, kwargs.pop('outputs', None) or self.outputs(generation), generation, self.ns, mode,
                       head_path=self.head, **kwargs)

    def published(self):
        return json.loads(open(self.head).read()) if os.path.exists(self.head) else None

    # ------------------------------------------------------------ success and receipt equivalence
    def test_lean_success_publishes_pinned_receipt_with_reference_digest(self):
        from storage.gold import logical_digest_reference
        result = self.run_persist('g')
        receipt = self.published()['outputs']['baselines']
        self.assertEqual((receipt['rows'], receipt['digest']), logical_digest_reference(self.outputs('g')['baselines']))
        self.assertEqual(receipt['expected_rows'], 3)
        self.assertEqual(receipt['hash_policy'], 'sorted-row-sha256-v1')
        self.assertTrue(result['published'])
        summary = self.spark.sql(f"SELECT summary FROM {self.ns}.baselines.snapshots WHERE snapshot_id = {receipt['snapshot_id']}").first()['summary']
        self.assertEqual((summary['m04.operation'], summary['m04.step'], summary['added-records']), ('g', 'baselines', '3'))

    def test_full_and_lean_receipts_are_identical_for_the_same_output(self):
        from prototypes.replay.persist import persist
        lean = self.run_persist('same')['outputs']['baselines']
        other = f'{self.ns}_full'
        self.spark.sql(f'CREATE NAMESPACE IF NOT EXISTS {other}')
        full = persist(self.spark, self.outputs('same'), 'same', other, 'full')['outputs']['baselines']
        self.assertEqual((lean['rows'], lean['digest']), (full['rows'], full['digest']))
        self.assertEqual(full['mode'], 'full')

    def test_full_mode_compares_prewrite_and_committed_content(self):
        from prototypes.replay.persist import VerificationError
        # The writer changes a value without changing the row count: only full mode can detect it.
        tamper = {'baselines': lambda f: f.withColumn('support', f.support + 1)}
        with self.assertRaisesRegex(VerificationError, 'differs from the computed output'):
            self.run_persist('fullaudit', 'full', tamper=tamper)
        self.assertIsNone(self.published())

    def test_lean_does_not_detect_a_count_preserving_value_change(self):
        # Documented residual risk of O1: same rows count, changed values -> lean publishes the committed content
        # (its receipt describes what is stored, which consumers verify); only a full audit compares with the computation.
        tamper = {'baselines': lambda f: f.withColumn('support', f.support + 1)}
        self.run_persist('residual', tamper=tamper)
        receipt = self.published()['outputs']['baselines']
        _, frames = __import__('prototypes.replay.persist', fromlist=['read_published']).read_published(self.spark, self.head, verify=True)
        self.assertEqual(frames['baselines'].count(), receipt['rows'])

    # ------------------------------------------------------------ count reconciliation and keys
    def test_missing_records_fail_count_reconciliation(self):
        from prototypes.replay.persist import VerificationError
        with self.assertRaisesRegex(VerificationError, r'expected 3 rows, the commit added 2'):
            self.run_persist('missing', tamper={'baselines': lambda f: f.filter("dimension <> 'B'")})
        self.assertIsNone(self.published())

    def test_extra_records_fail_count_reconciliation(self):
        from prototypes.replay.persist import VerificationError
        extra = self.baselines('extra', [('Z', 1)])
        with self.assertRaisesRegex(VerificationError, r'expected 3 rows, the commit added 4'):
            self.run_persist('extra', tamper={'baselines': lambda f: f.unionByName(extra)})
        self.assertIsNone(self.published())

    def test_duplicate_logical_keys_fail_and_are_not_published(self):
        from prototypes.replay.persist import VerificationError
        with self.assertRaisesRegex(VerificationError, 'Duplicate Gold dimensional keys'):
            self.run_persist('dup', outputs=self.outputs('dup', (('A', 7), ('A', 8))))
        self.assertIsNone(self.published())

    def test_wrong_snapshot_or_generation_is_refused(self):
        from prototypes.replay.persist import VerificationError, committed_check
        self.run_persist('g1')
        first = self.published()['outputs']['baselines']['snapshot_id']
        self.run_persist('g2')
        table = f'{self.ns}.baselines'
        with self.assertRaisesRegex(VerificationError, 'not the receipted commit of generation g2'):
            committed_check(self.spark, table, 'baselines', first, 'g2', 3, {})
        latest = self.spark.sql(f'SELECT snapshot_id FROM {table}.snapshots ORDER BY committed_at DESC LIMIT 1').first()[0]
        self.assertEqual(committed_check(self.spark, table, 'baselines', latest, 'g2', 3, {})[0], 3)
        with self.assertRaisesRegex(VerificationError, 'snapshot 1 not found'):
            committed_check(self.spark, table, 'baselines', 1, 'g2', 3, {})

    def test_later_rows_of_the_generation_are_outside_the_pinned_receipt(self):
        from prototypes.replay.persist import read_published
        self.run_persist('pin')
        self.baselines('pin', [('LATE', 1)]).writeTo(f'{self.ns}.baselines').append()  # a later, unreceipted append
        head, frames = read_published(self.spark, self.head, verify=True)
        self.assertEqual(sorted(r.dimension for r in frames['baselines'].collect()), ['A', 'B', 'C'])

    # ------------------------------------------------------------ faults, retries, publication
    def test_lost_acknowledgement_then_retry_reuses_the_commit(self):
        def ack_lost(point):
            if point == 'committed:baselines':
                raise Boom(point)
        with self.assertRaises(Boom):
            self.run_persist('ack', fault=ack_lost)
        self.assertIsNone(self.published())
        result = self.run_persist('ack')  # retry: the receipt exists, nothing is re-inserted
        receipt = self.published()['outputs']['baselines']
        self.assertTrue(receipt['recovered_commit'])
        self.assertEqual(receipt['rows'], 3)
        commits = self.spark.sql(f"SELECT count(*) FROM {self.ns}.baselines.snapshots WHERE summary['m04.operation'] = 'ack'").first()[0]
        self.assertEqual(commits, 1)
        self.assertTrue(result['published'])

    def test_retry_after_success_is_idempotent(self):
        first = self.run_persist('again')['outputs']['baselines']
        second = self.run_persist('again')['outputs']['baselines']
        self.assertEqual((first['snapshot_id'], first['digest']), (second['snapshot_id'], second['digest']))
        self.assertEqual(self.spark.table(f'{self.ns}.baselines').filter("generation_id = 'again'").count(), 3)

    def test_unreceipted_rows_block_the_write(self):
        from prototypes.replay.persist import VerificationError, _create
        _create(self.spark, f'{self.ns}.baselines', 'baselines')
        self.baselines('left', [('A', 1)]).writeTo(f'{self.ns}.baselines').append()
        with self.assertRaisesRegex(VerificationError, 'Unreceipted Gold rows'):
            self.run_persist('left')
        self.assertIsNone(self.published())

    def test_failure_before_publication_keeps_the_previous_head(self):
        self.run_persist('old')
        def before_publish(point):
            if point == 'before_publish':
                raise Boom(point)
        with self.assertRaises(Boom):
            self.run_persist('new', fault=before_publish)
        self.assertEqual(self.published()['generation_id'], 'old')
        self.run_persist('new')
        self.assertEqual(self.published()['generation_id'], 'new')

    def test_failed_check_never_replaces_a_valid_head(self):
        from prototypes.replay.persist import VerificationError
        self.run_persist('good')
        with self.assertRaises(VerificationError):
            self.run_persist('bad', tamper={'baselines': lambda f: f.limit(1)})
        self.assertEqual(self.published()['generation_id'], 'good')

    def test_consumer_verification_detects_a_tampered_receipt(self):
        from prototypes.replay.persist import VerificationError, read_published
        self.run_persist('consumer')
        head = self.published()
        head['outputs']['baselines']['digest'] = hashlib.sha256(b'other').hexdigest()
        with open(self.head, 'w') as f:
            json.dump(head, f)
        with self.assertRaisesRegex(VerificationError, 'published rows differ from the receipt'):
            read_published(self.spark, self.head, verify=True)

    def test_empty_output(self):
        self.run_persist('empty', outputs=self.outputs('empty', ()))
        receipt = self.published()['outputs']['baselines']
        self.assertEqual((receipt['rows'], receipt['digest'], receipt['expected_rows']), (0, hashlib.sha256().hexdigest(), 0))


if __name__ == '__main__':
    unittest.main()
