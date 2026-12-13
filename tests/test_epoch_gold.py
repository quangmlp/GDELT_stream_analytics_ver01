"""Option A (ADR-006): frozen-epoch Gold runs once over the final Silver; per-batch mode unchanged.

Drives the real Pipeline.process()/tick() code with in-memory control, Silver, consumer and Gold fakes.
"""
import copy
from contextlib import contextmanager
import unittest
from unittest.mock import patch

from processing.streaming import pipeline as module
from processing.streaming.pipeline import Pipeline
from storage.manifests import identity

K = 'eeeeeeeeeeee'
VERSIONS = ('v1', 'v2', 'v3')


class FakeControl:
    def __init__(self):
        self.tables = {t: {} for t in ('heads', 'dirty', 'operations', 'repairs', 'owners')}

    def get(self, table, key):
        return copy.deepcopy(self.tables[table].get(key))

    def put(self, table, key, value):
        self.tables[table][key] = copy.deepcopy(value)

    def rows(self, table):
        return [copy.deepcopy(v) for v in self.tables[table].values()]

    @contextmanager
    def owner(self, name):
        self.tables['owners'][name] = {'state': 'RUNNING'}
        try:
            yield {'token': 'tok'}
        finally:
            self.tables['owners'][name] = {'state': 'STOPPED'}

    @contextmanager
    def transaction(self):
        yield

    def close(self):
        pass


class FakeSilver:
    def __init__(self, c, namespace, log):
        self.c, self.namespace, self.log = c, namespace, log

    def apply(self, batch_id, frame, input_plan, operation, owner=None, fault=None):
        self.log.append(('silver', input_plan['batch_id']))
        record = {'id': operation, 'state': 'COMPLETE', 'batch_id': batch_id, 'namespace': self.namespace,
                  'input_digest': identity('silver-normalized-input-v1', batch_id, input_plan, self.namespace)}
        self.c.put('operations', operation, record)
        self.c.put('heads', self.namespace, {'operation_id': operation})
        return record

    def read_head(self, namespace=None):
        return {}, {}


class FakeConsumer:
    """Marks frozen versions complete per Spark batch id, as the real consumer does from Silver digests."""
    def __init__(self, c, completes_after):
        self.c, self.key, self.completes_after = c, 'm06:query:' + K, completes_after

    def advance(self, plan, frames, fault=None, reconcile=False):
        done = [v for v, b in self.completes_after.items() if b <= plan['batch_id']]
        self.c.put('heads', self.key, {'last_plan': plan, 'complete_versions': sorted(done), 'publication_revision': 'r'})

    def publication_revision(self, publications=None):
        return 'r'


class FakeGold:
    def __init__(self, c, log, fail_once=False):
        self.c, self.log, self.fail_once = c, log, fail_once
        self.namespace, self.head_key = 'p5_g_test', 'gold:p5_g_test'

    def run(self, ends, as_of, silver_head, **kwargs):
        if self.fail_once:
            self.fail_once = False
            raise InterruptedError('crash inside the final Gold')
        generation = 'g%d' % (sum(1 for e in self.log if e[0] == 'gold') + 1)
        self.log.append(('gold', generation, tuple(e for e in self.log if e[0] == 'silver')))
        self.c.put('heads', self.head_key, {'generation_id': generation, 'operation_id': generation})
        record = {'id': generation, 'generation_state': 'ACCEPTED', 'plan': {'claim': kwargs.get('claim')}}
        self.c.put('operations', generation, record)
        return record


class FakeFrame:
    class rdd:
        @staticmethod
        def mapPartitions(function):
            return None


class FakeSpark:
    def createDataFrame(self, *args, **kwargs):
        return object()


def pipeline(mode, completes_after, *, fail_once=False):
    p = Pipeline.__new__(Pipeline)
    p.gold_mode = mode
    p.c, p.log = FakeControl(), []
    p.contract = {'query_epoch': K, 'ends': ['2026-12-10T03:45:00+00:00'], 'as_of': '2026-12-10T04:00:00+00:00',
                  'gold_namespace': 'p5_g_test'}
    p.settings = type('S', (), {'namespace': 'p5_s_' + K, 'warehouse': 's3://w', 'control_dsn': '', 'catalog_password': ''})()
    p.batch = {'batch_id': 'p5_b_' + K, 'created_at_utc': '2026-12-10T04:00:00+00:00'}
    p.manifests = {v: {} for v in VERSIONS}
    p.spark = FakeSpark()
    p.silver = FakeSilver(p.c, p.settings.namespace, p.log)
    p.consumer = FakeConsumer(p.c, completes_after)
    p.gold = FakeGold(p.c, p.log, fail_once)
    p.scope_key = 'm06:scope:' + p.gold.namespace
    p.clock = module.utc(p.contract['ends'][0])
    return p


def source_plan(batch_id):
    return {'query_epoch': K, 'batch_id': batch_id, 'offsets': {'start': {'t': {'0': batch_id}}, 'end': {'t': {'0': batch_id + 1}}}}


class EpochGoldTests(unittest.TestCase):
    def setUp(self):
        patcher = patch.object(module, 'replace', lambda settings, **kw: settings)
        patcher.start();self.addCleanup(patcher.stop)
        counter = iter(range(1000))  # the real claim() is unique per plan
        patcher = patch.object(module, 'claim', lambda *a, **k: {'claim': next(counter)})
        patcher.start();self.addCleanup(patcher.stop)

    def run_batches(self, p, n):
        return [p.process(FakeFrame(), source_plan(b)) for b in range(n)]

    def golds(self, p):
        return [e for e in p.log if e[0] == 'gold']

    def test_per_batch_mode_is_unchanged(self):
        p = pipeline('per-batch', {'v1': 0, 'v2': 1, 'v3': 2})
        self.run_batches(p, 3)
        self.assertEqual(len(self.golds(p)), 3)  # a Gold generation after every micro-batch, as before

    def test_epoch_mode_runs_gold_once_after_the_final_silver(self):
        p = pipeline('epoch', {'v1': 0, 'v2': 1, 'v3': 2})
        plans = self.run_batches(p, 3)
        golds = self.golds(p)
        self.assertEqual(len(golds), 1)
        self.assertEqual(golds[0][2], (('silver', 0), ('silver', 1), ('silver', 2)))  # all Silver applied first
        self.assertEqual([x.get('gold') for x in plans[:2]], ['DEFERRED_TO_EPOCH'] * 2)
        self.assertEqual(plans[2]['generation_id'], 'g1')
        self.assertEqual(p.c.get('heads', p.scope_key)['generation_id'], 'g1')
        self.assertEqual(p.epoch_gold(), {'state': 'ACCEPTED', 'silver_complete': True, 'generation_id': 'g1'})
        self.assertFalse([d for d in p.c.rows('dirty') if d.get('state') != 'COMPLETE'])

    def test_no_scope_generation_exists_before_the_epoch_is_complete(self):
        p = pipeline('epoch', {'v1': 0, 'v2': 1, 'v3': 2})
        self.run_batches(p, 2)
        self.assertIsNone(p.c.get('heads', p.scope_key))
        self.assertIsNone(p.c.get('heads', p.gold.head_key))
        self.assertEqual(p.epoch_gold()['state'], 'INCOMPLETE')

    def test_timer_never_computes_gold_over_a_partial_epoch(self):
        p = pipeline('epoch', {'v1': 0, 'v2': 1, 'v3': 2})
        self.run_batches(p, 1)
        self.assertEqual(p.tick('2026-12-10T03:45:00+00:00'), {'state': 'WAITING_FOR_EPOCH_SILVER'})
        self.assertEqual(self.golds(p), [])
        self.run_batches(p, 3)[2]
        self.assertEqual(len(self.golds(p)), 1)
        self.assertEqual(p.tick('2026-12-10T03:45:00+00:00')['state'], 'IDLE')  # complete: nothing to redo
        self.assertEqual(len(self.golds(p)), 1)

    def test_crash_in_the_final_gold_resumes_without_reapplying_silver(self):
        p = pipeline('epoch', {'v1': 0, 'v2': 0, 'v3': 1}, fail_once=True)
        p.process(FakeFrame(), source_plan(0))
        with self.assertRaises(InterruptedError):
            p.process(FakeFrame(), source_plan(1))
        self.assertIsNone(p.c.get('heads', p.scope_key))  # nothing accepted after the crash
        p.process(FakeFrame(), source_plan(1))  # Spark re-delivers the uncommitted final batch
        self.assertEqual([e for e in p.log if e[0] == 'silver'], [('silver', 0), ('silver', 1)])  # Silver once each
        self.assertEqual(len(self.golds(p)), 1)
        self.assertEqual(p.epoch_gold()['state'], 'ACCEPTED')

    def test_incomplete_population_never_gets_gold(self):
        p = pipeline('epoch', {'v1': 0, 'v2': 1})  # v3 never completes (missing records)
        self.run_batches(p, 3)
        self.assertEqual(self.golds(p), [])
        self.assertEqual(p.epoch_gold(), {'state': 'INCOMPLETE', 'silver_complete': False, 'generation_id': None})

    def test_unknown_mode_refused(self):
        with self.assertRaisesRegex(ValueError, 'Unknown Gold mode'):
            Pipeline(None, None, {'artifact': 'x'}, gold_mode='incremental')


class DriverWiringTests(unittest.TestCase):
    def test_deployment_driver_uses_epoch_gold(self):
        import inspect
        from deployment import node
        source = inspect.getsource(node.driver)
        self.assertIn("gold_mode='epoch'", source)
        self.assertIn('available_now=True', source)

    def test_runtime_default_stays_per_batch(self):
        import inspect
        from processing.streaming.runtime import run
        self.assertEqual(inspect.signature(run).parameters['gold_mode'].default, 'per-batch')


if __name__ == '__main__':
    unittest.main()


class RuntimeFailClosedTests(unittest.TestCase):
    """runtime.run(): an epoch-mode drain without an accepted Gold generation must exit non-zero (review gap, 2026-12-10)."""

    def drive(self, state, gold_mode='epoch'):
        import json, tempfile
        from pathlib import Path
        from processing.streaming import runtime
        from storage.manifests import artifact
        d = Path(tempfile.mkdtemp());contract = d / 'contract.json'
        contract.write_text(json.dumps({'schema': 'm06-checkpoint-v1', 'artifact': artifact()[1], 'query_epoch': K,
                                        'silver_namespace': 'p5_s_' + K, 'gold_namespace': 'p5_g_test', 'bootstrap': 'b',
                                        'ends': ['2026-12-10T03:45:00+00:00']}))

        class Query:
            isActive = False
            recentProgress = []
            def exception(self):return None
            def awaitTermination(self, t):pass
            def stop(self):pass

        class FakePipeline:
            def __init__(self, settings, spark, contract, gold_mode):
                self.gold_mode, self.c = gold_mode, type('C', (), {'get': lambda *a: {'state': 'STOPPED'}})()
            def epoch_gold(self):return {'state': state, 'silver_complete': state == 'ACCEPTED', 'generation_id': None}
            def close(self):pass

        class Spark:
            def stop(self):pass

        class Dispatcher:
            events = []
            def __init__(self, initializer=None):pass
            def call(self, f, *a):return f(*a)
            def close(self):pass

        with patch.object(runtime, 'validate_source', lambda *a: None), \
             patch.object(runtime.Settings, 'environment', lambda *a: type('S', (), {})()), \
             patch.object(runtime, 'replace', lambda s, **k: type('S', (), k)()), \
             patch.object(runtime, 'spark_session', lambda *a: Spark()), \
             patch.object(runtime, 'Pipeline', FakePipeline), patch.object(runtime, 'Dispatcher', Dispatcher), \
             patch.object(runtime, 'start', lambda *a, **k: Query()):
            try:
                runtime.run(str(contract), str(d / 'exec'), 'ivy', available_now=True, gold_mode=gold_mode, timer_interval=3600)
                raised = None
            except RuntimeError as exc:
                raised = str(exc)
        record = json.loads(next((d / 'exec' / 'runs').glob('*.json')).read_text())
        return raised, record

    def test_incomplete_epoch_fails_the_run(self):
        raised, record = self.drive('INCOMPLETE')
        self.assertIn('without an accepted Gold generation', raised)
        self.assertEqual(record['exit_status'], 1)
        self.assertEqual(record['epoch_gold']['state'], 'INCOMPLETE')

    def test_accepted_epoch_succeeds(self):
        raised, record = self.drive('ACCEPTED')
        self.assertIsNone(raised)
        self.assertEqual((record['exit_status'], record['gold_mode'], record['epoch_gold']['state']), (0, 'epoch', 'ACCEPTED'))

    def test_per_batch_mode_records_no_epoch_gold(self):
        raised, record = self.drive('INCOMPLETE', gold_mode='per-batch')
        self.assertIsNone(raised)
        self.assertNotIn('epoch_gold', record)
