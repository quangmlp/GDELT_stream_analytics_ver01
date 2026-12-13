"""C2 frozen planner/admission: cumulative successors, refusals and immutability (synthetic inputs)."""
import contextlib
import copy
import io
from pathlib import Path
import tempfile
import unittest

from deployment.planner import admit, digest, new_domain, write_once, DATASETS, FEEDS

K1, K2 = '111111111111', '222222222222'
SLOTS = ['20261209103000', '20261209104500', '20261209110000', '20261209111500']


def world(slots=SLOTS, cursor='20261209113000'):
    sources, eligible = {}, {}
    for s in slots + ['20261209113000']:  # one post-cutoff slot is registered too
        for d in DATASETS:
            for f in FEEDS:
                k = f'{d}/{f}/{s}';v = {'file_version_id': 'v-' + k, 'sha256': 'h-' + k, 'manifest_ref': {'sha256': 'm-' + k}}
                sources[k] = v;eligible[k] = {**v, 'file_id': 'f-' + k}
    supervisor = {'cursor': cursor, 'initial_cursor': slots[0], 'eligible': eligible, 'missing': {}, 'blocked': {}}
    return sources, supervisor


class AdmissionTests(unittest.TestCase):
    def setUp(self):
        self.domain = new_domain('cday', SLOTS[0]);self.sources, self.sup = world()

    def first(self):
        m = admit(self.domain, None, '20261209110000', self.sources, self.sup, key=K1)
        self.domain['epochs'].append({'key': K1, 'epoch_manifest_sha256': digest(m), 'state': 'COMPLETE', 'contract_sha256': 'c1'})
        return m

    def test_first_epoch_admits_complete_population_and_excludes_post_cutoff(self):
        m = self.first()
        self.assertEqual(len(m['admitted']), 12)
        self.assertEqual({a['key'].rsplit('/', 1)[1] for a in m['admitted']}, {SLOTS[0], SLOTS[1]})
        self.assertEqual(m['ends'], ['2026-12-09T11:00:00+00:00'])
        self.assertEqual((m['silver_namespace'], m['batch_id'], m['gold_namespace']), ('p5_s_' + K1, 'p5_b_' + K1, 'p5_g_cday'))
        self.assertIsNone(m['predecessor'])

    def test_successor_is_cumulative_and_bound_to_predecessor(self):
        first = self.first()
        m = admit(self.domain, first, '20261209113000', self.sources, self.sup, key=K2)
        self.assertEqual(len(m['admitted']), 24)
        self.assertTrue({a['file_version_id'] for a in first['admitted']} <= {a['file_version_id'] for a in m['admitted']})
        self.assertEqual(m['ends'], ['2026-12-09T11:00:00+00:00', '2026-12-09T11:30:00+00:00'])
        self.assertEqual(m['predecessor'], {'key': K1, 'epoch_manifest_sha256': digest(first), 'contract_sha256': 'c1'})
        self.assertNotIn('20261209113000', {a['key'].rsplit('/', 1)[1] for a in m['admitted']})  # post-cutoff excluded

    def test_missing_manifests_and_eligibility_mismatch_refuse(self):
        del self.sup['eligible']['gkg/translingual/20261209104500']
        with self.assertRaisesRegex(ValueError, 'Missing manifests.*gkg/translingual/20261209104500'):
            admit(self.domain, None, '20261209110000', self.sources, self.sup, key=K1)
        self.sources, self.sup = world();self.sources['events/main/20261209103000']['sha256'] = 'other'
        with self.assertRaisesRegex(ValueError, 'differs from Bronze'):
            admit(self.domain, None, '20261209110000', self.sources, self.sup, key=K1)

    def test_recorded_missing_is_carried_not_manufactured(self):
        k = 'gkg/translingual/20261209104500';self.sup['missing'][k] = {'source': {}};del self.sup['eligible'][k]
        m = admit(self.domain, None, '20261209110000', self.sources, self.sup, key=K1)
        self.assertEqual(m['missing'], [k]);self.assertEqual(len(m['admitted']), 11)

    def test_unresolved_work_refuses(self):
        cases = []
        s = copy.deepcopy(self.sup);s['cursor'] = '20261209104500';cases.append((s, 'not settled'))
        s = copy.deepcopy(self.sup);s['blocked']['events/main/20261209103000'] = {'kind': 'X'};cases.append((s, 'blocked sources'))
        s = copy.deepcopy(self.sup);s['initial_cursor'] = '20261209104500';cases.append((s, 'starts after the domain start'))
        for sup, message in cases:
            with self.subTest(message=message), self.assertRaisesRegex(ValueError, message):
                admit(self.domain, None, '20261209110000', self.sources, sup, key=K1)
        first = self.first();self.domain['epochs'][-1]['state'] = 'PREPARED'
        with self.assertRaisesRegex(ValueError, 'predecessor epoch .* is PREPARED'):
            admit(self.domain, first, '20261209113000', self.sources, self.sup, key=K2)

    def test_reused_bindings_refuse(self):
        first = self.first()
        with self.assertRaisesRegex(ValueError, 'Binding reused: epoch key'):
            admit(self.domain, first, '20261209113000', self.sources, self.sup, key=K1)
        with self.assertRaisesRegex(ValueError, 'Binding reused: p5_b_' + K2):
            admit(self.domain, first, '20261209113000', self.sources, self.sup, key=K2, existing={'p5_b_' + K2})

    def test_mismatched_predecessor_refuses(self):
        first = self.first()
        tampered = copy.deepcopy(first);tampered['admitted'].pop()
        with self.assertRaisesRegex(ValueError, 'Mismatched predecessor: the epoch manifest'):
            admit(self.domain, tampered, '20261209113000', self.sources, self.sup, key=K2)
        with self.assertRaisesRegex(ValueError, 'Mismatched predecessor: the domain has no epochs'):
            admit(new_domain('cday', SLOTS[0]), first, '20261209113000', self.sources, self.sup, key=K2)
        with self.assertRaisesRegex(ValueError, 'Cutoff must advance'):
            admit(self.domain, first, '20261209110000', self.sources, self.sup, key=K2)
        changed = 'events/main/20261209103000'
        self.sources[changed] = {**self.sources[changed], 'file_version_id': 'v-new', 'sha256': 'h-new'}
        self.sup['eligible'][changed] = {**self.sup['eligible'][changed], 'file_version_id': 'v-new', 'sha256': 'h-new'}
        with self.assertRaisesRegex(ValueError, 'Missing dependencies: predecessor version changed'):
            admit(self.domain, first, '20261209113000', self.sources, self.sup, key=K2)

    def test_epoch_manifest_is_immutable(self):
        with tempfile.TemporaryDirectory() as t:
            path = Path(t) / 'epochs' / K1 / 'epoch.json'
            write_once(path, {'a': 1})
            with self.assertRaises(FileExistsError):
                write_once(path, {'a': 2})


if __name__ == '__main__':
    unittest.main()


class PrepareBindingTests(unittest.TestCase):
    def test_prepare_epoch_subcommand_dispatches_with_options(self):
        import os
        from unittest.mock import patch
        from deployment import node
        seen = []
        with patch.object(node, 'load', return_value={'application_artifact': 'a'}), patch.object(node, 'configure', return_value='d'), \
                patch('deployment.runtime.verify', return_value={'processing_artifact': 'a'}), \
                patch('deployment.planner.prepare_epoch', side_effect=lambda c, d, t, create_start=None, max_offsets=None: seen.append((d, t, create_start))), \
                patch.dict(os.environ, {'GDELT_CONFIG': '/dev/null'}):
            self.assertEqual(node.main(['prepare', 'epoch', '--domain', 'cday', '--cutoff', '20261209110000', '--create-start', '20261209103000']), 0)
            self.assertEqual(node.main(['prepare', 'epoch', '--domain', 'cday', '--cutoff', '20261209113000']), 0)
        self.assertEqual(seen, [('cday', '20261209110000', '20261209103000'), ('cday', '20261209113000', None)])


class BatchSizingTests(unittest.TestCase):
    """C3: a frozen epoch is consumed in as few micro-batches as the bound allows."""
    def test_default_is_the_bound_not_the_record_count(self):
        from deployment.planner import frozen_max_offsets, FROZEN_EPOCH_MAX_OFFSETS
        # Records and offsets are different units: the default never shrinks to the accepted count (cap == range
        # leaves floor() remainders for an extra micro-batch); epochs below the bound still run in one batch.
        self.assertEqual(frozen_max_offsets(), FROZEN_EPOCH_MAX_OFFSETS)
        self.assertEqual(frozen_max_offsets(None), 50000)

    def test_operator_override_is_preserved_bounded_and_positive(self):
        from deployment.planner import frozen_max_offsets, MAX_FROZEN_EPOCH_OFFSETS
        self.assertEqual(frozen_max_offsets(120000), 120000)   # 99,881 accepted records: preserved, not clamped
        self.assertEqual(frozen_max_offsets(2000), 2000)       # smaller than the admitted range: preserved
        self.assertEqual(frozen_max_offsets(MAX_FROZEN_EPOCH_OFFSETS), MAX_FROZEN_EPOCH_OFFSETS)
        for bad in (0, -1, True, False, 1.5, '120000', MAX_FROZEN_EPOCH_OFFSETS + 1):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                frozen_max_offsets(bad)

    def test_prepare_epoch_passes_override_from_cli(self):
        import os
        from unittest.mock import patch
        from deployment import node
        seen = []
        with patch.object(node, 'load', return_value={'application_artifact': 'a'}), patch.object(node, 'configure', return_value='d'), \
                patch('deployment.runtime.verify', return_value={'processing_artifact': 'a'}), \
                patch('deployment.planner.prepare_epoch', side_effect=lambda c, d, t, create_start=None, max_offsets=None: seen.append(max_offsets)), \
                patch.dict(os.environ, {'GDELT_CONFIG': '/dev/null'}):
            node.main(['prepare', 'epoch', '--domain', 'cday', '--cutoff', '20261209113000', '--max-offsets', '5000'])
            node.main(['prepare', 'epoch', '--domain', 'cday', '--cutoff', '20261209113000'])
        self.assertEqual(seen, [5000, None])


# Spark KafkaMicroBatchStream.rateLimit: prorate the limit per partition, floor (ceil below 1), cap at the end.
def spark_rate_limit(limit, start, end):
    import math
    sizes = {k: end[k] - start[k] for k in start if end[k] - start[k] > 0}
    total = float(sum(sizes.values()))
    out = dict(end)
    for k, size in sizes.items():
        prorate = limit * (size / total)
        out[k] = min(end[k], start[k] + (math.ceil(prorate) if prorate < 1 else math.floor(prorate)))
    return out


def micro_batches(limit, start, end):
    batches, cur = [], dict(start)
    while any(cur[k] < end[k] for k in cur):
        nxt = spark_rate_limit(limit, cur, end)
        assert all(cur[k] <= nxt[k] <= end[k] for k in cur)   # never outside the frozen range
        batches.append(sum(nxt[k] - cur[k] for k in cur));cur = nxt
    return batches


# smob (94ce02b3af38) admitted range sizes per partition: 99,881 offsets == 99,881 accepted records (EXCLUSIVE).
SMOB = {'events:0': 6519, 'events:1': 6603, 'events:2': 6463, 'gkg:0': 12927, 'gkg:1': 12815, 'gkg:2': 12673,
        'mentions:0': 13766, 'mentions:1': 14060, 'mentions:2': 14055}


class FrozenRangeBatchingTests(unittest.TestCase):
    """The cap only splits the frozen range [initial, end) into micro-batches; it never moves the range."""
    def setUp(self):
        self.start = {k: 1000 * i for i, k in enumerate(SMOB)};self.end = {k: self.start[k] + v for k, v in SMOB.items()}

    def test_cap_equal_to_range_leaves_a_one_offset_batch_on_live_ranges(self):
        # Reproduces the live smob run: cap 99,881 -> 99,880 + 1 (events:2 floored).
        self.assertEqual(micro_batches(99881, self.start, self.end), [99880, 1])
        self.assertEqual(micro_batches(50000, self.start, self.end), [49997, 49884])   # smoa / livea e2

    def test_cap_above_range_consumes_it_in_one_batch(self):
        for cap in (99882, 99890, 120000):
            with self.subTest(cap=cap):
                self.assertEqual(micro_batches(cap, self.start, self.end), [99881])

    def test_smaller_cap_covers_exactly_the_range_in_several_batches(self):
        for cap in (2000, 7, 50000):
            with self.subTest(cap=cap):
                batches = micro_batches(cap, self.start, self.end)
                self.assertEqual(sum(batches), sum(SMOB.values()))
                # Spark gives every non-empty partition at least one offset, so a batch may reach the partition count.
                self.assertTrue(all(b <= max(cap, len(SMOB)) for b in batches))

    def test_many_partitions_with_uneven_sizes(self):
        start = {f't:{i}': 0 for i in range(9)};end = {f't:{i}': 1 + 7919 * i % 104729 for i in range(9)}
        total = sum(end.values())
        self.assertEqual(sum(micro_batches(total, start, end)), total)
        self.assertEqual(micro_batches(total + 1, start, end), [total])


class FrozenContractCapTests(unittest.TestCase):
    """publish_epoch freezes the requested cap; the admitted range and exclusivity are unchanged by it."""
    C = {'namespace': 'ns', 'cluster_dns': 'cluster.local', 'topic_prefix': 'gp', 'kafka_cluster_id': 'kc',
         'topic_partitions': 3, 'application_artifact': 'art'}

    def run_publish(self, max_offsets, *, extra_offsets=0):
        from unittest import mock
        from deployment import planner
        topics = ['gp.events', 'gp.gkg', 'gp.mentions']
        start = {t: {str(p): 100 * p for p in range(3)} for t in topics}
        sizes = {f'gp.{k.split(":")[0]}:{k.split(":")[1]}': v for k, v in SMOB.items()}
        end = {t: {p: start[t][p] + sizes[f'{t}:{p}'] for p in start[t]} for t in topics}
        if extra_offsets:end['gp.events']['2'] += extra_offsets   # a foreign/duplicate record inside the range
        pubs = [{'id': f'pub-{k}', 'source_version': f'v-{k}', 'bound': {'counts': {'accepted': n}},
                 'barriers': {k: end[k.rsplit(':', 1)[0]][k.rsplit(':', 1)[1]] - (extra_offsets if k == 'gp.events:2' else 0)},
                 'first_offsets': {k: start[k.rsplit(':', 1)[0]][k.rsplit(':', 1)[1]]}} for k, n in sizes.items()]
        selected = [{'file_version_id': p['source_version']} for p in pubs];it = iter(pubs)
        dest = {'cluster_id': 'kc', 'epoch': 'e', 'topics': {t: {'id': 'id-' + t, 'partitions': [0, 1, 2]} for t in topics}}
        manifest = {'key': 'k1', 'domain': 'smoc', 'cutoff': '20261210160000', 'batch_id': 'p5_b_k1',
                    'admitted': [{'file_version_id': p['source_version']} for p in pubs],
                    'silver_namespace': 'p5_s_k1', 'gold_namespace': 'p5_g_smoc', 'ends': ['2026-12-10T16:00:00+00:00']}
        bronze = mock.Mock();bronze.freeze.return_value = {'id': 'p5_b_k1'}
        directory = Path(tempfile.mkdtemp()) / 'prepared'
        with mock.patch('confluent_kafka.admin.AdminClient'), mock.patch('ingestion.publisher.kafka.KafkaPublisher'), \
                mock.patch('ingestion.publisher.security.client_config'), \
                mock.patch('processing.evidence.snapshot', return_value='snapshot'), \
                mock.patch('serving.real.provisioned_topics', return_value=topics), \
                mock.patch('serving.real.end_offsets', side_effect=[start, end]), \
                mock.patch('storage.manifests.artifact', return_value=('rev', 'art')), \
                mock.patch('storage.publication.destination', return_value=dest), \
                mock.patch('storage.publication.publish', side_effect=lambda *a, **k: next(it)), \
                mock.patch('deployment.planner.now', return_value='2026-12-11T00:00:00+00:00'), \
                contextlib.redirect_stdout(io.StringIO()):
            result = planner.publish_epoch(self.C, manifest, selected, bronze, directory, max_offsets=max_offsets)
        import json
        return result, json.loads((directory / 'contract.json').read_text()), json.loads((directory / 'input.json').read_text()), start, end

    def test_requested_cap_is_frozen_and_range_unchanged(self):
        result, contract, inp, start, end = self.run_publish(120000)
        self.assertEqual((result['accepted'], result['offset_distance'], result['max_offsets']), (99881, 99881, 120000))
        self.assertEqual(contract['max_offsets'], 120000)
        self.assertEqual(contract['initial_offsets'], start)
        self.assertEqual(inp['offsets'], {'start_inclusive': start, 'end_exclusive': end})
        self.assertEqual(inp['exclusivity']['result'], 'EXCLUSIVE')

    def test_cap_does_not_change_admission_identity_or_boundaries(self):
        a = self.run_publish(120000);b = self.run_publish(2000);d = self.run_publish(None)
        strip = lambda c: {k: v for k, v in c.items() if k not in ('max_offsets', 'source_artifact')}
        self.assertEqual(strip(a[1]), strip(b[1]));self.assertEqual(strip(a[1]), strip(d[1]))
        self.assertEqual((a[1]['max_offsets'], b[1]['max_offsets'], d[1]['max_offsets']), (120000, 2000, 50000))
        for x in (b, d):self.assertEqual(a[2]['offsets'], x[2]['offsets'])

    def test_contract_serialization_is_reproducible(self):
        import json
        first, second = self.run_publish(120000)[1], self.run_publish(120000)[1]
        drop = lambda c: {k: v for k, v in c.items() if k != 'source_artifact'}
        self.assertEqual(json.dumps(drop(first), sort_keys=True), json.dumps(drop(second), sort_keys=True))
        self.assertIsInstance(first['max_offsets'], int)

    def test_offset_distance_greater_than_accepted_is_refused_whatever_the_cap(self):
        for cap in (120000, None):
            with self.subTest(cap=cap), self.assertRaisesRegex(ValueError, 'not usable'):
                self.run_publish(cap, extra_offsets=1)

    def test_invalid_cap_is_refused_before_publication(self):
        from unittest import mock
        from deployment import planner
        for bad in (0, 200001, True):
            directory = Path(tempfile.mkdtemp()) / 'p'
            with self.subTest(bad=bad), mock.patch('confluent_kafka.admin.AdminClient') as admin, \
                    mock.patch('storage.publication.publish') as publish, self.assertRaises(ValueError):
                planner.publish_epoch(self.C, {'key': 'k', 'domain': 'd', 'cutoff': 'c', 'batch_id': 'b', 'admitted': []}, [],
                                      mock.Mock(), directory, max_offsets=bad)
            admin.assert_not_called();publish.assert_not_called();self.assertFalse(directory.exists())
            with self.subTest(prepare=bad), mock.patch('storage.local.locked') as lock, self.assertRaises(ValueError):
                planner.prepare_epoch(self.C, 'd', '20261210160000', base=Path(tempfile.mkdtemp()), max_offsets=bad)
            lock.assert_not_called()


class FrozenContractValidationTests(unittest.TestCase):
    def test_stage_contract_refuses_unsafe_frozen_cap(self):
        from deployment.contract import validate
        base = {'schema': 'm06-checkpoint-v1', 'artifact': 'art', 'batch_id': 'b', 'query_epoch': 'k',
                'bootstrap': 'kafka.ns.svc.cluster.local:9093', 'cluster_id': 'kc', 'silver_namespace': 'p5_s_k',
                'gold_namespace': 'p5_g_d', 'publications': {}, 'ends': ['2026-12-10T16:00:00+00:00'],
                'as_of': '2026-12-10T16:00:00+00:00',
                'destination': {'cluster_id': 'kc', 'epoch': 'e', 'topics': {'gp.events': {'id': 'i', 'partitions': [0, 1, 2]}}},
                'initial_offsets': {'gp.events': {'0': 0, '1': 0, '2': 0}}}
        for ok in (None, 1, 50000, 120000, 200000):
            with self.subTest(ok=ok):
                validate(FrozenContractCapTests.C, base if ok is None else {**base, 'max_offsets': ok})
        for bad in (0, 200001, True, '120000', 1.5):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                validate(FrozenContractCapTests.C, {**base, 'max_offsets': bad})


class FrozenCapReplayTests(unittest.TestCase):
    """Recovery replays the original frozen contract: same cap, same initial offsets, checkpoint-derived ranges."""
    contract = {'query_epoch': 'k1', 'initial_offsets': {'gp.events': {'0': 10, '1': 20}}, 'max_offsets': 120000}

    def test_checkpoint_binding_refuses_a_different_cap_or_range(self):
        from processing.streaming.checkpoints import bind
        root = Path(tempfile.mkdtemp()) / 'checkpoint'
        bind(root, self.contract)
        bind(root, dict(self.contract))   # identical frozen contract: replay allowed
        for changed in ({**self.contract, 'max_offsets': 50000},
                        {**self.contract, 'initial_offsets': {'gp.events': {'0': 11, '1': 20}}}):
            with self.subTest(changed=changed), self.assertRaisesRegex(ValueError, 'Incompatible checkpoint reuse'):
                bind(root, changed)

    def test_replayed_batch_ranges_come_from_the_checkpoint_not_the_cap(self):
        from processing.streaming.checkpoints import boundary
        root = Path(tempfile.mkdtemp());(root / 'offsets').mkdir()
        ends = [{'gp.events': {'0': 15, '1': 26}}, {'gp.events': {'0': 16, '1': 26}}]   # 99,880 + 1 pattern, small
        for i, end in enumerate(ends):
            (root / 'offsets' / str(i)).write_text('v1\n{}\n' + __import__('json').dumps(end))
        self.assertEqual(boundary(root, 0, self.contract['initial_offsets']),
                         {'start': self.contract['initial_offsets'], 'end': ends[0]})
        self.assertEqual(boundary(root, 1, self.contract['initial_offsets']), {'start': ends[0], 'end': ends[1]})

    def test_reader_starts_at_frozen_initial_offsets_with_frozen_cap(self):
        import json
        from unittest import mock
        from processing.streaming import job
        options = {}

        class Reader:
            def format(self, *_):return self
            def option(self, k, v):options[k] = v;return self
            def options(self, **kw):return self
            def load(self):
                w = mock.Mock();w.foreachBatch.return_value = w;w.option.return_value = w;w.trigger.return_value = w
                return mock.Mock(writeStream=w)
        spark = mock.Mock(readStream=Reader())
        root = Path(tempfile.mkdtemp()) / 'checkpoint'
        with mock.patch('ingestion.publisher.security.Security') as security:
            security.environment.return_value.spark.return_value = {}
            job.start(spark, 'b:9093', root, self.contract, lambda *a: None,
                      max_offsets=self.contract['max_offsets'], available_now=True)
        self.assertEqual(json.loads(options['startingOffsets']), self.contract['initial_offsets'])
        self.assertEqual(options['maxOffsetsPerTrigger'], 120000)
        self.assertEqual(options['failOnDataLoss'], 'true')
