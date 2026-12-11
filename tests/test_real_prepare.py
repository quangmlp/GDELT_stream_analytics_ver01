"""B1 deployment preparation: offsets, provisioned topics, epoch lifecycle and contract.

Synthetic Kafka/SQL/S3 doubles only, except the opt-in native broker class.
"""
import hashlib
import io
import json
import os
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch
import uuid

from serving import real
from test_deployment_foundation import configuration


class FakeFuture:
    def __init__(self, value):
        self.value = value

    def result(self, timeout=None):
        return self.value


class FakeAdmin:
    """Broker double: provisioned topics only; create_topics deliberately absent."""

    def __init__(self, c, partitions=None, offsets=None, cluster=None):
        n = c['topic_partitions'] if partitions is None else partitions
        self.cluster = c['kafka_cluster_id'] if cluster is None else cluster
        self.topics = {c['topic_prefix'] + '.' + d: SimpleNamespace(partitions={p: None for p in range(n)}, error=None)
                       for d in real.DATASETS}
        self.offsets = offsets if offsets is not None else {(t, p): 7 for t in self.topics for p in range(n)}
        self.requests = []

    def list_topics(self, timeout=None):
        return SimpleNamespace(cluster_id=self.cluster, topics=self.topics)

    def list_offsets(self, requests, request_timeout=None):
        self.requests.append(dict(requests))
        return {tp: FakeFuture(SimpleNamespace(offset=self.offsets[(tp.topic, tp.partition)])) for tp in requests}


def publication(key, accepted, placements):
    """placements: {(topic, partition): [offsets]} acknowledged for this publication."""
    barriers = {f'{t}:{p}': max(o) + 1 for (t, p), o in placements.items()}
    first = {f'{t}:{p}': min(o) for (t, p), o in placements.items()}
    return {'id': key, 'source_version': key, 'bound': {'counts': {'accepted': accepted}},
            'barriers': barriers, 'first_offsets': first}


class OffsetTests(unittest.TestCase):
    def setUp(self):
        self.c = configuration()
        self.topics = [self.c['topic_prefix'] + '.' + d for d in real.DATASETS]

    def test_latest_offsets_cover_every_partition_including_empty_ones(self):
        from confluent_kafka.admin import OffsetSpec
        admin = FakeAdmin(self.c, offsets={(t, p): (p * 10 if t.endswith('events') else 0)
                                           for t in self.topics for p in range(3)})
        start = real.end_offsets(admin, self.topics, 3)
        self.assertEqual(set(start), set(self.topics))
        self.assertTrue(all(set(v) == {'0', '1', '2'} for v in start.values()))
        self.assertEqual(start[self.topics[0]], {'0': 0, '1': 10, '2': 20})
        self.assertEqual(start[self.topics[1]], {'0': 0, '1': 0, '2': 0})  # empty partitions are not omitted
        specs = list(admin.requests[0].values())
        self.assertTrue(all(type(s) is type(OffsetSpec.latest()) for s in specs))
        self.assertTrue(all(repr(s) == repr(OffsetSpec.latest()) for s in specs))

    def test_provisioned_topics_never_create_and_reject_drift(self):
        self.assertEqual(real.provisioned_topics(FakeAdmin(self.c), self.c), self.topics)
        with self.assertRaisesRegex(ValueError, 'cluster identity'):
            real.provisioned_topics(FakeAdmin(self.c, cluster='other-cluster-id-000000'), self.c)
        with self.assertRaisesRegex(ValueError, 'partition inventory differs'):
            real.provisioned_topics(FakeAdmin(self.c, partitions=2), self.c)
        admin = FakeAdmin(self.c);admin.topics.pop(self.topics[2])
        with self.assertRaisesRegex(ValueError, 'initializer owns topic creation'):
            real.provisioned_topics(admin, self.c)
        self.assertFalse(hasattr(admin, 'create_topics'))

    def test_exclusive_range_accepts_only_exactly_this_epochs_records(self):
        t = self.topics[0]
        start = {x: {'0': 5, '1': 0, '2': 0} for x in self.topics}
        end = {x: dict(v) for x, v in start.items()};end[t] = {'0': 8, '1': 1, '2': 0}
        pubs = [publication('a', 3, {(t, 0): [5, 6]} | {(t, 1): [0]}),
                publication('b', 1, {(t, 0): [7]})]
        self.assertEqual(real.exclusive_range(start, end, pubs)['result'], 'EXCLUSIVE')
        foreign = {x: dict(v) for x, v in end.items()};foreign[t]['2'] = 1  # someone else's record
        with self.assertRaisesRegex(ValueError, 'another producer or a duplicate send'):
            real.exclusive_range(start, foreign, pubs)
        duplicate = [publication('a', 2, {(t, 0): [5, 6]} | {(t, 1): [0]}), pubs[1]]  # one record sent twice
        with self.assertRaisesRegex(ValueError, 'another producer or a duplicate send'):
            real.exclusive_range(start, end, duplicate)
        early = [publication('a', 3, {(t, 0): [4, 6]} | {(t, 1): [0]}), pubs[1]]  # acknowledged before capture
        with self.assertRaisesRegex(ValueError, 'outside the frozen range'):
            real.exclusive_range(start, end, early)
        regressed = {x: dict(v) for x, v in end.items()};regressed[self.topics[1]]['0'] = -1
        with self.assertRaisesRegex(ValueError, 'regression|another producer'):
            real.exclusive_range(start, regressed, pubs)


class LifecycleTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name) / 'prepared'
        self.c = configuration()

    def states(self):
        return {p.parent.name: json.loads(p.read_text())['state'] for p in self.root.glob('*/state.json')}

    def test_failure_blocks_until_explicit_supersede_and_never_resumes(self):
        with patch.object(real, '_prepare_deployment', side_effect=RuntimeError('broker lost mid-publication')):
            with self.assertRaises(RuntimeError):
                real.prepare_deployment(self.c, '20261106001500', self.root)
        (failed, state), = self.states().items()
        self.assertEqual(state, 'FAILED')
        with patch.object(real, '_prepare_deployment') as inner:
            with self.assertRaisesRegex(ValueError, f'--supersede {failed}'):
                real.prepare_deployment(self.c, '20261106001500', self.root)
            inner.assert_not_called()
            with self.assertRaisesRegex(ValueError, 'Unknown epoch'):
                real.prepare_deployment(self.c, '20261106001500', self.root, supersede='0' * 12)
        with patch.object(real, '_prepare_deployment', return_value={'key': 'new'}) as inner:
            real.prepare_deployment(self.c, '20261106001500', self.root, supersede=failed)
        states = self.states()
        self.assertEqual(states[failed], 'ABANDONED')
        new = next(k for k in states if k != failed)
        self.assertNotEqual(new, failed)  # a retry is a NEW epoch with fresh offsets, never a resume
        self.assertEqual(inner.call_args.args[3], new)
        abandoned = json.loads((self.root / failed / 'state.json').read_text())
        self.assertEqual(abandoned['previous_state'], 'FAILED')

    def test_interrupted_preparing_state_also_blocks(self):
        (self.root / 'aaaaaaaaaaaa').mkdir(parents=True)
        (self.root / 'aaaaaaaaaaaa/state.json').write_text(json.dumps({'state': 'PUBLISHING'}))
        with self.assertRaisesRegex(ValueError, 'is PUBLISHING'):
            real.prepare_deployment(self.c, '20261106001500', self.root)

    def test_concurrent_preparation_is_refused(self):
        from storage.local import locked
        with locked(self.root):
            with self.assertRaises(BlockingIOError):
                real.prepare_deployment(self.c, '20261106001500', self.root)


class FullPreparationTests(unittest.TestCase):
    """The real _prepare_deployment control flow against doubles and the deployment validator."""

    def test_contract_uses_deployment_binding_and_pre_send_offsets(self):
        from deployment.contract import validate
        from deployment.__main__ import contract_from_logs
        from deployment.node import prepared_contract
        c = configuration();n = c['topic_partitions']
        topics = [c['topic_prefix'] + '.' + d for d in real.DATASETS]
        admin = FakeAdmin(c, offsets={(t, p): 40 + p for t in topics for p in range(n)})
        selected = [{'file_version_id': f'v-{d}-{f}', 'dataset': d, 'feed': f} for d in real.DATASETS for f in ('main', 'translingual')]
        dest = {'epoch': None, 'cluster_id': c['kafka_cluster_id'],
                'topics': {t: {'id': 'id-' + t, 'partitions': list(range(n))} for t in topics}}
        events = []

        def fake_publish(bronze, version, producer, epoch, incarnation=None):
            events.append(('publish', version))
            t = topics[0]
            offset = admin.offsets[(t, 0)];admin.offsets[(t, 0)] += 1
            return publication('pub-' + version, 1, {(t, 0): [offset]}) | {'source_version': version}

        def capture(*a, **k):
            events.append(('offsets',))
            return real.end_offsets.__wrapped__(*a, **k) if hasattr(real.end_offsets, '__wrapped__') else original(*a, **k)
        original = real.end_offsets
        bootstraps = []
        with tempfile.TemporaryDirectory() as tmp, \
                patch('confluent_kafka.admin.AdminClient', side_effect=lambda config: bootstraps.append(config['bootstrap.servers']) or admin), \
                patch.object(real, 'StorageSettings', SimpleNamespace(environment=lambda role: SimpleNamespace(control_dsn='x'))), \
                patch.object(real, 'Control', lambda dsn: SimpleNamespace(close=lambda: None)), \
                patch.object(real, 'Objects', lambda *a, **k: None), \
                patch.object(real, 'Bronze', lambda *a: SimpleNamespace(freeze=lambda bid, versions, r, d: {'id': bid, 'versions': versions})), \
                patch.object(real, 'select_slot', return_value=selected), \
                patch.object(real, 'KafkaPublisher', lambda settings: SimpleNamespace(close=lambda: None, settings=settings)), \
                patch.object(real, 'destination', side_effect=lambda p, key: dict(dest, epoch=key)), \
                patch.object(real, 'publish', side_effect=fake_publish), \
                patch.object(real, 'end_offsets', side_effect=capture), \
                patch.object(real, 'artifact', return_value=('r' * 40, c['application_artifact'])), \
                patch.object(real, 'snapshot', side_effect=lambda d: d), \
                patch('sys.stdout', new_callable=io.StringIO) as out:
            result = real.prepare_deployment(c, '20261106001500', Path(tmp) / 'prepared', validate=lambda v: validate(c, v))
            directory = result['directory']
            contract = json.loads((directory / 'contract.json').read_text())
            # Bootstrap, topics and partitions come from deployment configuration.
            self.assertEqual(set(bootstraps), {f'kafka.{c["namespace"]}.svc.{c["cluster_dns"]}:9093'})
            self.assertEqual(contract['bootstrap'], bootstraps[0])
            self.assertEqual(set(contract['initial_offsets']), set(topics))
            self.assertTrue(all(set(v) == {str(p) for p in range(n)} for v in contract['initial_offsets'].values()))
            self.assertEqual(contract['initial_offsets'][topics[0]]['0'], 40)  # captured BEFORE the first send
            self.assertEqual(events[0], ('offsets',))
            self.assertEqual(events[1][0], 'publish')
            self.assertEqual(events[-1], ('offsets',))
            self.assertEqual(contract['source_artifact'], str(directory / 'artifacts'))
            state = json.loads((directory / 'state.json').read_text())
            self.assertEqual(state['state'], 'COMPLETE')
            evidence = json.loads((directory / 'input.json').read_text())
            self.assertEqual(evidence['exclusivity']['result'], 'EXCLUSIVE')
            self.assertEqual(evidence['offsets']['end_exclusive'][topics[0]]['0'], 46)
            checksums = json.loads((directory / 'checksums.json').read_text())
            self.assertEqual(checksums['contract.json'], hashlib.sha256((directory / 'contract.json').read_bytes()).hexdigest())
            # Operator path: log line -> exact bytes -> staged contract binding.
            target = Path(tmp) / 'contract.json'
            extracted = contract_from_logs(c, out.getvalue(), target)
            self.assertEqual(extracted['contract_sha256'], checksums['contract.json'])
            self.assertEqual(target.read_bytes(), (directory / 'contract.json').read_bytes())
            self.assertEqual(prepared_contract(target.read_bytes(), contract, Path(tmp) / 'prepared'), directory)
            with self.assertRaises(FileExistsError):
                contract_from_logs(c, out.getvalue(), target)
            with self.assertRaisesRegex(ValueError, 'bytes differ'):
                prepared_contract(target.read_bytes() + b' ', contract, Path(tmp) / 'prepared')
            self.assertNotIn('password', out.getvalue().lower())
            # In-container staging path with the real lock (a str lock root failed on GKE, 2026-12-08).
            from deployment.node import stage_contract
            work = Path(tmp) / 'work'
            work.mkdir()
            (work / 'prepared').symlink_to(Path(tmp) / 'prepared')
            staged = stage_contract(c, target, work)
            self.assertEqual(staged['staged_sha256'], checksums['contract.json'])
            self.assertEqual((work / 'contract.json').read_bytes(), target.read_bytes())
            self.assertTrue((work / 'staging-lock').is_dir())
            self.assertEqual(stage_contract(c, target, work), staged)  # identical bytes: accepted, unchanged
            altered = Path(tmp) / 'altered.json'
            altered.write_bytes(target.read_bytes() + b' ')
            with self.assertRaisesRegex(ValueError, 'bytes differ'):
                stage_contract(c, altered, work)
            self.assertEqual((work / 'contract.json').read_bytes(), target.read_bytes())

    def test_log_extraction_rejects_tampered_digest(self):
        from deployment.__main__ import contract_from_logs
        line = json.dumps({'prepared_epoch': 'k', 'contract_sha256': '0' * 64, 'contract_json': '{"query_epoch":"k"}\n'})
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaisesRegex(ValueError, 'digest mismatch'):
                contract_from_logs(configuration(), 'noise\n' + line, Path(tmp) / 'c.json')
            self.assertFalse((Path(tmp) / 'c.json').exists())

    def test_uncompleted_epoch_cannot_be_staged(self):
        from deployment.node import prepared_contract
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / 'k').mkdir()
            (Path(tmp) / 'k/state.json').write_text(json.dumps({'state': 'PUBLISHING'}))
            (Path(tmp) / 'k/contract.json').write_text('{}')
            with self.assertRaisesRegex(ValueError, 'COMPLETE prepared epoch'):
                prepared_contract(b'{}', {'query_epoch': 'k'}, tmp)


@unittest.skipUnless(os.environ.get('RUN_B1_KAFKA') == '1', 'Opt-in native broker check of B1 offset semantics')
class NativeOffsetTests(unittest.TestCase):
    """Real broker: latest-offset capture, acknowledged placement and foreign-record detection."""

    def test_native_capture_exclusivity_and_foreign_record_detection(self):
        from confluent_kafka.admin import AdminClient, NewTopic
        from ingestion.publisher.kafka import KafkaPublisher, KafkaSettings
        bootstrap = os.environ['KAFKA_BOOTSTRAP_SERVERS'];prefix = 'b1-offsets-' + uuid.uuid4().hex[:10]
        topics = [prefix + '.' + d for d in real.DATASETS]
        admin = AdminClient({'bootstrap.servers': bootstrap})
        for f in admin.create_topics([NewTopic(t, 3, 1) for t in topics]).values():
            f.result(30)  # test fixture setup only; the deployment path never creates topics
        publisher = KafkaPublisher(KafkaSettings(bootstrap_servers=bootstrap, topic_prefix=prefix))
        try:
            def send(rows):
                receipts = publisher.publish_batch([(topics[0], f'k{n}'.encode(), b'v', n + 1) for n in rows])
                self.assertTrue(all(r['error'] is None for r in receipts))
                return receipts
            send(range(4))  # pre-existing history: must stay outside the frozen range
            start = real.end_offsets(admin, topics, 3)
            self.assertEqual(sum(start[topics[0]].values()), 4)
            self.assertTrue(all(set(v) == {'0', '1', '2'} for v in start.values()))
            receipts = send(range(10, 16))
            placements = {}
            for r in receipts:
                placements.setdefault((r['topic'], r['partition']), []).append(r['offset'])
            ours = publication('native', len(receipts), placements)
            end = real.end_offsets(admin, topics, 3)
            self.assertEqual(real.exclusive_range(start, end, [ours])['records_in_range'], 6)
            send([99])  # a foreign producer interleaves before the end capture
            with self.assertRaisesRegex(ValueError, 'another producer'):
                real.exclusive_range(start, real.end_offsets(admin, topics, 3), [ours])
        finally:
            publisher.close()


if __name__ == '__main__':
    unittest.main()
