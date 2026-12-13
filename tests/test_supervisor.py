"""C1 supervised acquisition: cursor, lookback, backlog, backoff, conflicts and safe stop (synthetic sources)."""
from datetime import datetime, timedelta, timezone
import fcntl
import json
from pathlib import Path
import tempfile
import unittest

from deployment.supervisor import Supervisor, key

T0 = datetime(2026, 12, 9, 12, 0, tzinfo=timezone.utc)


def source(slot, dataset='events', feed='main'):
    return {'dataset': dataset, 'feed': feed, 'slot': slot}


class World:
    """Fake GDELT + Bronze: per-slot statuses, promotion rows, conflicts and failures."""
    def __init__(self):
        self.now = T0
        self.status = {}          # key -> acquisition status
        self.promote_error = {}   # key -> exception
        self.registered = {}      # key -> registered row (immutable once registered)
        self.versions = {}        # file_id -> versions
        self.discovery_error = None
        self.promotions = []

    def acquire(self, start, end):
        if self.discovery_error:
            return {'run_id': 'r', 'discovery_complete': False, 'discovery_error': self.discovery_error, 'items': []}
        items, slot = [], start
        while slot < end:
            s = source(slot.strftime('%Y%m%d%H%M%S'))
            items.append({'source': s, 'status': self.status.get(key(s), 'archived')})
            slot += timedelta(minutes=15)
        return {'run_id': 'r', 'discovery_complete': True, 'items': items}

    def promote(self, s):
        k = key(s);self.promotions.append(k)
        if k in self.promote_error:
            raise self.promote_error[k]
        row = self.registered.setdefault(k, {'id': 'v-' + k, 'file_id': 'f-' + k, 'sha256': 'h-' + k, 'state': 'REGISTERED',
                                             'object_uri': 's3://b/' + k, 'manifest_ref': {'sha256': 'm-' + k}})
        self.versions.setdefault(row['file_id'], [row['id']])
        return dict(row)

    def conflicts(self, file_ids):
        return {f: v for f, v in self.versions.items() if f in file_ids and len(v) > 1}


class SupervisorTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name);self.w = World()

    def sup(self, **kw):
        options = dict(lookback=timedelta(hours=1), delay=timedelta(minutes=30), interval=900, base_backoff=60, max_backoff=200)
        options.update(kw)
        return Supervisor(self.root, acquire=self.w.acquire, promote=self.w.promote, bronze_conflicts=self.w.conflicts,
                          clock=lambda: self.w.now, sleep=lambda s: None, **options)

    def state(self):
        return json.loads((self.root / 'supervisor' / 'state.json').read_text())

    def test_first_start_requires_explicit_cursor_and_restart_cannot_move_it(self):
        with self.assertRaisesRegex(ValueError, 'explicit start'):
            self.sup().run(max_cycles=1)
        self.sup().run(start='20261209100000', max_cycles=1)
        with self.assertRaisesRegex(ValueError, 'cannot move the cursor'):
            self.sup().run(start='20261209110000', max_cycles=1)
        self.assertEqual(self.sup().run(max_cycles=1)['state'], 'STOPPED')

    def test_cursor_advances_and_restart_retry_preserves_registered_bytes_and_provenance(self):
        first = self.sup().run(start='20261209100000', max_cycles=1)
        self.assertEqual(first['cursor'], '20261209113000')  # end = quarter(12:00 - 30 min)
        eligible = json.dumps(first['eligible'], sort_keys=True)
        self.w.now += timedelta(minutes=15)
        second = self.sup().run(max_cycles=1)  # restart: re-checks the lookback, promotion is idempotent
        self.assertEqual(second['cursor'], '20261209114500')
        for k, v in json.loads(eligible).items():
            self.assertEqual(second['eligible'][k], v)
        self.assertGreater(self.w.promotions.count('events/main/20261209110000'), 1)

    def test_retryable_failures_hold_cursor_in_backlog_until_registered(self):
        k = 'events/main/20261209104500'
        self.w.status[k] = 'failed'
        s = self.sup().run(start='20261209100000', max_cycles=1)
        self.assertEqual(s['cursor'], '20261209104500')
        self.assertEqual((s['backlog'][k]['reason'], s['backlog'][k]['attempts']), ('ACQUISITION_FAILED', 1))
        self.assertNotIn(k, s['eligible'])
        s = self.sup().run(max_cycles=1)
        self.assertEqual(s['backlog'][k]['attempts'], 2)
        del self.w.status[k]
        s = self.sup().run(max_cycles=1)
        self.assertNotIn(k, s['backlog']);self.assertIn(k, s['eligible']);self.assertEqual(s['cursor'], '20261209113000')

    def test_incomplete_or_unverified_inputs_are_never_eligible(self):
        upload = 'events/main/20261209110000'
        self.w.promote_error[upload] = TimeoutError('upload interrupted')
        self.w.status['events/main/20261209111500'] = 'invalid_or_incomplete'
        s = self.sup().run(start='20261209100000', max_cycles=1)
        self.assertEqual(s['backlog'][upload]['reason'], 'PROMOTION_FAILED')
        self.assertEqual(s['backlog']['events/main/20261209111500']['reason'], 'ACQUISITION_INVALID_OR_INCOMPLETE')
        self.assertNotIn(upload, s['eligible']);self.assertNotIn('events/main/20261209111500', s['eligible'])
        self.assertEqual(s['cursor'], '20261209110000')

    def test_missing_holds_within_lookback_then_is_recorded_not_eligible(self):
        k = 'events/main/20261209111500'
        self.w.status[k] = 'missing'
        s = self.sup().run(start='20261209100000', max_cycles=1)
        self.assertEqual(s['cursor'], '20261209111500');self.assertIn(k, s['backlog'])
        self.w.now += timedelta(hours=1)
        s = self.sup().run(max_cycles=1)
        self.assertIn(k, s['missing']);self.assertNotIn(k, s['backlog']);self.assertNotIn(k, s['eligible'])
        self.assertEqual(s['cursor'], '20261209123000')

    def test_conflicting_versions_are_visible_blocked_work(self):
        landing = 'events/main/20261209103000'
        self.w.status[landing] = 'conflict'
        s = self.sup().run(start='20261209100000', max_cycles=1)
        self.assertEqual(s['blocked'][landing]['kind'], 'LANDING_VERSION_CONFLICT');self.assertNotIn(landing, s['eligible'])
        bronze = 'events/main/20261209104500'
        self.w.versions['f-' + bronze].append('v-other')
        s = self.sup().run(max_cycles=1)
        self.assertEqual(s['blocked'][bronze]['kind'], 'BRONZE_VERSION_CONFLICT');self.assertNotIn(bronze, s['eligible'])
        self.w.promote_error['events/main/20261209110000'] = ValueError('Source identity reused with different metadata')
        s = self.sup().run(max_cycles=1)
        self.assertIn('events/main/20261209110000', s['blocked'])

    def test_discovery_failure_backs_off_exponentially_without_moving_cursor(self):
        self.w.discovery_error = 'HTTP 503'
        s = self.sup().run(start='20261209100000', max_cycles=3)
        self.assertEqual([h['backoff_seconds'] for h in s['history']], [60, 120, 200])
        self.assertEqual(s['cursor'], '20261209100000');self.assertEqual(s['consecutive_failures'], 3)
        self.w.discovery_error = None
        s = self.sup().run(max_cycles=1)
        self.assertEqual(s['consecutive_failures'], 0);self.assertEqual(s['cursor'], '20261209113000')

    def test_restart_after_crash_records_unclean_exit(self):
        self.sup().run(start='20261209100000', max_cycles=1)
        state = self.state();state['state'] = 'RUNNING';state['run_started_at'] = 'crashed-run'
        (self.root / 'supervisor' / 'state.json').write_text(json.dumps(state))  # as left by a SIGKILL
        s = self.sup().run(max_cycles=1)
        self.assertEqual(len(s['unclean_exits']), 1)
        self.assertEqual(s['unclean_exits'][0]['previous_run_started_at'], 'crashed-run')
        self.assertEqual(len(self.sup().run(max_cycles=1).get('unclean_exits', [])), 1)  # clean stops add nothing

    def test_safe_stop_and_single_supervisor(self):
        sup = self.sup();sup.dir.mkdir(parents=True)
        (sup.dir / 'STOP').write_text('operator request')
        s = sup.run(start='20261209100000')
        self.assertEqual((s['state'], s['stop_reason'], s['cycles']), ('STOPPED', 'requested', 0))
        (sup.dir / 'STOP').unlink()
        with (sup.dir / '.lock').open('a') as held:
            fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with self.assertRaises(BlockingIOError):
                self.sup().run(max_cycles=1)
        cycles = []
        self.sup().run(max_cycles=2, stop=lambda: len(cycles) > 0 or cycles.append(1) is not None and False)
        self.assertEqual(self.state()['state'], 'STOPPED')


if __name__ == '__main__':
    unittest.main()


class DeploymentBindingTests(unittest.TestCase):
    def test_node_entry_requires_bound_and_passes_options(self):
        from deployment import node
        seen = {}

        class Fake:
            def run(self, **kw):
                seen.update(kw)
                return {'state': 'STOPPED', 'stop_reason': 'bound reached', 'cycles': kw['max_cycles'], 'cursor': '20261209100000',
                        'eligible': {'a': 1}, 'backlog': {}, 'blocked': {}, 'missing': {}, 'consecutive_failures': 0}

        class Control:
            closed = False
            def close(self): Control.closed = True

        def factory(root, **options):
            seen['options'] = options;seen['root'] = root
            return Fake(), Control()
        with self.assertRaisesRegex(ValueError, 'bounded'):
            node.supervise(['--start', '20261209100000'], factory=factory)
        out = node.supervise(['--start', '20261209100000', '--max-cycles', '2', '--interval', '600', '--lookback-minutes', '60'], factory=factory)
        self.assertEqual((out['supervisor'], out['cycles'], out['eligible']), ('STOPPED', 2, 1))
        self.assertEqual(seen['options']['interval'], 600);self.assertEqual(seen['options']['lookback'], timedelta(minutes=60))
        self.assertEqual(seen['root'], '/work/acquisition');self.assertTrue(Control.closed)

    def test_toolkit_accepts_supervise_but_not_path_overrides(self):
        import argparse
        from test_deployment_foundation import configuration
        from deployment.__main__ import job
        spec = job(configuration(), 'ingestion', argparse.Namespace(execute=False, arguments=['--', 'supervise', '--start', '20261209100000', '--max-cycles', '4']))['job']
        self.assertEqual(spec['spec']['template']['spec']['containers'][0]['args'][:1], ['supervise'])
        self.assertEqual(spec['spec']['template']['metadata']['labels']['app.kubernetes.io/component'], 'gdelt-ingestion')
        with self.assertRaisesRegex(ValueError, 'cannot be overridden'):
            job(configuration(), 'ingestion', argparse.Namespace(execute=False, arguments=['--', 'supervise', '--root=/tmp']))


class RealCoordinatorIntegrationTests(unittest.TestCase):
    """Supervisor over the real ingestion coordinator and landing registrations (fake GDELT transport)."""
    def test_real_acquisition_promotes_verified_bytes_and_blocks_upstream_change(self):
        import hashlib
        from test_ingestion import Network, START, zip_bytes
        from ingestion.coordinator import run as coordinator_run
        from ingestion.config import resolve_paths
        from ingestion.downloader.sources import Source
        from storage.bronze import registrations
        tmp = tempfile.TemporaryDirectory();self.addCleanup(tmp.cleanup)
        root = Path(tmp.name);paths = resolve_paths(root);net = Network();bronze = {}

        def promote(s):
            found = {key(m['source']): m for m in registrations(paths)}
            m = found[key(s)];path = paths.bronze / Source(**m['source']).key / m['archive']
            if hashlib.sha256(path.read_bytes()).hexdigest() != m['sha256']:
                raise ValueError('Local archive checksum mismatch')
            row = bronze.setdefault(key(s), {'id': 'v-' + m['sha256'][:12], 'file_id': m['file_id'], 'sha256': m['sha256'],
                                             'state': 'REGISTERED', 'object_uri': 's3://b/' + key(s)})
            if row['sha256'] != m['sha256']:
                raise ValueError('Source identity reused with different metadata')
            return dict(row)
        clock = {'now': START + timedelta(minutes=45)}
        sup = lambda: Supervisor(root, acquire=lambda a, b: coordinator_run(root, net.client(), start=a, end=b, operation='historical'),
                                 promote=promote, bronze_conflicts=lambda ids: {}, clock=lambda: clock['now'], sleep=lambda s: None,
                                 lookback=timedelta(minutes=30), delay=timedelta(minutes=30))
        s = sup().run(start='20261106000000', max_cycles=1)
        self.assertEqual(len(s['eligible']), 6, s['backlog']);self.assertEqual(s['cursor'], '20261106001500')
        self.assertEqual(s['last_cycle']['window'], ['20261106000000', '20261106001500'])  # no implicit backfill
        self.assertEqual(s['backlog'], {})
        first = {k: v['sha256'] for k, v in s['eligible'].items()}
        self.assertFalse(any('replay' in str(p) or 'publication' in str(p) for p in root.rglob('progress.json')))  # never Kafka
        # Upstream republishes one archive with different bytes: landing conflict -> visible blocked work.
        changed = net.sources[0];net.data[changed.url] = zip_bytes(b'changed\tupstream\r\n')
        net.data[[u for u in net.data if u.endswith('masterfilelist.txt')][0]] = ''.join(
            f"{len(net.data[x.url])} {hashlib.md5(net.data[x.url]).hexdigest()} {x.url}\n" for x in net.sources if x.feed == 'main').encode()
        clock['now'] += timedelta(minutes=15)
        s = sup().run(max_cycles=1)
        k = f'{changed.dataset}/{changed.feed}/{changed.slot}'
        self.assertEqual(s['blocked'][k]['kind'], 'LANDING_VERSION_CONFLICT');self.assertNotIn(k, s['eligible'])
        for other, sha in first.items():
            if other != k:
                self.assertEqual(s['eligible'][other]['sha256'], sha)  # registered bytes/provenance preserved
