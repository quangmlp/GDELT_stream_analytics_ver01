"""C1 supervised acquisition: a thin loop around the existing coordinator and Bronze promotion.

Each cycle re-checks `[min(cursor, end - lookback), end)`, where `end` is the newest quarter-hour
slot at least `delay` old. It runs the existing `historical` acquisition (download and validate
only; never Kafka), then promotes archived landing registrations through the existing
idempotent `Bronze.promote`, which re-verifies registered bytes and manifests.

State (`<root>/supervisor/state.json`) is durable and written after every step:
- **cursor**: the first slot not yet settled. A slot is settled when every expected source is
  REGISTERED, or is `missing` from GDELT's lists after the whole lookback has re-checked it.
  Retryable failures hold the cursor; nothing is skipped.
- **backlog**: unsettled sources with attempt counts.
- **blocked**: conflicting logical-source versions (landing `conflict` or several Bronze
  versions of one file). Blocked sources stay visible until resolved by the existing
  reviewed `resolve-source` path and are never reported eligible.
- **eligible**: REGISTERED, unblocked source versions only. Partial, unverified or
  quarantined downloads never appear.

Cycle failures back off exponentially. Safe stop: SIGTERM/SIGINT or `<root>/supervisor/STOP`
ends the loop between cycles with state `STOPPED`; the supervisor is never a scheduler.
"""
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import time

from storage.local import atomic_json, locked, now

SCHEMA = 'gdelt-c1-supervisor-v1'
SLOT = timedelta(minutes=15)


def quarter(t):
    return t.replace(minute=t.minute // 15 * 15, second=0, microsecond=0)


def slot_text(t):
    return t.strftime('%Y%m%d%H%M%S')


def slot_time(s):
    return datetime.strptime(s, '%Y%m%d%H%M%S').replace(tzinfo=timezone.utc)


def key(source):
    return f"{source['dataset']}/{source['feed']}/{source['slot']}"


class Supervisor:
    def __init__(self, root, *, acquire, promote, bronze_conflicts, clock=lambda: datetime.now(timezone.utc),
                 sleep=time.sleep, lookback=timedelta(hours=2), delay=timedelta(minutes=30), interval=900,
                 base_backoff=60, max_backoff=3600):
        if lookback < SLOT or delay < timedelta(0) or interval <= 0 or base_backoff <= 0 or max_backoff < base_backoff:
            raise ValueError('Invalid supervisor timing')
        self.root, self.dir = Path(root), Path(root) / 'supervisor'
        self.acquire, self.promote, self.bronze_conflicts = acquire, promote, bronze_conflicts
        self.clock, self.sleep = clock, sleep
        self.lookback, self.delay, self.interval = lookback, delay, interval
        self.base_backoff, self.max_backoff = base_backoff, max_backoff
        self.path = self.dir / 'state.json'

    def load(self, start=None):
        if self.path.exists():
            state = json.loads(self.path.read_text())
            if state.get('schema') != SCHEMA:
                raise ValueError('Unknown supervisor state schema')
            if start is not None and start != state['initial_cursor']:
                raise ValueError('Supervisor state exists; an explicit start cannot move the cursor')
            return state
        if start is None:
            raise ValueError('First start requires an explicit start slot; no implicit backfill')
        slot_time(start)
        if slot_time(start).minute % 15:
            raise ValueError('Start slot must be quarter-hour aligned')
        return {'schema': SCHEMA, 'initial_cursor': start, 'cursor': start, 'created_at': now(), 'cycles': 0,
                'consecutive_failures': 0, 'backlog': {}, 'blocked': {}, 'eligible': {}, 'missing': {},
                'state': 'NEW', 'history': []}

    def save(self, state):
        state['updated_at'] = now()
        atomic_json(self.path, state)

    def cycle(self, state):
        current = self.clock()
        end = quarter(current - self.delay)
        cursor = slot_time(state['cursor'])
        # The lookback re-checks recent slots but never reaches before the explicit initial cursor.
        start = max(slot_time(state['initial_cursor']), min(cursor, end - self.lookback))
        record = {'cycle': state['cycles'] + 1, 'started_at': now(), 'window': [slot_text(start), slot_text(end)]}
        if start >= end:
            record.update(result='IDLE')
            return record
        report = self.acquire(start, end)
        record['acquisition_run'] = report.get('run_id')
        if report.get('discovery_error') or not report.get('discovery_complete'):
            raise RuntimeError('Discovery failed: ' + str(report.get('discovery_error'))[:200])
        horizon = end - self.lookback
        unsettled = set()
        counts = {}
        for item in report['items']:
            source = item['source'];k = key(source);slot = slot_time(source['slot'])
            status = item['status'];counts[status] = counts.get(status, 0) + 1
            if status == 'conflict':
                state['blocked'][k] = {'kind': 'LANDING_VERSION_CONFLICT', 'source': source, 'observed_at': now()}
                state['backlog'].pop(k, None)
                continue
            if status == 'missing':
                if slot < horizon:
                    state['missing'][k] = {'source': source, 'confirmed_through': slot_text(end)}
                    state['backlog'].pop(k, None)
                else:
                    unsettled.add(slot);self._backlog(state, k, source, 'NOT_YET_LISTED')
                continue
            if status != 'archived':
                unsettled.add(slot);self._backlog(state, k, source, 'ACQUISITION_' + status.upper(), item.get('error'))
                continue
            try:
                row = self.promote(source)
            except Exception as exc:
                text = str(exc)
                if 'conflict' in text.lower() or 'reused with different' in text.lower():
                    state['blocked'][k] = {'kind': 'BRONZE_VERSION_CONFLICT', 'source': source,
                                           'error': type(exc).__name__ + ': ' + text[:200], 'observed_at': now()}
                    state['backlog'].pop(k, None)
                else:
                    unsettled.add(slot);self._backlog(state, k, source, 'PROMOTION_FAILED', type(exc).__name__ + ': ' + text[:200])
                continue
            if row.get('state') != 'REGISTERED':
                unsettled.add(slot);self._backlog(state, k, source, 'NOT_REGISTERED', row.get('state'))
                continue
            state['eligible'][k] = {'file_version_id': row['id'], 'file_id': row['file_id'], 'sha256': row['sha256'],
                                    'object_uri': row.get('object_uri'), 'manifest_ref': row.get('manifest_ref')}
            state['backlog'].pop(k, None)
        for file_id, versions in self.bronze_conflicts([v['file_id'] for v in state['eligible'].values()]).items():
            for k, v in list(state['eligible'].items()):
                if v['file_id'] == file_id:
                    state['blocked'][k] = {'kind': 'BRONZE_VERSION_CONFLICT', 'versions': versions, 'observed_at': now()}
                    del state['eligible'][k]
        for k in state['blocked']:
            state['eligible'].pop(k, None)
        slot = cursor
        while slot < end and slot not in unsettled:
            slot += SLOT
        state['cursor'] = slot_text(slot)
        record.update(result='OK', statuses=counts, cursor=state['cursor'], backlog=len(state['backlog']),
                      blocked=len(state['blocked']), eligible=len(state['eligible']), finished_at=now())
        return record

    def _backlog(self, state, k, source, reason, detail=None):
        entry = state['backlog'].get(k) or {'source': source, 'attempts': 0, 'first_seen_at': now()}
        entry.update(attempts=entry['attempts'] + 1, reason=reason, detail=detail, last_attempt_at=now())
        state['backlog'][k] = entry

    def stop_requested(self, stop):
        return stop() or (self.dir / 'STOP').exists()

    def run(self, *, start=None, max_cycles=None, until=None, stop=lambda: False):
        self.dir.mkdir(parents=True, exist_ok=True)
        with locked(self.dir):
            state = self.load(start)
            if state['state'] == 'RUNNING':
                # The lock is free, so the previous holder is dead: it exited without STOPPED (crash/SIGKILL).
                state.setdefault('unclean_exits', []).append({'detected_at': now(), 'previous_run_started_at': state.get('run_started_at'),
                                                              'cursor': state['cursor'], 'cycles': state['cycles']})
            state['state'] = 'RUNNING';state['run_started_at'] = now();self.save(state)
            ran = 0
            while True:
                if self.stop_requested(stop):
                    state['state'] = 'STOPPED';state['stop_reason'] = 'requested';break
                if max_cycles is not None and ran >= max_cycles or until is not None and self.clock() >= until:
                    state['state'] = 'STOPPED';state['stop_reason'] = 'bound reached';break
                try:
                    record = self.cycle(state)
                    state['consecutive_failures'] = 0
                    wait = self.interval
                except Exception as exc:
                    state['consecutive_failures'] += 1
                    wait = min(self.base_backoff * 2 ** (state['consecutive_failures'] - 1), self.max_backoff)
                    record = {'cycle': state['cycles'] + 1, 'result': 'FAILED', 'error': type(exc).__name__ + ': ' + str(exc)[:200],
                              'backoff_seconds': wait, 'finished_at': now()}
                state['cycles'] += 1;ran += 1
                state['last_cycle'] = record;state['history'] = (state['history'] + [record])[-50:]
                state['next_cycle_after_seconds'] = wait
                atomic_json(self.dir / 'cycles' / f"{state['cycles']:06d}.json", record)
                self.save(state)
                # Wait in short steps through the injected sleep so stop requests are honoured promptly.
                remaining = wait
                while remaining > 0 and not self.stop_requested(stop):
                    if max_cycles is not None and ran >= max_cycles:
                        break
                    step = min(5, remaining);self.sleep(step);remaining -= step
            state['stopped_at'] = now();self.save(state)
            return state


def prune_landing(paths, metadata, row):
    """C1: after Bronze verified and registered these bytes, drop the landing copy.

    A receipt is written atomically first; `archive_source` accepts a missing landing archive
    only with this receipt. Never prunes a row that is not REGISTERED or whose bytes differ.
    Returns bytes freed.
    """
    from ingestion.downloader.sources import Source
    source = Source(**metadata['source'])
    if row.get('state') != 'REGISTERED' or row.get('sha256') != metadata['sha256'] or not row.get('object_uri'):
        return 0
    archive = paths.bronze / source.key / metadata['archive']
    receipt = paths.manifests / 'sources' / source.key / 'pruned.json'
    if not archive.exists():
        return 0
    size = archive.stat().st_size
    if size != metadata['compressed_size']:
        raise ValueError('Landing archive size differs from its registration; not pruning')
    atomic_json(receipt, {'state': 'REGISTERED', 'file_version_id': row['id'], 'sha256': row['sha256'],
                          'compressed_size': size, 'object_uri': row['object_uri'], 'manifest_ref': row.get('manifest_ref'),
                          'verified_by': 'Bronze.promote (remote bytes verified before REGISTERED/reuse)', 'pruned_at': now()})
    archive.unlink()
    return size


def deployment_supervisor(root='/work/acquisition', prune=True, **options):
    """Bind the supervisor to the existing coordinator, Bronze promotion and conflict view."""
    from ingestion.coordinator import run as acquire_run
    from ingestion.downloader import Client
    from ingestion.config import resolve_paths
    from storage.bronze import registrations
    from storage.bronze.remote import Bronze
    from storage.config import Settings
    from storage.control import Control
    from storage.objects import Objects
    from ingestion.downloader.sources import Source
    settings = Settings.environment(control_role='INGESTION');control = Control(settings.control_dsn)
    bronze = Bronze(settings, Objects(settings, role='BRONZE'), control)
    paths = resolve_paths(root)
    from ingestion.downloader.index_cache import IndexCache
    index_cache = IndexCache(paths.manifests / 'index-cache')  # C1: verified append-only fetch, bounded retention

    def acquire(start, end):
        return acquire_run(root, Client(), start=start, end=end, operation='historical', index_cache=index_cache)

    def promote(source):
        found = {key(m['source']): m for m in registrations(paths)}
        metadata = found.get(key(source))
        if metadata is None:
            raise ValueError('Archived source has no landing registration')
        row = bronze.promote(metadata, paths.bronze / Source(**metadata['source']).key / metadata['archive'])
        if prune:
            prune_landing(paths, metadata, row)
        return row

    def bronze_conflicts(file_ids):
        return {f: [v['id'] for v in versions] for f in set(file_ids)
                if len(versions := control.source_versions(f)) > 1}

    return Supervisor(root, acquire=acquire, promote=promote, bronze_conflicts=bronze_conflicts, **options), control
