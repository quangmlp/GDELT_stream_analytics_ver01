"""Local M6 bootstrap qualification (real PostgreSQL, SeaweedFS S3 Bronze/warehouse, Spark; no Kafka).

Isolation: a fresh control database `m6_<key>` in the local PostgreSQL container (same roles, same migrations as
the control database), so test operations neither see nor block the shared local control state; Iceberg namespaces
and synthetic Bronze sources (run-unique dates in 2033+) are unique per run.

Scenario:
  inventory  26 h range: 18 content slots (fixture patterns: DISPUTED, RECORD_ID_REUSED, parser/normalization
             rejects, valid-empty, MISSING), one invalid archive (REJECTED), one source with two registered versions
             (bootstrap refused until an explicit resolution), every other expected source MISSING with evidence.
  A          bootstrap with crashes at each boundary, then completion: external SIGKILL while Silver reads Bronze;
             kill after the observations commit; kill after Gold `windows`; kill after validation (before completion);
             final run → COMPLETE. Every restart uses the same spec and durable state. Gold is the Gold core's
             first publication (`lean` by default); the Gold crash is after the `windows` table is verified.
  B          an independent clean bootstrap of the same selection into fresh namespaces: identical Silver and Gold
             content (generation and ingestion clock excluded).
  tamper     bootstrap C stopped right after its Gold head was accepted, a foreign row appended to its `windows`,
             rerun → validation fails, never COMPLETE.
Usage: python -m processing.bootstrap_local RESULT_DIR IVY
"""
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
import uuid

from storage.local import atomic_json, now
from .bprime_fixtures import archive, slots_from
from .qualification import Checks, cpu_seconds, dir_bytes, rss_mb

ROOT = Path(__file__).resolve().parent.parent
DATASETS, FEEDS = ('events', 'mentions', 'gkg'), ('main', 'translingual')


def isolated_database(key):
    """Create m6_<key> owned by m04_control with the control migrations; return role DSNs for it."""
    import psycopg
    from psycopg.conninfo import conninfo_to_dict, make_conninfo
    admin = conninfo_to_dict(os.environ['M04_CONTROL_ADMIN_DSN'])
    name = 'm6_' + key
    superuser = make_conninfo(**{**admin, 'user': 'postgres', 'password': os.environ['M04_POSTGRES_ADMIN_PASSWORD'],
                                 'dbname': 'postgres'})
    with psycopg.connect(superuser, autocommit=True) as c:
        c.execute(f'CREATE DATABASE {name} OWNER m04_control')
    owner = make_conninfo(**{**admin, 'dbname': name})
    sql = ROOT / 'storage/sql'
    grants = '\n'.join(line for line in (sql / 'grants.sql').read_text().split('\\connect iceberg')[0].splitlines()
                       if not line.startswith('\\'))
    with psycopg.connect(owner, autocommit=True) as c, c.transaction():
        for f in ('control.sql', 'phase2-prerequisites.sql', 'owner-access.sql'):
            c.execute((sql / f).read_text())
        c.execute(grants)
        c.execute((sql / 'bprime-ledger.sql').read_text())
    dsns = {}
    for var in ('M04_CANONICAL_DSN', 'M04_INGESTION_DSN', 'M04_CONTROL_DSN'):
        dsns[var] = make_conninfo(**{**conninfo_to_dict(os.environ[var]), 'dbname': name})
    dsns['owner'] = owner
    return name, superuser, dsns


def drop_database(superuser, name):
    import psycopg
    with psycopg.connect(superuser, autocommit=True) as c:
        c.execute(f'DROP DATABASE IF EXISTS {name} WITH (FORCE)')


class Harness:
    def __init__(self, directory, ivy):
        from storage.bronze.remote import Bronze
        from storage.config import Settings
        from storage.control import Control
        from storage.objects import Objects
        self.dir, self.ivy = Path(directory).resolve(), ivy
        self.key = uuid.uuid4().hex[:10]
        self.db, self.superuser, dsns = isolated_database(self.key)
        self.owner_dsn = dsns.pop('owner')
        os.environ.update(dsns)                       # this process and every child use the isolated database
        os.environ['M04_SCRATCH'] = str(self.dir / 'scratch')
        day = datetime(2033, 1, 1) + timedelta(days=int(self.key, 16) % 3000)
        self.start = day.replace(tzinfo=timezone.utc)
        self.watermark = self.start + timedelta(hours=26)
        first = slots_from(day.strftime('%Y%m%d'), 10)
        second = slots_from((day + timedelta(days=1)).strftime('%Y%m%d'), 8)
        self.content = first + second                  # ids stay unique: content() keys ids by position
        self.ingestion = Settings.environment('INGESTION')
        self.canonical = Settings.environment('CANONICAL')
        self.ic, self.cc = Control(self.ingestion.control_dsn), Control(self.canonical.control_dsn)
        self.writer = Bronze(self.ingestion, Objects(self.ingestion, role='BRONZE'), self.ic)
        self.reader = Bronze(self.canonical, Objects(self.canonical, role='OWNER'), self.cc)
        self.selection = 'm6sel_' + self.key
        self.proc, self.processes = None, []

    def spec(self, tag, **over):
        return {'schema': 'bprime-bootstrap-v1', 'bootstrap_id': f'm6_{tag}_{self.key}', 'selection_id': self.selection,
                'start': self.start.isoformat(), 'watermark': self.watermark.isoformat(),
                'silver_namespace': f'm6s_{tag}_{self.key}', 'gold_namespace': f'm6g_{tag}_{self.key}',
                'quality_policy': 'm05-v2', 'output_contract': 'm05-v3', 'oracle_ends': 'all', 'partitions': 4,
                'ledger_id': f'm6-ledger-{tag}-{self.key}', **over}

    # -- inventory ------------------------------------------------------------------------------------------------
    def build_inventory(self, checks):
        from storage.coverage import Coverage
        from ingestion.downloader.sources import Source
        cov = Coverage(self.ic)
        cov.create(self.selection, self.start, self.watermark)
        promoted, rejected = 0, None
        for slot in self.content:
            for d in DATASETS:
                for f in FEEDS:
                    if (d, f, self.content.index(slot)) == ('mentions', 'translingual', 3):
                        cov.record(self.selection, d, f, slot, 'MISSING', {'reason': 'synthetic upstream absence'})
                        continue
                    if (d, f, self.content.index(slot)) == ('gkg', 'main', 5):
                        metadata, path = archive(self.dir / 'archives', d, f, slot, raw=None, tag='invalid', slots=self.content)
                        path.write_bytes(b'not a zip archive')      # invalid upstream bytes
                        metadata['sha256'] = __import__('hashlib').sha256(path.read_bytes()).hexdigest()
                        metadata['compressed_size'] = path.stat().st_size
                        try:
                            self.writer.promote(metadata, path)
                            rejected = 'accepted'
                        except Exception as exc:
                            rejected = type(exc).__name__
                            cov.record(self.selection, d, f, slot, 'REJECTED', {'reason': 'invalid archive: ' + str(exc)[:200]})
                        continue
                    metadata, path = archive(self.dir / 'archives', d, f, slot, slots=self.content)
                    self.writer.promote(metadata, path)
                    promoted += 1
        checks.add('inventory', 'invalid archive refused by Bronze and recorded REJECTED', rejected not in (None, 'accepted'),
                   error=rejected)
        # A second, different upstream version of one source: an unresolved duplicate.
        dup_slot = self.content[4]
        metadata, path = archive(self.dir / 'archives', 'events', 'main', dup_slot, tag='revision', slots=self.content,
                                 raw=b'\t'.join([b'x'] * 2) + b'\n' + __import__('processing.bprime_fixtures', fromlist=['content']).content('events', 'main', dup_slot, self.content))
        revised = self.writer.promote(metadata, path)
        content_slots = set(self.content)
        slot = self.start
        missing = 0
        while slot < self.watermark:
            stamp = slot.strftime('%Y%m%d%H%M%S')
            if stamp not in content_slots:
                for d in DATASETS:
                    for f in FEEDS:
                        cov.record(self.selection, d, f, stamp, 'MISSING', {'reason': 'synthetic gap (no fixture)'})
                        missing += 1
            slot += timedelta(minutes=15)
        try:
            cov.reconcile(self.selection, self.writer)
            ambiguous = 'accepted'
        except ValueError as exc:
            ambiguous = str(exc)
        checks.add('inventory', 'duplicate registered versions block reconciliation', 'Ambiguous' in ambiguous, error=ambiguous)
        return {'promoted': promoted + 1, 'missing_recorded': missing, 'revised_version': revised['id'],
                'duplicate_slot': dup_slot}

    def resolve_duplicate(self, inv):
        from storage.coverage import Coverage
        from ingestion.downloader.sources import expected_source
        original = [r for r in self.ic.rows('sources') if r['file_id'] == expected_source('events', 'main', inv['duplicate_slot']).file_id
                    and r['id'] != inv['revised_version']][0]
        # Neither runtime role can run Bronze.resolve under the documented grants (canonical lacks INSERT on sources,
        # which INSERT ... ON CONFLICT DO UPDATE needs; ingestion lacks dirty): a pre-existing defect, reported.
        # The reviewed resolution is run here as the schema owner, an explicit operator action.
        from storage.bronze.remote import Bronze
        from storage.control import Control
        from storage.objects import Objects
        admin = Control(self.owner_dsn)
        try:
            Bronze(self.canonical, Objects(self.canonical, role='OWNER'), admin).resolve(
                original['id'], 'M6 qualification: keep the first acquired version')
        finally:
            admin.close()
        return Coverage(self.ic).reconcile(self.selection, self.writer)

    # -- bootstrap process ------------------------------------------------------------------------------------------
    def start_run(self, spec, fault=None):
        path = self.dir / f"{spec['bootstrap_id']}.json"
        atomic_json(path, spec)
        log = self.dir / 'logs'
        log.mkdir(exist_ok=True)
        name = f"{spec['bootstrap_id']}-{len(self.processes)}" + (f"-{fault.replace(':', '_')}" if fault else '')
        cmd = [sys.executable, '-m', 'storage.bootstrap', str(path), '--ivy', self.ivy] + (['--fault', fault] if fault else [])
        self.proc = subprocess.Popen(cmd, cwd=ROOT, stdout=(log / (name + '.log')).open('wb'), stderr=subprocess.STDOUT)
        self.processes.append({'name': name, 'pid': self.proc.pid, 'fault': fault, 'started_at': now()})
        return self.proc

    def finish(self, timeout=1800):
        code = self.proc.wait(timeout)
        self.processes[-1].update(exit_code=code, finished_at=now())
        return code

    def release_if_crashed(self):
        try:
            os.kill(self.processes[-1]['pid'], 0)
            raise RuntimeError('previous bootstrap process alive')
        except ProcessLookupError:
            pass
        owner = self.cc.get('owners', 'canonical')
        if owner and owner['state'] == 'RUNNING':
            self.cc.release_owner('canonical', owner['token'], previous_owner_stopped=True)
            return True
        return False

    def record(self, spec):
        return self.cc.get('heads', 'bootstrap:' + spec['bootstrap_id']) or {}

    def close(self):
        if self.proc is not None and self.proc.poll() is None:
            self.proc.send_signal(signal.SIGTERM)
            self.proc.wait(60)
        self.ic.close()
        self.cc.close()


def scenario(h, checks):
    from storage.bootstrap import require_complete
    result = {}
    inv = h.build_inventory(checks)
    result['inventory'] = inv
    a = h.spec('a')
    # Not terminal yet (unresolved duplicate) → refused, nothing frozen.
    h.start_run(a)
    code = h.finish()
    rec = h.record(a)
    checks.add('inventory', 'bootstrap refuses a non-terminal inventory before writing anything',
               code != 0 and rec.get('stage') == 'NEW' and rec.get('state') == 'FAILED' and not h.cc.rows('batches'),
               exit_code=code, error=(rec.get('attempts') or [{}])[-1].get('error', '')[:200])
    snap = h.resolve_duplicate(inv)
    states = {}
    for r in snap['slots']:
        states[r['acquisition']] = states.get(r['acquisition'], 0) + 1
    result['dispositions'] = states
    checks.add('inventory', 'after explicit resolution every expected source is terminal',
               set(states) <= {'REGISTERED', 'EMPTY', 'MISSING', 'REJECTED'} and sum(states.values()) == 104 * 6,
               dispositions=states)

    # A: crash at each boundary on one bootstrap, resume each time from durable state.
    h.start_run(a)
    silver_op = None
    deadline = time.monotonic() + 900
    killed = False
    while time.monotonic() < deadline and h.proc.poll() is None:
        for op in h.cc.rows('operations'):
            if op.get('namespace') == a['silver_namespace'] and op.get('state') == 'RUNNING' and op.get('active_step') == 'observations' \
                    and not op.get('receipts'):
                os.kill(h.proc.pid, signal.SIGKILL)
                killed, silver_op = True, op['id']
                break
        if killed:
            break
        time.sleep(0.1)
    code = h.finish()
    op = h.cc.get('operations', silver_op) if silver_op else None
    checks.add('A', 'external SIGKILL while Silver reads Bronze: no commit, record not COMPLETE',
               bool(killed and code == -9 and op and not op['receipts'] and h.record(a).get('state') != 'COMPLETE'),
               exit_code=code, op_state=op and op['state'], stage=h.record(a).get('stage'))
    for fault, expect in (('SILVER:COMMITTED:observations:kill', 'PREPARED'), ('GOLD:windows:verified:kill', 'SILVER'),
                          ('BEFORE_COMPLETE:kill', 'VALIDATED')):
        released = h.release_if_crashed()
        h.start_run(a, fault)
        code = h.finish()
        rec = h.record(a)
        detail = {'exit_code': code, 'stage': rec.get('stage'), 'state': rec.get('state'), 'released_owner': released}
        if fault.startswith('SILVER'):
            op = h.cc.get('operations', silver_op)
            detail['silver_receipts'] = sorted(op['receipts'])
            # Killed between the Iceberg commit and its receipt: the commit exists only as snapshot evidence.
            ok = code == 137 and rec.get('stage') == expect and op['receipts'] == {}
        elif fault.startswith('GOLD'):
            gold_op = [o for o in h.cc.rows('operations') if o.get('kind') == 'gold-core' and o.get('namespace') == a['gold_namespace']]
            detail['gold_receipts'] = sorted(gold_op[0]['receipts']) if len(gold_op) == 1 else None
            ok = (code == 137 and rec.get('stage') == expect and len(gold_op) == 1 and gold_op[0]['state'] == 'PENDING'
                  and 'windows' in detail['gold_receipts'] and 'bursts' not in detail['gold_receipts'])
        else:
            try:
                require_complete(h.cc, a['bootstrap_id'])
                detail['require_complete'] = 'accepted'
            except RuntimeError as exc:
                detail['require_complete'] = 'refused'
            ok = code == 137 and rec.get('stage') == expect and rec.get('state') != 'COMPLETE' and detail['require_complete'] == 'refused'
        checks.add('A', f'crash at {fault[:-5]}: durable partial progress, never COMPLETE', ok, **detail)
    h.release_if_crashed()
    h.start_run(a)
    code = h.finish()
    rec = h.record(a)
    checks.add('A', 'resumed bootstrap completes after every crash', code == 0 and rec.get('state') == 'COMPLETE',
               exit_code=code, attempts=[x.get('result') for x in rec.get('attempts', [])],
               validation=rec.get('validation', {}).get('failed'))
    result['a'] = {k: rec.get(k) for k in ('plan', 'silver', 'gold', 'validation', 'ledger', 'attempts')}
    oracle = rec.get('validation', {}).get('checks', {}).get('oracle', {})
    checks.add('A', 'persisted Gold == Gold.compute oracle at every end (m05-v2, m05-v3; synthetic data)',
               oracle.get('pass') and oracle.get('ends') == 104, oracle={k: oracle.get(k) for k in ('ends', 'tables', 'evidence', 'quality_complete')})
    ledger = {r['state']: r['n'] for r in h.cc.connection.execute(
        'SELECT state, count(*) n FROM m04.slot_ledger WHERE ledger_id=%s GROUP BY state', (a['ledger_id'],)).fetchall()}
    bound = states.get('REGISTERED', 0) + states.get('EMPTY', 0)
    checks.add('A', "ledger 'committed through W': every source HISTORICAL_COMMITTED or MISSING",
               ledger.get('HISTORICAL_COMMITTED') == bound and ledger.get('MISSING') == 104 * 6 - bound and len(ledger) == 2,
               ledger=ledger, bound=bound)
    checks.add('A', 'require_complete accepts the COMPLETE bootstrap', require_complete(h.cc, a['bootstrap_id'])['state'] == 'COMPLETE')
    # Re-run of a COMPLETE bootstrap is a no-op.
    h.start_run(a)
    code = h.finish()
    checks.add('A', 'rerun of a COMPLETE bootstrap does nothing', code == 0 and h.record(a) == rec)

    # B: independent clean bootstrap, same inventory → identical content; resources sampled.
    b = h.spec('b')
    h.start_run(b)
    samples, scratch_peak = [], 0
    while h.proc.poll() is None:
        try:
            samples.append((cpu_seconds(h.proc.pid), rss_mb(h.proc.pid)))
        except Exception:
            pass
        scratch_peak = max(scratch_peak, dir_bytes(h.dir / 'scratch'))
        time.sleep(1)
    code = h.finish()
    rb = h.record(b)
    result['b'] = {k: rb.get(k) for k in ('plan', 'silver', 'gold', 'validation', 'attempts')}
    result['b_resources'] = {'peak_rss_mb': max((s[1] for s in samples), default=None),
                             'cpu_seconds': samples[-1][0] if samples else None, 'scratch_peak_bytes': scratch_peak,
                             'wall_seconds': (rb.get('attempts') or [{}])[-1].get('timings')}
    checks.add('B', 'independent clean bootstrap completes', code == 0 and rb.get('state') == 'COMPLETE', exit_code=code)
    result['b_vs_a'] = compare_bootstraps(h, a, b, checks)

    # Tamper: a write after the Gold receipts must fail validation and keep the bootstrap non-COMPLETE.
    c = h.spec('c', oracle_ends='watermark')
    h.start_run(c, 'GOLD:accepted:kill')
    h.finish()
    h.release_if_crashed()
    tamper(h, c)
    h.start_run(c)
    code = h.finish()
    rc = h.record(c)
    failed = (rc.get('validation') or {}).get('failed')
    try:
        require_complete(h.cc, c['bootstrap_id'])
        refused = False
    except RuntimeError:
        refused = True
    checks.add('tamper', 'write after Gold receipt → validation fails, never COMPLETE, handoff refused',
               code != 0 and rc.get('state') == 'FAILED' and failed == ['gold_unchanged_since_receipt'] and refused,
               exit_code=code, failed=failed, state=rc.get('state'))
    return result


def spark(h):
    from storage.spark import session
    return session(h.canonical, options={'spark.jars.ivy': str(Path(h.ivy).resolve()), 'spark.ui.enabled': 'false',
                                          'spark.sql.catalog.lake.cache-enabled': 'false'})


def compare_bootstraps(h, a, b, checks):
    from storage.gold import logical_digest
    s = spark(h)
    out = {}
    try:
        for n in ('observations', 'quarantine', 'events', 'mentions', 'gkg'):
            x, y = (s.table(f"lake.{a['silver_namespace']}.{n}").drop('ingested_at'),
                    s.table(f"lake.{b['silver_namespace']}.{n}").drop('ingested_at'))
            out[n] = {'a': logical_digest(x), 'b': logical_digest(y)}
        from storage.bootstrap import GOLD_TABLES
        for n in GOLD_TABLES:
            x, y = s.table(f"lake.{a['gold_namespace']}.{n}"), s.table(f"lake.{b['gold_namespace']}.{n}")
            if 'generation_id' in x.columns:   # the publication id differs by namespace
                x, y = x.drop('generation_id'), y.drop('generation_id')
            out[n] = {'a': logical_digest(x), 'b': logical_digest(y)}
    finally:
        s.stop()
    same = all(v['a'] == v['b'] for v in out.values())
    checks.add('B', 'reproducible: Silver and Gold content identical across independent bootstraps', same,
               rows={k: v['a'][0] for k, v in out.items()}, differing=[k for k, v in out.items() if v['a'] != v['b']])
    return out


def tamper(h, c):
    s = spark(h)
    try:
        table = f"lake.{c['gold_namespace']}.windows"
        s.sql(f'INSERT INTO {table} SELECT * FROM {table} LIMIT 1')
    finally:
        s.stop()


def main(directory, ivy):
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=False)
    checks = Checks(directory / 'result.json')
    begun = time.monotonic()
    h = Harness(directory, ivy)
    result = {'started_at': now(), 'key': h.key, 'database': h.db, 'range': [h.start.isoformat(), h.watermark.isoformat()]}
    try:
        result.update(scenario(h, checks))
    except BaseException as exc:
        result['error'] = type(exc).__name__ + ': ' + str(exc)
        raise
    finally:
        result.update(finished_at=now(), duration_seconds=time.monotonic() - begun, processes=h.processes,
                      checks=checks.items, summary=checks.summary())
        atomic_json(directory / 'result.json', result)
        h.close()
    return 0 if not result['summary']['failed'] else 1


if __name__ == '__main__':
    sys.exit(main(sys.argv[1], sys.argv[2]))
