"""Local qualification of UNRESOLVED-operation reconciliation (`storage.reconcile`) with real failures.

Each case runs in its own fresh control database (local PostgreSQL container) with run-unique synthetic Bronze
sources; Silver runs in-process on local Spark against the local Iceberg JDBC catalog and S3 store.

C1  store crash during a Silver write: the S3 store container is killed (SIGKILL) while a step is RUNNING. Expected
    NOT_COMMITTED (or COMMITTED if the commit won the race; the evidence decides, the test checks consistency).
    Guard, retry refusal, owner fencing, apply, resume, idempotent re-run, data equal to a clean reference build.
C2  real commit, lost receipt (fault raised after the `gkg` commit): COMMITTED; reconcile through the CLI; resume
    adopts the commit without a second write; data equal to the reference.
C3  ambiguous: a committed `events` step rolled back (tagged snapshot off the lineage), then its snapshot expired
    (the metadata log still shows it was current): AMBIGUOUS both times, UNRESOLVED kept, resume refused, guard holds.
C4  authorization: resolve-source as canonical (allowed) / ingestion / worker (refused); reconcile as ingestion
    (refused).
Usage: python -m processing.reconcile_local RESULT_DIR IVY
"""
from dataclasses import replace
from datetime import datetime, timedelta
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
import time
import uuid

from storage.local import atomic_json, now
from .bootstrap_local import isolated_database
from .bprime_fixtures import _event, archive, slots_from
from .qualification import Checks

ROOT = Path(__file__).resolve().parent.parent
STORE = 'gdelt-m04-seaweedfs-1'


def wait_store(timeout=60):
    import urllib.request
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            urllib.request.urlopen(os.environ.get('M04_S3_ENDPOINT', 'http://127.0.0.1:8333'), timeout=2)
            return True
        except Exception as exc:
            if getattr(exc, 'code', None):       # any HTTP answer means the S3 endpoint is up
                return True
        time.sleep(1)
    return False


class Case:
    """An isolated control database with promoted fixture sources and frozen batches."""

    def __init__(self, harness, name, day, big=False):
        from storage.bronze.remote import Bronze
        from storage.config import Settings
        from storage.control import Control
        from storage.manifests import artifact
        from storage.objects import Objects
        self.h, self.name = harness, name
        self.key = uuid.uuid4().hex[:8]
        self.db, _, dsns = isolated_database(self.key)
        self.owner_dsn = dsns.pop('owner')
        os.environ.update(dsns)
        self.worker_dsn = None
        if os.environ.get('M04_WORKER_CONTROL_DSN'):
            from psycopg.conninfo import conninfo_to_dict, make_conninfo
            self.worker_dsn = make_conninfo(**{**conninfo_to_dict(os.environ['M04_WORKER_CONTROL_DSN']), 'dbname': self.db})
        self.ingestion, self.canonical = Settings.environment('INGESTION'), Settings.environment('CANONICAL')
        self.ic, self.cc = Control(self.ingestion.control_dsn), Control(self.canonical.control_dsn)
        self.writer = Bronze(self.ingestion, Objects(self.ingestion, role='BRONZE'), self.ic)
        self.reader = Bronze(self.canonical, Objects(self.canonical, role='OWNER'), self.cc)
        slots = slots_from(day, 4)
        self.batches = []
        for index in (0, 1):
            versions = []
            for d in ('events', 'mentions', 'gkg'):
                raw = None
                if big and index == 0 and d == 'events':   # a write that lasts long enough to crash the store in
                    raw = b''.join('\t'.join(_event(5_000_000 + k, slots[0], k)).encode() + b'\n' for k in range(250_000))
                metadata, path = archive(harness.dir / ('archives-' + name), d, 'main', slots[index], raw=raw, slots=slots)
                versions.append(self.writer.promote(metadata, path)['id'])
            batch = f'rc_{name}_{index}_{self.key}'
            self.writer.freeze(batch, versions, *artifact())
            self.batches.append(batch)

    def silver(self, namespace):
        from storage.silver import Silver
        return Silver(replace(self.canonical, namespace=namespace), self.reader, self.h.spark)

    def op_id(self, batch, namespace):
        from storage.manifests import identity
        return identity('silver-operation-v1', batch, namespace)

    def op(self, batch, namespace):
        return self.cc.get('operations', self.op_id(batch, namespace))

    def try_ingest(self, batch, namespace, **kw):
        try:
            return self.silver(namespace).ingest(batch, **kw)['state']
        except Exception as exc:
            return type(exc).__name__ + ': ' + str(exc)[:160]

    def reconcile(self, operation, apply=False, control=None):
        from storage.reconcile import reconcile
        try:
            return reconcile(self.h.spark, control or self.cc, operation, apply=apply)
        except Exception as exc:
            return {'error': type(exc).__name__ + ': ' + str(exc)[:200]}

    def release(self):
        owner = self.cc.get('owners', 'canonical')
        if owner and owner['state'] == 'RUNNING':
            self.cc.release_owner('canonical', owner['token'], previous_owner_stopped=True)
            return True
        return False

    def close(self):
        self.ic.close()
        self.cc.close()


def digests(spark, namespace):
    from storage.gold import logical_digest
    return {n: list(logical_digest(spark.table(f'lake.{namespace}.{n}')))
            for n in ('observations', 'quarantine', 'events', 'mentions', 'gkg')}


def receipts_valid(spark, case, batch, namespace):
    from storage.spark import table_identity
    op = case.op(batch, namespace)
    head = case.cc.get('heads', namespace)
    ok = head and head['operation_id'] == op['id'] and head['snapshot_vector'] == op['receipts']
    for name, r in op['receipts'].items():
        table = f'lake.{namespace}.{name}'
        ok = ok and table_identity(spark, table)['table_uuid'] == r['table_uuid']
        if r['snapshot_id'] is not None:
            ok = ok and r['snapshot_id'] in {x[0] for x in spark.sql(
                f'SELECT snapshot_id FROM {table}.history WHERE is_current_ancestor=true').collect()}
    return bool(ok)


def verify_recovered(checks, scenario, case, namespace, reference):
    spark = case.h.spark
    batch = case.batches[0]
    case.try_ingest(batch, reference)
    a, b = digests(spark, namespace), digests(spark, reference)
    checks.add(scenario, 'recovered Silver equals a clean build of the same batch (every table, every column)', a == b,
               recovered={k: v[0] for k, v in a.items()}, differing=[k for k in a if a[k] != b[k]])
    checks.add(scenario, 'receipts on lineage and equal to the namespace head', receipts_valid(spark, case, batch, namespace))


def c1(h, checks):
    case = Case(h, 'c1', '20410101', big=True)
    batch, other = case.batches
    ns = 'rc_c1_' + case.key
    op_id = case.op_id(batch, ns)
    outcome = {}

    def run():
        outcome['ingest'] = case.try_ingest(batch, ns, partitions=4)
    thread = threading.Thread(target=run)
    thread.start()
    killed = None
    deadline = time.monotonic() + 600
    while thread.is_alive() and time.monotonic() < deadline:
        op = case.cc.get('operations', op_id)
        if op and op.get('state') == 'RUNNING' and op.get('active_step') in ('observations', 'quarantine', 'events', 'mentions', 'gkg') \
                and op['active_step'] not in op['receipts']:
            subprocess.run(['docker', 'kill', STORE], check=True, capture_output=True)
            killed = {'step': op['active_step'], 'receipts_before': sorted(op['receipts']), 'at': now()}
            break
        time.sleep(0.01)
    thread.join(900)
    subprocess.run(['docker', 'start', STORE], check=True, capture_output=True)
    store_back = wait_store()
    op = case.op(batch, ns)
    checks.add('C1', 'S3 store killed during a RUNNING Silver step → UNRESOLVED',
               killed is not None and op['state'] == 'UNRESOLVED' and store_back,
               killed=killed, state=op['state'], active_step=op.get('active_step'), ingest=outcome.get('ingest'))
    if op['state'] != 'UNRESOLVED':
        return case
    fenced = case.reconcile(op_id, apply=True)
    checks.add('C1', 'apply refused while the crashed writer still holds the owner marker',
               'error' in fenced and 'owner' in fenced['error'].lower(), result=fenced)
    case.release()                       # writer thread has returned: proven stopped
    retry = case.try_ingest(batch, ns)
    case.release()                       # each refused attempt leaves the owner RUNNING (existing fencing)
    checks.add('C1', 'retry of the same operation refused while UNRESOLVED', 'Unknown commit lacks snapshot evidence' in retry,
               retry=retry)
    blocked = case.try_ingest(other, 'rc_c1b_' + case.key)
    case.release()
    checks.add('C1', 'guard: unrelated canonical work refused while UNRESOLVED', 'unfinished' in blocked, result=blocked)
    report = case.reconcile(op_id)
    checks.add('C1', 'evidence classifies the crashed step (COMMITTED or NOT_COMMITTED, never guessed)',
               report.get('outcome') in ('NOT_COMMITTED', 'COMMITTED'), report=report)
    applied = case.reconcile(op_id, apply=True)
    after = case.op(batch, ns)
    checks.add('C1', 'apply moves UNRESOLVED → FAILED with evidence, nothing else', applied.get('applied') and after['state'] == 'FAILED'
               and after['receipts'] == op['receipts'] and after['reconciled'][-1]['outcome'] == report['outcome'], applied=applied)
    blocked = case.try_ingest(other, 'rc_c1b_' + case.key)
    case.release()
    checks.add('C1', 'guard still refuses unrelated work after reconciliation (FAILED is unfinished)', 'unfinished' in blocked,
               result=blocked)
    resumed = case.try_ingest(batch, ns, partitions=4)
    checks.add('C1', 'the same operation resumes to COMPLETE', resumed == 'COMPLETE', result=resumed)
    final = case.op(batch, ns)
    again = case.reconcile(op_id, apply=True)
    checks.add('C1', 'repeated reconciliation is a no-op', again.get('outcome') == 'NOT_UNRESOLVED' and not again.get('applied')
               and case.op(batch, ns) == final, result=again)
    verify_recovered(checks, 'C1', case, ns, 'rc_c1ref_' + case.key)
    unblocked = case.try_ingest(other, 'rc_c1b_' + case.key)
    checks.add('C1', 'guard lifts only once the operation is COMPLETE', unblocked == 'COMPLETE', result=unblocked)
    return case


def c2(h, checks):
    case = Case(h, 'c2', '20410201')
    batch = case.batches[0]
    ns = 'rc_c2_' + case.key
    op_id = case.op_id(batch, ns)

    def lost(point):
        if point == 'COMMITTED:gkg':
            raise ConnectionError('injected: receipt lost after the real gkg commit')
    state = case.try_ingest(batch, ns, fault=lost)
    op = case.op(batch, ns)
    gkg_rows = h.spark.table(f'lake.{ns}.gkg').count()
    checks.add('C2', 'real gkg commit, receipt lost → UNRESOLVED without gkg receipt',
               op['state'] == 'UNRESOLVED' and op['active_step'] == 'gkg' and 'gkg' not in op['receipts'], ingest=state)
    case.release()
    env = {**os.environ}
    cli = subprocess.run([sys.executable, '-m', 'storage', 'reconcile-operation', op_id], cwd=ROOT, env=env,
                         capture_output=True, text=True)
    report = json.loads(cli.stdout.strip().splitlines()[-1]) if cli.returncode == 0 else {'stderr': cli.stderr[-400:]}
    checks.add('C2', 'CLI report: COMMITTED (one tagged snapshot, current, same input)', report.get('outcome') == 'COMMITTED'
               and not report.get('applied'), report=report)
    cli = subprocess.run([sys.executable, '-m', 'storage', 'reconcile-operation', op_id, '--apply'], cwd=ROOT, env=env,
                         capture_output=True, text=True)
    applied = json.loads(cli.stdout.strip().splitlines()[-1]) if cli.returncode == 0 else {'stderr': cli.stderr[-400:]}
    checks.add('C2', 'CLI apply → FAILED (retryable)', applied.get('applied') and case.op(batch, ns)['state'] == 'FAILED',
               applied=applied)
    snapshots_before = h.spark.sql(f'SELECT count(*) FROM lake.{ns}.gkg.snapshots').first()[0]
    resumed = case.try_ingest(batch, ns)
    snapshots_after = h.spark.sql(f'SELECT count(*) FROM lake.{ns}.gkg.snapshots').first()[0]
    checks.add('C2', 'resume adopts the existing commit: no second gkg write, no duplicate rows',
               resumed == 'COMPLETE' and snapshots_after == snapshots_before and
               h.spark.table(f'lake.{ns}.gkg').count() == gkg_rows, resumed=resumed,
               gkg_snapshots=[snapshots_before, snapshots_after], gkg_rows=gkg_rows)
    verify_recovered(checks, 'C2', case, ns, 'rc_c2ref_' + case.key)
    return case


def c3(h, checks):
    case = Case(h, 'c3', '20410301')
    first, second = case.batches
    ns = 'rc_c3_' + case.key
    built = case.try_ingest(first, ns)                     # non-empty pre-operation snapshots for the next operation
    op_id = case.op_id(second, ns)

    def lost(point):
        if point == 'COMMITTED:events':
            raise ConnectionError('injected: receipt lost after the real events commit')
    case.try_ingest(second, ns, fault=lost)
    case.release()
    op = case.op(second, ns)
    base = op['base_snapshots']['events']['snapshot_id']
    tagged = [r[0] for r in h.spark.sql(f'SELECT snapshot_id, summary FROM lake.{ns}.events.snapshots').collect()
              if r[1].get('m04.operation') == op_id]
    checks.add('C3', 'setup: second operation UNRESOLVED at events with one tagged commit over a non-empty base',
               built == 'COMPLETE' and op['state'] == 'UNRESOLVED' and base is not None and len(tagged) == 1,
               base=base, tagged=tagged)
    h.spark.sql(f"CALL lake.system.rollback_to_snapshot('{ns}.events', {base})")
    rolled = case.reconcile(op_id, apply=True)
    checks.add('C3', 'committed step rolled back → AMBIGUOUS, not applied, UNRESOLVED kept',
               rolled.get('outcome') == 'AMBIGUOUS' and not rolled.get('applied') and case.op(second, ns)['state'] == 'UNRESOLVED',
               result=rolled)
    h.spark.sql(f"CALL lake.system.expire_snapshots(table => '{ns}.events', snapshot_ids => array({tagged[0]}))")
    gone = not h.spark.sql(f'SELECT 1 FROM lake.{ns}.events.snapshots WHERE snapshot_id={tagged[0]}').count()
    expired = case.reconcile(op_id, apply=True)
    checks.add('C3', 'tagged snapshot expired: no tag, table at base, but the metadata log proves another snapshot was '
               'current → AMBIGUOUS', gone and expired.get('outcome') == 'AMBIGUOUS' and
               case.op(second, ns)['state'] == 'UNRESOLVED', result=expired)
    retry = case.try_ingest(second, ns)
    case.release()
    checks.add('C3', 'resume refused while AMBIGUOUS', 'Unknown commit lacks snapshot evidence' in retry, result=retry)
    blocked = case.try_ingest(first, 'rc_c3b_' + case.key)
    case.release()
    checks.add('C3', 'guard refuses unrelated work while AMBIGUOUS', 'unfinished' in blocked, result=blocked)
    return case


def c4(h, checks):
    from storage.bronze.remote import Bronze
    from storage.control import Control
    from storage.objects import Objects
    from ingestion.downloader.sources import expected_source
    case = Case(h, 'c4', '20410401')
    slot = slots_from('20410401', 4)[2]
    first = case.writer.promote(*archive(h.dir / 'archives-c4', 'events', 'main', slot, slots=slots_from('20410401', 4)))
    second = case.writer.promote(*archive(h.dir / 'archives-c4', 'events', 'main', slot, tag='rev',
                                          raw=b'\t'.join([b'z'] * 3) + b'\n', slots=slots_from('20410401', 4)))
    results = {}
    for role, dsn in (('ingestion', case.ingestion.control_dsn), ('worker', case.worker_dsn),
                      ('canonical', case.canonical.control_dsn)):
        if dsn is None:
            results[role] = 'no DSN configured'
            continue
        c = Control(dsn)
        try:
            Bronze(case.canonical, Objects(case.canonical, role='OWNER'), c).resolve(first['id'], 'reviewed: keep first')
            results[role] = 'resolved'
        except Exception as exc:
            results[role] = type(exc).__name__
        finally:
            c.close()
    chosen = [r['id'] for r in case.cc.rows('sources') if r.get('selected_by_resolution')]
    checks.add('C4', 'resolve-source: canonical allowed; ingestion and worker refused',
               results['canonical'] == 'resolved' and results['ingestion'] == 'InsufficientPrivilege'
               and results['worker'] in ('InsufficientPrivilege', 'no DSN configured') and chosen == [first['id']]
               and case.reader.registered(first['id'])['file_version_id'] == first['id'], roles=results)
    ns = 'rc_c4_' + case.key

    def lost(point):
        if point == 'COMMITTED:observations':
            raise ConnectionError('injected')
    case.try_ingest(case.batches[0], ns, fault=lost)
    case.release()
    as_ingestion = case.reconcile(case.op_id(case.batches[0], ns), apply=True, control=case.ic)
    checks.add('C4', 'reconcile --apply refused for the ingestion role', 'error' in as_ingestion, result=as_ingestion)
    return case


class Harness:
    def __init__(self, directory, ivy):
        from storage.config import Settings
        from storage.spark import session
        self.dir, self.ivy = Path(directory).resolve(), ivy
        os.environ['M04_SCRATCH'] = str(self.dir / 'scratch')
        self.spark = session(Settings.environment('CANONICAL'), options={
            'spark.jars.ivy': str(Path(ivy).resolve()), 'spark.ui.enabled': 'false',
            'spark.sql.catalog.lake.cache-enabled': 'false', 'spark.driver.memory': '2g'})


def main(directory, ivy):
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=False)
    checks = Checks(directory / 'result.json')
    begun = time.monotonic()
    h = Harness(directory, ivy)
    result = {'started_at': now(), 'databases': []}
    try:
        for case_fn in (c2, c3, c4, c1):
            case = case_fn(h, checks)
            result['databases'].append(case.db)
            case.close()
    except BaseException as exc:
        result['error'] = type(exc).__name__ + ': ' + str(exc)
        raise
    finally:
        result.update(finished_at=now(), duration_seconds=time.monotonic() - begun, checks=checks.items,
                      summary=checks.summary())
        atomic_json(directory / 'result.json', result)
        h.spark.stop()
    return 0 if not result['summary']['failed'] else 1


if __name__ == '__main__':
    sys.exit(main(sys.argv[1], sys.argv[2]))
