"""B′ local incremental-path qualification (scenarios A–F of the 2026-12-12 M3/M4 mission).

Real local services only: PostgreSQL (control + Iceberg JDBC catalog), SeaweedFS S3 (Bronze + warehouse), Kafka.
The stream under test runs as a separate long-running process (`processing.streaming.incremental`); this driver
plays the ingest service, injects failures at persistence boundaries, restarts the stream on the same durable state,
and finally compares the incremental Silver with the established full rebuild (`Silver.ingest`, full
`canonical_sql` from Bronze) and Gold (`Gold.compute`, the independent reference) on both.

Every check is recorded in RESULT_DIR/result.json; nothing is asserted silently.

Usage: python -m processing.bprime_local RESULT_DIR IVY

Schema prerequisite: the harness creates no schema. It runs against the control database named by M04_INGESTION_DSN /
M04_CANONICAL_DSN, which must hold the control migrations plus, applied in this order as the schema owner (m04_control),
`storage/sql/bprime-ledger.sql` and `storage/sql/bprime-stream.sql` (`SCHEMA`). `require_schema` checks this before any
write and names the missing part. `stream_database` provisions a disposable database with all of it (used by the
PostgreSQL trigger tests). The harness itself is not yet runnable against such a database: its fixed 2031 fixture slots
would collide with the create-only Bronze manifests of earlier runs, so an isolated run also needs per-run slot dates.
"""
from dataclasses import replace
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
from .bprime_fixtures import EMPTY, MISSING, SLOTS, archive
from .qualification import Checks, cpu_seconds, rss_mb

ROOT = Path(__file__).resolve().parent.parent
SCHEMA = ('bprime-ledger.sql', 'bprime-stream.sql')     # in order; both additive and re-runnable
TRIGGERS = ['slot_ledger_no_delete', 'slot_ledger_transition', 'stream_batches_immutable']


def stream_database(key):
    """A disposable control database with every migration the incremental path needs; never the shared one.

    `isolated_database` (M6) creates it with the control, Phase 2 and ledger migrations; this adds the rest of SCHEMA.
    Returns (name, superuser DSN, role DSNs incl. 'owner'); drop it with `bootstrap_local.drop_database`."""
    import psycopg
    from .bootstrap_local import isolated_database
    name, superuser, dsns = isolated_database(key)
    with psycopg.connect(dsns['owner'], autocommit=True) as c, c.transaction():
        for f in SCHEMA[1:]:
            c.execute((ROOT / 'storage/sql' / f).read_text())
    return name, superuser, dsns


def require_schema(control):
    """Refuse to start unless the control database has the current SCHEMA (read-only catalog queries)."""
    row = control.connection.execute(
        '''SELECT to_regclass('m04.slot_ledger') IS NOT NULL AS ledger,
                  to_regclass('m04.stream_batches') IS NOT NULL AS batches,
                  (SELECT pg_get_constraintdef(oid) FROM pg_constraint
                    WHERE conname='slot_ledger_state_check' AND conrelid=to_regclass('m04.slot_ledger')) AS states,
                  (SELECT coalesce(array_agg(tgname::text ORDER BY tgname), '{}') FROM pg_trigger
                    WHERE NOT tgisinternal
                      AND tgrelid IN (to_regclass('m04.slot_ledger'), to_regclass('m04.stream_batches'))) AS triggers'''
    ).fetchone()
    missing = [what for what, ok in (
        ('m04.slot_ledger', row['ledger']), ('m04.stream_batches', row['batches']),
        ('HISTORICAL_COMMITTED state', 'HISTORICAL_COMMITTED' in (row['states'] or '')),
        ('triggers ' + ', '.join(TRIGGERS), list(row['triggers']) == TRIGGERS)) if not ok]
    if missing:
        raise RuntimeError('Control database lacks the B′ incremental schema (' + '; '.join(missing) + '). Apply '
                           + ' then '.join('storage/sql/' + f for f in SCHEMA) + ' as m04_control, or use stream_database')


class Harness:
    def __init__(self, directory, ivy):
        from confluent_kafka.admin import AdminClient, NewTopic
        from ingestion.publisher.kafka import KafkaPublisher, KafkaSettings
        from ingestion.publisher.security import client_config
        from storage.bronze.remote import Bronze
        from storage.config import Settings
        from storage.control import Control
        from storage.ledger import Ledger
        from storage.objects import Objects
        self.dir, self.ivy = Path(directory).resolve(), ivy
        self.key = uuid.uuid4().hex[:10]
        self.bootstrap = os.environ.get('BPRIME_KAFKA_BOOTSTRAP', 'localhost:9092')
        self.prefix = 'bp-' + self.key
        self.ledger_id = 'bp-local-' + self.key
        self.namespace = 'bp_' + self.key
        self.epoch = 'bp_' + self.key
        self.topics = [self.prefix + '.' + d for d in ('events', 'mentions', 'gkg')]
        ingestion = Settings.environment('INGESTION')
        self.canonical = replace(Settings.environment('CANONICAL'), namespace=self.namespace)
        self.ic, self.cc = Control(ingestion.control_dsn), Control(self.canonical.control_dsn)
        require_schema(self.cc)                        # before any topic, Bronze or ledger write
        self.writer = Bronze(ingestion, Objects(ingestion, role='BRONZE'), self.ic)
        self.reader = Bronze(self.canonical, Objects(self.canonical, role='OWNER'), self.cc)
        self.ledger = Ledger(self.ic, self.ledger_id)
        self.view = Ledger(self.cc, self.ledger_id)
        self.admin = AdminClient(client_config(self.bootstrap))
        for f in self.admin.create_topics([NewTopic(t, 3, 1) for t in self.topics]).values():
            f.result(15)
        self.publisher = KafkaPublisher(KafkaSettings(bootstrap_servers=self.bootstrap, topic_prefix=self.prefix))
        self.config = self.dir / 'stream.json'
        atomic_json(self.config, {'schema': 'bprime-stream-v1', 'stream_id': 'bp-stream-' + self.key,
                                  'ledger_id': self.ledger_id, 'namespace': self.namespace, 'bootstrap': self.bootstrap,
                                  'topics': self.topics,
                                  'starting_offsets': {t: {str(p): 0 for p in range(3)} for t in self.topics},
                                  'max_offsets': 20000, 'trigger_seconds': 2, 'tick_seconds': 3})
        self.run_dir = self.dir / 'stream'
        self.proc = None
        self.processes = []

    # -- ingest service ----------------------------------------------------------------------------------------
    def ingest(self, dataset, feed, slot, *, fault=None, raw=None, tag=''):
        from storage.ledger import ingest
        if (dataset, feed, slot) in MISSING:
            return self.ledger.missing(dataset, feed, slot, {'kind': 'synthetic-upstream-absence'})

        def inject(point):
            if point == fault:
                raise InterruptedError('Injected ingest failure at ' + point)
        metadata, path = archive(self.dir / 'archives', dataset, feed, slot, raw=raw, tag=tag)
        return ingest(self.writer, self.ledger, self.publisher, self.epoch, metadata, path, fault=inject)

    def ingest_slot(self, slot, only=None):
        for d in ('events', 'mentions', 'gkg'):
            for f in ('main', 'translingual'):
                if only is None or (d, f) in only:
                    self.ingest(d, f, slot)

    def end_offsets(self):
        from confluent_kafka import TopicPartition
        from confluent_kafka.admin import OffsetSpec
        result = {}
        for t in self.topics:
            for p in range(3):
                tp = TopicPartition(t, p)
                result[f'{t}:{p}'] = self.admin.list_offsets({tp: OffsetSpec.latest()})[tp].result(10).offset
        return result

    # -- stream process ----------------------------------------------------------------------------------------
    def start(self, fault=None):
        log = (self.dir / 'logs').resolve()
        log.mkdir(exist_ok=True)
        name = f'stream-{len(self.processes)}' + (f'-{fault.replace(":", "_")}' if fault else '')
        handle = (log / (name + '.log')).open('wb')
        cmd = [sys.executable, '-m', 'processing.streaming.incremental', str(self.config), str(self.run_dir), self.ivy]
        if fault:
            cmd += ['--fault', fault]
        self.proc = subprocess.Popen(cmd, cwd=ROOT, stdout=handle, stderr=subprocess.STDOUT)
        self.processes.append({'name': name, 'pid': self.proc.pid, 'fault': fault, 'started_at': now()})
        return self.proc

    def status(self):
        path = self.run_dir / 'status.json'
        return json.loads(path.read_text()) if path.exists() else {}

    def wait(self, predicate, timeout=300, what=''):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            if predicate():
                return True
            if self.proc is not None and self.proc.poll() is not None:
                if predicate():
                    return True
                raise RuntimeError(f'Stream exited ({self.proc.returncode}) while waiting for {what}')
            time.sleep(1)
        raise TimeoutError('Timed out waiting for ' + what)

    def exited(self, timeout=180):
        code = self.proc.wait(timeout)
        self.processes[-1].update(exit_code=code, finished_at=now())
        return code

    def stop(self):
        self.proc.send_signal(signal.SIGTERM)
        return self.exited()

    def release_after_crash(self):
        """Operator recovery of the existing owner contract: only after the old process is proven gone."""
        pid = self.processes[-1]['pid']
        try:
            os.kill(pid, 0)
            raise RuntimeError('Previous stream process is still alive')
        except ProcessLookupError:
            pass
        owner = self.cc.get('owners', 'canonical')
        if owner and owner['state'] == 'RUNNING':
            self.cc.release_owner('canonical', owner['token'], previous_owner_stopped=True)
            return owner['token']
        return None

    # -- observations ------------------------------------------------------------------------------------------
    def state(self, dataset, feed, slot):
        row = self.view.row(dataset, feed, slot)
        return row['state'] if row else 'ABSENT'

    def slot_complete(self, slot):
        return self.view.slots().get(slot, {}).get('state') == 'COMPLETE'

    def batches(self):
        return self.cc.connection.execute('SELECT batch_id, plan, result FROM m04.stream_batches WHERE stream_id=%s '
                                          'ORDER BY batch_id', ('bp-stream-' + self.key,)).fetchall()

    def close(self):
        if self.proc is not None and self.proc.poll() is None:
            self.proc.send_signal(signal.SIGTERM)
            self.proc.wait(120)
        self.publisher.close()
        self.ic.close()
        self.cc.close()


def scenario(h, checks):
    """A–D and F against one long-running stream, with restarts only where a scenario demands one."""
    S = SLOTS
    resources = []

    def sample(label):
        if h.proc is not None and h.proc.poll() is None:
            resources.append({'at': now(), 'label': label, 'cpu_s': cpu_seconds(h.proc.pid), 'rss_mb': rss_mb(h.proc.pid)})

    # A. Basic continuous operation -----------------------------------------------------------------------------
    h.start()
    h.wait(lambda: h.status().get('state') in ('RUNNING', 'IDLE'), 600, 'stream start')
    first = h.status()
    sample('started')
    h.ingest_slot(S[0])
    h.wait(lambda: h.slot_complete(S[0]), 300, 'slot 0 complete')
    after0 = h.batches()
    checks.add('A', 'slot 0 consumed by the running stream', h.slot_complete(S[0]), batches=len(after0))
    sample('slot0')
    h.ingest_slot(S[1])
    h.wait(lambda: h.slot_complete(S[1]), 300, 'slot 1 complete')
    after1 = h.batches()
    second = h.status()
    checks.add('A', 'slot 1 consumed without restart', h.slot_complete(S[1]) and second['run_id'] == first['run_id']
               and second['pid'] == first['pid'] and h.proc.poll() is None,
               run_id=second['run_id'], pid=second['pid'], processes=len(h.processes))
    new = [b for b in after1 if b['batch_id'] > max(x['batch_id'] for x in after0)]
    touched = {d: sum(b['result']['touched_keys'][d] for b in new) for d in ('events', 'mentions', 'gkg')}
    rows = {d: new[-1]['result']['table_rows'][d]['records'] for d in touched}
    checks.add('A', 'slot 1 batches recompute only the touched keys, not the namespace',
               all(0 < touched[d] < rows[d] for d in touched), touched_keys=touched, canonical_rows_after=rows,
               batch_ids=[b['batch_id'] for b in new])
    sample('slot1')

    # B. Incomplete input -----------------------------------------------------------------------------------------
    h.ingest_slot(S[2], only={('events', 'main'), ('mentions', 'main')})
    h.wait(lambda: h.state('mentions', 'main', S[2]) == 'CONSUMED' and h.state('events', 'main', S[2]) == 'CONSUMED',
           300, 'partial slot 2')
    time.sleep(8)   # let reconciliation ticks run: nothing may complete the slot
    checks.add('B', 'partial slot stays INCOMPLETE', not h.slot_complete(S[2]), slot=h.view.slots().get(S[2]))

    # C. Ordering, delays, duplicates -----------------------------------------------------------------------------
    h.ingest_slot(S[3])                      # out of order: slot 3 before the rest of slot 2
    h.wait(lambda: h.slot_complete(S[3]), 300, 'slot 3 complete')
    checks.add('C', 'later slot completes while an earlier slot is incomplete',
               h.slot_complete(S[3]) and not h.slot_complete(S[2]), slot3=h.view.slots()[S[3]])
    states3 = {k: v for k, v in h.view.slots()[S[3]]['sources'].items()}
    checks.add('C', 'MISSING and valid-empty sources are terminal, never zero-filled data',
               states3['mentions/translingual'] == 'MISSING' and states3['events/translingual'] == 'CONSUMED',
               sources=states3)
    # Data before marker: publish gkg/main of slot 2 but write its marker only after the stream has its rows.
    from storage.ledger import marker as make_marker
    from storage.publication import publish
    metadata, path = archive(h.dir / 'archives', 'gkg', 'main', S[2])
    row = h.writer.promote(metadata, path)
    manifest = h.writer.registered(row['id'])
    h.ledger.acquired(manifest, row)
    publication = publish(h.writer, row['id'], h.publisher, h.epoch)
    offsets = h.end_offsets()
    h.wait(lambda: covered(h, offsets), 300, 'rows of the unmarked version committed')
    time.sleep(4)
    checks.add('C', 'rows without a marker are not CONSUMED', h.state('gkg', 'main', S[2]) == 'ACQUIRED')
    h.ledger.published(manifest, make_marker(publication))
    h.wait(lambda: h.state('gkg', 'main', S[2]) == 'CONSUMED', 120, 'reconciliation consumes late marker')
    consumed = h.view.row('gkg', 'main', S[2])['consumed']
    checks.add('C', 'marker after data is consumed by reconciliation', consumed.get('by') == 'reconciliation',
               consumed=consumed)
    # Delayed arrival of the remaining slot-2 sources.
    h.ingest_slot(S[2], only={('events', 'translingual'), ('mentions', 'translingual'), ('gkg', 'translingual')})
    h.wait(lambda: h.slot_complete(S[2]), 300, 'slot 2 complete after delayed sources')
    checks.add('C', 'delayed sources complete the slot', h.slot_complete(S[2]))
    # Duplicate source delivery and duplicate marker.
    before = h.end_offsets()
    again = h.ingest('events', 'main', S[0])
    checks.add('C', 'duplicate source delivery: no re-publication, ledger unchanged',
               h.end_offsets() == before and again['state'] == 'CONSUMED')
    row0 = h.view.row('events', 'main', S[0])
    m0 = h.writer.registered(row0['file_version_id'])
    try:
        h.ledger.published(m0, row0['marker'])
        identical = 'accepted'
    except Exception as exc:
        identical = type(exc).__name__
    try:
        h.ledger.published(m0, {**row0['marker'], 'expected_records': row0['marker']['expected_records'] + 1})
        different = 'accepted'
    except Exception as exc:
        different = type(exc).__name__
    checks.add('C', 'identical repeated marker is a no-op; a different one is refused',
               identical == 'accepted' and different == 'LedgerConflict', identical=identical, different=different)
    try:
        h.ic.connection.execute("UPDATE m04.slot_ledger SET state='PUBLISHED' WHERE ledger_id=%s AND dataset='events' "
                                "AND feed='main' AND slot=%s", (h.ledger_id, S[0]))
        invalid = 'accepted'
    except Exception as exc:
        invalid = type(exc).__name__
    checks.add('C', 'invalid transition CONSUMED -> PUBLISHED rejected by PostgreSQL', invalid != 'accepted',
               error=invalid)
    # Revised upstream version of an already consumed source: refused, nothing written to the ledger.
    raw = b'\t'.join([b'1'] * 3) + b'\n'
    try:
        h.ingest('events', 'main', S[0], raw=raw, tag='revised')
        revised = 'accepted'
    except Exception as exc:
        revised = type(exc).__name__
    checks.add('C', 'revised source version refused (explicit resolution required)',
               revised == 'LedgerConflict' and h.view.row('events', 'main', S[0])['file_version_id'] == row0['file_version_id'],
               result=revised)
    # Duplicate Kafka messages: re-produce the exact bytes of slot-1 events from the topic.
    from confluent_kafka import Consumer as KafkaConsumer, TopicPartition
    from ingestion.publisher.security import client_config
    v1 = h.view.row('events', 'main', S[1])
    consumer = KafkaConsumer({**client_config(h.bootstrap), 'group.id': 'bp-dup-' + h.key, 'enable.auto.commit': False})
    copies = []
    for key, (start, end) in v1['marker']['ranges'].items():
        topic, p = key.rsplit(':', 1)
        consumer.assign([TopicPartition(topic, int(p), start)])
        while True:
            msg = consumer.poll(10)
            if msg is None or msg.offset() >= end:
                break
            copies.append((topic, msg.key(), msg.value(), 0))
    consumer.close()
    seen = len(h.batches())
    receipts = h.publisher.publish_batch(copies)
    checks.add('C', 'duplicate Kafka messages produced', copies and not any(r['error'] for r in receipts),
               messages=len(copies))
    target = h.end_offsets()
    h.wait(lambda: covered(h, target), 300, 'duplicate batch processed')
    dup = h.batches()[seen:]
    appended = {n: sum(b['result']['appended'].get(n, 0) for b in dup) for n in ('observations', 'quarantine', 'events', 'mentions', 'gkg')}
    checks.add('C', 'duplicate Kafka messages add no Silver rows and change no ledger state',
               dup and not any(appended.values()) and not any(b['result']['consumed'] for b in dup),
               batches=[b['batch_id'] for b in dup], incoming=[b['result']['counts'] for b in dup], appended=appended)
    sample('after C')

    # F. Idle behaviour, then new work after idle ---------------------------------------------------------------
    time.sleep(6)
    idle_start = (cpu_seconds(h.proc.pid), time.monotonic(), h.status().get('ticks', 0), len(h.batches()))
    time.sleep(30)
    idle_end = (cpu_seconds(h.proc.pid), time.monotonic(), h.status().get('ticks', 0), len(h.batches()))
    share = (idle_end[0] - idle_start[0]) / (idle_end[1] - idle_start[1])
    status = h.status()
    checks.add('F', 'idle: no busy loop (CPU share of one core over 30 s)', share < 0.25,
               cpu_share=round(share, 4), ticks=idle_end[2] - idle_start[2], new_batches=idle_end[3] - idle_start[3])
    checks.add('F', 'idle: status remains meaningful', status.get('state') == 'IDLE' and
               not any((status.get('kafka_lag') or {'x': 1}).values()) and status['ticks'] > idle_start[2],
               status={k: status.get(k) for k in ('state', 'ticks', 'last_batch', 'ledger', 'slots_complete', 'kafka_lag')})
    sample('idle')
    h.ingest_slot(S[4])
    h.wait(lambda: h.slot_complete(S[4]), 300, 'slot 4 after idle')
    checks.add('F', 'new work discovered after idle', h.slot_complete(S[4]) and h.status()['pid'] == first['pid'])
    sample('slot4')
    # Graceful shutdown and restart from persisted state.
    batches_before = len(h.batches())
    code = h.stop()
    owner = h.cc.get('owners', 'canonical')
    checks.add('F', 'graceful SIGTERM: exit 0, owner STOPPED, status STOPPED',
               code == 0 and owner['state'] == 'STOPPED' and h.status().get('state') == 'STOPPED', exit_code=code)
    h.start()
    h.wait(lambda: h.status().get('state') in ('RUNNING', 'IDLE') and h.status().get('pid') == h.proc.pid, 600, 'restart')
    time.sleep(10)
    checks.add('F', 'restart resumes without reprocessing committed batches', len(h.batches()) == batches_before,
               batches=len(h.batches()))
    h.ingest_slot(S[5], only={('events', 'main'), ('mentions', 'main'), ('gkg', 'main')})
    h.wait(lambda: all(h.state(d, 'main', S[5]) == 'CONSUMED' for d in ('events', 'mentions', 'gkg')), 300, 'slot 5')
    checks.add('F', 'restarted stream processes new work', True)

    # D. Crash and recovery at persistence boundaries ------------------------------------------------------------
    # D1: Bronze registered, ledger not updated (ingest crash).
    try:
        h.ingest('events', 'translingual', S[5], fault='BRONZE_REGISTERED')
    except InterruptedError:
        pass
    d1 = h.state('events', 'translingual', S[5])
    h.ingest('events', 'translingual', S[5])
    h.wait(lambda: h.state('events', 'translingual', S[5]) == 'CONSUMED', 300, 'D1 converge')
    checks.add('D', 'D1 Bronze written, ledger not: retry converges', d1 == 'ABSENT', after_crash=d1)
    # D2: Kafka publication complete, marker not written.
    before = h.end_offsets()
    try:
        h.ingest('mentions', 'translingual', S[5], fault='KAFKA_PUBLISHED')
    except InterruptedError:
        pass
    sent = h.end_offsets()
    d2 = h.state('mentions', 'translingual', S[5])
    h.ingest('mentions', 'translingual', S[5])
    h.wait(lambda: h.state('mentions', 'translingual', S[5]) == 'CONSUMED', 300, 'D2 converge')
    checks.add('D', 'D2 published, marker not: retry writes marker without re-sending',
               d2 == 'ACQUIRED' and h.end_offsets() == sent and sent != before, after_crash=d2)
    # D3–D6: hard kill of the stream inside a batch at each boundary; restart on the same checkpoint, ledger and
    # warehouse. Each crash batch carries a fresh slot, so the boundary is crossed with real new data.
    for stage, slot in (('COMMITTED_OBSERVATIONS', S[6]), ('SILVER_COMMITTED', S[7]),
                        ('LEDGER_COMMITTED', S[8]), ('BEFORE_SPARK_COMMIT', S[9])):
        previous = h.stop()
        h.start(fault=stage + ':kill')
        h.wait(lambda: h.status().get('pid') == h.proc.pid, 600, 'fault run start')
        nbatch = len(h.batches())
        h.ingest_slot(slot)
        code = h.exited(300)
        at_crash = {'batches': len(h.batches()), 'ledger': h.view.slots().get(slot),
                    'injected': (h.run_dir / f'injected-{stage}.json').exists()}
        token = h.release_after_crash()
        h.start()
        h.wait(lambda: h.status().get('pid') == h.proc.pid, 600, 'restart after ' + stage)
        h.wait(lambda: h.slot_complete(slot), 300, 'slot complete after ' + stage)
        after = h.batches()
        ids = [b['batch_id'] for b in after]
        ops = [o for o in h.cc.rows('operations') if o.get('kind') == 'bprime-silver' and o.get('namespace') == h.namespace]
        checks.add('D', f'{stage}: hard kill, explicit owner release, restart converges',
                   code == 137 and at_crash['injected'] and h.slot_complete(slot) and len(ids) == len(set(ids)) and
                   all(o['state'] == 'COMPLETE' for o in ops),
                   exit_code=code, previous_stop=previous, batches_before=nbatch, at_crash=at_crash,
                   batches_after=len(after), released_owner=bool(token),
                   unfinished_operations=[o['id'][:12] for o in ops if o['state'] != 'COMPLETE'])
    sample('after D')
    final = h.stop()
    checks.add('F', 'final graceful stop', final == 0)
    return resources


def covered(h, target):
    batches = h.batches()
    if not batches:
        return False
    end = batches[-1]['plan']['offsets']['end']
    return all(end[k.rsplit(':', 1)[0]][k.rsplit(':', 1)[1]] >= v for k, v in target.items())


def compare_with_rebuild(h, checks):
    """E: incremental Silver vs full rebuild, then Gold.compute (m05-v1, m05-v2) on both, exact."""
    from processing.comparison import compare_all
    from processing.streaming.job import spark_session
    from storage.gold import Gold, attribute_slot_quality, coverage_rows, rejected_slots
    from storage.manifests import artifact
    from storage.silver import Silver
    from storage.spark import table_identity
    consumed = h.view.rows('CONSUMED')
    versions = sorted(r['file_version_id'] for r in consumed)
    batch_id = 'bp_rebuild_' + h.key
    h.writer.freeze(batch_id, versions, *artifact())
    rebuild = replace(h.canonical, namespace='bpref_' + h.key)
    spark = spark_session(rebuild, h.ivy)
    result = {}
    try:
        operation = Silver(rebuild, h.reader, spark).ingest(batch_id)
        result['rebuild_operation'] = operation['id']
        names = ('observations', 'quarantine', 'events', 'mentions', 'gkg')
        inc = {n: spark.table(f'lake.{h.namespace}.{n}') for n in names}
        ref = {n: spark.table(f'lake.{rebuild.namespace}.{n}') for n in names}
        for n in names:
            a, b = inc[n].drop('ingested_at', 'raw_b64'), ref[n].drop('ingested_at', 'raw_b64')
            diff = (a.exceptAll(b).count(), b.exceptAll(a).count())
            keys = 'row_id' if n in ('observations', 'quarantine') else 'business_key'
            dup = a.groupBy(keys).count().filter('count>1').count()
            checks.add('E', f'Silver {n}: incremental == rebuild (multiset, all columns but ingested_at/raw_b64)',
                       a.schema == b.schema and diff == (0, 0) and dup == 0,
                       rows=a.count(), rebuild_rows=b.count(), only_incremental=diff[0], only_rebuild=diff[1],
                       duplicate_keys=dup, schema_equal=a.schema == b.schema)
        status = {n: {r['status']: r['count'] for r in inc[n].groupBy('status').count().collect()} for n in ('events', 'mentions', 'gkg')}
        reused = inc['gkg'].filter("array_contains(quality_flags,'RECORD_ID_REUSED')").count()
        checks.add('E', 'fixture exercised DISPUTED, RECORD_ID_REUSED, quarantine and parser rejects',
                   status['events'].get('DISPUTED', 0) > 0 and reused > 0 and inc['quarantine'].count() > 0 and
                   any(r['marker']['counts']['rejected'] for r in consumed), status=status, record_id_reused=reused,
                   quarantine=inc['quarantine'].count(),
                   parser_rejects=sum(r['marker']['counts']['rejected'] for r in consumed))
        # Gold on both Silver states with the same coverage (the reference Gold.compute; its code is unchanged).
        manifests = {v: h.reader.registered(v) for v in versions}
        sources = [{'id': v, 'state': 'REGISTERED', 'registered_at': '2031-01-01T00:00:00+00:00',
                    'source': {'dataset': m['dataset'], 'feed': m['feed'], 'slot': m['source_slot_utc']}}
                   for v, m in manifests.items()]
        start = datetime(2031, 1, 1, tzinfo=timezone.utc)
        ends = [start + timedelta(minutes=15 * k) for k in (1, 4, 6)]
        as_of = start + timedelta(hours=3)
        all_ends = sorted({e - timedelta(days=k) for e in ends for k in range(29)})
        rows = coverage_rows(all_ends, as_of, sources, set(versions))
        rejected = {(r.file_version_id, r.dataset) for r in inc['quarantine'].select('file_version_id', 'dataset').distinct().collect()}
        rejected |= {(r['file_version_id'], r['dataset']) for r in consumed if r['marker']['counts']['rejected']}
        engine = object.__new__(Gold)
        engine.spark = spark
        for policy in ('m05-v1', 'm05-v2'):
            cov = ([(e, w, d, m, s, False if rejected else q) for e, w, d, m, s, q in rows] if policy == 'm05-v1'
                   else attribute_slot_quality(rows, rejected_slots(sources, rejected)))
            frames = lambda side: {n: side[n] for n in ('events', 'mentions', 'gkg', 'quarantine', 'observations')}
            a = engine.compute(frames(inc), ends, as_of, 'g-' + h.key, cov, quality_policy=policy)
            a = {k: v.localCheckpoint() for k, v in a.items()}
            b = engine.compute(frames(ref), ends, as_of, 'g-' + h.key, cov, quality_policy=policy)
            for name in a:
                exact = compare_all(a[name], b[name], atol=0.0, rtol=0.0)
                checks.add('E', f'Gold {policy} {name}: incremental Silver == rebuild Silver (exact, every column)',
                           exact['result'] == 'PASS', rows=exact['rows'], expected_rows=exact['expected_rows'],
                           mismatches=exact['mismatch_count'])
                if name == 'windows':
                    q = a[name].groupBy('quality_complete').count().collect()
                    result[f'{policy}_windows_quality'] = {str(r['quality_complete']): r['count'] for r in q}
        # Q* of every batch against an independent full-table diff of consecutive canonical snapshots.
        qstar_checks(h, spark, checks)
    finally:
        spark.stop()
    return result


def qstar_checks(h, spark, checks):
    from pyspark.sql import functions as F
    from storage.silver_incremental import QUARTER
    batches = h.batches()
    previous = None
    bad = []
    for b in batches:
        receipts = b['result']['receipts']
        if previous is None:
            op = h.cc.get('operations', b['result']['operation'])
            previous = {n: op['base_snapshots'][n]['snapshot_id'] for n in ('events', 'mentions', 'gkg')}
        current = {n: receipts.get(n) for n in ('events', 'mentions', 'gkg')}
        expected = set()
        flips = set()
        for n in ('events', 'mentions', 'gkg'):
            def snap(sid):
                table = f'lake.{h.namespace}.{n}'
                if sid is None:
                    return spark.table(table).limit(0)
                return spark.read.format('iceberg').option('versionAsOf', sid).load(table)
            old, new = snap(previous[n]), snap(current[n])
            delta = new.exceptAll(old).unionByName(old.exceptAll(new))
            expected |= {r[0] for r in delta.select(F.expr(QUARTER.format(c='observed_at'))).distinct().collect()}
            if n == 'events':
                o = old.select('event_id', (F.col('status') == 'DISPUTED').alias('was'))
                w = new.select('event_id', (F.col('status') == 'DISPUTED').alias('now'))
                flips = {r.event_id for r in w.join(o, 'event_id', 'full')
                         .filter(F.coalesce('was', F.lit(False)) != F.coalesce('now', F.lit(False))).collect()}
        if flips:
            mentions = spark.read.format('iceberg').option('versionAsOf', current['mentions']).load(f'lake.{h.namespace}.mentions') \
                if current['mentions'] else None
            if mentions is not None:
                expected |= {r[0] for r in mentions.filter(F.col('event_id').isin(sorted(flips)))
                             .select(F.expr(QUARTER.format(c='observed_at'))).distinct().collect()}
        recorded = set(b['result']['changed_quarters'])
        if recorded != expected:
            bad.append({'batch': b['batch_id'], 'recorded': sorted(recorded), 'expected': sorted(expected)})
        previous = {n: current[n] if current[n] is not None else previous[n] for n in current}
    checks.add('E', 'Q* of every batch equals an independent full-snapshot diff', not bad, batches=len(batches),
               mismatches=bad[:5])


def main(directory, ivy):
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=False)
    checks = Checks(directory / 'result.json')
    begun, started = time.monotonic(), now()
    h = Harness(directory, ivy)
    result = {'started_at': started, 'key': h.key, 'ledger_id': h.ledger_id, 'namespace': h.namespace,
              'topics': h.topics, 'stream_config': str(h.config)}
    try:
        result['resources'] = scenario(h, checks)
        result['scenario_seconds'] = time.monotonic() - begun
        result['comparison'] = compare_with_rebuild(h, checks)
        result['ledger'] = {r['slot'] + '/' + r['dataset'] + '/' + r['feed']: r['state'] for r in h.view.rows()}
        result['slots'] = h.view.slots()
        result['batches'] = [{'batch_id': b['batch_id'], 'offsets': b['plan']['offsets'],
                              **{k: b['result'][k] for k in ('counts', 'touched_keys', 'changed_quarters', 'consumed')}}
                             for b in h.batches()]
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
