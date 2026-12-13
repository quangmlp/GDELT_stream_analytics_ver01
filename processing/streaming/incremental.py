"""B′ long-running incremental stream: Kafka → incremental Silver → slot ledger (data flow §3, §4, §7).

One Structured Streaming query over the destination's topics, `processingTime` trigger, `foreachBatch`:

    batch n (offsets [start_n, end_n) from Spark's offset log, written before execution)
      1–2. decode with the registered Bronze manifests → `IncrementalSilver.apply_batch` (Iceberg, receipts)
      3.   one PostgreSQL transaction: the (stream, n) batch marker + every PUBLISHED version that the committed
           Silver now reproduces exactly and whose marker ranges lie below end_n → CONSUMED
      8.   return → Spark commit log

Between batches a reconciliation tick (bounded interval, same single execution thread) consumes versions whose
marker arrived after their rows, and refreshes `status.json` (state, last batch, pending versions, Kafka lag).

Semantics: Spark gives at-least-once execution of a batch (same offsets and batchId on retry). Idempotent effects come
from deterministic row identities, receipted Iceberg steps, the immutable batch marker and the guarded ledger
transitions. Exactly-once processing is not claimed.

Writer fencing follows the existing contract: the process holds the persistent `canonical` owner for its lifetime
(STOPPED on graceful exit, left RUNNING after a crash; restart then needs an explicit release once the old
process is proven stopped) and a session advisory lock on the stream.

Usage: python -m processing.streaming.incremental CONFIG RUN_DIR IVY [--fault STAGE[:kill]] [--seconds N]
"""
from dataclasses import replace
from datetime import datetime
import json
import os
from pathlib import Path
import signal
import sys
import time
import uuid
from threading import Event

from storage.local import atomic_json, locked, now

SCHEMA_VERSION = 'bprime-stream-v1'
IDENTITY = ('schema', 'stream_id', 'ledger_id', 'namespace', 'topics', 'starting_offsets')


def load_config(path):
    config = json.loads(Path(path).read_text())
    missing = [k for k in (*IDENTITY, 'bootstrap') if k not in config]
    if config.get('schema') != SCHEMA_VERSION or missing:
        raise ValueError(f'Unsupported stream configuration; missing {missing}')
    if set(config['starting_offsets']) != set(config['topics']):
        raise ValueError('Starting offsets must name every subscribed topic')
    return config


def consumable(rows, marker, end_offsets):
    """CONSUMED rule (data flow §3) for one version: offsets cover the marker and Silver reproduces the publisher.

    `rows` is the version's (count, output digest, bound violations) reconstructed from committed Silver
    observations + quarantine and immutable Bronze (`Stream.digests`, `control.bronze_digests`). Returns 'CONSUMED', 'PENDING' or raises on a contradiction."""
    for key, (_, end) in marker['ranges'].items():
        topic, partition = key.rsplit(':', 1)
        if int(end_offsets.get(topic, {}).get(partition, -1)) < end:
            return 'PENDING'
    count, digest, bad = rows
    accepted = marker['counts']['accepted']
    if bad:
        raise ValueError('Silver holds rows of a parser-rejected or out-of-range row number')
    if count < accepted:
        return 'PENDING'   # cannot happen once offsets are covered unless rows were lost: kept visible, never consumed
    if count > accepted or digest != marker['output_sha256']:
        raise ValueError('Committed Silver differs from the published source version')
    return 'CONSUMED'


class Stream:
    def __init__(self, config, run_dir, spark, settings, control, bronze, ledger, *, fault=lambda stage: None):
        from storage.silver_incremental import IncrementalSilver
        self.config, self.run_dir, self.spark, self.settings = config, Path(run_dir), spark, settings
        self.c, self.bronze, self.ledger, self.fault = control, bronze, ledger, fault
        self.silver = IncrementalSilver(settings, bronze, spark)
        self.manifests = {}
        self.status = {'stream_id': config['stream_id'], 'state': 'STARTING', 'batches': 0, 'ticks': 0,
                       'run_id': uuid.uuid4().hex, 'pid': os.getpid(), 'started_at': now()}

    # -- helpers -------------------------------------------------------------------------------------------------
    def manifest(self, version):
        if version not in self.manifests:
            self.manifests[version] = self.bronze.registered(version)   # unregistered or conflicting: fail closed
        return self.manifests[version]

    def last_batch(self):
        return self.c.connection.execute(
            'SELECT batch_id, plan FROM m04.stream_batches WHERE stream_id=%s ORDER BY batch_id DESC LIMIT 1',
            (self.config['stream_id'],)).fetchone()

    def digests(self, versions):
        """Per version (count, digest, violations) from committed Silver; only the named versions are read.

        Counts come from the landed row numbers alone. The content proof (`control.bronze_digests`: publisher digest
        and per-row payload re-derived from immutable Bronze, ADR-010) runs only for versions whose landed count
        equals the marker's accepted count, the only case in which `consumable` compares digests; a smaller count is
        PENDING and a larger one a contradiction without it."""
        from dataclasses import replace
        from .control import archive_lines, bronze_digests, landed_rows
        import hashlib
        if not versions:
            return {}
        manifests = {v: self.manifest(v) for v in versions}
        bounds, accepted = {}, {}
        for v in versions:
            m = self.ledger.version_row(v)['marker']
            bounds[v] = (m['counts']['total'], frozenset(n for n, _ in m['rejected']))
            accepted[v] = m['counts']['accepted']
        p = self.silver.prefix
        scope = ','.join("'" + v + "'" for v in versions)
        frame = landed_rows(self.spark.sql(f'SELECT * FROM {p}.observations WHERE file_version_id IN ({scope})'),
                            self.spark.sql(f'SELECT * FROM {p}.quarantine WHERE file_version_id IN ({scope})'))
        counts = {r[0]: r[1] for r in frame.groupBy('file_version_id').count().collect()}
        full = [v for v in versions if counts.get(v, 0) == accepted[v] and accepted[v]]
        found = {v: (counts.get(v, 0), None, 0) for v in versions if v not in full}
        if full:
            read = archive_lines(replace(self.settings, control_dsn='', catalog_password=''))
            subset = frame.filter(frame.file_version_id.isin(full))
            found.update({v: (n, h, b) for v, n, h, b in subset.repartition('file_version_id').sortWithinPartitions(
                'file_version_id', 'row_number').rdd.mapPartitions(
                    lambda part: bronze_digests(part, manifests, bounds, read)).collect()})
        return {v: found.get(v, (0, hashlib.sha256().hexdigest(), 0)) if counts.get(v, 0) == 0 else found[v]
                for v in versions}

    def ready(self, end_offsets):
        """PUBLISHED versions that are now consumable, with their evidence."""
        published = [r['file_version_id'] for r in self.ledger.rows('PUBLISHED')]
        rows = self.digests(published)
        result = []
        for v in published:
            marker = self.ledger.version_row(v)['marker']
            if consumable(rows[v], marker, end_offsets) == 'CONSUMED':
                result.append((v, {'landed_rows': rows[v][0], 'parser_rejects': marker['counts']['rejected']}))
        return result

    # -- micro-batch -----------------------------------------------------------------------------------------------
    def process(self, frame, plan):
        from pyspark.sql import functions as F
        from storage.silver import SCHEMA
        from .envelopes import decode_partition
        sid = self.config['stream_id']
        done = self.c.connection.execute('SELECT plan FROM m04.stream_batches WHERE stream_id=%s AND batch_id=%s',
                                         (sid, plan['batch_id'])).fetchone()
        if done:
            if done['plan'] != plan:
                raise ValueError('Batch marker exists for different offsets: checkpoint and ledger disagree')
            return {'skipped': True}
        record = self.silver.operation(sid, plan)
        versions = [r[0] for r in frame.select(F.get_json_object(F.col('value').cast('string'), '$.file_version_id'))
                    .distinct().collect()]
        manifests = {v: self.manifest(v) for v in versions}
        stamp = datetime.fromisoformat(record['planned_at'])
        worker = replace(self.settings, control_dsn='', catalog_password='')
        evidence = self.settings.warehouse.rstrip('/') + '/transport-quarantine/' + sid
        incoming = self.spark.createDataFrame(frame.rdd.mapPartitions(lambda part: decode_partition(
            part, manifests, stamp, settings=worker, evidence_prefix=evidence)), SCHEMA)
        record = self.silver.apply_batch(record, incoming, fault=self.fault)
        self.fault('SILVER_COMMITTED')
        consumed = self.ready(plan['offsets']['end'])
        result = {'operation': record['id'], 'versions': sorted(versions), 'counts': record['counts'],
                  'touched_keys': record['touched_keys'], 'changed_quarters': record['changed_quarters'],
                  'appended': record['appended'], 'table_rows': record['table_rows'],
                  'receipts': {n: r['snapshot_id'] for n, r in record['receipts'].items()},
                  'consumed': [v for v, _ in consumed]}
        with self.c.transaction():
            self.c.connection.execute(
                'INSERT INTO m04.stream_batches(stream_id,batch_id,plan,result) VALUES (%s,%s,%s::jsonb,%s::jsonb)',
                (sid, plan['batch_id'], json.dumps(plan), json.dumps(result)))
            for v, info in consumed:
                self.ledger.consume(v, {'stream_id': sid, 'batch_id': plan['batch_id'], **info})
        self.fault('LEDGER_COMMITTED')
        self.status.update(state='RUNNING', batches=self.status['batches'] + 1, last_batch=plan['batch_id'],
                           last_batch_at=now(), last_batch_rows=sum(record['counts'].values()))
        return result

    def tick(self, admin=None):
        """Idle reconciliation: markers written after their rows were committed; status refresh. Never busy-loops."""
        last = self.last_batch()
        if last is not None:
            consumed = self.ready(last['plan']['offsets']['end'])
            if consumed:
                with self.c.transaction():
                    for v, info in consumed:
                        self.ledger.consume(v, {'stream_id': self.config['stream_id'], 'batch_id': last['batch_id'],
                                                'by': 'reconciliation', **info})
        counts = {s: 0 for s in ('MISSING', 'ACQUIRED', 'PUBLISHED', 'CONSUMED')}
        for r in self.c.connection.execute('SELECT state, count(*) n FROM m04.slot_ledger WHERE ledger_id=%s GROUP BY state',
                                           (self.ledger.id,)).fetchall():
            counts[r['state']] = r['n']
        slots = self.ledger.slots()
        lag = self.lag(admin, last) if admin is not None else None
        idle = not counts['ACQUIRED'] and not counts['PUBLISHED'] and (lag is None or not any(lag.values()))
        self.status.update(state='IDLE' if idle else 'RUNNING', ticks=self.status['ticks'] + 1, last_tick_at=now(),
                           ledger=counts, slots_complete=sum(s['state'] == 'COMPLETE' for s in slots.values()),
                           slots_incomplete=sum(s['state'] != 'COMPLETE' for s in slots.values()),
                           kafka_lag=lag, last_batch=last['batch_id'] if last else None)
        atomic_json(self.run_dir / 'status.json', self.status)

    def lag(self, admin, last):
        from confluent_kafka import TopicPartition
        from confluent_kafka.admin import OffsetSpec
        processed = last['plan']['offsets']['end'] if last else self.config['starting_offsets']
        result = {}
        for topic, parts in self.config['starting_offsets'].items():
            for p in parts:
                tp = TopicPartition(topic, int(p))
                high = admin.list_offsets({tp: OffsetSpec.latest()})[tp].result(10).offset
                result[f'{topic}:{p}'] = high - int(processed.get(topic, {}).get(p, parts[p]))
        return result


def run(config_path, run_dir, ivy, *, seconds=None, fault_spec=None):
    from confluent_kafka.admin import AdminClient
    from ingestion.publisher.security import Security, client_config
    from storage.bronze.remote import Bronze
    from storage.config import Settings
    from storage.control import Control
    from storage.ledger import Ledger
    from storage.manifests import serialize
    from storage.objects import Objects
    from .checkpoints import bind, boundary
    from .dispatcher import Dispatcher
    from storage.spark import session
    from .job import KAFKA_PACKAGE
    config = load_config(config_path)
    run_dir = Path(run_dir).resolve()
    run_dir.mkdir(parents=True, exist_ok=True)
    stop = Event()
    handlers = {s: signal.signal(s, lambda *_: stop.set()) for s in (signal.SIGINT, signal.SIGTERM)}
    stage, _, mode = (fault_spec or '').partition(':')

    def fault(point):
        if point != stage:
            return
        marker = run_dir / f'injected-{stage}.json'
        if marker.exists():
            return   # one-shot: the restarted process passes the same boundary normally
        atomic_json(marker, {'stage': stage, 'mode': mode or 'raise', 'pid': os.getpid(), 'at': now()})
        if mode == 'kill':
            os._exit(137)   # hard crash: no cleanup, no Spark commit, owner stays RUNNING
        raise InterruptedError('Injected failure at ' + stage)

    settings = replace(Settings.environment('CANONICAL'), namespace=config['namespace'])
    control = Control(settings.control_dsn)
    dispatcher = query = stream = None
    exit_status = 1
    # Runtime checks and Spark start-up come before ownership: a start-up failure leaves no owner marker behind.
    bronze = Bronze(settings, Objects(settings, role='OWNER'), control)
    # The Iceberg CachingCatalog (default on, 30 s expiry) served stale snapshot metadata after a commit in this
    # long-running session (run3: receipt lookup missed the batch's own MERGE). Every read here must see the latest
    # committed state (the dedup anti-join depends on it), so the stream disables the catalog cache.
    spark = session(settings, extra_packages=(KAFKA_PACKAGE,), options={
        'spark.jars.ivy': str(Path(ivy).resolve()), 'spark.ui.enabled': 'false', 'spark.driver.memory': '1g',
        'spark.sql.shuffle.partitions': '2', 'spark.sql.catalog.lake.cache-enabled': 'false'})
    with locked(run_dir / 'stream-lock'), control.lock('bprime-stream:' + config['stream_id']), \
            control.owner('canonical') as owner:
        try:
            stream = Stream(config, run_dir, spark, settings, control, bronze, Ledger(control, config['ledger_id']),
                            fault=fault)
            stream.status.update(owner_token=owner['token'])
            checkpoint = bind(run_dir / 'checkpoint', {k: config[k] for k in IDENTITY})
            dispatcher = Dispatcher(initializer=lambda: spark._jvm.org.apache.spark.sql.SparkSession
                                    .setActiveSession(spark._jsparkSession))
            starting = config['starting_offsets']

            def on_batch(frame, batch_id):
                plan = {'stream_id': config['stream_id'], 'batch_id': batch_id,
                        'offsets': boundary(checkpoint, batch_id, starting)}
                intent = checkpoint.with_name('checkpoint.batches') / f'{batch_id}.intent.json'
                intent.parent.mkdir(exist_ok=True)
                if intent.exists() and json.loads(intent.read_text()) != plan:
                    raise ValueError('Micro-batch retry input changed')
                intent.write_bytes(serialize(plan))
                dispatcher.call(stream.process, frame, plan)
                fault('BEFORE_SPARK_COMMIT')

            reader = (spark.readStream.format('kafka').option('kafka.bootstrap.servers', config['bootstrap'])
                      .option('subscribe', ','.join(sorted(config['topics'])))
                      .option('startingOffsets', json.dumps(starting))
                      .option('failOnDataLoss', 'true')
                      .option('maxOffsetsPerTrigger', config.get('max_offsets', 20000))
                      .options(**Security.environment().spark()).load())
            query = (reader.writeStream.foreachBatch(on_batch).option('checkpointLocation', str(checkpoint))
                     .trigger(processingTime=f"{config.get('trigger_seconds', 2)} seconds").start())
            admin = AdminClient(client_config(config['bootstrap']))
            interval = config.get('tick_seconds', 5)
            deadline = time.monotonic() + seconds if seconds else None
            tick, next_tick = None, time.monotonic()
            stream.status['state'] = 'RUNNING'
            while query.isActive and not stop.is_set() and (deadline is None or time.monotonic() < deadline):
                if tick is not None and tick.done():
                    tick.result()
                    tick = None
                if tick is None and time.monotonic() >= next_tick:
                    tick = dispatcher.submit(stream.tick, admin)
                    next_tick = time.monotonic() + interval
                query.awaitTermination(0.5)
            if tick is not None:
                tick.result()
            dispatcher.call(lambda: None)        # drain: no batch or tick is half-way
            if query.isActive:
                query.stop()
            if query.exception() is not None:
                raise RuntimeError(str(query.exception()))
            stream.status.update(state='STOPPED', stopped_at=now(),
                                 progress=[json.loads(p.json)['numInputRows'] for p in query.recentProgress])
            exit_status = 0
        except BaseException as exc:
            if stream is not None:
                stream.status.update(state='FAILED', error=type(exc).__name__ + ': ' + str(exc)[:500], failed_at=now())
            raise
        finally:
            if query is not None and query.isActive:
                query.stop()
            if dispatcher is not None:
                dispatcher.close()
            if stream is not None:
                atomic_json(run_dir / 'status.json', stream.status)
            for s, h in handlers.items():
                signal.signal(s, h)
    spark.stop()
    control.close()
    return exit_status


def main(argv=None):
    import argparse
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument('config')
    parser.add_argument('run_dir')
    parser.add_argument('ivy')
    parser.add_argument('--seconds', type=float)
    parser.add_argument('--fault')
    a = parser.parse_args(argv)
    return run(a.config, a.run_dir, a.ivy, seconds=a.seconds, fault_spec=a.fault)


if __name__ == '__main__':
    sys.exit(main())
