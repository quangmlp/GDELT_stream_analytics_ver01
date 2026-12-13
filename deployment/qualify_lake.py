"""X1: Iceberg-on-GCS qualification phases (B′). Scratch namespaces only; prints one JSON evidence record.

Each phase takes an existing Spark session whose `lake` catalog points at the scratch warehouse, so the same
checks run locally (Hadoop catalog on a temporary directory) and in GKE (JDBC catalog + GCSFileIO).
Phases never touch tables outside the given namespace.
"""
import argparse
import json
import os
from pathlib import Path
import statistics
import threading
import time
import urllib.request

from storage.spark import execute, committed_step, table_identity

OPERATION = 'x1'
MOR = ("'format-version'='2','write.delete.mode'='merge-on-read','write.update.mode'='merge-on-read',"
       "'write.merge.mode'='merge-on-read'")


def now():
    return time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())


def quantiles(values):
    ordered = sorted(values)
    pick = lambda q: ordered[min(len(ordered) - 1, max(0, int(round(q * len(ordered) + 0.5)) - 1))]
    return {'n': len(ordered), 'min': ordered[0], 'p50': pick(0.50), 'p95': pick(0.95), 'p99': pick(0.99),
            'max': ordered[-1], 'mean': statistics.fmean(ordered)}


def rows(spark, sql):
    return [tuple(r) for r in spark.sql(sql).collect()]


def snapshots(spark, name):
    return [{'snapshot_id': r['snapshot_id'], 'operation': r['operation'],
             'summary': {k: v for k, v in r['summary'].items() if k.startswith(('m04.', 'x1.', 'added-', 'total-', 'deleted-', 'removed-'))}}
            for r in spark.sql(f'SELECT snapshot_id, operation, summary FROM {name}.snapshots ORDER BY committed_at').collect()]


def file_counts(spark, name):
    counts = {int(k): v for k, v in rows(spark, f'SELECT content, count(*) FROM {name}.files GROUP BY content')}
    return {'data_files': counts.get(0, 0), 'position_delete_files': counts.get(1, 0), 'equality_delete_files': counts.get(2, 0)}


def step(spark, name, step_id, sql, digest='x1'):
    """Idempotent committed step: skip if the current lineage already holds it."""
    found = committed_step(spark, name, OPERATION, step_id, digest)
    if found:
        return {'step': step_id, 'skipped': True, 'snapshot_id': found['snapshot_id']}
    started = time.perf_counter()
    execute(spark, sql, OPERATION, step_id, digest)
    elapsed = time.perf_counter() - started
    found = committed_step(spark, name, OPERATION, step_id, digest)
    if not found:
        raise RuntimeError('Committed step left no snapshot evidence: ' + step_id)
    return {'step': step_id, 'skipped': False, 'seconds': elapsed, 'snapshot_id': found['snapshot_id']}


def metadata_identity(timeout=2):
    """GKE metadata server identity; on a laptop it is absent and reported as such."""
    try:
        request = urllib.request.Request('http://169.254.169.254/computeMetadata/v1/instance/service-accounts/default/email',
                                         headers={'Metadata-Flavor': 'Google'})
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.read().decode()
    except OSError as error:
        return 'UNAVAILABLE:' + type(error).__name__


def identity(spark, ns, args):
    """Driver and executor Workload Identity, then an executor-written data file read back by the driver."""
    def executor_identity(partition):
        # Defined locally so it is pickled by value: executors may run an older image without this module.
        import socket
        import urllib.request
        list(partition)
        try:
            request = urllib.request.Request(
                'http://169.254.169.254/computeMetadata/v1/instance/service-accounts/default/email',
                headers={'Metadata-Flavor': 'Google'})
            with urllib.request.urlopen(request, timeout=2) as response:
                found = response.read().decode()
        except OSError as error:
            found = 'UNAVAILABLE:' + type(error).__name__
        yield {'host': socket.gethostname(), 'identity': found}

    executors = spark.sparkContext.parallelize(range(8), 8).mapPartitions(executor_identity).collect()
    name = f'lake.{ns}.identity'
    spark.sql(f'CREATE TABLE {name} (id bigint, host string) USING iceberg')
    # Data files are written by executor tasks; metadata by the driver.
    spark.sql(f"INSERT INTO {name} SELECT id, 'x' FROM range(0, 1000, 1, 4)")
    count = spark.table(name).count()
    files = rows(spark, f'SELECT file_path FROM {name}.files')
    return {'driver_identity': metadata_identity(),
            'executor_identities': sorted({(e['host'], e['identity']) for e in executors}),
            'rows_read_back': count, 'data_files': len(files),
            'file_scheme': sorted({f[0].split(':')[0] for f in files}),
            'pass': count == 1000 and len(files) > 0}


def operations(spark, ns, args):
    """Append, merge-on-read MERGE (delete files), compaction, delete-file rewrite, expiry, orphan dry run."""
    name = f'lake.{ns}.ops'
    spark.sql(f'CREATE TABLE {name} (id bigint, value string) USING iceberg TBLPROPERTIES ({MOR})')
    expected = {i: 'a' for i in range(2000)}
    out = {'steps': []}
    for part in range(4):
        out['steps'].append(step(spark, name, f'append-{part}',
            f"INSERT INTO {name} SELECT id, 'a' FROM range({part * 500}, {(part + 1) * 500}, 1, 2)"))
    out['steps'].append(step(spark, name, 'append-0', 'SELECT 1'))  # retry of a committed step must skip
    spark.createDataFrame([(i, 'b') for i in range(0, 2000, 10)] + [(i, None) for i in range(5, 2000, 20)],
                          'id bigint, value string').createOrReplaceTempView('x1_changes')
    out['steps'].append(step(spark, name, 'merge-1', f"""MERGE INTO {name} t USING x1_changes s ON t.id = s.id
        WHEN MATCHED AND s.value IS NULL THEN DELETE WHEN MATCHED THEN UPDATE SET t.value = s.value"""))
    for i in range(0, 2000, 10):
        expected[i] = 'b'
    for i in range(5, 2000, 20):
        expected.pop(i)

    def matches():
        return dict(rows(spark, f'SELECT id, value FROM {name}')) == expected

    out['after_merge'] = {**file_counts(spark, name), 'content_equal': matches()}
    out['retry_skipped'] = out['steps'][4]['skipped']
    out['rewrite_data_files'] = rows(spark, f"CALL lake.system.rewrite_data_files(table => '{ns}.ops', options => map('rewrite-all', 'true'))")[0][:2]
    out['rewrite_position_delete_files'] = rows(spark, f"CALL lake.system.rewrite_position_delete_files(table => '{ns}.ops', options => map('rewrite-all', 'true'))")[0][:2]
    out['after_compaction'] = {**file_counts(spark, name), 'content_equal': matches()}
    out['snapshots_before_expiry'] = len(snapshots(spark, name))
    expired = spark.sql(f"CALL lake.system.expire_snapshots(table => '{ns}.ops', older_than => TIMESTAMP '{time.strftime('%Y-%m-%d %H:%M:%S', time.gmtime(time.time() + 60))}', retain_last => 1)").collect()[0].asDict()
    out['expire_snapshots'] = expired
    out['after_expiry'] = {'snapshots': len(snapshots(spark, name)), **file_counts(spark, name), 'content_equal': matches()}
    # Plant one unreferenced file through the table's own FileIO, then detect it without deleting anything.
    table = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, name)
    planted = table.location() + '/data/x1-planted-orphan.parquet'
    stream = table.io().newOutputFile(planted).create()
    stream.write(bytearray(b'x1')); stream.close()
    time.sleep(2)
    out['orphans'] = orphan_dry_run(spark, ns, 'ops')
    out['orphan_planted'] = planted
    out['pass'] = (out['retry_skipped'] and out['after_merge']['position_delete_files'] > 0 and
                   out['after_merge']['content_equal'] and out['after_compaction']['content_equal'] and
                   out['after_compaction']['position_delete_files'] == 0 and out['after_expiry']['snapshots'] == 1 and
                   out['after_expiry']['content_equal'] and len(out['orphans']['files'] or []) == 1
                   and out['orphans']['files'][0].endswith('/data/x1-planted-orphan.parquet'))
    return out


class _Collect:
    """py4j Consumer for the orphan action: records each candidate and deletes nothing."""
    def __init__(self):
        self.paths = []

    def accept(self, path):
        self.paths.append(str(path))

    class Java:
        implements = ['java.util.function.Consumer']


def orphan_dry_run(spark, ns, table):
    """Orphan listing without deletion. The SQL procedure refuses intervals under 24 h, so use the Action API
    with a collecting delete function (the same mechanism as the procedure's dry_run)."""
    jvm = spark._jvm
    from pyspark.java_gateway import ensure_callback_server_started
    ensure_callback_server_started(spark.sparkContext._gateway)  # the same daemonized server foreachBatch uses
    loaded = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, f'lake.{ns}.{table}')
    collector = _Collect()
    try:
        result = (jvm.org.apache.iceberg.spark.actions.SparkActions.get(spark._jsparkSession)
                  .deleteOrphanFiles(loaded).olderThan(int((time.time() + 60) * 1000))
                  # X1 F3: list through the table FileIO; Hadoop FileSystem has no gs:// implementation here.
                  .usePrefixListing(True).deleteWith(collector).execute())
        listed = sorted(str(x) for x in result.orphanFileLocations())
    except Exception as error:
        return {'mode': 'action', 'files': None, 'error': type(error).__name__ + ': ' + str(error).splitlines()[0][:300]}
    return {'mode': 'action-collect-prefix-listing', 'files': listed, 'delete_calls': sorted(collector.paths)}


def commits(spark, ns, args):
    """N sequential one-row commits through the production commit bridge; wall time per commit."""
    name = f'lake.{ns}.commits'
    spark.sql(f'CREATE TABLE {name} (id bigint, at string) USING iceberg')
    latencies = []
    for i in range(args.commits):
        started = time.perf_counter()
        execute(spark, f"INSERT INTO {name} VALUES ({i}, '{now()}')", OPERATION, f'c{i}', 'x1')
        latencies.append(time.perf_counter() - started)
    ids = [r[0] for r in rows(spark, f'SELECT id FROM {name} ORDER BY id')]
    return {'commits': args.commits, 'commit_seconds': quantiles(latencies), 'first_10': latencies[:10],
            'snapshots': len(snapshots(spark, name)), 'pass': ids == list(range(args.commits))}


def interrupt(spark, ns, args):
    """Idempotent commit loop meant to be killed mid-run (pod deletion), then resumed by the same phase."""
    name = f'lake.{ns}.interrupt'
    spark.sql(f'CREATE TABLE IF NOT EXISTS {name} (step bigint, at string) USING iceberg')
    spark.sql(f'REFRESH TABLE {name}')
    before = rows(spark, f'SELECT step, count(*) FROM {name} GROUP BY step')
    seen = {s: c for s, c in before}
    results = []
    progress = Path(args.workdir) / f'{ns}-interrupt-progress.json'
    for i in range(args.steps):
        result = step(spark, name, f's{i}', f"INSERT INTO {name} VALUES ({i}, '{now()}')")
        results.append(result)
        progress.write_text(json.dumps({'last': i, 'at': now()}))
        if args.pause:
            time.sleep(args.pause)
    after = dict(rows(spark, f'SELECT step, count(*) FROM {name} GROUP BY step'))
    step_snapshots = [s['summary'].get('m04.step') for s in snapshots(spark, name)]
    return {'rows_before_resume': len(seen), 'duplicates_before_resume': sorted(s for s, c in seen.items() if c != 1),
            'skipped_on_resume': sum(r['skipped'] for r in results),
            'committed_on_resume': sum(not r['skipped'] for r in results),
            'duplicates': sorted(s for s, c in after.items() if c != 1), 'steps_present': len(after),
            'step_snapshots_unique': len(step_snapshots) == len(set(step_snapshots)),
            'orphans': orphan_dry_run(spark, ns, 'interrupt'),
            'pass': sorted(after) == list(range(args.steps)) and all(c == 1 for c in after.values())
                    and len(step_snapshots) == len(set(step_snapshots))}


def concurrency(spark, ns, args):
    """Two concurrent appenders must both succeed; two concurrent MERGEs on one row must not both apply."""
    name = f'lake.{ns}.concurrent'
    spark.sql(f'CREATE TABLE {name} (id bigint, writer string) USING iceberg TBLPROPERTIES ({MOR})')
    errors, barrier = {}, threading.Barrier(2)

    def appender(writer, offset):
        barrier.wait()
        for i in range(args.appends):
            execute(spark, f"INSERT INTO {name} VALUES ({offset + i}, '{writer}')", OPERATION, f'{writer}-{i}', 'x1')

    threads = [threading.Thread(target=lambda w=w, o=o: _guard(errors, w, appender, w, o)) for w, o in (('A', 0), ('B', 10000))]
    for t in threads: t.start()
    for t in threads: t.join()
    counts = dict(rows(spark, f'SELECT writer, count(*) FROM {name} GROUP BY writer'))
    appends_ok = not errors and counts == {'A': args.appends, 'B': args.appends}
    out = {'append_errors': dict(errors), 'append_counts': counts}

    merge_name = f'lake.{ns}.conflict'
    spark.sql(f'CREATE TABLE {merge_name} (id bigint, value string) USING iceberg TBLPROPERTIES ({MOR})')
    spark.sql(f"INSERT INTO {merge_name} SELECT id, 'base' FROM range(0, 100)")
    base = table_identity(spark, merge_name)['snapshot_id']
    merge_errors, barrier2 = {}, threading.Barrier(2)

    def merger(value):
        barrier2.wait()
        execute(spark, f"""MERGE INTO {merge_name} t USING (SELECT 7 AS id, '{value}' AS value) s ON t.id = s.id
                WHEN MATCHED THEN UPDATE SET t.value = s.value""", OPERATION, 'merge-' + value, 'x1')

    threads = [threading.Thread(target=lambda v=v: _guard(merge_errors, v, merger, v)) for v in ('left', 'right')]
    for t in threads: t.start()
    for t in threads: t.join()
    value = rows(spark, f'SELECT value FROM {merge_name} WHERE id = 7')
    applied = [s['summary'].get('m04.step') for s in snapshots(spark, merge_name) if s['summary'].get('m04.step')]
    winner = [a.removeprefix('merge-') for a in applied]
    out.update(merge_errors=dict(merge_errors), merge_snapshots=applied, row_7=value, base_snapshot=base,
               merge_rows=rows(spark, f'SELECT count(*) FROM {merge_name}')[0][0])
    one_failed = len(merge_errors) == 1 and len(winner) == 1 and value == [(winner[0],)]
    out['pass'] = appends_ok and one_failed and out['merge_rows'] == 100
    return out


def _guard(errors, key, function, *arguments):
    try:
        function(*arguments)
    except Exception as error:
        errors[key] = type(error).__name__ + ': ' + str(error).splitlines()[0][:300]


def stream(spark, ns, args):
    """Rate source -> foreachBatch idempotent Iceberg commits with a persistent checkpoint; kill and resume."""
    name = f'lake.{ns}.stream'
    spark.sql(f'CREATE TABLE IF NOT EXISTS {name} (batch_id bigint, value bigint, ts timestamp) USING iceberg')
    checkpoint = Path(args.workdir) / f'{ns}-checkpoint'
    log = Path(args.workdir) / f'{ns}-batches.jsonl'

    def write(frame, batch_id):
        session = frame.sparkSession
        view = f'x1_batch_{batch_id}'
        frame.createOrReplaceTempView(view)
        found = committed_step(session, name, OPERATION, f'batch-{batch_id}', 'x1')
        if not found:
            execute(session, f'INSERT INTO {name} SELECT {batch_id}, value, timestamp FROM {view}',
                    OPERATION, f'batch-{batch_id}', 'x1')
        with log.open('a') as f:
            f.write(json.dumps({'batch_id': batch_id, 'skipped': bool(found), 'at': now()}) + '\n')

    query = (spark.readStream.format('rate').option('rowsPerSecond', args.rate).load()
             .writeStream.foreachBatch(write).option('checkpointLocation', str(checkpoint))
             .trigger(processingTime=f'{args.trigger} seconds').start())
    deadline = time.time() + args.seconds
    while time.time() < deadline and query.isActive:
        time.sleep(1)
    failure = query.exception()
    query.stop()
    spark.sql(f'REFRESH TABLE {name}')
    batches = dict(rows(spark, f'SELECT batch_id, count(*) FROM {name} GROUP BY batch_id'))
    step_ids = [s['summary'].get('m04.step') for s in snapshots(spark, name) if s['summary'].get('m04.step')]
    ids = sorted(batches)
    events = [json.loads(x) for x in log.read_text().splitlines()] if log.exists() else []
    contiguous = ids == list(range(ids[0], ids[-1] + 1)) if ids else False
    committed = {int(x.removeprefix('batch-')) for x in step_ids}
    return {'batch_ids': [ids[0], ids[-1]] if ids else [], 'batches': len(ids), 'contiguous': contiguous,
            'snapshot_steps_unique': len(step_ids) == len(set(step_ids)), 'replayed_skipped': sum(e['skipped'] for e in events),
            'log_events': len(events), 'restarts_in_log': _restarts(events),
            'query_exception': str(failure)[:500] if failure else None,
            'pass': failure is None and contiguous and len(step_ids) == len(set(step_ids)) and set(ids) <= committed}


def _restarts(events):
    ids = [e['batch_id'] for e in events]
    return sum(1 for a, b in zip(ids, ids[1:]) if b <= a)


PHASES = {'identity': identity, 'operations': operations, 'commits': commits, 'interrupt': interrupt,
          'concurrency': concurrency, 'stream': stream}


def run(spark, args):
    ns = args.namespace
    spark.sql(f'CREATE NAMESPACE IF NOT EXISTS lake.{ns}')
    record = {'phase': args.phase, 'namespace': ns, 'master': spark.sparkContext.master, 'started': now(),
              'warehouse': spark.conf.get('spark.sql.catalog.lake.warehouse', None),
              'io_impl': spark.conf.get('spark.sql.catalog.lake.io-impl', None)}
    started = time.perf_counter()
    try:
        record.update(PHASES[args.phase](spark, ns, args))
    except Exception as error:
        record.update(error=type(error).__name__ + ': ' + str(error).splitlines()[0][:500], **{'pass': False})
    record.update(finished=now(), seconds=time.perf_counter() - started)
    return record


def parser():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('phase', choices=sorted(PHASES))
    p.add_argument('--namespace', required=True)
    p.add_argument('--master')
    p.add_argument('--workdir', default='/work/x1')
    p.add_argument('--commits', type=int, default=200)
    p.add_argument('--steps', type=int, default=60)
    p.add_argument('--pause', type=float, default=0.0)
    p.add_argument('--appends', type=int, default=15)
    p.add_argument('--rate', type=int, default=5)
    p.add_argument('--trigger', type=int, default=2)
    p.add_argument('--seconds', type=int, default=60)
    return p


def main(arguments):
    """In-cluster entry: the Job has already configured the environment (deployment.node)."""
    import re
    from storage.config import Settings
    from storage.spark import session
    args = parser().parse_args(arguments)
    if not re.fullmatch('x1_[a-z0-9_]{1,40}', args.namespace):
        raise ValueError('X1 phases write only to x1_* scratch namespaces')
    database = os.environ['X1_CATALOG_DATABASE']
    if not re.fullmatch('iceberg_x1|iceberg_bprime', database):
        raise ValueError('X1 catalog database must be an approved scratch catalog')
    os.environ['M04_CATALOG_URI'] = os.environ['M04_CATALOG_URI'].replace('/iceberg?', f'/{database}?', 1)
    os.environ['M04_WAREHOUSE'] = os.environ['X1_WAREHOUSE']
    if args.master:
        os.environ['M04_SPARK_MASTER'] = args.master
    Path(args.workdir).mkdir(parents=True, exist_ok=True)
    settings = Settings.environment()
    if not settings.warehouse.startswith('gs://'):
        raise ValueError('X1 requires a gs:// warehouse')
    spark = session(settings)
    record = run(spark, args)
    record['catalog_database'] = database
    print(json.dumps(record, sort_keys=True, default=str), flush=True)
    (Path(args.workdir) / f'{args.namespace}-{args.phase}-{int(time.time())}.json').write_text(json.dumps(record, sort_keys=True, default=str))
    stop(spark)
    # The py4j callback server (orphan listing, foreachBatch) is a non-daemon thread; exit explicitly.
    os._exit(0 if record.get('pass') else 3)


def stop(spark):
    # The callback server is PySpark's daemonized one; shutting it down explicitly can block in py4j.
    spark.stop()
