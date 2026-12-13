"""Resumable real-data historical replay benchmark: Bronze -> Silver -> Gold -> serving projection (local).

ISOLATED benchmark. Reads immutable local Bronze archives, writes only under --work (local Hadoop Iceberg catalog
and Parquet). No control plane, Kafka, GCS or ClickHouse writes. Production code paths used unchanged:
  silver       prototypes.bulk_silver.bulk.run with the existing parser (storage.normalize.normalize)
  gold_legacy  storage.gold.Gold.compute (the production Gold computation) per chunk of endpoints, then the same
               persistence checks Gold.run performs (duplicate-key check, logical_digest, INSERT, re-read digest)
  gold_cells   storage.gold_cells occurrences/gaps/cells and per-width window assembly, compared exactly with the
               legacy windows (same keys as processing.gold_cells_real)
  serving      serving.projection.project_row + Inventory (the publisher's projection/hash work), no ClickHouse
Every completed stage appends one JSON line to <work>/ledger.jsonl; a rerun skips completed stages, so a failure
never loses earlier results. Resource samples (whole-machine CPU, process-tree RSS, disk I/O) are taken every second.

  python -m prototypes.replay.bench --work .local-data/replay-20261212/r1 [--slots 32] [--cores 4] [--chunk 8]
"""
import argparse
import hashlib
import json
import os
import resource
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

Q = timedelta(minutes=15)
IDENTITY = ('slots', 'cores', 'memory', 'partitions', 'chunk', 'inputs')  # what a resumed run must share; code and
# contract are recorded per stage, and Gold stages and tables are keyed by contract.
STAGES = ('input', 'silver', 'gold_legacy', 'gold_cells', 'serving')
ROOT = Path(__file__).resolve().parents[2]
CODE = None
COMMIT_JAR = ROOT / '.local-data/m04-build/spark-4.1.3-scala-2.13-iceberg-1.12.0-jdbc-42.7.8/m04-commit.jar'


# ------------------------------------------------------------------ ledger and resources
class Ledger:
    def __init__(self, work, config):
        self.path = Path(work) / 'ledger.jsonl'
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.done = {}
        if self.path.exists():
            for line in self.path.read_text().splitlines():
                record = json.loads(line)
                if record['kind'] == 'config' and {k: record['config'].get(k) for k in IDENTITY} != {k: config.get(k) for k in IDENTITY}:
                    raise SystemExit('Work directory belongs to a different configuration; use a new --work')
                if record['kind'] == 'stage' and record['status'] == 'COMPLETE':
                    self.done[record['stage']] = record
        else:
            self.append({'kind': 'config', 'config': config})

    def append(self, record):
        with self.path.open('a') as f:
            f.write(json.dumps({**record, 'written_at': datetime.now(timezone.utc).isoformat()}, default=str) + '\n')
            f.flush()
            os.fsync(f.fileno())


def _tree(pid):
    """pid and all descendants (Python workers are children of the JVM)."""
    children, out = {}, [pid]
    for p in Path('/proc').iterdir():
        if p.name.isdigit():
            try:
                parent = int((p / 'stat').read_text().rsplit(')', 1)[1].split()[1])
                children.setdefault(parent, []).append(int(p.name))
            except (OSError, IndexError, ValueError):
                pass
    for p in out:
        out.extend(children.get(p, []))
    return out


def _rss_kib(pids):
    total = 0
    for p in pids:
        try:
            for line in Path(f'/proc/{p}/status').read_text().splitlines():
                if line.startswith('VmRSS:'):
                    total += int(line.split()[1])
        except OSError:
            pass
    return total


def _cpu():
    values = [int(v) for v in Path('/proc/stat').read_text().splitlines()[0].split()[1:]]
    idle = values[3] + values[4]
    return sum(values), idle


def _disk():
    """Bytes read/written on whole block devices (partitions and loop/zram devices excluded)."""
    devices = {d for d in os.listdir('/sys/block') if not d.startswith(('loop', 'ram', 'zram', 'dm-'))}
    read = written = 0
    for line in Path('/proc/diskstats').read_text().splitlines():
        f = line.split()
        if f[2] in devices:
            read += int(f[5]) * 512
            written += int(f[9]) * 512
    return read, written


class Sampler(threading.Thread):
    """1 s samples of whole-machine CPU busy fraction and the driver process tree's RSS (JVM + Python workers)."""
    def __init__(self):
        super().__init__(daemon=True)
        self.root, self.peak, self.busy, self.samples, self.stop_ = os.getpid(), 0, [], 0, False

    def run(self):
        last = _cpu()
        while not self.stop_:
            time.sleep(1)
            now = _cpu()
            total, idle = now[0] - last[0], now[1] - last[1]
            if total:
                self.busy.append(1 - idle / total)
            last = now
            self.peak = max(self.peak, _rss_kib(_tree(self.root)))
            self.samples += 1

    def window(self):
        self.peak, self.busy = 0, []
        return {'disk': _disk(), 'cpu_self': resource.getrusage(resource.RUSAGE_SELF)}

    def close(self, start):
        disk = _disk()
        busy = self.busy or [0.0]
        return {'machine_cpu_busy_mean': round(sum(busy) / len(busy), 3), 'machine_cpu_busy_p95': round(sorted(busy)[int(.95 * (len(busy) - 1))], 3),
                'process_tree_rss_peak_mib': round(self.peak / 1024, 1),
                'disk_read_mb': round((disk[0] - start['disk'][0]) / 1e6, 1), 'disk_write_mb': round((disk[1] - start['disk'][1]) / 1e6, 1),
                'driver_python_cpu_s': round(resource.getrusage(resource.RUSAGE_SELF).ru_utime - start['cpu_self'].ru_utime, 2)}


class SparkMetrics:
    """Per job group: stage totals, GC, CPU, failed tasks and task-duration skew from the local Spark REST API."""
    def __init__(self, spark):
        self.spark, self.ui, self.app = spark, spark.sparkContext.uiWebUrl, spark.sparkContext.applicationId

    def get(self, path):
        import urllib.request
        with urllib.request.urlopen(f'{self.ui}/api/v1/applications/{self.app}/{path}', timeout=30) as r:
            return json.load(r)

    def group(self, name, exact=False):
        ids = {s for j in self.get('jobs') if ((j.get('jobGroup') or '') if exact else (j.get('jobGroup') or '').split(':')[0]) == name
               for s in j['stageIds']}
        t = dict(spark_stages=0, executor_run_s=0.0, executor_cpu_s=0.0, jvm_gc_s=0.0, input_mb=0.0, output_mb=0.0,
                 shuffle_read_mb=0.0, shuffle_write_mb=0.0, spill_disk_mb=0.0, spill_memory_mb=0.0, failed_tasks=0,
                 peak_execution_memory_mb=0.0, max_task_skew=None, skew_stage=None)
        for s in self.get('stages?status=complete') + self.get('stages?status=failed'):
            if s['stageId'] not in ids:
                continue
            t['spark_stages'] += 1
            t['executor_run_s'] += s.get('executorRunTime', 0) / 1000
            t['executor_cpu_s'] += s.get('executorCpuTime', 0) / 1e9
            t['jvm_gc_s'] += s.get('jvmGcTime', 0) / 1000
            t['input_mb'] += s.get('inputBytes', 0) / 1e6
            t['output_mb'] += s.get('outputBytes', 0) / 1e6
            t['shuffle_read_mb'] += s.get('shuffleReadBytes', 0) / 1e6
            t['shuffle_write_mb'] += s.get('shuffleWriteBytes', 0) / 1e6
            t['spill_disk_mb'] += s.get('diskBytesSpilled', 0) / 1e6
            t['spill_memory_mb'] += s.get('memoryBytesSpilled', 0) / 1e6
            t['failed_tasks'] += s.get('numFailedTasks', 0)
            t['peak_execution_memory_mb'] = max(t['peak_execution_memory_mb'], s.get('peakExecutionMemory', 0) / 1e6)
            if s.get('numCompleteTasks', 0) >= 4 and s.get('executorRunTime', 0) > 2000:
                q = self.get(f"stages/{s['stageId']}/{s['attemptId']}/taskSummary?quantiles=0.5,1.0")['executorRunTime']
                if q[0] > 0 and (t['max_task_skew'] is None or q[1] / q[0] > t['max_task_skew']):
                    t['max_task_skew'], t['skew_stage'] = round(q[1] / q[0], 2), s['stageId']
        return {k: round(v, 2) if isinstance(v, float) else v for k, v in t.items()}


class Runner:
    def __init__(self, ledger, sampler, spark=None):
        self.ledger, self.sampler, self.spark, self.metrics = ledger, sampler, spark, SparkMetrics(spark) if spark else None

    def stage(self, name, action):
        """Run once; a COMPLETE ledger record means the stage's outputs are committed under --work."""
        if name in self.ledger.done:
            print(f'skip {name} (complete)', flush=True)
            return self.ledger.done[name]['result']
        if self.spark:
            self.spark.sparkContext.setJobGroup(name, name)
        started, start = datetime.now(timezone.utc), self.sampler.window()
        t0 = time.perf_counter()
        try:
            result = action()
        except BaseException as e:
            self.ledger.append({'kind': 'stage', 'stage': name, 'status': 'FAILED', 'error': f'{type(e).__name__}: {e}'[:2000],
                                'started': started, 'seconds': round(time.perf_counter() - t0, 2)})
            raise
        record = {'kind': 'stage', 'stage': name, 'status': 'COMPLETE', 'started': started, 'code': CODE,
                  'finished': datetime.now(timezone.utc), 'seconds': round(time.perf_counter() - t0, 2),
                  'result': result, 'resources': self.sampler.close(start),
                  'spark': self.metrics.group(name) if self.metrics else None}
        self.ledger.append(record)
        self.ledger.done[name] = record
        print(f"done {name:34s} {record['seconds']:8.1f}s", json.dumps(record['spark'] or {})[:220], flush=True)
        return result


# ------------------------------------------------------------------ stages
def input_stage(manifests):
    return {'files': len(manifests), 'compressed_bytes': sum(m['compressed_size_bytes'] for m in manifests),
            'slots': sorted({m['source_slot_utc'] for m in manifests}),
            'sha256': {f"{m['source_slot_utc']}/{m['dataset']}/{m['feed']}": m['sha256'] for m in manifests}}


def silver_frames(spark, prefix):
    return {n: spark.table(f'{prefix}.{n}') for n in ('events', 'mentions', 'gkg', 'quarantine', 'observations')}


def endpoints(manifests):
    """Replay endpoint set of this benchmark: the end of every input slot (slot + 15 min)."""
    return sorted({datetime.strptime(m['source_slot_utc'], '%Y%m%d%H%M%S').replace(tzinfo=timezone.utc) + Q for m in manifests})


def coverage_for(spark, manifests, frames, ends):
    """storage.gold.coverage_rows + m05-v2 rule (a), with registration rows synthesized from the manifests."""
    from storage.gold import attribute_slot_quality, coverage_rows, rejected_slots
    sources = [{'id': m['file_version_id'], 'state': 'REGISTERED',
                'registered_at': (datetime.strptime(m['source_slot_utc'], '%Y%m%d%H%M%S') + Q).replace(tzinfo=timezone.utc).isoformat(),
                'source': {'dataset': m['dataset'], 'feed': m['feed'], 'slot': m['source_slot_utc']}} for m in manifests]
    versions = {m['file_version_id'] for m in manifests}
    all_ends = sorted({e - timedelta(days=k) for e in ends for k in range(29)})
    coverage = coverage_rows(all_ends, max(ends), sources, versions)
    rejected = {(r.file_version_id, r.dataset) for r in frames['quarantine'].select('file_version_id', 'dataset').distinct().collect()}
    return attribute_slot_quality(coverage, rejected_slots(sources, rejected))


def table_size(spark, table, where=None):
    files = spark.sql(f'SELECT count(*) n, coalesce(sum(file_size_in_bytes),0) b, coalesce(sum(record_count),0) r FROM {table}.files').first()
    return {'data_files': files['n'], 'bytes': files['b'], 'records': files['r']}


def gold_chunk(spark, frames, manifests, chunk, generation, gold_prefix, contract='dense-v1'):
    """Gold.compute for one chunk of endpoints, then Gold.run's persistence checks; timings per step."""
    from storage.gold import Gold, SCHEMAS, logical_digest
    from storage.spark import execute
    for name in SCHEMAS:  # retry after a failed attempt: drop this chunk's partial rows
        if spark.catalog.tableExists(f'{gold_prefix}.{name}'):
            spark.sql(f"DELETE FROM {gold_prefix}.{name} WHERE generation_id = '{generation}'")
    engine = object.__new__(Gold)
    engine.spark = spark
    steps, out = {}, {}
    t = time.perf_counter()
    coverage = coverage_for(spark, manifests, frames, chunk)
    steps['coverage_s'] = round(time.perf_counter() - t, 2)
    t = time.perf_counter()
    outputs = engine.compute(frames, chunk, max(chunk), generation, coverage, output_contract=contract)  # windows + baselines materialized
    steps['compute_windows_baselines_s'] = round(time.perf_counter() - t, 2)
    out = persist_outputs(spark, outputs, generation, gold_prefix, steps)
    return {'ends': [e.isoformat() for e in chunk], 'steps': steps, 'outputs': out}


def persist_outputs(spark, outputs, generation, gold_prefix, steps):
    """Gold.run's persistence checks: duplicate keys, logical_digest, INSERT, re-read digest; timings per step."""
    from storage.gold import SCHEMAS, logical_digest
    from storage.spark import execute
    out = {}
    for name in SCHEMAS:  # retry after a failed attempt: drop this generation's partial rows
        if spark.catalog.tableExists(f'{gold_prefix}.{name}'):
            spark.sql(f"DELETE FROM {gold_prefix}.{name} WHERE generation_id = '{generation}'")
    for name, frame in outputs.items():
        frame = frame.persist()
        t = time.perf_counter()
        keys = ['generation_id', 'window_end', 'width_minutes', 'dimension_kind', 'dimension'] + (['metric'] if name == 'windows' else [])
        duplicate = frame.groupBy(*keys).count().filter('count>1').limit(1).count()
        steps[f'{name}_materialize_dupcheck_s'] = round(time.perf_counter() - t, 2)
        if duplicate:
            raise RuntimeError('Duplicate Gold dimensional keys')
        t = time.perf_counter()
        count, digest = logical_digest(frame)
        steps[f'{name}_digest_s'] = round(time.perf_counter() - t, 2)
        table = f'{gold_prefix}.{name}'
        spark.sql(f'CREATE TABLE IF NOT EXISTS {table} ({SCHEMAS[name]}) USING iceberg PARTITIONED BY (days(window_end))')
        t = time.perf_counter()
        frame.createOrReplaceTempView('bench_output')
        execute(spark, f'INSERT INTO {table} SELECT * FROM bench_output', generation, name, generation)
        steps[f'{name}_insert_s'] = round(time.perf_counter() - t, 2)
        t = time.perf_counter()
        persisted = spark.table(table).filter(f"generation_id = '{generation}'")
        if logical_digest(persisted) != (count, digest):
            raise RuntimeError('Gold receipt/content mismatch')
        steps[f'{name}_verify_s'] = round(time.perf_counter() - t, 2)
        widths = {r['width_minutes']: r['count'] for r in frame.groupBy('width_minutes').count().collect()}
        out[name] = {'rows': count, 'rows_by_width': widths, 'digest': digest,
                     **{'table_' + k: v for k, v in table_size(spark, table).items()}}
        frame.unpersist()
    return out


def cells_stage(spark, run, frames, ends, work, legacy_prefix, tag='legacy'):
    from pyspark.sql import functions as F
    from storage import gold_cells as cells
    from processing.gold_cells_real import cell_keys, gold_keys
    base = Path(work) / 'cells'
    canonical = {k: frames[k] for k in ('events', 'mentions', 'gkg')}

    def write(name, frame):
        frame.write.mode('overwrite').parquet(str(base / name))
        return spark.read.parquet(str(base / name))

    def size(name):
        return round(sum(p.stat().st_size for p in (base / name).rglob('*.parquet')) / 1e6, 2)

    def built(name, build):
        rows = write(name, build()).count()
        return {'rows': rows, 'mb': size(name)}
    run.stage('cells_1_occurrences', lambda: built('occ', lambda: cells.occurrences(spark, canonical, 'rb')))
    occ = spark.read.parquet(str(base / 'occ'))
    run.stage('cells_2_gaps_distinct_cells', lambda: built('cells', lambda: cells.cells_distinct(cells.gaps(occ))))
    run.stage('cells_3_event_cells', lambda: built('cev', lambda: cells.cells_events(spark, canonical, 'rb')))
    cell, cev = spark.read.parquet(str(base / 'cells')), spark.read.parquet(str(base / 'cev'))
    legacy = spark.table(f'{legacy_prefix}.windows')
    for width in (15, 60, 1440):
        def assemble(width=width):
            requested = cells.requests(spark, ends, (width,))
            mine = write(f'assembled_w{width}', cell_keys(spark, cells.window_counts(cell, requested),
                                                         cells.window_event_counts(cev, requested)))
            oracle = gold_keys(spark, legacy.filter(F.col('width_minutes') == width))
            return {'rows': mine.count(), 'mb': size(f'assembled_w{width}'), 'oracle_rows': oracle.count(),
                    'only_cells': mine.exceptAll(oracle).count(), 'only_oracle': oracle.exceptAll(mine).count()}
        run.stage(f'cells_4_assembly_and_compare_{tag}_w{width}', assemble)


def serving_stage(spark, legacy_prefix, limit_rows):
    """The publisher's per-row projection, hashing and JSON encoding over Gold rows (pass 1 work), no network."""
    from serving.projection import Inventory, encoded, project_row
    result = {}
    for name in ('windows', 'baselines', 'bursts'):
        frame = spark.table(f'{legacy_prefix}.{name}')
        if limit_rows:
            frame = frame.limit(limit_rows)
        inventory, rows, size = Inventory(), 0, 0
        t = time.perf_counter()
        export = 0.0
        iterator = frame.toLocalIterator()
        while True:
            e = time.perf_counter()
            row = next(iterator, None)
            export += time.perf_counter() - e
            if row is None:
                break
            projected = project_row(name, row.asDict(recursive=True), 'bench', 'bench')
            inventory.add(projected)
            size += len(encoded(projected))
            rows += 1
        inventory.finalize()
        seconds = time.perf_counter() - t
        result[name] = {'rows': rows, 'json_mb': round(size / 1e6, 2), 'seconds': round(seconds, 2),
                        'export_s': round(export, 2), 'project_hash_s': round(seconds - export, 2),
                        'rows_per_s': round(rows / seconds, 1) if seconds else None}
    return result


# ------------------------------------------------------------------ main
def code_digest():
    files = ['storage/gold.py', 'storage/gold_cells.py', 'storage/normalize.py', 'storage/silver.py', 'serving/projection.py',
             'prototypes/bulk_silver/bulk.py', 'prototypes/bulk_silver/native.py', 'prototypes/replay/bench.py']
    return hashlib.sha256(b''.join(f.encode() + (ROOT / f).read_bytes() for f in files)).hexdigest()


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument('--work', required=True)
    p.add_argument('--slots', type=int, default=32)
    p.add_argument('--cores', type=int, default=4)
    p.add_argument('--memory', default='3g')
    p.add_argument('--partitions', type=int, default=8)
    p.add_argument('--chunk', type=int, default=8, help='endpoints per Gold.compute call')
    p.add_argument('--stages', default=','.join(STAGES))
    p.add_argument('--contract', default='dense-v1', choices=('dense-v1', 'm05-v3'), help='Gold output contract')
    p.add_argument('--warehouse', default='', help='Iceberg warehouse to use (default <work>/warehouse); lets a new run '
                   'reuse a verified earlier Silver build and oracle outputs')
    p.add_argument('--reference-ledger', default='', help='ledger of the run that built the reused Silver (silver_check)')
    p.add_argument('--persistence', default='lean', choices=('full', 'lean'),
                   help="replay Gold persistence: 'lean' (ADR-009 O1, approved for this replay path) or 'full' "
                        '(audit: adds the pre-write digest and its equality with the committed digest)')
    p.add_argument('--no-store-occ', action='store_true', help='do not write the occurrence table (single reader)')
    p.add_argument('--cells-namespace', default='gold_cells', help='Iceberg namespace for replay Gold outputs')
    p.add_argument('--run-tag', default='', help='suffix for replay stage names (repeat runs in one ledger)')
    p.add_argument('--samples', default='23,31', help='endpoint indexes for single-endpoint oracle samples')
    p.add_argument('--serving-limit', type=int, default=0, help='rows per table for the serving stage (0 = all)')
    a = p.parse_args(argv)
    global CODE
    CODE = code_digest()
    from prototypes.bulk_silver.inputs import all_slots, manifests as real_manifests
    manifests = real_manifests(all_slots()[:a.slots])
    config = {'warehouse': a.warehouse, 'contract': a.contract, 'slots': a.slots, 'cores': a.cores, 'memory': a.memory, 'partitions': a.partitions, 'chunk': a.chunk,
              'code': code_digest(), 'inputs': hashlib.sha256(''.join(sorted(m['sha256'] for m in manifests)).encode()).hexdigest()}
    work = Path(a.work)
    ledger = Ledger(work, config)
    sampler = Sampler()
    sampler.start()
    wanted = set(a.stages.split(','))
    Runner(ledger, sampler).stage('input', lambda: input_stage(manifests))
    from prototypes.bulk_silver.spark_common import session
    from processing.spark_stages import Stages
    t_session = time.perf_counter()
    spark = session(Path(a.warehouse) if a.warehouse else work / 'warehouse', a.cores, a.memory, 'replay-bench', (os.environ.get('M04_COMMIT_JAR', COMMIT_JAR),))
    ledger.append({'kind': 'event', 'event': 'session', 'seconds': round(time.perf_counter() - t_session, 2)})
    run = Runner(ledger, sampler, spark)
    silver_prefix = 'lake.silver'
    # dense-v1 keeps the first run's names; other contracts get their own stages and Gold namespace.
    tag = 'legacy' if a.contract == 'dense-v1' else a.contract.replace('-', '')
    gold_prefix = 'lake.gold' if a.contract == 'dense-v1' else 'lake.gold_' + tag
    if 'silver' in wanted:
        def silver():
            from prototypes.bulk_silver.bulk import run as bulk_run
            for n in ('observations', 'quarantine', 'events', 'mentions', 'gkg'):  # retry after a failed attempt
                spark.sql(f'DROP TABLE IF EXISTS {silver_prefix}.{n} PURGE')
            stages = Stages(spark)
            plain = stages.run
            stages.run = lambda n, action: plain(f'silver_bulk:{n}', action)  # sub-stage groups roll up into this stage
            result = bulk_run(spark, silver_prefix, manifests, a.partitions, stages, 'python')
            result['sub_stages'] = stages.results
            result['tables'] = {n: table_size(spark, f'{silver_prefix}.{n}')
                                for n in ('observations', 'quarantine', 'events', 'mentions', 'gkg')}
            return result
        run.stage('silver_bulk', silver)
    frames = silver_frames(spark, silver_prefix)
    ends = endpoints(manifests)
    if 'gold_legacy' in wanted:
        spark.sql(f'CREATE NAMESPACE IF NOT EXISTS {gold_prefix}')
        for k in range(0, len(ends), a.chunk):
            chunk = ends[k:k + a.chunk]
            run.stage(f'gold_{tag}_chunk_{k // a.chunk:02d}',
                      lambda chunk=chunk, k=k: gold_chunk(spark, frames, manifests, chunk, f'bench-{k // a.chunk:02d}', gold_prefix, a.contract))
        run.stage(f'gold_{tag}_tables', lambda: {n: table_size(spark, f'{gold_prefix}.{n}') for n in ('windows', 'baselines', 'bursts')})
    if 'gold_cells' in wanted:
        cells_stage(spark, run, frames, ends, work, gold_prefix, tag)
    if 'silver_check' in wanted:
        from prototypes.replay import qualify
        run.stage('silver_check', lambda: qualify.silver_check(spark, silver_prefix, a.reference_ledger))
    if 'cells_replay' in wanted:
        from prototypes.replay import qualify
        name = 'cells_replay_m05v3' + a.run_tag
        run.stage(name, lambda: qualify.cells_replay(spark, run.metrics, frames, manifests, ends, work, 'lake.' + a.cells_namespace,
                                                     persistence=a.persistence, store_occ=not a.no_store_occ, parent=name))
        run.stage('evidence_table' + a.run_tag, lambda: qualify.evidence(spark, frames, work))
    if 'qualify' in wanted:
        from prototypes.replay import qualify
        run.stage('compare_cells_vs_oracle_e01_e16' + a.run_tag, lambda: qualify.compare(spark, 'lake.' + a.cells_namespace, 'lake.gold_m05v3', ['bench-00', 'bench-01']))
        run.stage('evidence_check_e16', lambda: qualify.evidence_check(spark, work, 'lake.gold_m05v3', 'bench-01', ends[min(15, len(ends) - 1)]))
    if 'samples' in wanted:
        from prototypes.replay import qualify
        for index in (int(v) for v in a.samples.split(',') if v):
            name = f'e{index + 1:02d}'
            run.stage(f'oracle_sample_{name}', lambda index=index, name=name: qualify.oracle_sample(spark, frames, manifests, ends[index], work, name))
            run.stage(f'compare_sample_{name}', lambda name=name: qualify.compare_sample(spark, 'lake.' + a.cells_namespace, work, name))
    if 'serving' in wanted:
        run.stage(f'serving_projection_{tag}', lambda: serving_stage(spark, gold_prefix, a.serving_limit))
    sampler.stop_ = True
    spark.stop()
    total = sum(r['seconds'] for r in ledger.done.values())
    print(f'stage seconds total {total:.1f} over {len(ledger.done)} stages', flush=True)


if __name__ == '__main__':
    main(sys.argv[1:])
