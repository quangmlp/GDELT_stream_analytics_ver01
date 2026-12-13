"""Profile replay-Gold cost centres on saved outputs (read-only on inputs; writes only scratch tables/Parquet).

  python -m prototypes.replay.profile_gold WAREHOUSE R3_WORK OUT.json [digest,write,assembly]

digest    phases of logical_digest on the saved gap-cell outputs: plain read, row hashing to disk, range sampling,
          sort + block streaming
write     INSERT cost of the same rows into scratch tables: current table definition vs alternatives, with files
assembly  window assembly pieces from the saved cells: distinct-count join, event sums, raw union, coverage/quality,
          with physical plans (join strategies)
"""
import json
import sys
import time
from pathlib import Path


def timed(spark, metrics, results, name, action):
    spark.sparkContext.setJobGroup(name, name)
    t = time.perf_counter()
    value = action()
    results[name] = {'seconds': round(time.perf_counter() - t, 2), **metrics.group(name, exact=True)}
    print(name, results[name]['seconds'], 's', {k: results[name][k] for k in ('shuffle_write_mb', 'spill_disk_mb', 'executor_run_s')}, flush=True)
    return value


def digest_profile(spark, metrics, results, table, generation):
    import hashlib
    from pyspark import StorageLevel
    from storage.gold import DIGEST_BLOCK_ROWS, DIGEST_PARTITION_ROWS, _digest_blocks, _row_hashes, _sorted_partitions, logical_digest
    frame = spark.table(table).filter(f"generation_id = '{generation}'")
    tag = table.split('.')[-1]
    timed(spark, metrics, results, f'{tag}_read_only', lambda: frame.write.format('noop').mode('overwrite').save())
    timed(spark, metrics, results, f'{tag}_serialize_only', lambda: frame.selectExpr(
        "to_json(struct(*), map('ignoreNullFields','false')) j").write.format('noop').mode('overwrite').save())
    hashes = _row_hashes(frame).persist(StorageLevel.DISK_ONLY)
    count = timed(spark, metrics, results, f'{tag}_hash_to_disk_and_count', hashes.count)
    ordered = _sorted_partitions(hashes, count, DIGEST_PARTITION_ROWS)
    timed(spark, metrics, results, f'{tag}_range_sort_noop', lambda: ordered.write.format('noop').mode('overwrite').save())
    digest = hashlib.sha256()
    timed(spark, metrics, results, f'{tag}_range_sort_blocks_to_driver', lambda: _digest_blocks(ordered, digest, DIGEST_BLOCK_ROWS))
    hashes.unpersist()
    whole = timed(spark, metrics, results, f'{tag}_logical_digest_total', lambda: logical_digest(frame))
    results[f'{tag}_digest_equal'] = whole[1] == digest.hexdigest()


def write_profile(spark, metrics, results, table, generation):
    from storage.gold import SCHEMAS
    frame = spark.table(table).filter(f"generation_id = '{generation}'").repartition(8).cache()
    timed(spark, metrics, results, 'write_source_cache', frame.count)
    name = table.split('.')[-1]
    spark.sql('CREATE NAMESPACE IF NOT EXISTS lake.profile_r4')
    variants = {'default': '', 'distribution_none': "TBLPROPERTIES ('write.distribution-mode'='none')",
                'target_8mb': "TBLPROPERTIES ('write.target-file-size-bytes'='8388608')",
                'none_target_8mb': "TBLPROPERTIES ('write.distribution-mode'='none', 'write.target-file-size-bytes'='8388608')"}
    for variant, props in variants.items():
        target = f'lake.profile_r4.{name}_{variant}'
        spark.sql(f'DROP TABLE IF EXISTS {target} PURGE')
        spark.sql(f'CREATE TABLE {target} ({SCHEMAS[name]}) USING iceberg PARTITIONED BY (days(window_end)) {props}')
        frame.createOrReplaceTempView('profile_src')
        timed(spark, metrics, results, f'write_{name}_{variant}', lambda: spark.sql(f'INSERT INTO {target} SELECT * FROM profile_src'))
        files = spark.sql(f'SELECT count(*) n, sum(file_size_in_bytes) b FROM {target}.files').first()
        results[f'write_{name}_{variant}']['files'] = files['n']
        results[f'write_{name}_{variant}']['bytes'] = files['b']
        written = spark.table(target)
        timed(spark, metrics, results, f'read_{name}_{variant}', lambda: written.write.format('noop').mode('overwrite').save())
        from storage.gold import logical_digest
        results[f'digest_{name}_{variant}_value'] = list(timed(spark, metrics, results, f'digest_{name}_{variant}', lambda: logical_digest(written)))
    frame.unpersist()


def assembly_profile(spark, metrics, results, work, materialize=False, out_dir=None):
    from prototypes.replay import cells_gold
    base = Path(work) / 'cells_gold'
    cells = spark.read.parquet(str(base / 'cells'))
    events = spark.read.parquet(str(base / 'cev'))
    results['cells_rows'] = cells.count()
    from datetime import datetime, timezone
    from prototypes.bulk_silver.inputs import all_slots, manifests
    from prototypes.replay.bench import endpoints, silver_frames, coverage_for
    frames = silver_frames(spark, 'lake.silver')
    ms = manifests(all_slots()[:32])
    ends = endpoints(ms)
    coverage = coverage_for(spark, ms, frames, ends)
    cells_gold._registered(spark, frames, ends, coverage)
    results['request_quarters'] = cells_gold.request_quarters(spark).count()
    def store(name, frame):
        frame.write.mode('overwrite').parquet(str(Path(out_dir) / name))
        return spark.read.parquet(str(Path(out_dir) / name))
    if materialize:
        timed(spark, metrics, results, 'assembly_counts_materialized', lambda: cells_gold.assemble_counts(spark, cells, events, store))
    else:
        cells_gold.assemble_counts(spark, cells, events)
        timed(spark, metrics, results, 'assembly_distinct_counts', lambda: spark.table('rc_distinct').write.format('noop').mode('overwrite').save())
        timed(spark, metrics, results, 'assembly_event_sums', lambda: spark.table('rc_events').write.format('noop').mode('overwrite').save())
    raw = cells_gold.raw_windows(spark, frames)
    timed(spark, metrics, results, 'assembly_raw_union', lambda: raw.write.format('noop').mode('overwrite').save())
    from storage.gold import Gold
    engine = object.__new__(Gold)
    engine.spark = spark
    qualified = engine._qualify(raw, frames, 'm05-v1')
    timed(spark, metrics, results, 'assembly_raw_plus_qualify', lambda: qualified.write.format('noop').mode('overwrite').save())
    results['plan_distinct'] = spark.table('rc_distinct')._jdf.queryExecution().executedPlan().toString()[:6000]
    results['plan_raw'] = raw._jdf.queryExecution().executedPlan().toString()[:12000]


def stage_detail(metrics, group):
    """Per Spark stage of a job group: name, tasks, wall-ish run time, shuffle and spill, task-duration quantiles."""
    ids = {s for j in metrics.get('jobs') if j.get('jobGroup') == group for s in j['stageIds']}
    rows = []
    for s in metrics.get('stages?status=complete'):
        if s['stageId'] in ids:
            q = metrics.get(f"stages/{s['stageId']}/{s['attemptId']}/taskSummary?quantiles=0.5,0.95,1.0")['executorRunTime']
            rows.append({'stage': s['stageId'], 'name': s['name'][:60], 'tasks': s['numTasks'],
                         'run_s': round(s['executorRunTime'] / 1000, 2), 'task_ms_p50_p95_max': [round(v) for v in q],
                         'in_mb': round(s['inputBytes'] / 1e6, 1), 'shuffle_r_mb': round(s['shuffleReadBytes'] / 1e6, 1),
                         'shuffle_w_mb': round(s['shuffleWriteBytes'] / 1e6, 1), 'spill_mb': round(s['diskBytesSpilled'] / 1e6, 1)})
    return sorted(rows, key=lambda r: -r['run_s'])


def outputs_profile(spark, metrics, results, work, scratch):
    """Rebuild the replay outputs from r5's saved cells, then time evaluation (noop) and the write of each output."""
    from pyspark.sql import functions as F
    from storage.gold import Gold
    from prototypes.replay import cells_gold
    from prototypes.replay.persist import _create
    from prototypes.bulk_silver.inputs import all_slots, manifests
    from prototypes.replay.bench import endpoints, silver_frames, coverage_for
    frames = silver_frames(spark, 'lake.silver')
    ms = manifests(all_slots()[:32])
    ends = endpoints(ms)
    coverage = coverage_for(spark, ms, frames, ends)
    base = Path(work) / 'cells_gold'
    cells = (spark.read.parquet(str(base / 'cells')), spark.read.parquet(str(base / 'cev')))
    engine = object.__new__(Gold)
    engine.spark = spark
    outputs = timed(spark, metrics, results, 'compute_until_outputs',
                    lambda: cells_gold.compute(engine, frames, ends, 'profile', coverage, scratch, cells=cells))
    results['compute_until_outputs_stages'] = stage_detail(metrics, 'compute_until_outputs')
    spark.sql('CREATE NAMESPACE IF NOT EXISTS lake.profile_r6')
    for name, frame in outputs.items():
        timed(spark, metrics, results, f'eval_{name}', lambda: frame.write.format('noop').mode('overwrite').save())
        results[f'eval_{name}_stages'] = stage_detail(metrics, f'eval_{name}')
        results[f'plan_{name}'] = frame._jdf.queryExecution().executedPlan().toString()[:8000]
        table = f'lake.profile_r6.{name}_{int(time.time())}'
        _create(spark, table, name)
        frame.createOrReplaceTempView('profile_out')
        timed(spark, metrics, results, f'write_{name}', lambda: spark.sql(f'INSERT INTO {table} SELECT * FROM profile_out'))
        results[f'write_{name}_stages'] = stage_detail(metrics, f'write_{name}')
    return outputs


def cells_profile(spark, metrics, results):
    """Cells (occurrences -> gaps -> distinct cells) from Silver: plain frames vs narrow projections cached once."""
    from pyspark import StorageLevel
    from storage import gold_cells as cells
    from prototypes.replay.bench import silver_frames
    frames = silver_frames(spark, 'lake.silver')
    plain = {k: frames[k] for k in ('events', 'mentions', 'gkg')}
    built = {}
    import os
    if not os.environ.get('CELLS_NARROW_FIRST'):
        built['plain'] = timed(spark, metrics, results, 'cells_plain', lambda: _cells_rows(spark, cells, plain, 'p'))
        results['cells_plain_stages'] = stage_detail(metrics, 'cells_plain')
    columns = {'gkg': ['observed_at', 'status', 'collection_id', 'document_identifier', 'themes', 'persons', 'organizations'],
               'mentions': ['observed_at', 'status', 'collection_id', 'document_identifier', 'event_id'],
               'events': ['event_id', 'status']}
    def cached():
        narrow = {k: frames[k].select(*c).persist(StorageLevel.MEMORY_AND_DISK) for k, c in columns.items()}
        return _cells_rows(spark, cells, narrow, 'n'), narrow
    built['narrow'], narrow = timed(spark, metrics, results, 'cells_narrow_cached', cached)
    results['cells_narrow_cached_stages'] = stage_detail(metrics, 'cells_narrow_cached')
    if os.environ.get('CELLS_NARROW_FIRST'):
        built['plain'] = timed(spark, metrics, results, 'cells_plain', lambda: _cells_rows(spark, cells, plain, 'p'))
        results['cells_plain_stages'] = stage_detail(metrics, 'cells_plain')
    a, b = built['plain'], built['narrow']
    results['cells_equal'] = {'rows': a.count(), 'only_plain': a.exceptAll(b).count(), 'only_narrow': b.exceptAll(a).count()}
    for f in narrow.values():
        f.unpersist()


def _cells_rows(spark, cells, frames, tag):
    import tempfile
    path = tempfile.mkdtemp(prefix=f'cells-{tag}-')
    cells.cells_distinct(cells.gaps(cells.occurrences(spark, frames, 'pc' + tag))).write.mode('overwrite').parquet(path)
    return spark.read.parquet(path)


def baseline_inputs(spark, work, scratch):
    """Register exactly the views the replay baseline SQL reads, from r6's saved cells (no upstream rerun)."""
    from storage.gold import Gold
    from prototypes.replay import cells_gold
    from prototypes.bulk_silver.inputs import all_slots, manifests
    from prototypes.replay.bench import endpoints, silver_frames, coverage_for
    frames = silver_frames(spark, 'lake.silver')
    ms = manifests(all_slots()[:32])
    ends = endpoints(ms)
    coverage = coverage_for(spark, ms, frames, ends)
    base = Path(work) / 'cells_gold'
    cells_gold._registered(spark, frames, ends, coverage)
    cells_gold.assemble_counts(spark, spark.read.parquet(str(base / 'cells')), spark.read.parquet(str(base / 'cev')))
    engine = object.__new__(Gold)
    engine.spark = spark
    path = str(Path(scratch) / 'all_windows')
    engine._qualify(cells_gold.raw_windows(spark, frames), frames, 'm05-v1').write.mode('overwrite').parquet(path)
    spark.read.parquet(path).createOrReplaceTempView('m05_all_windows')
    spark.sql("SELECT * FROM m05_all_windows WHERE metric='A03' AND dimension_kind='total'").createOrReplaceTempView('m05_document_totals')
    return engine


def plan_counts(plan):
    keys = ('SortMergeJoin', 'BroadcastHashJoin', 'BroadcastNestedLoopJoin', 'ShuffledHashJoin', 'FileScan parquet',
            'Scan ExistingRDD', 'HashAggregate', 'ObjectHashAggregate', 'SortAggregate', 'Exchange hashpartitioning',
            'ReusedExchange', 'Expand')
    return {k: plan.count(k) for k in keys}


def baseline_profile(spark, metrics, results, work, scratch, order):
    """Time the reference baseline SQL (and, when present, the replay candidate) alone, alternating to expose warm-up."""
    from storage.gold import BASELINE_SQL, SPARSE_LABELS
    from prototypes.replay import cells_gold
    baseline_inputs(spark, work, scratch)
    variants = {'reference': lambda: spark.sql(BASELINE_SQL.replace('{labels}', SPARSE_LABELS[0]).replace('{label_join}', SPARSE_LABELS[1]))}
    if hasattr(cells_gold, 'baseline_candidate'):
        variants['candidate'] = lambda: cells_gold.baseline_candidate(spark)
    stored = {}
    for i, name in enumerate(order):
        frame = variants[name]()
        group = f'baseline_{name}_{i}'
        path = str(Path(scratch) / group)
        timed(spark, metrics, results, group, lambda: frame.write.mode('overwrite').parquet(path))
        results[group + '_stages'] = stage_detail(metrics, group)
        plan = frame._jdf.queryExecution().executedPlan().toString()
        results[group + '_plan_counts'] = plan_counts(plan)
        results[group + '_plan'] = plan[:20000]
        stored.setdefault(name, path)
    if 'candidate' in stored:
        a, b = spark.read.parquet(stored['reference']), spark.read.parquet(stored['candidate'])
        b = b.select(*a.columns)
        results['baseline_equal'] = {'reference_rows': a.count(), 'candidate_rows': b.count(),
                                     'only_reference': a.exceptAll(b).count(), 'only_candidate': b.exceptAll(a).count()}
        results['baseline_schema_equal'] = a.schema == b.schema
    results['baseline_output_rows'] = spark.read.parquet(stored['reference']).count()


def main(warehouse, work, out, which='digest,write,assembly'):
    from prototypes.bulk_silver.spark_common import session
    from prototypes.replay.bench import COMMIT_JAR, SparkMetrics
    spark = session(warehouse, 4, '3g', 'profile-gold', (COMMIT_JAR,))
    import os
    if os.environ.get('PROFILE_SHUFFLE_PARTITIONS'):
        spark.conf.set('spark.sql.shuffle.partitions', os.environ['PROFILE_SHUFFLE_PARTITIONS'])
    metrics = SparkMetrics(spark)
    results = {}
    try:
        if 'digest' in which:
            for t in ('windows', 'bursts'):
                digest_profile(spark, metrics, results, f'lake.gold_cells_r3full.{t}', 'cells-all')
        if 'write' in which:
            write_profile(spark, metrics, results, 'lake.gold_cells_r3full.windows', 'cells-all')
        if 'baseline' in which:
            import os
            order = os.environ.get('BASELINE_ORDER', 'reference,reference').split(',')
            baseline_profile(spark, metrics, results, work, str(Path(out).parent / 'profile-scratch'), order)
        if 'cells' in which:
            cells_profile(spark, metrics, results)
        if 'outputs' in which:
            outputs_profile(spark, metrics, results, work, str(Path(out).parent / 'profile-scratch'))
        if 'assembly' in which:
            assembly_profile(spark, metrics, results, work, 'materialize' in which, str(Path(out).parent / 'profile-scratch'))
    finally:
        Path(out).write_text(json.dumps(results, indent=1, default=str))
        spark.stop()


if __name__ == '__main__':
    main(*sys.argv[1:])
