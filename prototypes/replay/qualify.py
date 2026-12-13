"""Replay-Gold stages for prototypes.replay.bench: gap-cell Gold (m05-v3) and its differential qualification."""
import time
from pathlib import Path

# A03 label rows and A04 event rows: arrays are served by reference (evidence table) in the cell path.
BY_REFERENCE = "(metric='A03' AND dimension_kind<>'total') OR (metric='A04' AND dimension_kind='event')"
KEYS = {'windows': ['window_end', 'width_minutes', 'metric', 'dimension_kind', 'dimension'],
        'baselines': ['window_end', 'width_minutes', 'dimension_kind', 'dimension'],
        'bursts': ['window_end', 'width_minutes', 'dimension_kind', 'dimension']}


def substages(spark, metrics, parent, timings):
    """stage(name, action) callback: times one Gold substep in its own Spark job group."""
    def stage(name, action):
        group = f'{parent}:{name}'
        spark.sparkContext.setJobGroup(group, group)
        t = time.perf_counter()
        value = action()
        timings[name] = {'seconds': round(time.perf_counter() - t, 2), **metrics.group(group, exact=True)}
        spark.sparkContext.setJobGroup(parent, parent)
        return value
    return stage


def cells_replay(spark, metrics, frames, manifests, ends, work, gold_prefix, generation='cells-all', persistence='full',
                 store_occ=True, parent='cells_replay_m05v3'):
    """Gap-cell Gold for every endpoint in one generation, then Gold.run's persistence checks."""
    from storage.gold import Gold
    from prototypes.replay import cells_gold
    from prototypes.replay.bench import coverage_for
    from prototypes.replay import persist
    engine = object.__new__(Gold)
    engine.spark = spark
    timings, steps = {}, {}
    stage = substages(spark, metrics, parent, timings)
    coverage = stage('coverage', lambda: coverage_for(spark, manifests, frames, ends))
    outputs = cells_gold.compute(engine, frames, ends, generation, coverage, Path(work) / 'cells_gold', stage, store_occ=store_occ)
    spark.sql(f'CREATE NAMESPACE IF NOT EXISTS {gold_prefix}')
    head_path = Path(work) / 'heads' / (gold_prefix.split('.')[-1] + '.json')
    result = stage('persist_and_verify', lambda: persist.persist(spark, outputs, generation, gold_prefix, persistence,
                                                                 head_path=head_path))
    return {'ends': len(ends), 'generation': generation, 'persistence': persistence, 'store_occ': store_occ,
            'baseline_impl': 'candidate',
            'substages': timings, 'persistence_steps': result['steps'], 'outputs': result['outputs'],
            'published': result['published'], 'head': str(head_path)}


def evidence(spark, frames, work):
    from prototypes.replay import cells_gold
    base = Path(work) / 'cells_gold'

    def store(name, frame):
        frame.write.mode('overwrite').parquet(str(base / name))
        return spark.read.parquet(str(base / name))
    rows = cells_gold.evidence_table(spark, frames, store).count()
    return {'rows': rows, 'mb': round(sum(p.stat().st_size for p in (base / 'evidence').rglob('*.parquet')) / 1e6, 2)}


def _masked(frame, name):
    """Comparison projection. m05-v3 windows persist no arrays (A14): a frame without them is compared on its own
    columns (the oracle side is narrowed by ``diff``); frames with arrays keep the by-reference masking."""
    from pyspark.sql import functions as F
    frame = frame.drop('generation_id')
    if name == 'windows' and 'sources' in frame.columns:
        frame = (frame.withColumn('sources', F.when(F.expr(BY_REFERENCE), F.lit(None)).otherwise(F.col('sources')))
                 .withColumn('evidence', F.when(F.expr(BY_REFERENCE), F.lit(None)).otherwise(F.col('evidence'))))
    return frame


def diff(candidate, oracle, name):
    """Multiset differences both ways (duplicates count), with diagnostics, for one output table."""
    from pyspark.sql import functions as F
    a, b = _masked(candidate, name), _masked(oracle, name)
    b = b.select(*a.columns)
    only_c, only_o = a.exceptAll(b).persist(), b.exceptAll(a).persist()
    result = {'candidate_rows': a.count(), 'oracle_rows': b.count(), 'only_candidate': only_c.count(), 'only_oracle': only_o.count()}
    if result['only_candidate'] or result['only_oracle']:
        group = ['width_minutes'] + (['metric', 'dimension_kind'] if name == 'windows' else ['dimension_kind'])
        result['only_candidate_by'] = [r.asDict() for r in only_c.groupBy(*group).count().limit(20).collect()]
        result['only_oracle_by'] = [r.asDict() for r in only_o.groupBy(*group).count().limit(20).collect()]
        keys = KEYS[name]
        joined = only_c.alias('c').join(only_o.alias('o'), keys)
        columns = [c for c in a.columns if c not in keys]
        result['differing_columns'] = {c: joined.filter(~F.col('c.' + c).eqNullSafe(F.col('o.' + c))).count() for c in columns}
        doubles = [f.name for f in a.schema.fields if f.dataType.typeName() == 'double' and f.name not in keys]
        if doubles:
            rel = [F.max(F.abs(F.col('c.' + c) - F.col('o.' + c)) / F.greatest(F.abs(F.col('o.' + c)), F.lit(1e-300))).alias(c) for c in doubles]
            result['max_relative_difference'] = joined.agg(*rel).first().asDict()
        result['samples'] = [r.asDict() for r in only_c.limit(3).collect()] + [r.asDict() for r in only_o.limit(3).collect()]
    only_c.unpersist(); only_o.unpersist()
    return result


def compare(spark, candidate_prefix, oracle_prefix, generations, candidate_generation='cells-all'):
    """Cell Gold vs Gold.compute (m05-v3) on the oracle generations' endpoints, every table."""
    from pyspark.sql import functions as F
    report = {}
    for name in ('windows', 'baselines', 'bursts'):
        oracle = spark.table(f'{oracle_prefix}.{name}').filter(F.col('generation_id').isin(generations))
        ends = oracle.select('window_end').distinct()
        candidate = spark.table(f'{candidate_prefix}.{name}').filter(F.col('generation_id') == candidate_generation).join(ends, 'window_end')
        report[name] = diff(candidate, oracle, name)
    report['exact'] = all(r['only_candidate'] == 0 and r['only_oracle'] == 0 for r in report.values() if isinstance(r, dict))
    return report


def oracle_sample(spark, frames, manifests, end, work, name):
    """Gold.compute (m05-v3) for one endpoint, stored as Parquet for comparison (no Iceberg write)."""
    from storage.gold import Gold
    from prototypes.replay.bench import coverage_for
    engine = object.__new__(Gold)
    engine.spark = spark
    t = time.perf_counter()
    outputs = engine.compute(frames, [end], end, name, coverage_for(spark, manifests, frames, [end]), output_contract='m05-v3')
    rows = {}
    for table, frame in outputs.items():
        frame.write.mode('overwrite').parquet(str(Path(work) / 'oracle' / name / table))
        rows[table] = spark.read.parquet(str(Path(work) / 'oracle' / name / table)).count()
    return {'end': end.isoformat(), 'seconds': round(time.perf_counter() - t, 2), 'rows': rows}


def compare_sample(spark, candidate_prefix, work, name, candidate_generation='cells-all'):
    from pyspark.sql import functions as F
    report = {}
    for table in ('windows', 'baselines', 'bursts'):
        oracle = spark.read.parquet(str(Path(work) / 'oracle' / name / table))
        ends = oracle.select('window_end').distinct()
        candidate = spark.table(f'{candidate_prefix}.{table}').filter(F.col('generation_id') == candidate_generation).join(ends, 'window_end')
        report[table] = diff(candidate, oracle, table)
    report['exact'] = all(r['only_candidate'] == 0 and r['only_oracle'] == 0 for r in report.values() if isinstance(r, dict))
    return report


def evidence_check(spark, work, oracle_prefix, generation, end):
    """§6 invariant on one endpoint: arrays rebuilt from the evidence table equal the oracle's arrays, and the
    drill-down distinct document count equals the released count."""
    from pyspark.sql import functions as F
    from storage import gold_cells as cells
    rows = spark.read.parquet(str(Path(work) / 'cells_gold' / 'evidence'))
    rebuilt = cells.window_evidence(rows, cells.requests(spark, [end]))
    rebuilt = rebuilt.select('window_end', 'width_minutes',
                             F.when(F.col('family') == 'gkg_label', 'A03').otherwise('A04').alias('metric'),
                             F.col('kind').alias('dimension_kind'), F.col('label').alias('dimension'),
                             'sources', 'evidence', 'documents')
    oracle = (spark.table(f'{oracle_prefix}.windows').filter((F.col('generation_id') == generation) & (F.col('window_end') == F.lit(end)))
              .filter(BY_REFERENCE).select('window_end', 'width_minutes', 'metric', 'dimension_kind', 'dimension', 'sources', 'evidence', 'count'))
    keys = KEYS['windows']
    j = oracle.alias('o').join(rebuilt.alias('r'), keys, 'full_outer')
    return {'end': str(end), 'oracle_rows': oracle.count(), 'rebuilt_rows': rebuilt.count(),
            'missing_in_rebuilt': j.filter(F.col('r.sources').isNull()).count(),
            'extra_in_rebuilt': j.filter(F.col('o.sources').isNull()).count(),
            'sources_differ': j.filter(~F.col('o.sources').eqNullSafe(F.col('r.sources'))).count(),
            'evidence_differ': j.filter(~F.col('o.evidence').eqNullSafe(F.col('r.evidence'))).count(),
            'count_differs_from_drilldown': j.filter(~F.col('o.count').eqNullSafe(F.col('r.documents'))).count()}


def silver_check(spark, prefix, reference_ledger):
    """Reuse the r1 Silver only if every table's files, bytes and records equal what r1 recorded after building it."""
    import json
    from prototypes.replay.bench import table_size
    recorded = next(json.loads(l)['result']['tables'] for l in Path(reference_ledger).read_text().splitlines()
                    if json.loads(l).get('stage') == 'silver_bulk' and json.loads(l).get('status') == 'COMPLETE')
    now = {n: table_size(spark, f'{prefix}.{n}') for n in recorded}
    if now != recorded:
        raise RuntimeError(f'Silver differs from the recorded build: {now} != {recorded}')
    snapshots = {n: spark.sql(f'SELECT snapshot_id FROM {prefix}.{n}.snapshots ORDER BY committed_at DESC LIMIT 1').first()[0] for n in recorded}
    return {'tables': now, 'snapshot_ids': snapshots, 'equal_to_reference_build': True}
