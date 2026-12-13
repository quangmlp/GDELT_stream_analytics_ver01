"""Replay-benchmark adapter over storage.gold_assembly (the promoted M1 endpoint assembler).

The analytical transformation lives in ``storage.gold_assembly``. This adapter keeps only the benchmark options:
- ``store_occ``: store the occurrence table for inspection;
- ``materialize``: store the assembled counts (profiling);
- ``baseline_impl='reference'``: run the unchanged ``storage.gold`` BASELINE_SQL instead of the module's;
- the bench's ``(engine, ..., work, stage)`` call signature.
"""
from storage import gold_assembly as assembly
from storage.gold import SPARSE_LABELS

EMPTY = assembly.EMPTY
BASELINE_CANDIDATE_SQL = assembly.BASELINE_SQL
_registered = assembly.register_inputs
request_quarters = assembly.request_quarters
raw_windows = assembly.raw_windows


def baseline_candidate(spark):
    return spark.sql(BASELINE_CANDIDATE_SQL)


def assemble_counts(spark, distinct, events, store=None):
    """storage.gold_assembly.assemble_counts; ``store`` materializes both views once (profiling only)."""
    assembly.assemble_counts(spark, distinct, events)
    if store is not None:
        store('window_distinct', spark.table('rc_distinct')).createOrReplaceTempView('rc_distinct')
        store('window_events', spark.table('rc_events')).createOrReplaceTempView('rc_events')


def build_cells(spark, frames, stage, store, store_occ=True):
    if not store_occ:
        return assembly.build_cells(spark, frames, store, stage)
    from storage import gold_cells as cells
    canonical = {k: frames[k] for k in ('events', 'mentions', 'gkg')}
    occ = stage('cells_occurrences', lambda: store('occ', cells.occurrences(spark, canonical, 'rc')))
    distinct = stage('cells_gaps_distinct', lambda: store('cells', cells.cells_distinct(cells.gaps(occ))))
    events = stage('cells_events', lambda: store('cev', cells.cells_events(spark, canonical, 'rc')))
    return distinct, events


def compute(engine, frames, ends, generation, coverage, work, stage=lambda name, action: action(),
            quality_policy='m05-v1', store_occ=True, materialize=False, cells=None, baseline_impl='candidate'):
    """Gold outputs (windows, baselines, bursts) for ``ends`` under m05-v3; intermediates stored under ``work``."""
    if baseline_impl not in ('candidate', 'reference'):
        raise ValueError('baseline_impl must be candidate or reference')
    spark = engine.spark
    store = assembly.parquet_store(spark, work)
    if baseline_impl == 'candidate' and not materialize:
        cells = cells or build_cells(spark, frames, stage, store, store_occ)
        return assembly.compute(spark, frames, ends, coverage, generation, quality_policy=quality_policy,
                                store=store, stage=stage, cells_frames=cells)
    # Profiling variants: the module's steps with the reference baseline SQL or materialized counts.
    from pyspark.sql import functions as F
    from storage.gold import BURST_SQL, SCHEMAS
    assembly.register_inputs(spark, frames, ends, coverage)
    distinct, events = cells or build_cells(spark, frames, stage, store, store_occ)
    assemble_counts(spark, distinct, events, store if materialize else None)
    raw = assembly.raw_windows(spark, frames)
    all_windows = stage('windows_assemble_qualify', lambda: store('all_windows', assembly.qualify(spark, raw, frames, quality_policy)))
    all_windows.createOrReplaceTempView('m05_all_windows')
    spark.sql("SELECT * FROM m05_all_windows WHERE metric='A03' AND dimension_kind='total'").createOrReplaceTempView('m05_document_totals')
    if baseline_impl == 'reference':
        baseline, _ = stage('baselines', lambda: engine._baselines_and_bursts(*SPARSE_LABELS))
    else:
        baseline = stage('baselines', lambda: baseline_candidate(spark).localCheckpoint(eager=True))
        baseline.createOrReplaceTempView('m05_baselines')
    current = all_windows.join(spark.table('m05_requests').filter('current').select('window_end', 'width_minutes'),
                               ['window_end', 'width_minutes'])
    current.createOrReplaceTempView('m05_all_windows')
    current.filter("metric='A03' AND dimension_kind='total'").createOrReplaceTempView('m05_document_totals')
    result = dict(windows=current, baselines=baseline, bursts=spark.sql(BURST_SQL))
    return {name: frame.withColumn('generation_id', F.lit(generation)).select(
        *[f.name for f in spark.createDataFrame([], SCHEMAS[name]).schema]) for name, frame in result.items()}


def evidence_table(spark, frames, store):
    """Per-quarter drill-down provenance, stored once."""
    return store('evidence', assembly.evidence_table(spark, frames))
