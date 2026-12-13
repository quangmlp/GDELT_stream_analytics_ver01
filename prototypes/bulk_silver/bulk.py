"""Bulk historical Bronze->Silver prototype: one decode pass, no full-width shuffles, exact canonical semantics.

ISOLATED prototype. Writes only to the given catalog namespace (a local Hadoop catalog in the assessment).
- Input: immutable, unique Bronze file versions (asserted); row_id = f(file_version, row_number) is therefore unique
  by construction, so the apply()-style conflict check and dropDuplicates(row_id) are proven unnecessary, not skipped.
- Observations/quarantine: plain appends into a fresh namespace (no MERGE), distribution-mode none (no shuffle).
- Canonical: canonical_sql semantics (count over business_key, DISPUTED iff >1 distinct equality_payload, choice by
  observed_at, feed, file_version_id, row_number, GKG RECORD_ID_REUSED) computed from NARROW aggregates; only the
  rare multi-occurrence keys are resolved with full payload comparison, then broadcast. Wide rows are never shuffled.
Usage: python -m prototypes.bulk_silver.bulk OUT.json CORES PARTITIONS SLOTS [REPEATS] [REFERENCE_WAREHOUSE]
"""
import json
import shutil
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from prototypes.bulk_silver import native
from prototypes.bulk_silver.inputs import all_slots, manifests as real_manifests

STAMP = datetime(2026, 12, 12, tzinfo=timezone.utc)
BULK_PROPERTIES = ("'format-version'='2', 'write.distribution-mode'='none', 'write.spark.fanout.enabled'='true'")


def python_rows(spark, manifests, partitions):
    """Existing parser (storage.normalize.normalize) inside the bulk pipeline: one decompression, same validation
    as native stage A (SHA-256, single member, CRC on read, header check), Python normalize per row."""
    from storage.silver import SCHEMA
    from pyspark.sql import functions as F
    order = sorted(manifests, key=lambda m: -m['compressed_size_bytes'])

    def rows(part):
        from storage.normalize import normalize
        for m in part:
            _, lines, _ = native.archive_lines(m)
            for number, raw in enumerate(lines, 1):
                yield normalize(raw, m, number, STAMP)
    frame = spark.createDataFrame(spark.sparkContext.parallelize(order, partitions).mapPartitions(rows), SCHEMA)
    return frame.withColumn('_fast', F.lit(True)).withColumn('_raw', F.lit(None).cast('binary'))


def create_tables(spark, prefix):
    from storage.silver import SCHEMA, DATASETS
    spark.sql(f'CREATE NAMESPACE IF NOT EXISTS {prefix}')
    for name in ('observations', 'quarantine'):
        spark.sql(f'CREATE TABLE {prefix}.{name} ({SCHEMA}) USING iceberg PARTITIONED BY (days(observed_at)) '
                  f'TBLPROPERTIES ({BULK_PROPERTIES})')
    for name in DATASETS:
        spark.sql(f'CREATE TABLE {prefix}.{name} ({SCHEMA}, status STRING, source_occurrences BIGINT) USING iceberg '
                  f'PARTITIONED BY (days(observed_at)) TBLPROPERTIES ({BULK_PROPERTIES})')


def canonical_frame(spark, observations, dataset):
    """canonical_sql(observations, dataset) without shuffling full-width rows."""
    from pyspark.sql import functions as F, Window
    obs = spark.table(observations).filter(F.col('dataset') == dataset)
    per_key = obs.groupBy('business_key').agg(F.count('*').alias('n'))
    multi_keys = per_key.filter('n > 1')
    multi_rows = obs.join(F.broadcast(multi_keys), 'business_key')  # rare: duplicates/conflicts only
    order = Window.partitionBy('business_key').orderBy('observed_at', 'feed', 'file_version_id', 'row_number')
    variants = multi_rows.groupBy('business_key').agg(F.countDistinct('equality_payload').alias('variants'))
    chosen = multi_rows.withColumn('choice', F.row_number().over(order)).filter('choice = 1').drop('choice') \
        .join(variants, 'business_key').withColumnRenamed('n', 'source_occurrences') \
        .withColumn('status', F.when(F.col('variants') > 1, 'DISPUTED').otherwise('VALID')).drop('variants')
    single = obs.join(F.broadcast(multi_keys.select('business_key')), 'business_key', 'left_anti') \
        .withColumn('source_occurrences', F.lit(1).cast('bigint')).withColumn('status', F.lit('VALID'))
    out = single.unionByName(chosen)
    if dataset == 'gkg':  # global RECORD_ID_REUSED flag (narrow aggregate, small broadcast result)
        reused = obs.groupBy('gkg_record_id').agg(
            F.countDistinct(F.struct('collection_id', 'document_identifier')).alias('k')).filter('k > 1') \
            .select('gkg_record_id', F.lit(True).alias('_reused'))
        out = out.join(F.broadcast(reused), 'gkg_record_id', 'left').withColumn(
            'quality_flags', F.when(F.col('_reused'), F.array_union('quality_flags', F.array(F.lit('RECORD_ID_REUSED'))))
            .otherwise(F.col('quality_flags'))).drop('_reused')
    columns = spark.table(observations).columns + ['status', 'source_occurrences']
    return out.select(*columns), multi_keys


def run(spark, prefix, manifests, partitions, stages, parser='native'):
    from pyspark.sql import functions as F
    from storage.silver import DATASETS
    versions = [m['file_version_id'] for m in manifests]
    if len(set(versions)) != len(versions):
        raise ValueError('Bulk input must be unique file versions')
    create_tables(spark, prefix)
    parsed = (native.silver_rows(spark, manifests, STAMP, partitions) if parser == 'native'
              else python_rows(spark, manifests, partitions)).persist()
    result = {'rows': stages.run('b1_decode_parse_normalize_persist', parsed.count)}
    fallback = native.python_fallback(parsed, manifests, STAMP)
    rows = parsed.filter('_fast').drop('_fast', '_raw').unionByName(fallback)
    result['fallback_rows'] = stages.run('b2_fallback_count', lambda: parsed.filter('NOT _fast').count())
    stages.run('b3_append_observations', lambda: rows.filter('rejection_reason IS NULL').writeTo(f'{prefix}.observations').append())
    stages.run('b3_append_quarantine', lambda: rows.filter('rejection_reason IS NOT NULL').writeTo(f'{prefix}.quarantine').append())
    parsed.unpersist()
    result['multi_keys'] = {}
    for name in DATASETS:
        frame, multi = canonical_frame(spark, f'{prefix}.observations', name)
        stages.run(f'b4_canonical_{name}', lambda frame=frame, name=name: frame.writeTo(f'{prefix}.{name}').append())
        result['multi_keys'][name] = multi.count()
    result['tables'] = {n: spark.table(f'{prefix}.{n}').count() for n in ('observations', 'quarantine', *DATASETS)}
    return result


def decode_only(spark, manifests, partitions, stages, parser='native'):
    """Decompression alone (Python stage A) and decode+parse+normalize alone (no write), for per-stage throughput."""
    order = sorted(manifests, key=lambda m: -m['compressed_size_bytes'])
    rdd = spark.sparkContext.parallelize(order, partitions).mapPartitions(native.archive_records)
    stages.run('a1_stageA_read_sha_unzip_utf8', lambda: rdd.map(lambda r: len(r[1])).sum())
    rows = native.silver_rows(spark, manifests, STAMP, partitions) if parser == 'native' else python_rows(spark, manifests, partitions)
    stages.run(f'a2_stageA_plus_{parser}_parse_noop_write', lambda: rows.write.format('noop').mode('overwrite').save())


def compare_reference(spark, prefix, reference):
    from storage.silver import DATASETS
    report = {}
    for name in ('observations', 'quarantine', *DATASETS):
        a, b = spark.table(f'{prefix}.{name}'), spark.table(f'{reference}.{name}')
        b = b.select(*a.columns)
        report[name] = {'rows': a.count(), 'reference_rows': b.count(),
                        'only_bulk': a.exceptAll(b).count(), 'only_reference': b.exceptAll(a).count()}
    return report


def main(out, cores='4', partitions='8', slot_count='8', repeats='1', reference_warehouse=''):
    from processing.spark_stages import Stages
    from prototypes.bulk_silver.spark_common import session
    work = Path(out).with_suffix('.work')
    shutil.rmtree(work, ignore_errors=True)
    builder_extra = {}
    spark = session(work / 'warehouse', int(cores), '3g', 'bulk-silver')
    if reference_warehouse:
        spark.conf.set('spark.sql.catalog.ref', 'org.apache.iceberg.spark.SparkCatalog')
        spark.conf.set('spark.sql.catalog.ref.type', 'hadoop')
        spark.conf.set('spark.sql.catalog.ref.warehouse', 'file://' + str(Path(reference_warehouse).resolve()))
    selected = real_manifests(all_slots()[:int(slot_count)])
    report = {'files': len(selected), 'compressed_bytes': sum(m['compressed_size_bytes'] for m in selected),
              'cores': int(cores), 'partitions': int(partitions), 'runs': []}
    for i in range(int(repeats)):
        stages = Stages(spark)
        plain_run = stages.run
        stages.run = lambda name, action, i=i: plain_run(f'r{i}_{name}', action)  # unique job groups per run
        started = time.perf_counter()
        parser = __import__('os').environ.get('BULK_PARSER', 'native')
        decode_only(spark, selected, int(partitions), stages, parser)
        bulk_started = time.perf_counter()
        result = run(spark, f'lake.bulk{i}', selected, int(partitions), stages, parser)
        result['parser'] = parser
        result.update(run=i, bulk_seconds=round(time.perf_counter() - bulk_started, 2),
                      stage_seconds_total=round(time.perf_counter() - started, 2), stages=stages.results)
        if reference_warehouse and i == 0:
            spark.sparkContext.setJobGroup('compare', 'compare')  # keep comparison jobs out of stage metrics
            result['equivalence_vs_current'] = compare_reference(spark, 'lake.bulk0', 'ref.cur')
        report['runs'].append(result)
        Path(out).write_text(json.dumps(report, indent=1, default=str))
    spark.stop()
    for r in report['runs']:
        print('run', r['run'], 'bulk_seconds', r['bulk_seconds'], 'rows', r['rows'], 'fallback', r['fallback_rows'],
              'multi', r['multi_keys'], 'tables', r['tables'])
        for k, v in r['stages'].items():
            print(f"  {k:42s} {v['seconds']:7.1f}s shuffleW {v.get('shuffle_write_bytes', 0)/1e6:8.1f}MB "
                  f"spill {v.get('spill_disk_bytes', 0)/1e6:7.1f}MB execRun {v.get('executor_run_ms', 0)/1000:7.1f}s")
        if 'equivalence_vs_current' in r:
            print('  equivalence', json.dumps(r['equivalence_vs_current']))


if __name__ == '__main__':
    main(*sys.argv[1:])
