"""logical_digest vs logical_digest_reference on saved real Gold outputs (read-only).

  python -m prototypes.replay.digest_real WAREHOUSE OUT.json
"""
import hashlib
import json
import resource
import sys
import time
from pathlib import Path


def per_row(frame):
    """Previous bounded version (one Python row per hash on the driver), kept here for the timing comparison."""
    from pyspark import StorageLevel
    from storage.gold import _row_hashes
    hashes = _row_hashes(frame).persist(StorageLevel.DISK_ONLY)
    try:
        count, digest = hashes.count(), hashlib.sha256()
        if count:
            ordered = hashes.repartitionByRange(max(1, -(-count // 262144)), 'row').sortWithinPartitions('row')
            for row in ordered.toLocalIterator(prefetchPartitions=False):
                digest.update(row.row.encode() + b'\n')
        return count, digest.hexdigest()
    finally:
        hashes.unpersist()


def main(warehouse, out):
    from prototypes.bulk_silver.spark_common import session
    from prototypes.replay.bench import SparkMetrics
    from storage.gold import logical_digest, logical_digest_reference
    spark = session(warehouse, 4, '3g', 'digest-real')
    metrics = SparkMetrics(spark)
    pid = spark.sparkContext._jvm.ProcessHandle.current().pid()
    results = []
    targets = [(ns, t, g) for ns in ('gold_m05v3', 'gold') for t in ('windows', 'baselines', 'bursts') for g in ('bench-00', 'bench-01')]
    targets += [('gold_cells', t, 'cells-all') for t in ('windows', 'baselines', 'bursts')]
    for ns, table, generation in targets:
            if True:
                frame = spark.table(f'lake.{ns}.{table}').filter(f"generation_id = '{generation}'")
                record = {'namespace': ns, 'table': table, 'generation': generation}
                for name, fn in (('reference', logical_digest_reference), ('per_row', per_row), ('new', logical_digest)):
                    group = f'{ns}.{table}.{generation}.{name}'
                    spark.sparkContext.setJobGroup(group, group)
                    t, cpu = time.perf_counter(), resource.getrusage(resource.RUSAGE_SELF).ru_utime
                    try:
                        record[name] = list(fn(frame))
                    except Exception as e:
                        record[name] = 'ERROR ' + str(e).splitlines()[0][:200]
                    record[name + '_s'] = round(time.perf_counter() - t, 2)
                    record[name + '_driver_python_cpu_s'] = round(resource.getrusage(resource.RUSAGE_SELF).ru_utime - cpu, 2)
                    m = metrics.group(group)
                    record[name + '_spark'] = {k: m[k] for k in ('executor_run_s', 'shuffle_write_mb', 'spill_disk_mb', 'jvm_gc_s', 'spark_stages')}
                record['equal'] = record['new'] == record['reference'] == record['per_row']
                record['driver_bytes'] = record['new'][0] * 65 if isinstance(record['new'], list) else None
                results.append(record)
                print(json.dumps({k: record[k] for k in ('namespace', 'table', 'generation', 'reference_s', 'per_row_s', 'new_s',
                                                         'reference_driver_python_cpu_s', 'per_row_driver_python_cpu_s', 'new_driver_python_cpu_s', 'equal')}), flush=True)
                Path(out).write_text(json.dumps(results, indent=1))
    hwm = next(int(l.split()[1]) for l in Path(f'/proc/{pid}/status').read_text().splitlines() if l.startswith('VmHWM:'))
    Path(out).write_text(json.dumps({'results': results, 'jvm_peak_rss_mib': round(hwm / 1024, 1)}, indent=1))
    spark.stop()


if __name__ == '__main__':
    main(*sys.argv[1:])
