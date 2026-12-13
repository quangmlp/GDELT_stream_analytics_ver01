"""Experiment: logical_digest value via hex-prefix buckets built in the JVM (no Python per row). Compared with
storage.gold.logical_digest on saved tables; adopted only if faster with an identical value.

  python -m prototypes.replay.digest_buckets WAREHOUSE OUT.json
"""
import hashlib
import json
import math
import sys
import time
from pathlib import Path


def bucket_digest(frame, bucket_rows=65536):
    from pyspark import StorageLevel
    from pyspark.sql import functions as F
    from storage.gold import _row_hashes
    hashes = _row_hashes(frame).persist(StorageLevel.DISK_ONLY)
    try:
        count = hashes.count()
        digest, seen = hashlib.sha256(), 0
        if count:
            k = max(1, math.ceil(math.log(max(count / bucket_rows, 1), 16)))  # hex prefix length
            blocks = (hashes.groupBy(F.substring('row', 1, k).alias('b'))
                      .agg(F.array_join(F.array_sort(F.collect_list('row')), '\n').alias('t'), F.count(F.lit(1)).alias('n'))
                      .orderBy('b'))
            for r in blocks.toLocalIterator(prefetchPartitions=False):
                digest.update((r.t + '\n').encode('ascii'))
                seen += r.n
        if seen != count:
            raise RuntimeError('bucket digest lost rows')
        return count, digest.hexdigest()
    finally:
        hashes.unpersist()


def main(warehouse, out):
    from prototypes.bulk_silver.spark_common import session
    from storage.gold import logical_digest
    spark = session(warehouse, 4, '3g', 'digest-buckets')
    results = []
    for table in ('windows', 'baselines', 'bursts'):
        frame = spark.table(f'lake.profile_r4.{table}_distribution_none') if table == 'windows' else \
            spark.table(f'lake.gold_cells_r3full.{table}').filter("generation_id = 'cells-all'")
        record = {'table': table}
        for name, fn in (('blocks', logical_digest), ('buckets', bucket_digest), ('blocks_again', logical_digest), ('buckets_again', bucket_digest)):
            t = time.perf_counter()
            record[name] = list(fn(frame))
            record[name + '_s'] = round(time.perf_counter() - t, 2)
        record['equal'] = record['blocks'] == record['buckets'] == record['blocks_again'] == record['buckets_again']
        print(json.dumps({k: v for k, v in record.items() if not isinstance(v, list)}), flush=True)
        results.append(record)
    Path(out).write_text(json.dumps(results, indent=1))
    spark.stop()


if __name__ == '__main__':
    main(*sys.argv[1:])
