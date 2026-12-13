"""Driver memory of logical_digest vs logical_digest_reference on N synthetic rows (one JVM per run).

  python -m prototypes.replay.digest_memory new|reference ROWS DRIVER_MEMORY OUT.json
"""
import json
import sys
import tempfile
import time
from pathlib import Path


def main(which, rows, memory, out):
    from pyspark.sql import SparkSession
    from storage.gold import logical_digest, logical_digest_reference
    with tempfile.TemporaryDirectory(prefix='digest-mem-') as scratch:
        spark = (SparkSession.builder.master('local[2]').appName('digest-mem').config('spark.ui.enabled', 'false')
                 .config('spark.sql.shuffle.partitions', '1').config('spark.sql.adaptive.enabled', 'false')
                 .config('spark.local.dir', scratch).config('spark.driver.memory', memory).getOrCreate())
        spark.sparkContext.setLogLevel('ERROR')
        pid = spark.sparkContext._jvm.ProcessHandle.current().pid()
        frame = spark.range(0, int(rows)).selectExpr('id', 'cast(id % 1000 as string) s')
        t, result, error = time.perf_counter(), None, None
        try:
            result = (logical_digest if which == 'new' else logical_digest_reference)(frame)
        except Exception as e:
            error = f'{type(e).__name__}: {str(e).splitlines()[0][:300]}'
        seconds = time.perf_counter() - t
        hwm = next((int(l.split()[1]) for l in Path(f'/proc/{pid}/status').read_text().splitlines() if l.startswith('VmHWM:')), None)
        record = {'implementation': which, 'rows': int(rows), 'driver_memory': memory, 'shuffle_partitions': 1,
                  'seconds': round(seconds, 1), 'result': result, 'error': error, 'driver_jvm_peak_rss_mib': round(hwm / 1024, 1)}
        Path(out).write_text(json.dumps(record))
        print(json.dumps(record), flush=True)
        spark.stop()


if __name__ == '__main__':
    main(*sys.argv[1:])
