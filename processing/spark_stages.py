"""Spark stage timing for local benchmarks and replays: wall time per named job group, plus stage totals (bytes,
records, spill, executor time, peak execution memory) from the local Spark UI REST API (loopback only).
Also the driver JVM's peak RSS. Shared by the M1 replay harness and the X3 benchmark."""
import json
from pathlib import Path
import time
import urllib.request


class Stages:
    def __init__(self, spark):
        self.spark, self.results = spark, {}
        self.ui = spark.sparkContext.uiWebUrl
        self.app = spark.sparkContext.applicationId

    def run(self, name, action):
        self.spark.sparkContext.setJobGroup(name, name)
        start = time.perf_counter()
        value = action()
        elapsed = time.perf_counter() - start
        self.results[name] = {'seconds': round(elapsed, 3), **self.metrics(name)}
        return value

    def metrics(self, group):
        if not self.ui:
            return {}
        def get(path):
            with urllib.request.urlopen(f'{self.ui}/api/v1/applications/{self.app}/{path}', timeout=10) as r:
                return json.load(r)
        stages = {s for j in get('jobs') if j.get('jobGroup') == group for s in j['stageIds']}
        totals = dict(stages=len(stages), shuffle_read_bytes=0, shuffle_write_bytes=0, input_records=0,
                      output_records=0, shuffle_write_records=0, peak_execution_memory=0,
                      input_bytes=0, output_bytes=0, spill_memory_bytes=0, spill_disk_bytes=0, executor_run_ms=0)
        for stage in get('stages?status=complete'):
            if stage['stageId'] in stages:
                totals['input_bytes'] += stage.get('inputBytes', 0)
                totals['output_bytes'] += stage.get('outputBytes', 0)
                totals['spill_memory_bytes'] += stage.get('memoryBytesSpilled', 0)
                totals['spill_disk_bytes'] += stage.get('diskBytesSpilled', 0)
                totals['executor_run_ms'] += stage.get('executorRunTime', 0)
                totals['shuffle_read_bytes'] += stage.get('shuffleReadBytes', 0)
                totals['shuffle_write_bytes'] += stage.get('shuffleWriteBytes', 0)
                totals['shuffle_write_records'] += stage.get('shuffleWriteRecords', 0)
                totals['input_records'] += stage.get('inputRecords', 0)
                totals['output_records'] += stage.get('outputRecords', 0)
                totals['peak_execution_memory'] = max(totals['peak_execution_memory'], stage.get('peakExecutionMemory', 0))
        return totals


def jvm_peak(spark):
    try:
        pid = spark.sparkContext._jvm.ProcessHandle.current().pid()
        for line in Path(f'/proc/{pid}/status').read_text().splitlines():
            if line.startswith('VmHWM:'):
                return int(line.split()[1])
    except Exception:
        return None
