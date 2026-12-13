"""R5 completion on the real 32-slot replay Silver: storage.gold_assembly against the unchanged Gold.compute.

Resumable. Each step writes its result under WORK and is skipped when that result exists.
1. silver: the r1 Silver (read-only) still equals its recorded build (files, bytes, records).
2. module_<policy>: storage.gold_assembly for all 32 ends in one generation 'cells-all', stored as Parquet.
   For m05-v1, the sorted-row-sha256-v1 receipts must equal the qualified r7 candidate's (same Silver, ends and
   generation), which proves the promotion changed no output.
3. oracle_<policy>_eNN: Gold.compute(..., policy, 'm05-v3') for one end (single-end calls, as r2: 8-end chunks ran out
   of memory locally), stored as Parquet.
4. compare_<policy>_eNN: schema (names, types) and exact multisets in both directions for windows, baselines and
   bursts. A03/A04 arrays are served by reference and masked; evidence reconstruction is checked per end.
Endpoints: m05-v1, the 14 not compared before (17–23, 25–31); m05-v2, all 32.

Usage: python -m prototypes.replay.r5 WORK [STEPS]
"""
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
R1 = ROOT / '.local-data/replay-20261212/r1'
V1_ENDPOINTS = list(range(17, 24)) + list(range(25, 32))  # 1-based
V2_ENDPOINTS = list(range(1, 33))


def r7_receipts():
    for line in (ROOT / '.local-data/replay-20261212-r7/ledger.jsonl').read_text().splitlines():
        d = json.loads(line)
        if d.get('stage') == 'cells_replay_m05v3_r7a' and d.get('status') == 'COMPLETE':
            return {n: (o['rows'], o['digest']) for n, o in d['result']['outputs'].items()}
    raise RuntimeError('r7 receipts not found')


class Steps:
    def __init__(self, work):
        self.work = Path(work)
        (self.work / 'results').mkdir(parents=True, exist_ok=True)

    def run(self, name, action):
        path = self.work / 'results' / f'{name}.json'
        if path.exists():
            return json.loads(path.read_text())
        t = time.perf_counter()
        result = action()
        result = {'step': name, 'seconds': round(time.perf_counter() - t, 2), **result}
        path.write_text(json.dumps(result, indent=1, default=str))
        print(f"{name:28s} {result['seconds']:8.1f}s {json.dumps(result, default=str)[:300]}", flush=True)
        return result


def schema(frame):
    return [(f.name, f.dataType.simpleString()) for f in frame.schema.fields]


def main(work, wanted=None):
    from prototypes.bulk_silver.inputs import all_slots, manifests as real_manifests
    from prototypes.bulk_silver.spark_common import session
    from prototypes.replay.bench import coverage_for, endpoints, silver_frames
    from prototypes.replay import qualify
    from storage import gold_assembly
    from storage.gold import Gold, logical_digest
    steps = Steps(work)
    w = steps.work
    wanted = set(wanted.split(',')) if wanted else {'silver', 'module', 'v1', 'v2', 'evidence'}
    manifests = real_manifests(all_slots()[:32])
    spark = session(R1 / 'warehouse', 4, '6g', 'r5', ())
    frames = silver_frames(spark, 'lake.silver')
    ends = endpoints(manifests)
    assert len(ends) == 32
    steps.run('silver', lambda: qualify.silver_check(spark, 'lake.silver', R1 / 'ledger.jsonl'))
    engine = object.__new__(Gold)
    engine.spark = spark
    module = {}
    for policy in ('m05-v1', 'm05-v2'):
        tag = policy.replace('-', '')
        out = w / 'module' / tag

        def build(policy=policy, out=out):
            store = gold_assembly.parquet_store(spark, out / 'work')
            coverage = coverage_for(spark, manifests, frames, ends)
            t = time.perf_counter()
            result = gold_assembly.compute(spark, frames, ends, coverage, 'cells-all', quality_policy=policy, store=store)
            rows = {}
            for name, frame in result.items():
                frame.write.mode('overwrite').parquet(str(out / name))
                rows[name] = spark.read.parquet(str(out / name)).count()
            compute_s = round(time.perf_counter() - t, 2)
            receipts = {name: logical_digest(spark.read.parquet(str(out / name))) for name in result}
            report = {'policy': policy, 'ends': len(ends), 'compute_and_write_s': compute_s, 'rows': rows,
                      'receipts': {n: {'rows': r[0], 'digest': r[1]} for n, r in receipts.items()},
                      'quality_complete': {str(r['quality_complete']): r['count'] for r in
                                           spark.read.parquet(str(out / 'windows')).groupBy('quality_complete').count().collect()}}
            if policy == 'm05-v1':
                expected = r7_receipts()
                report['equal_to_r7_candidate'] = {n: list(receipts[n]) == list(expected[n]) for n in receipts}
            return report
        if 'module' in wanted:
            module[policy] = steps.run(f'module_{tag}', build)
    if 'evidence' in wanted:
        def evidence():
            store = gold_assembly.parquet_store(spark, w / 'evidence_work')
            rows = store('evidence', gold_assembly.evidence_table(spark, frames)).count()
            return {'rows': rows}
        steps.run('evidence_table', evidence)
    for policy, indexes in (('m05-v1', V1_ENDPOINTS), ('m05-v2', V2_ENDPOINTS)):
        tag = policy.replace('-', '')
        if ('v1' if policy == 'm05-v1' else 'v2') not in wanted:
            continue
        candidate = {n: spark.read.parquet(str(w / 'module' / tag / n)) for n in ('windows', 'baselines', 'bursts')}
        for index in indexes:
            end = ends[index - 1]
            name = f'e{index:02d}'
            path = w / 'oracle' / tag / name

            def oracle(end=end, path=path):
                outputs = engine.compute(frames, [end], end, 'cells-all', coverage_for(spark, manifests, frames, [end]),
                                         quality_policy=policy, output_contract='m05-v3')
                for table, frame in outputs.items():
                    frame.write.mode('overwrite').parquet(str(path / table))
                return {'end': end.isoformat(), 'rows': {t: spark.read.parquet(str(path / t)).count() for t in outputs}}
            steps.run(f'oracle_{tag}_{name}', oracle)

            def compare(end=end, path=path):
                from pyspark.sql import functions as F
                report = {'end': end.isoformat()}
                for table in ('windows', 'baselines', 'bursts'):
                    o = spark.read.parquet(str(path / table))
                    c = candidate[table].filter(F.col('window_end') == F.lit(end))
                    report[table] = {'schema_equal': schema(c) == schema(o), **qualify.diff(c, o, table)}
                    if table == 'windows':
                        report[table]['quality_complete'] = {str(r[0]): r[1] for r in o.groupBy('quality_complete').count().collect()}
                report['exact'] = all(report[t]['schema_equal'] and report[t]['only_candidate'] == 0 and report[t]['only_oracle'] == 0
                                      for t in ('windows', 'baselines', 'bursts'))
                if (w / 'evidence_work' / 'evidence').exists():
                    report['evidence'] = evidence_check(spark, w, path, end)
                return report
            steps.run(f'compare_{tag}_{name}', compare)
    spark.stop()


def evidence_check(spark, w, oracle_path, end):
    """§6: A03/A04 arrays rebuilt from the evidence table equal the oracle's, row for row, at this end."""
    from pyspark.sql import functions as F
    from storage import gold_assembly, gold_cells as cells
    rows = spark.read.parquet(str(w / 'evidence_work' / 'evidence'))
    rebuilt = cells.window_evidence(rows, cells.requests(spark, [end])).select(
        'window_end', 'width_minutes', F.when(F.col('family') == 'gkg_label', 'A03').otherwise('A04').alias('metric'),
        F.col('kind').alias('dimension_kind'), F.col('label').alias('dimension'), 'sources', 'evidence')
    oracle = spark.read.parquet(str(oracle_path / 'windows')).filter(gold_assembly.BY_REFERENCE).select(*rebuilt.columns)
    return {'oracle_rows': oracle.count(), 'rebuilt_rows': rebuilt.count(),
            'only_rebuilt': rebuilt.exceptAll(oracle).count(), 'only_oracle': oracle.exceptAll(rebuilt).count()}


if __name__ == '__main__':
    main(sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else None)
