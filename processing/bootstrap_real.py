"""Local M6 measurement on the real P11 Bronze sample (8 slots, 48 files, 2026-12-10 01:45–03:45 UTC).

Purpose: resource evidence (stage timings, shuffle, spill, scratch, memory) for sizing the cloud bootstrap; and a
real-data run of the same M6 code. The files are the GCS Bronze bytes downloaded for M1 R1 (SHA-256 = object name);
they are promoted into the LOCAL SeaweedFS Bronze of an isolated control database. Nothing is written to GCS.
Gold is validated against the oracle at the watermark end only (m05-v2): this is NOT real-data m05-v2 reference
qualification of the 32 R5 endpoints.

Usage: python -m processing.bootstrap_real RESULT_DIR IVY [POLICY]
"""
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone

from storage.local import atomic_json, now
from .bootstrap_local import isolated_database
from .qualification import cpu_seconds, dir_bytes, rss_mb

ROOT = Path(__file__).resolve().parent.parent
P11 = ROOT / '.local-data/m1-qual-20261212/r1-p11'
START, WATERMARK = datetime(2026, 12, 10, 1, 45, tzinfo=timezone.utc), datetime(2026, 12, 10, 3, 45, tzinfo=timezone.utc)


def event_metrics(directory):
    """Totals over every task-end event of the Spark event log(s) in `directory`."""
    totals = {'tasks': 0, 'input_bytes': 0, 'shuffle_write_bytes': 0, 'shuffle_read_bytes': 0,
              'memory_spill_bytes': 0, 'disk_spill_bytes': 0, 'max_task_peak_execution_memory': 0}
    for path in (p for p in Path(directory).rglob('events_*') if p.is_file()):
        if path.suffix == '.zstd':           # Spark 4 compresses event logs with zstd by default
            from compression import zstd
            stream = zstd.open(path, 'rt')
        else:
            stream = path.open()
        for line in stream:
            e = json.loads(line)
            if e.get('Event') != 'SparkListenerTaskEnd' or 'Task Metrics' not in e:
                continue
            m = e['Task Metrics']
            totals['tasks'] += 1
            totals['input_bytes'] += m.get('Input Metrics', {}).get('Bytes Read', 0)
            totals['shuffle_write_bytes'] += m.get('Shuffle Write Metrics', {}).get('Shuffle Bytes Written', 0)
            r = m.get('Shuffle Read Metrics', {})
            totals['shuffle_read_bytes'] += r.get('Remote Bytes Read', 0) + r.get('Local Bytes Read', 0)
            totals['memory_spill_bytes'] += m.get('Memory Bytes Spilled', 0)
            totals['disk_spill_bytes'] += m.get('Disk Bytes Spilled', 0)
            totals['max_task_peak_execution_memory'] = max(totals['max_task_peak_execution_memory'],
                                                          m.get('Peak Execution Memory', 0))
    return totals


def main(directory, ivy, policy='m05-v2'):
    from ingestion.downloader.sources import expected_source
    from storage.bronze.remote import Bronze
    from storage.config import Settings
    from storage.control import Control
    from storage.coverage import Coverage
    from storage.objects import Objects
    directory = Path(directory).resolve()
    directory.mkdir(parents=True, exist_ok=False)
    key = uuid.uuid4().hex[:10]
    db, superuser, dsns = isolated_database(key)
    dsns.pop('owner')
    os.environ.update(dsns)
    os.environ['M04_SCRATCH'] = str(directory / 'scratch')
    events = directory / 'eventlog'
    events.mkdir()
    os.environ['BPRIME_EVENT_LOG'] = str(events)
    ingestion = Settings.environment('INGESTION')
    ic = Control(ingestion.control_dsn)
    writer = Bronze(ingestion, Objects(ingestion, role='BRONZE'), ic)
    result = {'started_at': now(), 'database': db, 'policy': policy, 'range': [START.isoformat(), WATERMARK.isoformat()]}
    uris = {Path(u).name: u for u in (P11 / 'bronze_uris.txt').read_text().split()}
    promoted = adopted = 0
    adopt = os.environ.get('BPRIME_ADOPT_DB')
    if adopt:
        # Bronze manifests are create-only: versions registered by an earlier run's control database are adopted with
        # their existing registration rows (as the cluster's REGISTERED rows), never re-registered; registered() below
        # re-verifies each manifest object against its row.
        import psycopg
        from psycopg.rows import dict_row
        from psycopg.conninfo import conninfo_to_dict, make_conninfo
        source_dsn = make_conninfo(**{**conninfo_to_dict(os.environ['M04_INGESTION_DSN']), 'dbname': adopt})
        with psycopg.connect(source_dsn, row_factory=dict_row) as old:
            for row in old.execute("SELECT payload FROM m04.sources WHERE payload->>'state'='REGISTERED'").fetchall():
                ic.put('sources', row['payload']['id'], row['payload'])
                writer.registered(row['payload']['id'])
                adopted += 1
    for path in sorted((P11 / 'bronze_raw').glob('*.zip')) if not adopt else []:
        dataset, feed, slot = re.search(r'/bronze/(events|mentions|gkg)/(main|translingual)/date=[0-9-]+/slot=([0-9]{14})/',
                                        uris[path.name]).groups()
        source = expected_source(dataset, feed, slot)
        from dataclasses import asdict
        writer.promote({'source': asdict(source), 'sha256': path.name[:-4], 'compressed_size': path.stat().st_size,
                        'downloaded_at': now(), 'retrieval_transport': 'local copy of GCS Bronze (M1 R1)'}, path)
        promoted += 1
    Coverage(ic).create('m6real_' + key, START, WATERMARK)
    snap = Coverage(ic).reconcile('m6real_' + key, writer)
    result['inventory'] = {'promoted': promoted, 'adopted': adopted, 'dispositions': {s: sum(r['acquisition'] == s for r in snap['slots'])
                                                                for s in {r['acquisition'] for r in snap['slots']}}}
    ic.close()
    spec = {'schema': 'bprime-bootstrap-v1', 'bootstrap_id': 'm6real_' + key, 'selection_id': 'm6real_' + key,
            'start': START.isoformat(), 'watermark': WATERMARK.isoformat(), 'silver_namespace': 'm6rs_' + key,
            'gold_namespace': 'm6rg_' + key, 'quality_policy': policy, 'output_contract': 'm05-v3',
            'oracle_ends': 'watermark', 'partitions': 8, 'ledger_id': 'm6real-' + key}
    atomic_json(directory / 'spec.json', spec)
    proc = subprocess.Popen([sys.executable, '-m', 'storage.bootstrap', str(directory / 'spec.json'), '--ivy', ivy],
                            cwd=ROOT, stdout=(directory / 'bootstrap.log').open('wb'), stderr=subprocess.STDOUT)
    samples, scratch = [], 0
    while proc.poll() is None:
        try:
            samples.append({'t': time.time(), 'cpu_s': cpu_seconds(proc.pid), 'rss_mb': rss_mb(proc.pid)})
        except Exception:
            pass
        scratch = max(scratch, dir_bytes(directory / 'scratch'))
        time.sleep(1)
    c = Control(Settings.environment('CANONICAL').control_dsn)
    record = c.get('heads', 'bootstrap:' + spec['bootstrap_id'])
    c.close()
    result.update(exit_code=proc.returncode, state=record and record['state'],
                  timings=record and record['attempts'][-1].get('timings'),
                  silver=record and record.get('silver', {}).get('counts'),
                  canonical=record and record.get('silver', {}).get('canonical_counts'),
                  gold={n: r['row_count'] for n, r in (record or {}).get('gold', {}).get('receipts', {}).items()},
                  validation=record and record.get('validation'),
                  resources={'peak_rss_mb': max((s['rss_mb'] for s in samples), default=None),
                             'cpu_seconds': samples[-1]['cpu_s'] if samples else None,
                             'scratch_peak_bytes': scratch, 'samples': samples[::10]},
                  spark=event_metrics(events), finished_at=now())
    atomic_json(directory / 'result.json', result)
    print(json.dumps({k: result[k] for k in ('exit_code', 'state', 'timings', 'gold', 'spark')}, default=str))
    return proc.returncode


if __name__ == '__main__':
    sys.exit(main(*sys.argv[1:]))
