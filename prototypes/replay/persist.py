"""Replay Gold persistence (experimental gap-cell replay path only; production Gold.run is unchanged).

Modes (ADR-009 O1, approved 2026-12-12 for this replay path only):

lean (default for replay)  per table:
    1. candidate rows counted while they are written (Spark Observation, no extra pass)  -> expected_rows
    2. guarded INSERT with a commit receipt (m04.operation = generation, m04.step = table)
    3. the receipted commit's snapshot id is pinned                                       -> snapshot_id
    4. expected_rows == that snapshot's Iceberg 'added-records'
    5. one duplicate-key scan of the pinned snapshot, generation rows only
    6. one logical_digest ('sorted-row-sha256-v1') of the pinned snapshot, generation rows only -> rows, digest
    7. rows == expected_rows == added-records
  then, only after all three tables pass, the head is published atomically (write + os.replace): the receipts
  (table, pinned snapshot, generation, rows, digest) become visible to consumers. Nothing is visible before.
full (audit)  the same, plus the in-memory output: cached, duplicate-scanned and hashed before the write; the
  committed digest must equal that pre-write digest. Use it for differential qualification, regression tests,
  periodic reconciliation and integrity investigations.

What lean no longer checks on every replay: that the committed rows are byte-for-byte the rows Spark computed
(the pre-write digest). Counts, keys and the committed snapshot's content hash are still checked; a writer that
changed values without changing the row count is detected only by a full-mode audit. See ADR-009.

Retry: an existing receipt for (generation, table) means the commit already happened (for example the
acknowledgement was lost); it is not re-inserted. The pinned receipted snapshot is verified again, and the expected
count is recomputed from the candidate output (one extra pass, only on this recovery path). Generation rows without a
receipt are refused (Gold.run's rule). A table is never deleted from or reset here.
"""
import json
import os
import time
from pathlib import Path

HASH_POLICY = 'sorted-row-sha256-v1'
KEYS = {'windows': ['generation_id', 'window_end', 'width_minutes', 'dimension_kind', 'dimension', 'metric'],
        'baselines': ['generation_id', 'window_end', 'width_minutes', 'dimension_kind', 'dimension'],
        'bursts': ['generation_id', 'window_end', 'width_minutes', 'dimension_kind', 'dimension']}

# Physical layout only (rows and receipts unchanged): without a pre-write shuffle by partition, every write task
# writes its own files, so one busy day is not one 28 MB file read by one task (measured: write 11.0 -> 3.0 s,
# read 4.1 -> 1.3 s, logical_digest 30.0 -> 16.4 s for 3.96M windows rows; identical digest).
REPLAY_TABLE_PROPERTIES = "TBLPROPERTIES ('write.distribution-mode'='none')"


class VerificationError(RuntimeError):
    """A replay Gold output failed a persistence check; its generation is not published."""


def _create(spark, table, name):
    from storage.gold import SCHEMAS
    spark.sql(f'CREATE TABLE IF NOT EXISTS {table} ({SCHEMAS[name]}) USING iceberg PARTITIONED BY (days(window_end)) '
              f'{REPLAY_TABLE_PROPERTIES}')


def _receipt(spark, table, name, generation):
    from storage.spark import committed_step
    found = committed_step(spark, table, generation, name, generation)
    return found['snapshot_id'] if found else None


def _snapshot(spark, table, snapshot_id, generation):
    """Generation rows of exactly one snapshot (never the latest table state)."""
    return spark.read.format('iceberg').option('versionAsOf', snapshot_id).load(table).filter(f"generation_id = '{generation}'")


def _insert(spark, frame, table, name, generation, steps, fault, tamper=None):
    """Guarded, receipted INSERT; returns (snapshot_id, expected_rows observed while writing)."""
    from pyspark.sql import Observation, functions as F
    from storage.spark import execute
    if spark.table(table).filter(f"generation_id = '{generation}'").limit(1).count():
        raise VerificationError('Unreceipted Gold rows; reconcile commit history before retry')
    observation = Observation(f'replay_{name}_expected_rows')
    observed = frame.observe(observation, F.count(F.lit(1)).alias('rows'))
    written = tamper(observed) if tamper else observed  # tests only: a writer that drops/adds rows after counting
    t = time.perf_counter()
    written.createOrReplaceTempView('replay_output')
    execute(spark, f'INSERT INTO {table} SELECT * FROM replay_output', generation, name, generation)
    steps[f'{name}_insert_s'] = round(time.perf_counter() - t, 2)
    fault(f'committed:{name}')  # e.g. the acknowledgement is lost after the commit
    snapshot = _receipt(spark, table, name, generation)
    if snapshot is None:
        raise VerificationError('Gold commit outcome unknown; inspect snapshot metadata')
    return snapshot, int(observation.get['rows'])


def committed_check(spark, table, name, snapshot_id, generation, expected_rows, steps):
    """Checks on the pinned committed snapshot; returns (rows, digest) or raises VerificationError."""
    from storage.gold import logical_digest
    summary = spark.sql(f'SELECT summary FROM {table}.snapshots WHERE snapshot_id = {snapshot_id}').first()
    if summary is None:
        raise VerificationError(f'{name}: snapshot {snapshot_id} not found')
    summary = summary['summary']
    if summary.get('m04.operation') != generation or summary.get('m04.step') != name:
        raise VerificationError(f'{name}: snapshot {snapshot_id} is not the receipted commit of generation {generation}')
    added = int(summary.get('added-records', 0))
    if expected_rows != added:
        raise VerificationError(f'{name}: expected {expected_rows} rows, the commit added {added}')
    rows = _snapshot(spark, table, snapshot_id, generation)
    t = time.perf_counter()
    if rows.groupBy(*KEYS[name]).count().filter('count>1').limit(1).count():
        raise VerificationError(f'Duplicate Gold dimensional keys in {name}')
    steps[f'{name}_committed_duplicate_scan_s'] = round(time.perf_counter() - t, 2)
    t = time.perf_counter()
    count, digest = logical_digest(rows)
    steps[f'{name}_committed_digest_s'] = round(time.perf_counter() - t, 2)
    if count != expected_rows:
        raise VerificationError(f'{name}: snapshot holds {count} generation rows, expected {expected_rows}')
    return count, digest


def persist_table(spark, frame, table, name, generation, mode, steps, fault, tamper=None):
    from storage.gold import logical_digest
    _create(spark, table, name)
    snapshot, recovered, pre = _receipt(spark, table, name, generation), False, None
    if snapshot is not None:  # committed earlier (lost acknowledgement or rerun): verify, never re-insert
        recovered = True
        t = time.perf_counter()
        expected = frame.count()
        steps[f'{name}_recovery_expected_count_s'] = round(time.perf_counter() - t, 2)
    elif mode == 'full':
        frame = frame.persist()
        t = time.perf_counter()
        frame.count()
        steps[f'{name}_materialize_s'] = round(time.perf_counter() - t, 2)
        t = time.perf_counter()
        if frame.groupBy(*KEYS[name]).count().filter('count>1').limit(1).count():
            raise VerificationError(f'Duplicate Gold dimensional keys in {name} (pre-write)')
        steps[f'{name}_duplicate_scan_s'] = round(time.perf_counter() - t, 2)
        t = time.perf_counter()
        pre = logical_digest(frame)
        steps[f'{name}_prewrite_digest_s'] = round(time.perf_counter() - t, 2)
        snapshot, expected = _insert(spark, frame, table, name, generation, steps, fault, tamper)
    else:
        snapshot, expected = _insert(spark, frame, table, name, generation, steps, fault, tamper)
    try:
        rows, digest = committed_check(spark, table, name, snapshot, generation, expected, steps)
        if pre is not None and pre != (rows, digest):
            raise VerificationError(f'{name}: committed content differs from the computed output (full audit)')
    finally:
        if mode == 'full' and not recovered:
            frame.unpersist()
    return {'table': table, 'snapshot_id': snapshot, 'generation_id': generation, 'rows': rows, 'digest': digest,
            'hash_policy': HASH_POLICY, 'expected_rows': expected, 'recovered_commit': recovered, 'mode': mode}


def publish(head_path, generation, receipts, mode):
    """Atomically make the generation visible: write a new head file and rename it over the old one."""
    head = Path(head_path)
    head.parent.mkdir(parents=True, exist_ok=True)
    value = {'generation_id': generation, 'mode': mode, 'hash_policy': HASH_POLICY, 'outputs': receipts}
    staging = head.with_name(head.name + '.staging')
    staging.write_text(json.dumps(value, indent=1, sort_keys=True))
    os.replace(staging, head)
    return value


def read_published(spark, head_path, verify=False):
    """Consumer view: the published generation's rows, each table pinned to its receipted snapshot.

    verify=True recomputes every logical_digest against the receipt, as serving/source.py does on read.
    """
    from storage.gold import logical_digest
    head = json.loads(Path(head_path).read_text())
    frames = {}
    for name, receipt in head['outputs'].items():
        frame = _snapshot(spark, receipt['table'], receipt['snapshot_id'], head['generation_id'])
        if verify and logical_digest(frame) != (receipt['rows'], receipt['digest']):
            raise VerificationError(f'{name}: published rows differ from the receipt')
        frames[name] = frame
    return head, frames


def persist(spark, outputs, generation, gold_prefix, mode='lean', *, head_path=None, fault=lambda point: None,
            tamper=None):
    """Write, verify and (with head_path) publish one generation. Any failure leaves the published head unchanged."""
    from prototypes.replay.bench import table_size
    if mode not in ('lean', 'full'):
        raise ValueError('persistence mode must be lean or full')
    steps, receipts = {}, {}
    for name, frame in outputs.items():
        receipts[name] = persist_table(spark, frame, f'{gold_prefix}.{name}', name, generation, mode, steps, fault,
                                       (tamper or {}).get(name))
    fault('before_publish')
    published = None
    if head_path:
        t = time.perf_counter()
        published = publish(head_path, generation, receipts, mode)
        steps['publish_s'] = round(time.perf_counter() - t, 3)
    out = {name: {**r, **{'table_' + k: v for k, v in table_size(spark, r['table']).items()}} for name, r in receipts.items()}
    return {'mode': mode, 'steps': steps, 'outputs': out, 'published': published is not None}
