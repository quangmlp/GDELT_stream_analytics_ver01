"""M09 telemetry: correlated stage events and low-cardinality samples in ClickHouse `gdelt_ops`.

Read-only over the pipeline's authoritative records (control SQL, Iceberg metadata, epoch volume,
Kafka offsets, ClickHouse system tables); writes only `gdelt_ops`. Lives under `deployment/` so the
processing artifact and the serving digest (publication identity) are unchanged.

Identity and idempotency: every event has a deterministic `event_id` built from its natural keys.
Tables are ReplacingMergeTree(collected_at) and every view reads `FINAL`, so a re-collection
replaces rather than duplicates, before and after background merges. A stage execution attempt,
its final outcome and a periodic sample are different rows (`event_type`), so a failed attempt
stays visible after a later retry succeeds. Provenance: OBSERVED (collected while or shortly
after it happened), RECONSTRUCTED (rebuilt from authoritative records), INFERRED (derived from
indirect evidence), UNAVAILABLE. A later reconstruction never downgrades an OBSERVED event.

Count representations are never mixed: source rows, accepted source rows (Kafka records),
Silver observations, canonical Silver rows and Gold analytical rows are separate columns/stages.
"""
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import ssl
import statistics
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

DATABASE = 'gdelt_ops'
PG_ROLE = 'gdelt_telemetry'
CONTROL_TABLES = ('sources', 'publications', 'operations', 'dirty', 'heads', 'batches', 'repairs')  # never owners (tokens)
PROVENANCE = ('UNAVAILABLE', 'INFERRED', 'RECONSTRUCTED', 'OBSERVED')
MILESTONES = ('slot_end', 'discovered', 'bronze_registered', 'epoch_frozen', 'kafka_published',
              'silver_committed', 'gold_accepted', 'clickhouse_activated', 'grafana_visible')
SECRET = '/run/credentials/telemetry'
EPOCH_SCOPED_JOBS = ('driver', 'reference', 'serving', 'verify', 'stage-contract', 'recover')
PROBE_USER = 'gdelt-telemetry-probe'  # dedicated Grafana Viewer; created like the verifier account
UTC = timezone.utc

TABLES = [
    f'CREATE DATABASE IF NOT EXISTS {DATABASE}',
    f"""CREATE TABLE IF NOT EXISTS {DATABASE}.stage_events (
 event_id String, deployment LowCardinality(String), stage LowCardinality(String), event_type LowCardinality(String),
 status LowCardinality(String), provenance LowCardinality(String),
 domain String, epoch String, source_version String, slot String, dataset LowCardinality(String), feed LowCardinality(String),
 microbatch Nullable(Int64), operation String, publication String, run_id String, attempt_id String, job String,
 started_at Nullable(DateTime64(6, 'UTC')), finished_at Nullable(DateTime64(6, 'UTC')), duration_s Nullable(Float64),
 input_items Nullable(Int64), output_items Nullable(Int64), accepted Nullable(Int64), rejected Nullable(Int64),
 quarantined Nullable(Int64), already_present Nullable(Int64), canonical_duplicates Nullable(Int64),
 input_bytes Nullable(Int64), output_bytes Nullable(Int64), details String,
 collected_at DateTime64(6, 'UTC'), collector_run String
) ENGINE = ReplacingMergeTree(collected_at) ORDER BY event_id""",
    f"""CREATE TABLE IF NOT EXISTS {DATABASE}.samples (
 sample_id String, ts DateTime64(3, 'UTC'), deployment LowCardinality(String), metric LowCardinality(String),
 scope LowCardinality(String), unit LowCardinality(String), value Float64, source LowCardinality(String),
 domain String, epoch String, provenance LowCardinality(String), collected_at DateTime64(6, 'UTC')
) ENGINE = ReplacingMergeTree(collected_at) ORDER BY (metric, scope, ts, sample_id)
TTL toDateTime(ts) + INTERVAL 180 DAY""",
]

D = f'{DATABASE}.'
_ms = lambda a, b: f"dateDiff('millisecond', {a}, {b}) / 1000.0"
VIEWS = {
    # Logical uniqueness before background merges: always FINAL.
    'events': f'SELECT * FROM {D}stage_events FINAL',
    'resource_samples': f'SELECT * FROM {D}samples FINAL',
    'stage_throughput': f"""SELECT deployment, domain, epoch, stage, event_type, status, provenance, source_version, microbatch,
 operation, publication, run_id, job, started_at, finished_at, duration_s, input_items, output_items, input_bytes, output_bytes,
 if(duration_s > 0 AND input_items IS NOT NULL, input_items / duration_s, NULL) AS records_per_s,
 if(duration_s > 0 AND input_bytes IS NOT NULL, input_bytes / duration_s, NULL) AS bytes_per_s
 FROM {D}events WHERE duration_s IS NOT NULL""",
    'stage_accounting': f"""SELECT deployment, domain, epoch, stage, event_type, count() AS events,
 sum(input_items) AS input_items, sum(output_items) AS output_items, sum(accepted) AS accepted, sum(rejected) AS rejected,
 sum(quarantined) AS quarantined, sum(already_present) AS already_present, sum(canonical_duplicates) AS canonical_duplicates,
 sum(input_bytes) AS input_bytes, sum(output_bytes) AS output_bytes, min(started_at) AS first_started, max(finished_at) AS last_finished,
 sum(duration_s) AS busy_s FROM {D}events WHERE event_type NOT IN ('milestone', 'transition') GROUP BY deployment, domain, epoch, stage, event_type""",
    'freshness_source': f"""SELECT deployment, domain, epoch, source_version, any(slot) AS slot, any(dataset) AS dataset, any(feed) AS feed,
 {', '.join(f"minIf(finished_at, event_type = '{m}') AS {m}" for m in MILESTONES)},
 maxIf(toFloat64OrNull(JSONExtractRaw(details, 'uncertainty_s')), event_type = 'grafana_visible') AS grafana_probe_uncertainty_s,
 {_ms('slot_end', 'discovered')} AS discovery_s, {_ms('discovered', 'bronze_registered')} AS acquisition_s,
 {_ms('bronze_registered', 'epoch_frozen')} AS wait_for_epoch_cutoff_s, {_ms('epoch_frozen', 'kafka_published')} AS kafka_publish_s,
 {_ms('kafka_published', 'silver_committed')} AS silver_s, {_ms('silver_committed', 'gold_accepted')} AS gold_s,
 {_ms('gold_accepted', 'clickhouse_activated')} AS serving_s, {_ms('clickhouse_activated', 'grafana_visible')} AS visibility_s,
 {_ms('slot_end', 'clickhouse_activated')} AS slot_to_activation_s, {_ms('slot_end', 'grafana_visible')} AS slot_to_visible_s
 FROM {D}events WHERE stage = 'freshness' GROUP BY deployment, domain, epoch, source_version""",
    # Output aliases differ from the input columns: ClickHouse would otherwise nest aggregates.
    'freshness_epoch': f"""SELECT deployment, domain, epoch, count() AS sources, min(slot_end) AS oldest_slot_end, max(slot_end) AS newest_slot_end,
 max(bronze_registered) AS last_registered_at, any(epoch_frozen) AS epoch_frozen_at, max(silver_committed) AS silver_complete_at,
 any(gold_accepted) AS gold_accepted_at, any(clickhouse_activated) AS activated_at, any(grafana_visible) AS visible_at,
 quantile(0.5)(wait_for_epoch_cutoff_s) AS wait_for_cutoff_p50_s, max(wait_for_epoch_cutoff_s) AS wait_for_cutoff_max_s,
 {_ms('max(slot_end)', 'any(clickhouse_activated)')} AS newest_slot_to_activation_s,
 {_ms('max(slot_end)', 'any(grafana_visible)')} AS newest_slot_to_visible_s,
 {_ms('any(epoch_frozen)', 'any(clickhouse_activated)')} AS freeze_to_activation_s,
 quantile(0.5)(slot_to_activation_s) AS slot_to_activation_p50_s, max(slot_to_activation_s) AS slot_to_activation_max_s
 FROM {D}freshness_source GROUP BY deployment, domain, epoch""",
    'epoch_summary': f"""SELECT deployment, domain, epoch,
 anyIf(status, stage = 'epoch' AND event_type = 'state') AS state, anyIf(finished_at, stage = 'epoch' AND event_type = 'admitted') AS admitted_at,
 countIf(stage = 'acquisition' AND event_type = 'admitted_source') AS admitted_sources,
 sumIf(input_items, stage = 'kafka_publish') AS source_rows, sumIf(accepted, stage = 'kafka_publish') AS accepted_source_rows,
 sumIf(rejected, stage = 'kafka_publish') AS parser_rejects,
 countIf(stage = 'silver' AND event_type = 'microbatch') AS microbatches, sumIf(input_items, stage = 'silver' AND event_type = 'microbatch') AS records_consumed,
 anyIf(output_items, stage = 'silver' AND event_type = 'epoch_outcome') AS silver_observations,
 anyIf(accepted, stage = 'silver' AND event_type = 'epoch_outcome') AS canonical_rows,
 anyIf(canonical_duplicates, stage = 'silver' AND event_type = 'epoch_outcome') AS canonical_duplicate_occurrences,
 countIf(stage = 'gold' AND event_type = 'computation') AS gold_computations,
 countIf(stage = 'gold' AND event_type = 'computation' AND status = 'ACCEPTED') AS gold_accepted_computations,
 sumIf(duration_s, stage = 'gold' AND event_type = 'computation') AS gold_seconds,
 anyIf(details, stage = 'gold' AND event_type = 'epoch_outcome') AS gold_rows,
 countIf(stage = 'driver' AND event_type = 'attempt') AS driver_attempts,
 countIf(stage = 'driver' AND event_type = 'attempt' AND status != 'FINISHED') AS driver_failed_attempts,
 sumIf(duration_s, stage = 'driver' AND event_type = 'run' AND status = 'SUCCEEDED') AS driver_seconds,
 anyIf(status, stage = 'reference' AND event_type = 'run') AS reference, anyIf(duration_s, stage = 'reference' AND event_type = 'run') AS reference_seconds,
 anyIf(publication, stage = 'serving' AND event_type = 'publication') AS publication,
 anyIf(toInt64OrNull(JSONExtractRaw(details, 'sequence')), stage = 'serving' AND event_type = 'publication') AS activation_sequence,
 countIf(stage = 'serving' AND event_type = 'attempt') AS serving_executions,
 anyIf(status, stage = 'verify' AND event_type = 'run' AND JSONExtractString(details, 'kind') = 'first') AS verification
 FROM {D}events WHERE domain != '' AND epoch != '' GROUP BY deployment, domain, epoch""",
    # Invariants: a check is UNAVAILABLE (not PASS) when either side is missing.
    'accounting_checks': f"""SELECT deployment, domain, epoch, c.1 AS check, c.2 AS lhs, c.3 AS rhs,
 if(c.2 IS NULL OR c.3 IS NULL, NULL, c.2 - c.3) AS discrepancy,
 multiIf(c.2 IS NULL OR c.3 IS NULL, 'UNAVAILABLE', c.2 = c.3, 'PASS', 'FAIL') AS result
 FROM (SELECT deployment, domain, epoch,
  sumIf(input_items, stage = 'kafka_publish') AS src, sumIf(accepted, stage = 'kafka_publish') AS acc, sumIf(rejected, stage = 'kafka_publish') AS rej,
  sumIf(output_items, stage = 'kafka_publish') AS offsets_records,
  sumIf(input_items, stage = 'silver' AND event_type = 'microbatch') AS consumed,
  sumIf(accepted, stage = 'silver' AND event_type = 'microbatch') AS obs_in, sumIf(quarantined, stage = 'silver' AND event_type = 'microbatch') AS quar_in,
  sumIf(already_present, stage = 'silver' AND event_type = 'microbatch') AS present,
  sumIf(output_items, stage = 'silver' AND event_type = 'microbatch') AS obs_new,
  anyIf(output_items, stage = 'silver' AND event_type = 'epoch_outcome') AS obs_total,
  anyIf(quarantined, stage = 'silver' AND event_type = 'epoch_outcome') AS quar_total,
  anyIf(accepted, stage = 'silver' AND event_type = 'epoch_outcome') AS canonical,
  anyIf(canonical_duplicates, stage = 'silver' AND event_type = 'epoch_outcome') AS dups,
  countIf(stage = 'gold' AND event_type = 'computation' AND status = 'ACCEPTED') AS gold_n,
  anyIf(JSONExtractString(details, 'gold_mode'), stage = 'driver' AND event_type = 'run' AND status = 'SUCCEEDED') AS gold_mode,
  countIf(stage = 'kafka_publish') AS pubs, countIf(stage = 'silver' AND event_type = 'microbatch') AS batches
  FROM {D}events WHERE domain != '' AND epoch != '' GROUP BY deployment, domain, epoch) AS a
 ARRAY JOIN [
  ('kafka: source rows = accepted + parser rejects', CAST(if(pubs = 0, NULL, src) AS Nullable(Int64)), CAST(if(pubs = 0, NULL, acc + rej) AS Nullable(Int64))),
  ('kafka: accepted rows = exclusive offset-range records', CAST(if(pubs = 0, NULL, acc) AS Nullable(Int64)), CAST(if(pubs = 0, NULL, offsets_records) AS Nullable(Int64))),
  ('spark: records consumed (checkpoint offsets) = accepted Kafka rows', CAST(if(batches = 0, NULL, consumed) AS Nullable(Int64)), CAST(if(pubs = 0, NULL, acc) AS Nullable(Int64))),
  ('silver: records consumed = observations in + quarantined in', CAST(if(batches = 0, NULL, consumed) AS Nullable(Int64)), CAST(if(batches = 0, NULL, obs_in + quar_in) AS Nullable(Int64))),
  ('silver: observations in = new observations + already present', CAST(if(batches = 0, NULL, obs_in) AS Nullable(Int64)), CAST(if(batches = 0 OR present IS NULL OR obs_new IS NULL, NULL, obs_new + present) AS Nullable(Int64))),
  ('silver: epoch observations = sum of new observations', CAST(obs_total AS Nullable(Int64)), CAST(if(batches = 0 OR obs_new IS NULL, NULL, obs_new) AS Nullable(Int64))),
  ('silver: canonical rows = observations - canonical duplicate occurrences', CAST(canonical AS Nullable(Int64)), CAST(if(obs_total IS NULL OR dups IS NULL, NULL, obs_total - dups) AS Nullable(Int64))),
  ('gold (epoch mode): accepted computations = 1', CAST(if(gold_mode = 'epoch', gold_n, NULL) AS Nullable(Int64)), CAST(if(gold_mode = 'epoch', 1, NULL) AS Nullable(Int64)))
 ] AS c""",
    'failures': f"""SELECT deployment, domain, epoch, stage, event_type, status, provenance, job, run_id, attempt_id, operation, publication,
 started_at, finished_at, duration_s, details FROM {D}events
 WHERE status IN ('FAILED', 'FAIL', 'ERROR', 'UNRESOLVED', 'REFUSED', 'STARTED_UNRESOLVED') OR (event_type = 'attempt' AND status IN ('FAILED', 'STARTED'))""",
    'retries': f"""SELECT deployment, domain, epoch, stage, if(publication != '', publication, if(job != '', job, operation)) AS unit,
 count() AS attempts, countIf(status IN ('FAILED', 'FAIL', 'ERROR', 'STARTED')) AS failed_attempts,
 min(started_at) AS first_started, max(finished_at) AS last_finished
 FROM {D}events WHERE event_type = 'attempt' GROUP BY deployment, domain, epoch, stage, unit HAVING attempts > 1 OR failed_attempts > 0""",
}


# ----------------------------------------------------------------- pure helpers

def ts(value):
    """Parse an ISO-8601 or epoch-seconds value as aware UTC; None stays None."""
    if value is None or value == '':
        return None
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(value, UTC)
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    text = str(value).replace('Z', '+00:00')
    if len(text) == 14 and text.isdigit():
        return datetime.strptime(text, '%Y%m%d%H%M%S').replace(tzinfo=UTC)
    parsed = datetime.fromisoformat(text)
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def seconds(start, end):
    a, b = ts(start), ts(end)
    return None if a is None or b is None else (b - a).total_seconds()


def event_id(*parts):
    return hashlib.sha256(json.dumps(parts, sort_keys=True, separators=(',', ':'), default=str).encode()).hexdigest()[:32]


def offsets_distance(start, end):
    """Records between two Kafka offset maps {topic: {partition: offset}} (end exclusive)."""
    if set(start) != set(end):
        raise ValueError('Topic inventory differs')
    total = 0
    for topic, parts in end.items():
        if set(map(str, parts)) != set(map(str, start[topic])):
            raise ValueError('Partition inventory differs')
        for p, value in parts.items():
            delta = int(value) - int(start[topic][str(p)] if str(p) in start[topic] else start[topic][int(p)])
            if delta < 0:
                raise ValueError('Kafka offset regression')
            total += delta
    return total


def event(stage, event_type, key, *, status='', **fields):
    row = {'event_id': event_id(stage, event_type, *key), 'stage': stage, 'event_type': event_type, 'status': status or '',
           'domain': '', 'epoch': '', 'source_version': '', 'slot': '', 'dataset': '', 'feed': '', 'microbatch': None,
           'operation': '', 'publication': '', 'run_id': '', 'attempt_id': '', 'job': '', 'started_at': None,
           'finished_at': None, 'duration_s': None, 'input_items': None, 'output_items': None, 'accepted': None,
           'rejected': None, 'quarantined': None, 'already_present': None, 'canonical_duplicates': None,
           'input_bytes': None, 'output_bytes': None, 'details': {}, 'provenance': 'RECONSTRUCTED'}
    for k, v in fields.items():
        if k not in row:
            raise KeyError('Unknown event field ' + k)
        row[k] = v
    if row['duration_s'] is None and row['started_at'] and row['finished_at']:
        row['duration_s'] = seconds(row['started_at'], row['finished_at'])
    return row


# ----------------------------------------------------------------- stage builders (pure)

def source_events(sources):
    """Acquisition: one event per registered source version; durations from its state history."""
    out = []
    for s in sources:
        history = {h['state']: h['at'] for h in s.get('state_history', [])}
        src = s.get('source', {})
        out.append(event('acquisition', 'source', (s['id'],), status=s.get('state', ''), source_version=s['id'],
            slot=str(src.get('slot', '')), dataset=src.get('dataset', ''), feed=src.get('feed', ''),
            started_at=history.get('DISCOVERED') or s.get('created_at'), finished_at=history.get('REGISTERED') or s.get('registered_at'),
            input_bytes=src.get('size'), output_bytes=src.get('size'),
            details={'download_s': seconds(history.get('DOWNLOADING'), history.get('LOCAL_VERIFIED')),
                     'upload_s': seconds(history.get('UPLOADING'), history.get('REMOTE_PRESENT')),
                     'remote_verify_s': seconds(history.get('REMOTE_PRESENT'), history.get('REMOTE_VERIFIED')),
                     'register_s': seconds(history.get('REMOTE_VERIFIED'), history.get('REGISTERED')),
                     'origin': s.get('acquisition_origin'), 'bytes_unit': 'compressed ZIP bytes'}))
    return out


def supervisor_summary(state):
    """Expected = registered + missing + blocked + backlog from ONE state snapshot; categories must not overlap."""
    groups = {k: set(state.get(k) or {}) for k in ('eligible', 'missing', 'blocked', 'backlog')}
    overlap = sum(len(a & b) for i, a in enumerate(groups.values()) for b in list(groups.values())[i + 1:])
    return {'registered': len(groups['eligible']), 'missing': len(groups['missing']), 'blocked': len(groups['blocked']),
            'backlog': len(groups['backlog']), 'expected': sum(map(len, groups.values())) - overlap, 'overlap': overlap,
            'cursor': state.get('cursor'), 'consecutive_failures': state.get('consecutive_failures', 0), 'state': state.get('state')}


def supervisor_events(state, cycles):
    out = []
    for c in cycles:
        out.append(event('acquisition', 'cycle', (state.get('created_at'), c.get('cycle')), status=c.get('result', ''),
            run_id=c.get('acquisition_run', ''), started_at=c.get('started_at'), finished_at=c.get('finished_at'),
            input_items=c.get('eligible'), details={k: c.get(k) for k in ('cursor', 'window', 'statuses', 'backlog', 'blocked',
                                                                               'backoff_seconds', 'error_type')}))
    return out


def publication_events(rows, epoch_of):
    """Kafka publication per (source version, epoch): source rows = accepted + parser rejects; offsets give the exclusive range."""
    out = []
    for p in rows:
        epoch = (p.get('destination') or {}).get('epoch', '')
        counts = (p.get('bound') or {}).get('counts', {})
        first, barriers = p.get('first_offsets') or {}, p.get('barriers') or {}
        offset_records = sum(int(barriers[k]) - int(first[k]) for k in barriers if k in first) if barriers else (0 if p.get('valid_empty') else None)
        attempts = p.get('attempts') or []
        info = epoch_of.get(epoch, {})
        out.append(event('kafka_publish', 'publication', (p['id'],), status=p.get('state', ''), domain=info.get('domain', ''),
            epoch=epoch, source_version=p.get('source_version', ''), started_at=(attempts[0] if attempts else {}).get('started_at'),
            finished_at=p.get('completed_at'), input_items=counts.get('total'), accepted=counts.get('accepted'),
            rejected=counts.get('rejected'), output_items=offset_records,
            details={'attempts': len(attempts), 'first_offsets': first, 'barriers': barriers, 'valid_empty': p.get('valid_empty'),
                     'bytes': 'UNAVAILABLE: serialized Kafka payload bytes are not recorded'}))
    return out


def silver_events(ops, epoch_by_silver, snapshot_summary):
    """Silver per micro-batch: consumed (offset distance) = observations in + quarantined in; observations in =
    new observations (Iceberg added-records) + already present (row_id replay). Canonical duplicates are separate."""
    out, latest = [], {}
    for o in ops:
        if o.get('kind') or not o.get('namespace') in epoch_by_silver:
            continue
        info = epoch_by_silver[o['namespace']]
        plan = o.get('input_plan') or {}
        counts = o.get('counts') or {}
        accepted_in = counts.get('ACCEPTED', 0) if counts else None
        quarantined_in = sum(v for k, v in counts.items() if k != 'ACCEPTED') if counts else None
        receipts = o.get('receipts') or {}
        added = {name: snapshot_summary(o['namespace'], name, r) for name, r in receipts.items()}
        new_obs = None if added.get('observations') is None else added['observations'].get('records', 0)
        out_bytes = sum(a.get('bytes', 0) for a in added.values() if a) if added and all(added.values()) else None
        consumed = None
        offsets = plan.get('offsets') or {}
        if offsets.get('start') is not None and offsets.get('end') is not None:
            consumed = offsets_distance(offsets['start'], offsets['end'])
        out.append(event('silver', 'microbatch', (o['id'],), status=o.get('state', ''), domain=info['domain'], epoch=info['epoch'],
            microbatch=plan.get('batch_id'), operation=o['id'], started_at=o.get('created_at'),
            finished_at=o.get('completed_at') or o.get('failed_at'), input_items=consumed, accepted=accepted_in,
            quarantined=quarantined_in, output_items=new_obs,
            already_present=None if new_obs is None or accepted_in is None else accepted_in - new_obs, output_bytes=out_bytes,
            details={'counts': counts, 'end_offsets': offsets.get('end'), 'error': o.get('error'), 'active_step': o.get('active_step'),
                     'canonical_counts': o.get('canonical_counts'), 'output_bytes_unit': 'Iceberg added-files-size, all Silver tables'}))
        if o.get('state') == 'COMPLETE' and (info['epoch'] not in latest or o['completed_at'] > latest[info['epoch']]['completed_at']):
            latest[info['epoch']] = {**o, 'info': info}
    return out, latest


def silver_outcome(info, op, observations_total, quarantine_total):
    """Epoch Silver outcome: canonical rows and canonical duplicate occurrences from the last complete operation."""
    canonical = op.get('canonical_counts') or {}
    rows = sum(sum((v.get('status_counts') or {}).values()) for v in canonical.values())
    dups = sum(v.get('duplicate_occurrences', 0) for v in canonical.values())
    return event('silver', 'epoch_outcome', (info['domain'], info['epoch']), status='COMPLETE', domain=info['domain'],
        epoch=info['epoch'], operation=op['id'], finished_at=op.get('completed_at'), output_items=observations_total,
        quarantined=quarantine_total, accepted=rows, canonical_duplicates=dups,
        details={'canonical_by_dataset': {k: sum((v.get('status_counts') or {}).values()) for k, v in canonical.items()},
                 'status_counts': {k: v.get('status_counts') for k, v in canonical.items()},
                 'duplicate_occurrences_by_dataset': {k: v.get('duplicate_occurrences', 0) for k, v in canonical.items()},
                 'record_id_reused_rows': (canonical.get('gkg') or {}).get('record_id_reused_rows')})


def gold_events(ops, epoch_by_silver, snapshot_summary):
    out = []
    for o in ops:
        if o.get('kind') != 'gold-generation':
            continue
        plan = o.get('plan') or {}
        info = epoch_by_silver.get(plan.get('silver_head'))
        if not info:
            continue
        stage = 'gold' if plan.get('namespace') == info['gold_namespace'] else 'reference_gold'
        counts = o.get('counts') or {}
        added = [snapshot_summary(plan.get('namespace'), name, r) for name, r in (o.get('receipts') or {}).items()]
        out.append(event(stage, 'computation', (o['id'],), status=o.get('generation_state') or o.get('state', ''), domain=info['domain'],
            epoch=info['epoch'], operation=o['id'], started_at=o.get('created_at'), finished_at=o.get('completed_at'),
            output_items=sum(counts.values()) if counts else None,
            output_bytes=sum(a.get('bytes', 0) for a in added) if added and all(added) else None,
            details={'rows': counts, 'namespace': plan.get('namespace'), 'state': o.get('state'),
                     'ends': len(plan.get('ends') or []), 'rows_unit': 'Gold analytical rows (not comparable to input records)'}))
    return out


def driver_events(info, runs, attempts, resolutions):
    out = []
    for r in runs:
        progress = [{'batch': p.get('batchId'), 'trigger_ms': (p.get('durationMs') or {}).get('triggerExecution'),
                     'add_batch_ms': (p.get('durationMs') or {}).get('addBatch'), 'timestamp': p.get('timestamp'),
                     'spark_num_input_rows': p.get('numInputRows')} for p in r.get('progress') or []]
        out.append(event('driver', 'run', (r['run_id'],), status='SUCCEEDED' if r.get('exit_status') == 0 else 'FAILED',
            domain=info['domain'], epoch=info['epoch'], run_id=r['run_id'], started_at=r.get('started_at'),
            finished_at=r.get('finished_at'), duration_s=r.get('duration_seconds'),
            details={'gold_mode': r.get('gold_mode'), 'epoch_gold': r.get('epoch_gold'), 'error_type': r.get('error_type'),
                     'spark_progress': progress, 'note': 'spark_num_input_rows is not a record count (repeated actions)'}))
    for a in attempts:
        res = resolutions.get(a['attempt_id'])
        status = a.get('state', '')
        out.append(event('driver', 'attempt', (a['attempt_id'],), status=status, domain=info['domain'], epoch=info['epoch'],
            attempt_id=a['attempt_id'], run_id=a.get('run_id') or '', started_at=a.get('started_at'),
            finished_at=a.get('finished_at') or a.get('failed_at'),
            details={'pod': a.get('pod'), 'node': a.get('node'), 'error_type': a.get('error_type'), 'resolved': bool(res),
                     'resolved_at': (res or {}).get('resolved_at'), 'owner_released': (res or {}).get('owner_released')}))
        if res:
            out.append(event('recovery', 'resolution', (a['attempt_id'],), status='RESOLVED', domain=info['domain'],
                epoch=info['epoch'], attempt_id=a['attempt_id'], started_at=a.get('failed_at') or a.get('started_at'),
                finished_at=res.get('resolved_at'), details={'owner_released': res.get('owner_released'), 'checks': res.get('checks')}))
    return out


def reference_event(info, r):
    acc = (r.get('accounting') or {}).values()
    gold = r.get('gold') or {}
    return event('reference', 'run', (info['domain'], info['epoch'], r.get('started_at')), status=r.get('result', ''),
        domain=info['domain'], epoch=info['epoch'], started_at=r.get('started_at'), finished_at=r.get('finished_at'),
        duration_s=r.get('duration_seconds'), input_items=sum(x.get('total', 0) for x in acc) if acc else None,
        accepted=sum(x.get('silver_rows', 0) for x in acc) if acc else None,
        rejected=sum(x.get('parser_rejects', 0) for x in acc) if acc else None,
        details={'checks': r.get('checks'), 'checks_passed': sum(bool(v) for v in (r.get('checks') or {}).values()),
                 'checks_total': len(r.get('checks') or {}),
                 'gold_mismatches': {k: v.get('mismatch_count') for k, v in gold.items()},
                 'renormalization_mismatches': (r.get('renormalization') or {}).get('mismatch_count'),
                 'canonical_differences': sum((v.get('stored_not_recomputed') or 0) + (v.get('recomputed_not_stored') or 0)
                                              for v in (r.get('canonical') or {}).values())})


def serving_events(info, records, physical_rows=None):
    """Each serving execution is an attempt; the publication outcome separates logical, physical and reinserted rows."""
    out, by_pub = [], {}
    for name, r in records:
        act = r.get('activation') or {}
        rows = sum((r.get('counts') or {}).values()) if r.get('counts') else None
        out.append(event('serving', 'attempt', (info['domain'], info['epoch'], name), status=r.get('result', '') or ('FAILED' if name.startswith('failure-') else ''),
            domain=info['domain'], epoch=info['epoch'], publication=r.get('publication_id', ''), started_at=r.get('started_at'),
            finished_at=r.get('finished_at'), duration_s=r.get('duration_seconds'), output_items=rows,
            details={'file': name, 'sequence': act.get('sequence'), 'exported_at': act.get('exported_at'), 'counts': r.get('counts'),
                     'exit_status': r.get('exit_status'), 'error_type': r.get('error_type')}))
        if r.get('result') == 'PASS' and r.get('publication_id'):
            by_pub.setdefault(r['publication_id'], []).append(r)
    for pub, passes in by_pub.items():
        first = min(passes, key=lambda r: r['finished_at'])
        logical = sum((first.get('counts') or {}).values())
        physical_inserted = logical * len(passes)  # each PASS execution writes the full generation (R1 finding)
        out.append(event('serving', 'publication', (pub,), status='ACTIVE', domain=info['domain'], epoch=info['epoch'], publication=pub,
            started_at=first.get('started_at'), finished_at=(first.get('activation') or {}).get('exported_at') or first.get('finished_at'),
            output_items=logical, details={'sequence': (first.get('activation') or {}).get('sequence'),
                'source_generation': (first.get('activation') or {}).get('source_generation'),
                'accepted_at': (first.get('activation') or {}).get('accepted_at'), 'logical_rows': logical,
                'successful_executions': len(passes), 'physical_rows_inserted_inferred': physical_inserted,
                'rows_reinserted_inferred': physical_inserted - logical,
                'physical_rows_now': (physical_rows or {}).get(pub), 'physical_rows_now_note': 'point-in-time, before/after merges'}))
    return out


def verify_events(info, results):
    out = []
    for kind, r, dashboard in results:
        out.append(event('verify', 'run', (info['domain'], info['epoch'], kind), status=r.get('result', ''), domain=info['domain'],
            epoch=info['epoch'], publication=r.get('publication_id', ''), started_at=r.get('started_at'), finished_at=r.get('finished_at'),
            duration_s=r.get('duration_seconds'), details={'kind': kind, 'counts': r.get('counts'),
                'dashboard_median_query_s': (dashboard or {}).get('median_query_seconds'),
                'dashboard_max_query_s': (dashboard or {}).get('max_query_seconds'),
                'panel_checks': len((dashboard or {}).get('panels_and_filters') or [])}))
    return out


def epoch_lifecycle(info, record):
    out = [event('epoch', 'state', (info['domain'], info['epoch']), status=record.get('state', ''), domain=info['domain'],
                 epoch=info['epoch'], finished_at=record.get('updated_at'),
                 details={'sequence': record.get('sequence'), 'cutoff': record.get('cutoff'), 'evidence': record.get('evidence')})]
    if record.get('admitted_at'):
        out.append(event('epoch', 'admitted', (info['domain'], info['epoch']), status='ADMITTED', domain=info['domain'],
                         epoch=info['epoch'], finished_at=record['admitted_at'], details={'cutoff': record.get('cutoff')}))
    for i, h in enumerate(record.get('history') or []):
        out.append(event('epoch', 'transition', (info['domain'], info['epoch'], i), status=h.get('to', ''), domain=info['domain'],
                         epoch=info['epoch'], finished_at=h.get('at'), details={'from': h.get('from'), 'to': h.get('to')}))
    return out


def prepare_event(info, state, input_record):
    inp = input_record or {}
    return event('prepare', 'run', (info['domain'], info['epoch']), status=state.get('state', ''), domain=info['domain'],
        epoch=info['epoch'], started_at=state.get('started_at'), finished_at=state.get('completed_at'),
        input_items=len(inp.get('publications') or []) or None, output_items=inp.get('accepted_transport_records'),
        details={'cutoff': state.get('cutoff'), 'exclusivity': inp.get('exclusivity'),
                 'output_unit': 'accepted Kafka records in the epoch offset range'})


def job_events(jobs):
    out = []
    for j in jobs:
        status = 'SUCCEEDED' if j.get('succeeded') else 'FAILED' if j.get('failed') else 'RUNNING'
        out.append(event('k8s_job', 'attempt', (j['uid'],), status=status, job=j.get('name', ''), epoch=j.get('epoch') or '',
            domain=j.get('domain') or '', started_at=j.get('startTime'), finished_at=j.get('completionTime') or j.get('failedAt'),
            details={'pods': j.get('pods'), 'conditions': j.get('conditions'), 'source': j.get('source')}))
    return out


def freshness_events(info, admitted, sources_by_id, pubs_by_source, microbatch_ops, gold_op, activation, visible):
    """Milestones per source version for the first epoch that admitted it."""
    out = []
    for version in admitted:
        s = sources_by_id.get(version) or {}
        src = s.get('source', {})
        history = {h['state']: h['at'] for h in s.get('state_history', [])}
        pub = pubs_by_source.get(version) or {}
        silver = None
        barriers, first = pub.get('barriers') or {}, pub.get('first_offsets') or {}
        needed = {k: v for k, v in barriers.items() if int(v) > int(first.get(k, v))}
        for op in sorted(microbatch_ops, key=lambda o: o.get('completed_at') or '9'):
            end = ((op.get('input_plan') or {}).get('offsets') or {}).get('end') or {}
            if op.get('state') == 'COMPLETE' and all(int(end.get(k.rsplit(':', 1)[0], {}).get(k.rsplit(':', 1)[1], -1)) >= int(v)
                                                     for k, v in needed.items()):
                silver = op.get('completed_at');break
        stamps = {'slot_end': ts(src.get('slot')) if src.get('slot') else None, 'discovered': history.get('DISCOVERED'),
                  'bronze_registered': history.get('REGISTERED') or s.get('registered_at'), 'epoch_frozen': info.get('admitted_at'),
                  'kafka_published': pub.get('completed_at'), 'silver_committed': silver,
                  'gold_accepted': (gold_op or {}).get('completed_at'), 'clickhouse_activated': (activation or {}).get('exported_at'),
                  'grafana_visible': (visible or {}).get('at')}
        for m, at in stamps.items():
            if at is None:
                continue
            details = {'definition': {'slot_end': 'GDELT file timestamp (end of its 15-minute interval)',
                                      'discovered': 'first supervisor observation; bounded by polling'}.get(m, '')}
            prov = 'RECONSTRUCTED'
            if m == 'grafana_visible':
                details['uncertainty_s'] = visible.get('uncertainty_s');prov = visible.get('provenance', 'OBSERVED')
            out.append(event('freshness', m, (info['domain'], info['epoch'], version), status='', domain=info['domain'],
                epoch=info['epoch'], source_version=version, slot=str(src.get('slot', '')), dataset=src.get('dataset', ''),
                feed=src.get('feed', ''), finished_at=at, details=details, provenance=prov))
    return out


def preserve_provenance(rows, existing):
    """A re-collection never downgrades OBSERVED (or another stronger provenance) to a weaker one."""
    rank = {p: i for i, p in enumerate(PROVENANCE)}
    for r in rows:
        old = existing.get(r['event_id'])
        if old and rank.get(old, 0) > rank.get(r['provenance'], 0):
            r['provenance'] = old
    return rows


def mark_observed(rows, since):
    """Live collection: an event that finished (or is still running) at/after `since` was observed as it happened."""
    for r in rows:
        when = ts(r.get('finished_at')) or ts(r.get('started_at'))
        if r['provenance'] == 'RECONSTRUCTED' and when is not None and when >= since:  # timeless records stay reconstructed
            r['provenance'] = 'OBSERVED'
    return rows


def query_stats(rows):
    """p50/p95 latency, rows read and errors per user from ClickHouse query_log rows."""
    out = {}
    for r in rows:
        u = out.setdefault(r['user'], {'durations': [], 'errors': 0, 'read_rows': 0})
        u['durations'].append(float(r['query_duration_ms']));u['read_rows'] += int(r['read_rows'])
        u['errors'] += r['type'] in ('ExceptionBeforeStart', 'ExceptionWhileProcessing')
    result = {}
    for user, v in out.items():
        d = sorted(v['durations'])
        q = lambda p: d[min(len(d) - 1, max(0, int(round(p * (len(d) - 1)))))]
        result[user] = {'queries': len(d), 'p50_ms': q(.5), 'p95_ms': q(.95), 'read_rows': v['read_rows'], 'errors': v['errors']}
    return result


def to_rows(events, deployment, collected_at, collector_run):
    rows = []
    fmt = lambda v: None if v is None else ts(v).strftime('%Y-%m-%d %H:%M:%S.%f')
    for e in events:
        r = dict(e)
        r.update(deployment=deployment, collected_at=fmt(collected_at), collector_run=collector_run,
                 started_at=fmt(e['started_at']), finished_at=fmt(e['finished_at']),
                 details=json.dumps(e['details'], sort_keys=True, default=str),
                 microbatch=None if e['microbatch'] is None else int(e['microbatch']))
        rows.append(r)
    return rows


def sample(metric, scope, value, unit, at, *, source, domain='', epoch='', provenance='OBSERVED', interval=60):
    at = ts(at)
    bucket = datetime.fromtimestamp(int(at.timestamp() // interval * interval), UTC)
    return {'sample_id': event_id('sample', metric, scope, domain, epoch, bucket.isoformat()), 'ts': bucket.strftime('%Y-%m-%d %H:%M:%S.000'),
            'metric': metric, 'scope': scope, 'unit': unit, 'value': float(value), 'source': source, 'domain': domain,
            'epoch': epoch, 'provenance': provenance}


# ----------------------------------------------------------------- I/O adapters

def read(path):
    return Path(path).read_text().strip()


class ClickHouse:
    def __init__(self, url, user, password, cafile='/run/trust/ca-bundle.crt'):
        self.url, self.user, self.password = url.rstrip('/'), user, password
        self.context = ssl.create_default_context(cafile=cafile)

    def execute(self, sql, data=None, params=None):
        query = {'query': sql, **{'param_' + k: str(v) for k, v in (params or {}).items()}}
        # Always POST: ClickHouse treats HTTP GET as readonly, which would refuse DDL and inserts.
        req = urllib.request.Request(self.url + '/?' + urllib.parse.urlencode(query), data=b'' if data is None else data,
                                     headers={'X-ClickHouse-User': self.user, 'X-ClickHouse-Key': self.password})
        try:
            with urllib.request.urlopen(req, timeout=120, context=self.context) as r:
                return r.read().decode()
        except urllib.error.HTTPError as exc:  # ClickHouse's message names the error; secrets travel only as parameters
            raise RuntimeError(f'ClickHouse HTTP {exc.code}: ' + exc.read().decode(errors='replace')[:400]) from None

    def rows(self, sql, params=None):
        return [json.loads(line) for line in self.execute(sql + ' FORMAT JSONEachRow', params=params).splitlines() if line]

    def insert(self, table, rows, batch=2000):
        for i in range(0, len(rows), batch):
            body = '\n'.join(json.dumps(r, default=str) for r in rows[i:i + batch]).encode()
            self.execute(f'INSERT INTO {DATABASE}.{table} FORMAT JSONEachRow', data=body)


class Iceberg:
    """Snapshot summaries from catalog metadata (read-only); cached by metadata location."""
    def __init__(self, pg, s3):
        self.pg, self.s3, self.cache = pg, s3, {}

    def locations(self):
        return {(ns, t): loc for ns, t, loc in self.pg.execute('SELECT table_namespace, table_name, metadata_location FROM iceberg_tables').fetchall()}

    def snapshots(self, location):
        if location not in self.cache:
            bucket, key = location.split('://', 1)[1].split('/', 1)
            meta = json.loads(self.s3.get_object(Bucket=bucket, Key=key)['Body'].read())
            self.cache[location] = {s['snapshot-id']: s.get('summary', {}) for s in meta.get('snapshots', [])} | \
                {'_current': meta.get('current-snapshot-id')}
        return self.cache[location]


class Collector:
    def __init__(self, c, *, work=Path('/work'), clock=lambda: datetime.now(UTC)):
        self.c, self.work, self.clock = c, Path(work), clock
        self.domain = f'{c["namespace"]}.svc.{c["cluster_dns"]}'
        self.deployment = c['deployment_id']
        self.ch = ClickHouse(f'https://clickhouse.{self.domain}:8443', 'ops_writer', read(SECRET + '/clickhouse-writer-password'))
        self._pg = {}
        self._iceberg = None
        self.visible = {}
        self.baseline = None  # publications already active when probing began: first visibility unknown

    def pg(self, database):
        if database not in self._pg:
            import psycopg
            self._pg[database] = psycopg.connect(host=f'postgres.{self.domain}', dbname=database, user=PG_ROLE,
                password=read(SECRET + '/postgres-password'), sslmode='verify-full', sslrootcert='/run/trust/ca-bundle.crt',
                connect_timeout=10, autocommit=True)
        return self._pg[database]

    def iceberg(self):
        if self._iceberg is None:
            import boto3
            from botocore.config import Config
            s3 = boto3.client('s3', endpoint_url=f'https://seaweedfs.{self.domain}:8334', region_name=self.c['region'],
                verify='/run/trust/ca-bundle.crt', aws_access_key_id=read('/run/credentials/object-reader/access-key'),
                aws_secret_access_key=read('/run/credentials/object-reader/secret-key'), config=Config(s3={'addressing_style': 'path'}))
            self._iceberg = Iceberg(self.pg('iceberg'), s3)
        return self._iceberg

    def control(self, table):
        if table not in CONTROL_TABLES:
            raise ValueError('Telemetry reads only ' + ','.join(CONTROL_TABLES))
        return [r for (r,) in self.pg('control').execute(f'SELECT payload FROM m04.{table}').fetchall()]

    def json(self, path):
        p = self.work / path
        return json.loads(p.read_text()) if p.is_file() else None

    def epochs(self):
        """Every epoch with its contract identities: C2 domain epochs plus the legacy single-epoch root (P10)."""
        found = []
        for d in sorted((self.work / 'domains').glob('*.json')):
            domain = json.loads(d.read_text())
            for e in domain['epochs']:
                root = self.work / 'epochs' / e['key']
                contract = json.loads((root / 'contract.json').read_text()) if (root / 'contract.json').is_file() else None
                if contract:
                    found.append({'domain': domain['domain'], 'epoch': e['key'], 'root': root, 'record': e, 'contract': contract,
                                  'silver_namespace': contract['silver_namespace'], 'gold_namespace': contract['gold_namespace'],
                                  'admitted_at': e.get('admitted_at'), 'epoch_json': self.json(f'epochs/{e["key"]}/epoch.json')})
        legacy = self.json('contract.json')
        if legacy:
            found.append({'domain': 'legacy', 'epoch': legacy['query_epoch'], 'root': self.work, 'record': {}, 'contract': legacy,
                          'silver_namespace': legacy['silver_namespace'], 'gold_namespace': legacy['gold_namespace'],
                          'admitted_at': None, 'epoch_json': None})
        return found

    def snapshot_summary(self, locations):
        def lookup(namespace, table, receipt):
            if not receipt:
                return None
            if receipt.get('snapshot_id') is None or receipt.get('no_change'):
                return {'records': 0, 'bytes': 0}
            loc = locations.get((namespace, table))
            if not loc:
                return None
            summary = self.iceberg().snapshots(loc).get(receipt['snapshot_id'])
            if summary is None:
                return None
            return {'records': int(summary.get('added-records', 0)), 'bytes': int(summary.get('added-files-size', 0))}
        return lookup

    def table_totals(self, locations, namespace, table):
        loc = locations.get((namespace, table))
        if not loc:
            return None
        snaps = self.iceberg().snapshots(loc)
        cur = snaps.get('_current')
        return None if cur is None else int(snaps[cur].get('total-records', 0))

    def build(self, jobs=()):
        """All stage events from the authoritative records (pure reads)."""
        events = []
        sources = self.control('sources');publications = self.control('publications');ops = self.control('operations')
        epochs = self.epochs()
        epoch_of = {e['epoch']: e for e in epochs}
        by_silver = {e['silver_namespace']: e for e in epochs}
        locations = self.iceberg().locations()
        lookup = self.snapshot_summary(locations)
        events += source_events(sources)
        state = self.json('acquisition/supervisor/state.json')
        if state:
            cycles = [json.loads(p.read_text()) for p in sorted((self.work / 'acquisition/supervisor/cycles').glob('*.json'))]
            events += supervisor_events(state, cycles)
        events += publication_events(publications, epoch_of)
        silver, latest = silver_events(ops, by_silver, lookup)
        events += silver
        events += gold_events(ops, by_silver, lookup)
        sources_by_id = {s['id']: s for s in sources}
        serving_rows = self.physical_rows()
        for e in epochs:
            root = e['root'];key = e['epoch']
            if e['record']:
                events += epoch_lifecycle(e, e['record'])
            prepared = self.json(f'prepared/{key}/state.json')
            if prepared:
                events.append(prepare_event(e, prepared, self.json(f'prepared/{key}/input.json')))
            if key in latest:
                obs = self.table_totals(locations, e['silver_namespace'], 'observations')
                quar = self.table_totals(locations, e['silver_namespace'], 'quarantine')
                events.append(silver_outcome(e, latest[key], obs, quar))
            runs = [json.loads(p.read_text()) for p in (root / 'execution/runs').glob('*.json')
                    if not p.name.endswith(('.stopped-proof.json', '.recovered.json'))] if (root / 'execution/runs').is_dir() else []
            att_dir = root / 'execution/attempts'
            attempts = [json.loads(p.read_text()) for p in sorted(att_dir.glob('*.json')) if not p.name.endswith('.resolved.json')] if att_dir.is_dir() else []
            resolutions = {p.name[:-len('.resolved.json')]: json.loads(p.read_text()) for p in att_dir.glob('*.resolved.json')} if att_dir.is_dir() else {}
            events += driver_events(e, runs, attempts, resolutions)
            ref = root / 'reference/reference-result.json'
            if ref.is_file():
                events.append(reference_event(e, json.loads(ref.read_text())))
            records = [(p.name, json.loads(p.read_text())) for p in sorted((root / 'serving').glob('*.json'))] if (root / 'serving').is_dir() else []
            events += serving_events(e, records, serving_rows)
            results = []
            for kind, folder in (('first', 'verification'), ('retry', 'verification-retry')):
                v = root / folder / 'verification-result.json'
                if v.is_file():
                    dash = root / folder / 'dashboard-result.json'
                    results.append((kind, json.loads(v.read_text()), json.loads(dash.read_text()) if dash.is_file() else None))
            events += verify_events(e, results)
            # Gold outcome rows per table (analytical representation; never compared with input counts).
            accepted = [g for g in events if g['stage'] == 'gold' and g['epoch'] == key and g['status'] == 'ACCEPTED']
            if accepted:
                last = max(accepted, key=lambda g: g['finished_at'])
                events.append(event('gold', 'epoch_outcome', (e['domain'], key), status='ACCEPTED', domain=e['domain'], epoch=key,
                    operation=last['operation'], finished_at=last['finished_at'], output_items=last['output_items'], details=last['details']['rows']))
            # Freshness: only versions this epoch admitted first in its domain.
            ej = e['epoch_json']
            if ej:
                earlier = {a['file_version_id'] for p in epochs if p['domain'] == e['domain'] and p['epoch_json']
                           and p['epoch_json']['sequence'] < ej['sequence'] for a in p['epoch_json']['admitted']}
                admitted = [a['file_version_id'] for a in ej['admitted'] if a['file_version_id'] not in earlier]
                pubs = {p.get('source_version'): p for p in publications if (p.get('destination') or {}).get('epoch') == key}
                micro = [o for o in ops if o.get('namespace') == e['silver_namespace'] and not o.get('kind')]
                gold_op = next((o for o in ops if o['id'] == (accepted and max(accepted, key=lambda g: g['finished_at'])['operation'])), None)
                passes = sorted((r for _, r in records if r.get('result') == 'PASS'), key=lambda r: r['finished_at'])
                activation = (passes[0].get('activation') if passes else None)
                pub = passes[0].get('publication_id') if passes else None
                events += freshness_events(e, admitted, sources_by_id, pubs, micro, gold_op, activation, self.visible.get(pub))
                for version in admitted:
                    events.append(event('acquisition', 'admitted_source', (e['domain'], key, version), status='ADMITTED',
                                        domain=e['domain'], epoch=key, source_version=version))
        domain_of = {e['epoch']: e['domain'] for e in epochs}
        legacy = next((e['epoch'] for e in epochs if e['domain'] == 'legacy'), '')
        for j in jobs:
            # 'legacy' marks the single-epoch root only for epoch-scoped Jobs; other Jobs (prepare, health...) have no epoch.
            if j.get('epoch') == 'legacy':
                j['epoch'] = legacy if any(j.get('name', '') == 'gdelt-' + m for m in EPOCH_SCOPED_JOBS) else ''
            j['domain'] = domain_of.get(j.get('epoch'), '')
        events += job_events(jobs)
        return events

    def physical_rows(self):
        try:
            rows = self.ch.rows("SELECT publication_id, sum(n) AS rows FROM (SELECT publication_id, count() AS n FROM gdelt_serving.windows GROUP BY publication_id "
                                "UNION ALL SELECT publication_id, count() FROM gdelt_serving.baselines GROUP BY publication_id "
                                "UNION ALL SELECT publication_id, count() FROM gdelt_serving.bursts GROUP BY publication_id) GROUP BY publication_id")
            return {r['publication_id']: int(r['rows']) for r in rows}
        except Exception:
            return {}

    def existing_provenance(self):
        return {r['event_id']: r['provenance'] for r in self.ch.rows(f'SELECT event_id, provenance FROM {DATABASE}.stage_events FINAL')}

    def collect(self, *, live_since=None, jobs=()):
        now = self.clock();run = event_id('collect', now.isoformat())
        events = self.build(jobs)
        if live_since is not None:
            mark_observed(events, live_since)
        preserve_provenance(events, self.existing_provenance())
        self.ch.insert('stage_events', to_rows(events, self.deployment, now, run))
        return {'events': len(events), 'collector_run': run, 'collected_at': now.isoformat()}

    # ------------------------------------------------------------- periodic samples

    def samples(self, interval=60):
        now = self.clock();out = []
        add = lambda *a, **k: out.append(sample(*a, at=now, interval=interval, **k))
        state = self.json('acquisition/supervisor/state.json')
        if state:
            s = supervisor_summary(state)
            for k in ('expected', 'registered', 'missing', 'blocked', 'backlog', 'overlap', 'consecutive_failures'):
                add('acquisition_' + k, 'supervisor', s[k], 'sources' if k not in ('consecutive_failures',) else 'count', source='supervisor_state')
            if s['cursor']:
                add('acquisition_cursor_lag_s', 'supervisor', (now - ts(s['cursor'])).total_seconds(), 's', source='supervisor_state')
            add('acquisition_running', 'supervisor', 1 if s['state'] == 'RUNNING' else 0, 'bool', source='supervisor_state')
        u = os.statvfs(self.work)
        add('pvc_used_bytes', 'epoch', (u.f_blocks - u.f_bfree) * u.f_frsize, 'bytes', source='statvfs')
        add('pvc_free_bytes', 'epoch', u.f_bavail * u.f_frsize, 'bytes', source='statvfs')
        out += self.kafka_samples(now, interval)
        ch = self.ch.rows("SELECT (SELECT value FROM system.metrics WHERE metric = 'MemoryTracking') AS memory, "
                          "(SELECT count() FROM system.merges) AS merges, (SELECT sum(memory_usage) FROM system.merges) AS merge_memory, "
                          "(SELECT sum(value) FROM system.errors WHERE name = 'MEMORY_LIMIT_EXCEEDED') AS mem_errors, "
                          "(SELECT count() FROM system.parts WHERE active AND database = 'gdelt_serving') AS serving_parts")[0]
        add('clickhouse_memory_tracking_bytes', 'clickhouse', ch['memory'] or 0, 'bytes', source='system.metrics')
        add('clickhouse_merges_running', 'clickhouse', ch['merges'] or 0, 'count', source='system.merges')
        add('clickhouse_merge_memory_bytes', 'clickhouse', ch['merge_memory'] or 0, 'bytes', source='system.merges')
        add('clickhouse_memory_limit_exceeded_total', 'clickhouse', ch['mem_errors'] or 0, 'count', source='system.errors')
        add('clickhouse_serving_active_parts', 'clickhouse', ch['serving_parts'] or 0, 'count', source='system.parts')
        for r in self.ch.rows("SELECT database, sum(bytes_on_disk) AS b FROM system.parts WHERE active AND database IN ('gdelt_serving', 'gdelt_ops', 'system') GROUP BY database"):
            add('clickhouse_database_bytes', r['database'], r['b'], 'bytes', source='system.parts')
        start = datetime.fromtimestamp(int(now.timestamp() // interval * interval) - interval, UTC)
        out += self.query_samples(start, start + timedelta(seconds=interval), interval, 'OBSERVED')
        out += self.probe(now, interval)
        rows = [{**r, 'deployment': self.deployment, 'collected_at': now.strftime('%Y-%m-%d %H:%M:%S.%f')} for r in out]
        self.ch.insert('samples', rows)
        return len(rows)

    def query_samples(self, start, end, interval, provenance):
        rows = self.ch.rows("SELECT user, type, query_duration_ms, read_rows, event_time FROM system.query_log WHERE type != 'QueryStart' "
                            "AND event_time >= {a:DateTime} AND event_time < {b:DateTime} AND user IN ('m08_reader', 'm07_publisher', 'ops_reader', 'ops_writer')",
                            {'a': start.strftime('%Y-%m-%d %H:%M:%S'), 'b': end.strftime('%Y-%m-%d %H:%M:%S')})
        out = []
        buckets = {}
        for r in rows:
            b = int(ts(r['event_time'].replace(' ', 'T') + '+00:00').timestamp() // interval * interval)
            buckets.setdefault(b, []).append(r)
        for b, group in buckets.items():
            at = datetime.fromtimestamp(b, UTC)
            for user, s in query_stats(group).items():
                for metric, unit in (('queries', 'count'), ('p50_ms', 'ms'), ('p95_ms', 'ms'), ('read_rows', 'rows'), ('errors', 'count')):
                    out.append(sample('clickhouse_query_' + metric, user, s[metric], unit, at, source='system.query_log',
                                      provenance=provenance, interval=interval))
        return out

    def kafka_samples(self, now, interval):
        from confluent_kafka import TopicPartition
        from confluent_kafka.admin import AdminClient, OffsetSpec
        from processing.streaming.checkpoints import offsets as checkpoint_offsets
        admin = AdminClient({'bootstrap.servers': f'kafka.{self.domain}:9093', 'security.protocol': 'SSL', 'ssl.ca.location': '/run/kafka/ca.crt',
                             'ssl.certificate.location': '/run/kafka/tls.crt', 'ssl.key.location': '/run/kafka/tls.key'})
        topics = [f'{self.c["topic_prefix"]}.{t}' for t in ('events', 'mentions', 'gkg')]
        tps = [TopicPartition(t, p) for t in topics for p in range(self.c['topic_partitions'])]
        high = {f'{tp.topic}:{tp.partition}': f.result(30).offset for tp, f in admin.list_offsets({tp: OffsetSpec.latest() for tp in tps}).items()}
        out = []
        for t in topics:
            out.append(sample('kafka_high_watermark', t.rsplit('.', 1)[1], sum(v for k, v in high.items() if k.startswith(t + ':')), 'offset',
                              now, source='kafka', interval=interval))
        for e in self.epochs():
            if e['record'].get('state') in ('COMPLETE', None) or e['domain'] == 'legacy':
                continue
            prepared = self.json(f'prepared/{e["epoch"]}/state.json') or {}
            end = prepared.get('end_offsets')
            if not end:
                continue
            ck = e['root'] / 'execution/checkpoint'
            commits = [int(p.name) for p in (ck / 'commits').iterdir() if p.name.isdecimal()] if (ck / 'commits').is_dir() else []
            committed = checkpoint_offsets(ck, max(commits)) if commits else e['contract']['initial_offsets']
            remaining = sum(max(0, int(v) - int(committed[t][p])) for t, parts in end.items() for p, v in parts.items())
            out.append(sample('kafka_epoch_records_remaining', 'epoch', remaining, 'records', now, source='checkpoint+prepared',
                              domain=e['domain'], epoch=e['epoch'], interval=interval))
        return out

    def probe(self, now, interval):
        """Grafana visibility: the active release each scope shows through Grafana's datasource API."""
        secret = Path(SECRET + '/grafana-probe-password')
        if not secret.is_file():
            return []
        import base64
        auth = base64.b64encode(f'{PROBE_USER}:{read(secret)}'.encode()).decode()
        body = json.dumps({'from': str(int((now.timestamp() - 3600) * 1000)), 'to': str(int(now.timestamp() * 1000)), 'queries': [{
            'refId': 'A', 'datasource': {'type': 'grafana-clickhouse-datasource', 'uid': 'gdelt-clickhouse'}, 'editorType': 'sql',
            'queryType': 'sql', 'format': 1, 'rawSql': 'SELECT scope, publication_id, sequence FROM gdelt_serving.active_releases'}]}).encode()
        started = time.monotonic()
        try:
            req = urllib.request.Request(f'https://grafana.{self.domain}:3000/api/ds/query', data=body,
                                         headers={'Authorization': 'Basic ' + auth, 'Content-Type': 'application/json'})
            with urllib.request.urlopen(req, timeout=30, context=ssl.create_default_context(cafile='/run/trust/ca-bundle.crt')) as r:
                frames = json.loads(r.read())['results']['A'].get('frames', [])
            ok = 1
        except Exception:
            frames, ok = [], 0
        latency = (time.monotonic() - started) * 1000
        out = [sample('grafana_probe_ok', 'grafana', ok, 'bool', now, source='grafana_api', interval=interval),
               sample('grafana_probe_latency_ms', 'grafana', latency, 'ms', now, source='grafana_api', interval=interval)]
        seen = {}
        for f in frames:
            names = [x['name'] for x in f['schema']['fields']];values = f['data']['values']
            for i in range(len(values[0]) if values else 0):
                row = dict(zip(names, (v[i] for v in values)))
                if row.get('publication_id'):
                    seen[row['publication_id']] = row.get('scope')
        if ok and self.baseline is None:
            self.baseline = set(seen) - set(self.visible)  # already visible before this probe session: not a first observation
        for pub, scope in seen.items():
            if ok and pub not in self.visible and pub not in self.baseline:
                self.visible[pub] = {'at': now.isoformat(), 'uncertainty_s': interval, 'provenance': 'OBSERVED', 'scope': scope}
        return out

    def load_visible(self):
        """Restore first-visibility observations after a collector restart (they are not reconstructible)."""
        for r in self.ch.rows(f"SELECT JSONExtractString(details, 'publication') AS pub, min(finished_at) AS at, "
                              f"max(JSONExtractFloat(details, 'uncertainty_s')) AS u FROM {DATABASE}.stage_events FINAL "
                              "WHERE stage = 'probe' AND event_type = 'grafana_visible' GROUP BY pub"):
            self.visible.setdefault(r['pub'], {'at': r['at'].replace(' ', 'T') + '+00:00', 'uncertainty_s': r['u'], 'provenance': 'OBSERVED'})

    def store_visible(self, now):
        rows = [event('probe', 'grafana_visible', (pub,), status='VISIBLE', finished_at=v['at'], provenance=v['provenance'],
                      details={'publication': pub, 'uncertainty_s': v['uncertainty_s'], 'scope': v.get('scope'),
                               'definition': 'first probe through the Grafana datasource API that returned this active release'})
                for pub, v in self.visible.items()]
        if rows:
            self.ch.insert('stage_events', to_rows(rows, self.deployment, now, event_id('probe', now.isoformat())))

    def backfill_queries(self, interval=60):
        """Historical Grafana/serving query statistics from query_log, labelled RECONSTRUCTED."""
        first = self.ch.rows("SELECT min(event_time) AS a, max(event_time) AS b FROM system.query_log")[0]
        a, b = ts(first['a'].replace(' ', 'T') + '+00:00'), ts(first['b'].replace(' ', 'T') + '+00:00')
        observed = {r['sample_id'] for r in self.ch.rows(f"SELECT sample_id FROM {DATABASE}.samples FINAL WHERE provenance = 'OBSERVED' "
                                                           "AND metric LIKE 'clickhouse_query_%'")}
        n = 0;cursor = a
        while cursor < b:
            rows = [r for r in self.query_samples(cursor, cursor + timedelta(hours=6), interval, 'RECONSTRUCTED') if r['sample_id'] not in observed]
            if rows:
                self.ch.insert('samples', [{**r, 'deployment': self.deployment, 'collected_at': self.clock().strftime('%Y-%m-%d %H:%M:%S.%f')} for r in rows])
            n += len(rows);cursor += timedelta(hours=6)
        return n


# ----------------------------------------------------------------- setup (admin, idempotent)

def setup(c):
    """Create gdelt_ops, its views, the ClickHouse writer/reader users and the read-only PostgreSQL role."""
    import psycopg
    from psycopg import sql
    domain = f'{c["namespace"]}.svc.{c["cluster_dns"]}'
    admin = ClickHouse(f'https://clickhouse.{domain}:8443', 'm07_admin', read('/run/credentials/clickhouse-admin/password'))
    for ddl in TABLES:
        admin.execute(ddl)
    for name, body in VIEWS.items():
        admin.execute(f'CREATE OR REPLACE VIEW {DATABASE}.{name} AS {body}')
    for user, key in (('ops_writer', 'clickhouse-writer-password'), ('ops_reader', 'clickhouse-reader-password')):
        secret = read(f'{SECRET}/{key}')
        admin.execute(f'CREATE USER IF NOT EXISTS {user} IDENTIFIED WITH sha256_password BY {{secret:String}}', params={'secret': secret})
        admin.execute(f'ALTER USER {user} IDENTIFIED WITH sha256_password BY {{secret:String}}', params={'secret': secret})
    admin.execute(f'GRANT SELECT, INSERT ON {DATABASE}.* TO ops_writer')
    admin.execute('GRANT SELECT ON gdelt_serving.* TO ops_writer')
    for table in ('query_log', 'metrics', 'merges', 'errors', 'parts'):
        admin.execute(f'GRANT SELECT ON system.{table} TO ops_writer')
    admin.execute(f'GRANT SELECT ON {DATABASE}.* TO ops_reader')
    # Same read-only profile as m08_reader: the Grafana ClickHouse plugin needs these settings changeable or fixed.
    admin.execute("ALTER USER ops_reader SETTINGS readonly = 1, max_execution_time = 30 CHANGEABLE_IN_READONLY, "
                  "limit = 1000000 MAX 1000000 CHANGEABLE_IN_READONLY, date_time_input_format = 'best_effort', "
                  "output_format_json_quote_64bit_integers = 0")
    password = read(f'{SECRET}/postgres-password')
    def connect(db):
        return psycopg.connect(host=f'postgres.{domain}', dbname=db, user='postgres', password=read('/run/credentials/postgres-admin/password'),
                               sslmode='verify-full', sslrootcert='/run/trust/ca-bundle.crt', connect_timeout=10, autocommit=True)
    with connect('postgres') as pg:
        exists = pg.execute('SELECT 1 FROM pg_roles WHERE rolname = %s', (PG_ROLE,)).fetchone()
        verb = 'ALTER' if exists else 'CREATE'
        pg.execute(sql.SQL(verb + ' ROLE {} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION PASSWORD {}').format(
            sql.Identifier(PG_ROLE), sql.Literal(password)))
        pg.execute(sql.SQL('ALTER ROLE {} SET default_transaction_read_only = on').format(sql.Identifier(PG_ROLE)))
        for db in ('control', 'iceberg'):
            pg.execute(sql.SQL('GRANT CONNECT ON DATABASE {} TO {}').format(sql.Identifier(db), sql.Identifier(PG_ROLE)))
    with connect('control') as pg:
        pg.execute(sql.SQL('GRANT USAGE ON SCHEMA m04 TO {}').format(sql.Identifier(PG_ROLE)))
        for t in CONTROL_TABLES:
            pg.execute(sql.SQL('GRANT SELECT ON {}.{} TO {}').format(sql.Identifier('m04'), sql.Identifier(t), sql.Identifier(PG_ROLE)))
        privileges = pg.execute("SELECT table_name, privilege_type FROM information_schema.role_table_grants WHERE grantee = %s", (PG_ROLE,)).fetchall()
    with connect('iceberg') as pg:
        pg.execute(sql.SQL('GRANT USAGE ON SCHEMA public TO {}').format(sql.Identifier(PG_ROLE)))
        pg.execute(sql.SQL('GRANT SELECT ON public.iceberg_tables TO {}').format(sql.Identifier(PG_ROLE)))
        privileges += pg.execute("SELECT table_name, privilege_type FROM information_schema.role_table_grants WHERE grantee = %s", (PG_ROLE,)).fetchall()
    if any(p != 'SELECT' for _, p in privileges):
        raise ValueError('Telemetry role has a non-SELECT privilege')
    return {'state': 'READY', 'database': DATABASE, 'views': sorted(VIEWS), 'postgres_role': PG_ROLE,
            'postgres_privileges': sorted({f'{t}:{p}' for t, p in privileges})}


def jobs_file(path=Path('/run/telemetry-jobs/jobs.ndjson')):
    return [json.loads(line) for line in Path(path).read_text().splitlines() if line] if Path(path).is_file() else []


def main(c, args):
    """`setup` | `collect [--backfill]` | `sample --interval S --duration S [--collect-every N]`."""
    command = args[0] if args else ''
    if command == 'setup':
        print(json.dumps(setup(c), sort_keys=True));return
    collector = Collector(c)
    collector.load_visible()
    if command == 'collect':
        backfill = '--backfill' in args
        result = collector.collect(live_since=None if backfill else collector.clock() - timedelta(minutes=10), jobs=jobs_file())
        if backfill:
            result['query_samples'] = collector.backfill_queries()
        print(json.dumps(result, sort_keys=True));return
    if command == 'sample':
        opts = dict(zip(args[1::2], args[2::2]))
        interval, duration = int(opts.get('--interval', 60)), int(opts.get('--duration', 3600))
        every = int(opts.get('--collect-every', 2))
        if not 30 <= interval <= 300 or not 0 < duration <= 12 * 3600:
            raise ValueError('Sampler interval 30-300 s and duration up to 12 h')
        start = collector.clock();i = 0
        stop = {'flag': False}
        import signal
        signal.signal(signal.SIGTERM, lambda *_: stop.update(flag=True))
        while not stop['flag'] and (collector.clock() - start).total_seconds() < duration:
            began = time.monotonic()
            n = collector.samples(interval)
            collector.store_visible(collector.clock())
            if i % every == 0:
                collector.collect(live_since=start - timedelta(seconds=2 * interval), jobs=jobs_file())
            print(json.dumps({'tick': i, 'samples': n, 'seconds': round(time.monotonic() - began, 2)}), flush=True)
            i += 1
            while not stop['flag'] and time.monotonic() - began < interval:
                time.sleep(1)
        print(json.dumps({'state': 'STOPPED', 'ticks': i}), flush=True);return
    raise ValueError('telemetry expects setup, collect or sample')
