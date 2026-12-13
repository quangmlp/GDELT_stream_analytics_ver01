"""Evidence-based reconciliation of an UNRESOLVED canonical Silver operation.

How an operation becomes UNRESOLVED (`Silver._step`): any exception between marking the step RUNNING and recording
its receipt — the Iceberg SQL itself failed (object store, catalog, executor loss), or the commit succeeded and a
later action (receipt lookup, desired-state validation, a fault hook) failed. The retry rule of `_step` already adopts
a commit that carries this operation's snapshot properties (acceptance C08). What it cannot do is tell "never
committed" from "unknown" when no such snapshot exists, so it refuses forever. This module establishes that
difference from durable evidence only.

Each step writes exactly one table of the operation's namespace, once. Evidence read for the UNRESOLVED step's
table (Iceberg metadata through the catalog; no data is read or written):
  - table UUID versus the UUID recorded in the operation's `base_snapshots` (taken before any step ran);
  - every snapshot whose summary carries `m04.operation` = this operation and `m04.step` = the step (all snapshots,
    not only the current lineage), with its `m04.input`;
  - the current lineage (`history.is_current_ancestor`) and current snapshot;
  - `metadata_log_entries` (each metadata version with its current snapshot) since the operation was created;
  - the receipts of the operation's earlier steps, which must still be on their tables' lineage.

Outcomes:
  COMMITTED      exactly one tagged snapshot, input digest equal, on the lineage and still the current snapshot.
  NOT_COMMITTED  no tagged snapshot anywhere; the table is the same table at its pre-operation snapshot; and the
                 metadata log, covering the whole time since the operation was created, never showed another current
                 snapshot (so no commit was made and later rolled back or expired).
  AMBIGUOUS      anything else: the operation stays UNRESOLVED and the reasons are reported.

Applying COMMITTED or NOT_COMMITTED only moves UNRESOLVED → FAILED, the existing *retryable* state, with the evidence
appended. It never marks COMPLETE, writes receipts, deletes data or touches other operations: the global guard still
blocks unrelated canonical work until the same operation is rerun and completes. On rerun, `_step` adopts a COMMITTED
snapshot after its desired-state check, or re-executes a NOT_COMMITTED step. Applying requires the persistent
`canonical` owner (so no writer can commit concurrently) and holds it while re-reading the evidence.
"""
from datetime import datetime

from storage.control import now

OUTCOMES = ('NOT_UNRESOLVED', 'COMMITTED', 'NOT_COMMITTED', 'AMBIGUOUS')


def millis(value):
    return int(datetime.fromisoformat(value).timestamp() * 1000)


def evidence(spark, record):
    """Durable evidence for the UNRESOLVED step of one operation record (read-only Iceberg metadata)."""
    from storage.spark import table_identity
    step, namespace = record.get('active_step'), record.get('namespace')
    if not step or not namespace:
        return {'available': False, 'reason': 'record lacks active_step or namespace'}
    table = f'lake.{namespace}.{step}'
    ident = table_identity(spark, table)
    snapshots = spark.sql(f'SELECT snapshot_id, summary FROM {table}.snapshots').collect()
    tagged = [{'snapshot_id': r['snapshot_id'], 'input': r['summary'].get('m04.input')} for r in snapshots
              if r['summary'].get('m04.operation') == record['id'] and r['summary'].get('m04.step') == step]
    lineage = [r[0] for r in spark.sql(f'SELECT snapshot_id FROM {table}.history WHERE is_current_ancestor=true').collect()]
    log = [{'at_ms': r['at_ms'], 'snapshot_id': r['latest_snapshot_id']} for r in spark.sql(
        f'SELECT unix_millis(timestamp) at_ms, latest_snapshot_id FROM {table}.metadata_log_entries ORDER BY timestamp').collect()]
    receipts = {}
    for name, receipt in record.get('receipts', {}).items():
        other = f'lake.{namespace}.{name}'
        current = table_identity(spark, other)
        ancestors = {r[0] for r in spark.sql(f'SELECT snapshot_id FROM {other}.history WHERE is_current_ancestor=true').collect()}
        receipts[name] = {'uuid_equal': current['table_uuid'] == receipt['table_uuid'],
                          'on_lineage': receipt['snapshot_id'] is None or receipt['snapshot_id'] in ancestors}
    return {'available': True, 'table': table, 'table_uuid': ident['table_uuid'], 'current': ident['snapshot_id'],
            'tagged': tagged, 'lineage': lineage, 'metadata_log': log, 'receipts': receipts}


def classify(record, ev):
    """Pure proof rules: (outcome, reasons)."""
    if record.get('state') != 'UNRESOLVED':
        return 'NOT_UNRESOLVED', [f"state is {record.get('state')}"]
    step = record.get('active_step')
    base = (record.get('base_snapshots') or {}).get(step)
    reasons = []
    if not ev.get('available'):
        return 'AMBIGUOUS', ['insufficient evidence: ' + ev.get('reason', 'unavailable')]
    if not base or 'created_at' not in record:
        return 'AMBIGUOUS', ['insufficient evidence: no pre-operation snapshot or creation time recorded for the step table']
    if ev['table_uuid'] != base['table_uuid']:
        reasons.append('table was replaced since the operation started (UUID differs)')
    bad = sorted(n for n, r in ev['receipts'].items() if not (r['uuid_equal'] and r['on_lineage']))
    if bad:
        reasons.append(f'earlier step receipts no longer valid: {bad}')
    tagged = ev['tagged']
    if len(tagged) > 1:
        reasons.append(f'{len(tagged)} snapshots carry this operation and step')
    if reasons:
        return 'AMBIGUOUS', reasons
    if tagged:
        snap = tagged[0]
        if snap['input'] != record['input_digest']:
            reasons.append('tagged snapshot has a different input digest')
        if snap['snapshot_id'] not in ev['lineage']:
            reasons.append('tagged snapshot is not on the current lineage (rolled back or on a branch)')
        elif ev['current'] != snap['snapshot_id']:
            reasons.append('the table has commits after the tagged snapshot')
        return ('AMBIGUOUS', reasons) if reasons else ('COMMITTED', [f"snapshot {snap['snapshot_id']} carries the commit"])
    if ev['current'] != base['snapshot_id']:
        return 'AMBIGUOUS', ['no tagged snapshot, but the table changed since the operation started']
    start = millis(record['created_at'])
    log = ev['metadata_log']
    if not log or log[0]['at_ms'] > start:
        return 'AMBIGUOUS', ['metadata log does not reach back to the operation start (history truncated)']
    moved = [e for e in log if e['at_ms'] >= start and e['snapshot_id'] != base['snapshot_id']]
    if moved:
        return 'AMBIGUOUS', [f'another snapshot was current after the operation started: {moved[:3]}']
    return 'NOT_COMMITTED', ['no snapshot of this operation exists and the table never left its pre-operation snapshot']


def reconcile(spark, control, operation, *, apply=False):
    """Report (default) or apply the proven outcome. Apply holds the canonical owner and re-reads all evidence."""
    record = control.get('operations', operation)
    if record is None:
        raise ValueError('Unknown operation')
    if not apply:
        outcome, reasons = classify(record, evidence(spark, record) if record.get('state') == 'UNRESOLVED' else {})
        return {'operation': operation, 'outcome': outcome, 'reasons': reasons, 'applied': False}
    with control.owner('canonical'):
        record = control.get('operations', operation)
        ev = evidence(spark, record) if record.get('state') == 'UNRESOLVED' else {}
        outcome, reasons = classify(record, ev)
        applied = False
        if outcome in ('COMMITTED', 'NOT_COMMITTED'):
            with control.transaction():
                current = control.get('operations', operation)
                if current != record:
                    raise RuntimeError('Operation changed during reconciliation; nothing applied')
                entry = {'at': now(), 'outcome': outcome, 'step': record['active_step'], 'reasons': reasons,
                         'evidence': {k: ev[k] for k in ('table', 'table_uuid', 'current', 'tagged')}}
                record.update(state='FAILED', reconciled=record.get('reconciled', []) + [entry])
                control.put('operations', operation, record)
                applied = True
    return {'operation': operation, 'outcome': outcome, 'reasons': reasons, 'applied': applied}


# -- Retirement of a never-started operation ----------------------------------------------------------------------
# A PENDING operation whose input batch can no longer be processed (e.g. frozen with code that is no longer deployed)
# blocks all canonical work forever: `reconcile` handles only UNRESOLVED steps, and FAILED is still unfinished. It can
# be retired only if durable evidence shows it never started and never committed:
#   - state PENDING, no receipts, no active step (`Silver._step` marks a step RUNNING before executing anything);
#   - every table in `base_snapshots` is the same table (UUID) at its pre-operation snapshot;
#   - no snapshot anywhere carries `m04.operation` = this operation;
#   - each table's metadata log, reaching back to before the operation was created, never showed another current
#     snapshot since then.
# Applying holds the persistent `canonical` owner, re-reads all evidence, and only moves PENDING -> RETIRED with the
# evidence and a stated reason. RETIRED is terminal (`storage.control.FINISHED`): never reprocessed, nothing deleted.

def retire_evidence(spark, record):
    """Read-only Iceberg metadata for every table the operation recorded a pre-operation snapshot for."""
    from storage.spark import table_identity
    namespace, base = record.get('namespace'), record.get('base_snapshots') or {}
    if not namespace or not base:
        return {'available': False, 'reason': 'record lacks namespace or base_snapshots'}
    tables = {}
    for name in sorted(base):
        table = f'lake.{namespace}.{name}'
        ident = table_identity(spark, table)
        tagged = [r['snapshot_id'] for r in spark.sql(f'SELECT snapshot_id, summary FROM {table}.snapshots').collect()
                  if r['summary'].get('m04.operation') == record['id']]
        log = [{'at_ms': r['at_ms'], 'snapshot_id': r['latest_snapshot_id']} for r in spark.sql(
            f'SELECT unix_millis(timestamp) at_ms, latest_snapshot_id FROM {table}.metadata_log_entries '
            f'ORDER BY timestamp').collect()]
        tables[name] = {'table': table, 'table_uuid': ident['table_uuid'], 'current': ident['snapshot_id'],
                        'tagged': tagged, 'metadata_log': log}
    return {'available': True, 'tables': tables}


def classify_retire(record, ev):
    """Pure rules: ('RETIREABLE' | 'NOT_RETIREABLE', reasons)."""
    reasons = []
    if record.get('state') != 'PENDING':
        reasons.append(f"state is {record.get('state')}, not PENDING")
    if record.get('receipts'):
        reasons.append(f"receipts exist: {sorted(record['receipts'])}")
    if record.get('active_step'):
        reasons.append(f"a step was started: {record['active_step']}")
    if 'created_at' not in record:
        reasons.append('no creation time recorded')
    if reasons:
        return 'NOT_RETIREABLE', reasons
    if not ev.get('available'):
        return 'NOT_RETIREABLE', ['insufficient evidence: ' + ev.get('reason', 'unavailable')]
    base = record['base_snapshots']
    if set(ev['tables']) != set(base):
        return 'NOT_RETIREABLE', ['evidence does not cover every pre-operation table']
    start = millis(record['created_at'])
    for name, t in sorted(ev['tables'].items()):
        if t['table_uuid'] != base[name]['table_uuid']:
            reasons.append(f'{name}: table was replaced (UUID differs)')
        if t['current'] != base[name]['snapshot_id']:
            reasons.append(f'{name}: current snapshot differs from the pre-operation snapshot')
        if t['tagged']:
            reasons.append(f"{name}: snapshots carry this operation: {t['tagged'][:3]}")
        log = t['metadata_log']
        if not log or log[0]['at_ms'] > start:
            reasons.append(f'{name}: metadata log does not reach back to the operation start')
        elif any(e['at_ms'] >= start and e['snapshot_id'] != base[name]['snapshot_id'] for e in log):
            reasons.append(f'{name}: another snapshot was current after the operation started')
    if reasons:
        return 'NOT_RETIREABLE', reasons
    return 'RETIREABLE', ['never started: no receipts or active step, every table unchanged since the operation began']


def retire(spark, control, operation, *, reason, apply=False):
    """Report (default) or apply PENDING -> RETIRED. Apply holds the canonical owner and re-reads all evidence."""
    if not reason or not reason.strip():
        raise ValueError('A retirement reason is required')
    record = control.get('operations', operation)
    if record is None:
        raise ValueError('Unknown operation')
    if not apply:
        outcome, reasons = classify_retire(record, retire_evidence(spark, record) if record.get('state') == 'PENDING' else {})
        return {'operation': operation, 'outcome': outcome, 'reasons': reasons, 'applied': False}
    with control.owner('canonical'):
        record = control.get('operations', operation)
        ev = retire_evidence(spark, record) if record.get('state') == 'PENDING' else {}
        outcome, reasons = classify_retire(record, ev)
        applied = False
        if outcome == 'RETIREABLE':
            with control.transaction():
                if control.get('operations', operation) != record:
                    raise RuntimeError('Operation changed during retirement; nothing applied')
                record.update(state='RETIRED', retired={
                    'at': now(), 'reason': reason.strip(), 'reasons': reasons,
                    'evidence': {n: {k: t[k] for k in ('table', 'table_uuid', 'current', 'tagged')}
                                 for n, t in ev['tables'].items()}})
                control.put('operations', operation, record)
                applied = True
    return {'operation': operation, 'outcome': outcome, 'reasons': reasons, 'applied': applied}


# -- Abandonment of a failed, partially committed operation of a fresh namespace ---------------------------------------
# A FAILED operation is retryable, but its input may no longer be processable (e.g. a bootstrap batch frozen with code
# that is no longer deployed: `Silver.ingest` refuses it), and FAILED is unfinished, so it blocks all canonical work.
# `retire` cannot take it: it has receipts. It can be abandoned only if the partial commits are invisible and stay so:
#   - state FAILED (UNRESOLVED must be reconciled first; a never-started PENDING operation is retired instead);
#   - its namespace has no Silver head, so no reader or later operation was ever pointed at its tables;
#   - every receipt is still the same table (UUID) with its snapshot on the current lineage (the evidence kept);
#   - no bootstrap record bound to its batch is COMPLETE. Bound records still RUNNING are stale: applying holds the
#     persistent `canonical` owner (acquirable only once every previous owner is STOPPED, i.e. the operator proved the
#     old driver and tasks stopped), so no bootstrap of this batch can be alive.
# Applying re-reads everything under the owner and, in one transaction, moves FAILED -> RETIRED with the evidence and
# reason, and marks the bound bootstrap records FAILED with `abandoned_operation`, so neither resumes. Nothing is
# deleted: the partial tables stay as evidence. `Silver.apply` refuses a RETIRED operation, `Bootstrap.run` an
# abandoned record.

def abandon_evidence(spark, record):
    """Read-only Iceberg metadata for every receipt of the operation."""
    from storage.spark import table_identity
    namespace = record.get('namespace')
    if not namespace:
        return {'available': False, 'reason': 'record lacks namespace'}
    receipts = {}
    for name, receipt in sorted(record.get('receipts', {}).items()):
        table = f'lake.{namespace}.{name}'
        current = table_identity(spark, table)
        ancestors = {r[0] for r in spark.sql(f'SELECT snapshot_id FROM {table}.history WHERE is_current_ancestor=true').collect()}
        receipts[name] = {'table': table, 'snapshot_id': receipt.get('snapshot_id'), 'current': current['snapshot_id'],
                          'uuid_equal': current['table_uuid'] == receipt.get('table_uuid'),
                          'on_lineage': receipt.get('snapshot_id') is None or receipt.get('snapshot_id') in ancestors}
    return {'available': True, 'receipts': receipts}


def bound_bootstraps(control, record):
    return sorted((r for r in control.rows('heads') if r.get('kind') == 'bprime-bootstrap'
                   and (r.get('plan') or {}).get('batch_id') == record.get('batch_id')), key=lambda r: r['id'])


def classify_abandon(record, ev, silver_head, bootstraps):
    """Pure rules: ('ABANDONABLE' | 'NOT_ABANDONABLE', reasons)."""
    reasons = []
    if record.get('state') != 'FAILED':
        reasons.append(f"state is {record.get('state')}, not FAILED"
                       + (' (reconcile it first)' if record.get('state') == 'UNRESOLVED' else ''))
    if silver_head:
        reasons.append(f"namespace {record.get('namespace')} has a Silver head; its tables are visible")
    complete = [b['id'] for b in bootstraps if b.get('state') == 'COMPLETE']
    if complete:
        reasons.append(f'bound bootstrap records are COMPLETE: {complete}')
    if reasons:
        return 'NOT_ABANDONABLE', reasons
    if not ev.get('available'):
        return 'NOT_ABANDONABLE', ['insufficient evidence: ' + ev.get('reason', 'unavailable')]
    if set(ev['receipts']) != set(record.get('receipts', {})):
        return 'NOT_ABANDONABLE', ['evidence does not cover every receipt']
    bad = sorted(n for n, r in ev['receipts'].items() if not (r['uuid_equal'] and r['on_lineage']))
    if bad:
        return 'NOT_ABANDONABLE', [f'receipts no longer valid (table replaced or snapshot off the lineage): {bad}']
    return 'ABANDONABLE', [f"FAILED with receipts {sorted(ev['receipts'])} on a namespace without a head; "
                           f"bound bootstrap records {[b['id'] + ':' + str(b.get('state')) for b in bootstraps]}"]


def abandon(spark, control, operation, *, reason, apply=False):
    """Report (default) or apply FAILED -> RETIRED for a partially committed operation of a fresh namespace."""
    if not reason or not reason.strip():
        raise ValueError('An abandonment reason is required')

    def assess():
        record = control.get('operations', operation)
        if record is None:
            raise ValueError('Unknown operation')
        ev = abandon_evidence(spark, record) if record.get('state') == 'FAILED' else {}
        boots = bound_bootstraps(control, record)
        return (record, ev, boots, *classify_abandon(record, ev, control.get('heads', record.get('namespace')), boots))
    if not apply:
        record, ev, boots, outcome, reasons = assess()
        return {'operation': operation, 'outcome': outcome, 'reasons': reasons, 'applied': False,
                'bootstraps': [{'id': b['id'], 'state': b.get('state'), 'stage': b.get('stage')} for b in boots]}
    with control.owner('canonical'):
        record, ev, boots, outcome, reasons = assess()
        applied = False
        if outcome == 'ABANDONABLE':
            with control.transaction():
                if control.get('operations', operation) != record or bound_bootstraps(control, record) != boots:
                    raise RuntimeError('Operation or bootstrap records changed during abandonment; nothing applied')
                at = now()
                record.update(state='RETIRED', retired={'at': at, 'kind': 'ABANDONED', 'reason': reason.strip(),
                                                        'reasons': reasons, 'previous_state': 'FAILED',
                                                        'evidence': ev['receipts']})
                control.put('operations', operation, record)
                for boot in boots:
                    boot.update(state='FAILED', abandoned_operation={'operation': operation, 'at': at,
                                                                     'previous_state': boot.get('state')},
                                updated_at=at)
                    control.put('heads', boot['id'], boot)
                applied = True
    return {'operation': operation, 'outcome': outcome, 'reasons': reasons, 'applied': applied,
            'bootstraps': [{'id': b['id'], 'state': b.get('state'), 'stage': b.get('stage')} for b in boots]}
