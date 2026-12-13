"""B′ incremental Silver for one stream micro-batch (data flow §4.1, §4.3, §7.2 steps 1–2).

Per batch Δ (decoded Kafka rows), on the ADR-010 layout (thin `observations` index, Bronze as payload evidence):
1. occurrence conflicts: only row ids are shuffled; full rows are compared for duplicated row ids only; persisted
   occurrences of the batch's own versions are compared on the thin columns (quarantine: full rows);
2. observations (thin projection) / quarantine: anti-join on `row_id` restricted to the batch's file versions, append;
3. canonical events / mentions / gkg (`Silver.canonical_step`), key-scoped:
       K_Δ = keys(Δ)                              (events, mentions)
       K_Δ = { k : record_id(k) ∈ records(Δ) }    (gkg; the RECORD_ID_REUSED closure)
   occurrences, payload-hash variants and the first occurrence per key come from the thin index; the chosen row's
   payload from Δ or the key's existing canonical row; then MERGE on `business_key` (update only rows that differ,
   insert new keys). Keys outside K_Δ have unchanged observations, so their canonical rows are unchanged
   [data flow §4.1, P]. The full `canonical_sql` over Bronze-derived rows stays the independent oracle.
4. Q*: the old and new `floor15(observed_at)` of every canonical row inserted or changed, plus, for events whose
   DISPUTED status flips, the quarters of their canonical mentions (ADR-007 rule (c) and the mention filter).

Every Iceberg commit carries the operation/step/input snapshot properties of `storage.spark.execute`, so a retried
batch skips committed steps (`Silver._step`). Q* is persisted in the operation record *before* the step that changes
the canonical table, so a retry after that commit still reports the batch's real Q*.

Not implemented here (reported, not assumed): locator partitioning (§4.2; tables keep `days(observed_at)`), and the
measurement of physical scan/rewrite amplification.
"""
from storage.bprime_tables import initialize_silver
from storage.control import now
from storage.manifests import identity
from storage.silver import DATASETS, Silver
from storage.spark import table_identity
# Session time zone is UTC (storage.spark); the result is an ISO-8601 UTC string, never a Python local datetime.
QUARTER = ("date_format(timestamp_seconds(CAST(floor(unix_timestamp({c}) / 900) AS BIGINT) * 900), "
           "\"yyyy-MM-dd'T'HH:mm:ss'+00:00'\")")


class IncrementalSilver(Silver):
    """Single writer of one B′ Silver namespace; the caller holds canonical ownership and the stream lock."""

    def initialize(self):
        initialize_silver(self.spark, self.prefix)
        self.require_thin()

    def receipts(self):
        return {n: table_identity(self.spark, self.prefix + '.' + n) for n in ('observations', 'quarantine', *DATASETS)}

    def operation(self, stream_id, plan):
        """Get or create the batch's durable operation record; its `planned_at` is the batch's ingestion clock."""
        operation = identity('bprime-silver-v1', stream_id, self.settings.namespace, plan)
        record = self.control.get('operations', operation)
        if record is None:
            self.initialize()
            record = {'id': operation, 'kind': 'bprime-silver', 'stream_id': stream_id, 'plan': plan,
                      'batch_id': None, 'namespace': self.settings.namespace, 'state': 'PENDING',
                      'input_digest': identity('bprime-silver-input-v1', stream_id, plan, self.settings.namespace),
                      'planned_at': now(), 'receipts': {}, 'qstar': {}, 'created_at': now(),
                      'base_snapshots': self.receipts()}
            self.control.put('operations', operation, record)
        elif record['plan'] != plan:
            raise ValueError('Operation identity reused with a different batch plan')
        return record

    def apply_batch(self, record, incoming, *, fault=lambda point: None):
        operation = record['id']
        if record['state'] == 'COMPLETE':
            return record
        incoming = self.deduplicate(incoming).persist()
        try:
            self.require_thin()
            versions = self.versions(incoming)
            self.reject_persisted_conflicts(incoming, versions)
            incoming.createOrReplaceTempView('bp_incoming')
            counts = {r['rejection_reason'] or 'ACCEPTED': r['count']
                      for r in incoming.groupBy('rejection_reason').count().collect()}
            self.observe(operation, 'bp_incoming', versions, fault, after=lambda name: fault('COMMITTED_' + name.upper()))
            touched = {}
            for name in DATASETS:
                touched[name] = self.canonical_step(
                    operation, name, incoming, versions, fault, after=lambda n: fault('COMMITTED_' + n.upper()),
                    before_merge=lambda desired, current, n=name: self._record_qstar(operation, n, desired, current))
            record = self.control.get('operations', operation)
            record['appended'], record['table_rows'] = self._commit_stats(record)
            qstar = sorted(set().union(*(set(v) for v in record['qstar'].values())) | set(self._rule_c(record)))
            record.update(state='COMPLETE', counts=counts, touched_keys=touched, changed_quarters=qstar,
                          bronze_rows=dict(self.retrieved), completed_at=now())
            self.control.put('operations', operation, record)
            return record
        except BaseException as exc:
            record = self.control.get('operations', operation)
            if record['state'] not in ('UNRESOLVED', 'COMPLETE'):
                record.update(state='FAILED', error=type(exc).__name__, failed_at=now())
                self.control.put('operations', operation, record)
            raise
        finally:
            self.spark.catalog.dropTempView('bp_incoming')
            incoming.unpersist()

    def _record_qstar(self, operation, name, desired, current):
        """Persist the dataset's Q* contribution before its MERGE (once: a retry after the commit keeps it)."""
        record = self.control.get('operations', operation)
        if name not in record['qstar'] and not record['receipts'].get(name):
            record['qstar'][name], record.setdefault('flipped_events', {})[name] = self._changed(desired, current, name)
            self.control.put('operations', operation, record)

    def _changed(self, desired, current, name):
        """Q* contribution of one dataset, and (events) the ids whose DISPUTED status flips. `desired` and `current`
        are the narrow canonical rows of K (key, chosen row id, status, occurrences, flags, observed_at, event_id):
        a canonical row's payload is fixed by its row id, so they detect every inserted or changed row."""
        from pyspark.sql import functions as F
        new_rows = desired.exceptAll(current)          # inserted or changed canonical rows (new state)
        old_rows = current.join(new_rows.select('business_key'), 'business_key', 'left_semi')
        quarters = set()
        for frame in (new_rows, old_rows):
            quarters |= {r[0] for r in frame.select(F.expr(QUARTER.format(c='observed_at'))).distinct().collect()
                         if r[0] is not None}
        flipped = []
        if name == 'events':
            before = current.select('business_key', (F.col('status') == 'DISPUTED').alias('was'))
            after = desired.select('business_key', 'event_id', (F.col('status') == 'DISPUTED').alias('now'))
            flipped = sorted(r.event_id for r in after.join(before, 'business_key', 'left')
                             .filter(F.coalesce('was', F.lit(False)) != F.col('now')).select('event_id').collect())
        return sorted(quarters), flipped

    def _commit_stats(self, record):
        """Rows appended by this batch's own commits, and table size after them, from Iceberg snapshot summaries."""
        appended, rows = {}, {}
        for name, receipt in record['receipts'].items():
            sid = receipt.get('snapshot_id')
            summary = {} if sid is None else self.spark.sql(
                f'SELECT summary FROM {self.prefix}.{name}.snapshots WHERE snapshot_id={sid}').first()['summary']
            own = sid is not None and not receipt.get('no_change')
            appended[name] = int(summary.get('added-records', 0)) if own else 0
            rows[name] = {'records': int(summary.get('total-records', 0)),
                          'position_deletes': int(summary.get('total-position-deletes', 0))}
        return appended, rows

    def _rule_c(self, record):
        """Quarters of canonical mentions of events whose DISPUTED status flipped in this batch."""
        from pyspark.sql import functions as F
        flipped = sorted({e for ids in record.get('flipped_events', {}).values() for e in ids})
        if not flipped:
            return []
        rows = (self.spark.table(self.prefix + '.mentions').filter(F.col('event_id').isin(flipped))
                .select(F.expr(QUARTER.format(c='observed_at'))).distinct().collect())
        return [r[0] for r in rows if r[0] is not None]

