"""B′ M6 historical bootstrap: Bronze → Silver → Gold for [start, W), then a completion record (data flow §6).

One code path for any bounded range (a two-day integration range or the 28-day bootstrap); only the spec differs.

Stages (durable record `heads['bootstrap:<id>']`, re-run with the same spec to resume after any failure):

1. PREPARED   inventory: the frozen `Coverage` selection must cover exactly [start, W) for every dataset and feed, and
              every expected source must be terminal (REGISTERED/EMPTY bound to one registered version, or MISSING /
              REJECTED with recorded evidence). EXPECTED or UNAVAILABLE sources block the bootstrap (fail closed).
              The bound versions are frozen into an immutable batch manifest (`Bronze.freeze`: versions, code revision,
              artifact digest, selection revision).
2. SILVER     `Silver.ingest` of that batch into a fresh Silver namespace: Bronze archives read directly (A4, never
              Kafka), `normalize`, full `canonical_sql`, receipted Iceberg commits. Tables are created first with the
              B′ (merge-on-read) properties so the namespace can later continue under the incremental writer.
3. GOLD       the first (bulk) publication of the Gold core (`storage.gold_core.GoldCore`) into a fresh namespace:
              Q* = every quarter of [start, W), clock W, every quarter end in (start, W]; 8 receipted tables (occ,
              cells_distinct, cells_event_counts, cells_event_coords, evidence, windows, baselines, bursts), a
              `gdelt-gold-core-v1` manifest and the namespace head. Persistence mode `gold_mode`: `lean` by default
              (ADR-009 O1, 2026-12-13), `full` for an audit run. Output cadence `gold_cadence`: `natural` by default
              (ADR-012), `full` on request; the quarter tables are stored for every quarter either way.
4. VALIDATED  Always: Silver accounting per source version, key uniqueness, the Gold head = this publication and every
              table unchanged since its manifest snapshot. If `reconcile_oracle` (default true): reconciliation of the
              published Gold against the independent oracle `Gold.compute` (same Silver snapshot, same coverage) at the
              spec's oracle ends and the produced cadence, plus the exploded evidence drill-down (window computation
              G9); false records the oracle check as skipped.
5. COMPLETE   written in one PostgreSQL transaction, only after every check passed; optionally with the slot-ledger
              rows `HISTORICAL_COMMITTED` / `MISSING` for every source below W (data flow §6.1).

Nothing here publishes to serving or starts streaming. `require_complete` is the only accessor a later handoff may use.
"""
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import json
import os
import sys
import time

from storage.control import now
from storage.manifests import artifact, identity, serialize, sha256

SCHEMA_VERSION = 'bprime-bootstrap-v1'
BOUND = ('REGISTERED', 'EMPTY')
UNBOUND_TERMINAL = ('MISSING', 'REJECTED')
SPEC_KEYS = ('bootstrap_id', 'selection_id', 'start', 'watermark', 'silver_namespace', 'gold_namespace')
# storage.gold_core.ORDER (kept literal: this module is imported without Spark).
GOLD_TABLES = ('occ', 'cells_distinct', 'cells_event_counts', 'cells_event_coords', 'evidence', 'windows', 'baselines', 'bursts')
GOLD_MODES = ('lean', 'full')
GOLD_CADENCES = ('natural', 'full')


class NotReady(RuntimeError):
    """The inventory is not terminal; nothing was written."""


class ValidationFailed(RuntimeError):
    """A completed computation failed a bootstrap check; the record stays non-COMPLETE."""


def utc(value):
    value = value if isinstance(value, datetime) else datetime.fromisoformat(value.replace('Z', '+00:00'))
    if value.tzinfo is None:
        raise ValueError('Explicit UTC offset required')
    return value.astimezone(timezone.utc)


def ends_for(start, watermark):
    """Every quarter end E with start < E <= W: each endpoint whose window lies inside the bootstrap range's history."""
    start, watermark = utc(start), utc(watermark)
    if start >= watermark or start.minute % 15 or watermark.minute % 15 or start.second or watermark.second:
        raise ValueError('Bootstrap range must be increasing UTC quarter hours')
    count = int((watermark - start) / timedelta(minutes=15))
    return [start + timedelta(minutes=15 * k) for k in range(1, count + 1)]


def validate_spec(spec):
    missing = [k for k in SPEC_KEYS if not spec.get(k)]
    if missing or spec.get('schema', SCHEMA_VERSION) != SCHEMA_VERSION:
        raise ValueError(f'Invalid bootstrap spec; missing {missing}')
    if spec['silver_namespace'] == spec['gold_namespace']:
        raise ValueError('Silver and Gold namespaces must differ')
    ends_for(spec['start'], spec['watermark'])
    from storage.gold import output_contract_value, quality_policy_value
    quality_policy_value(spec.get('quality_policy', 'm05-v2'))
    output_contract_value(spec.get('output_contract', 'm05-v3'))
    if spec.get('gold_mode', 'lean') not in GOLD_MODES:
        raise ValueError('gold_mode: lean or full')
    if not isinstance(spec.get('reconcile_oracle', True), bool):
        raise ValueError('reconcile_oracle: true or false')
    if spec.get('gold_cadence', 'natural') not in GOLD_CADENCES:
        raise ValueError('gold_cadence: natural or full')
    if not isinstance(spec.get('gold_files_per_day', 1), int) or spec.get('gold_files_per_day', 1) < 1:
        raise ValueError('gold_files_per_day: a positive integer')
    oracle = spec.get('oracle_ends', 'watermark')
    if oracle not in ('all', 'watermark') and not isinstance(oracle, list):
        raise ValueError("oracle_ends: 'all', 'watermark' or a list of ISO ends")
    return {'schema': SCHEMA_VERSION, 'quality_policy': 'm05-v2', 'output_contract': 'm05-v3',
            'oracle_ends': 'watermark', 'partitions': None, 'ledger_id': None, 'gold_mode': 'lean',
            'gold_files_per_day': 1, 'gold_cadence': 'natural', 'reconcile_oracle': True, **spec}


def require_complete(control, bootstrap_id):
    """The only accessor for a handoff: a bootstrap that is not COMPLETE is never usable."""
    record = control.get('heads', 'bootstrap:' + bootstrap_id)
    if not record or record.get('state') != 'COMPLETE':
        raise RuntimeError('Bootstrap is not COMPLETE; its outputs must not be activated or handed off')
    return record


def inventory(control, bronze, spec):
    """Terminal, range-exact selection → (bound versions, dispositions, snapshot revision). Raises NotReady."""
    from storage.coverage import Coverage
    from ingestion.downloader.sources import DATASETS, FEEDS
    snapshot = Coverage(control).snapshot(spec['selection_id'])
    bound = snapshot['selection']['bound']
    if (utc(bound['start']), utc(bound['end'])) != (utc(spec['start']), utc(spec['watermark'])):
        raise NotReady('Selection range differs from the bootstrap range [start, W)')
    if sorted(bound['datasets']) != sorted(DATASETS) or sorted(bound['feeds']) != sorted(FEEDS):
        raise NotReady('Selection must cover every dataset and feed')
    counts, blocking, versions, files, slots = {}, [], [], set(), []
    for row in snapshot['slots']:
        state = row['acquisition']
        counts[state] = counts.get(state, 0) + 1
        source = row['source']
        slots.append({'dataset': source['dataset'], 'feed': source['feed'], 'slot': source['slot'], 'state': state,
                      'version': (row.get('binding') or {}).get('source_version'), 'evidence': row.get('evidence')})
        if state in BOUND:
            binding = row.get('binding')
            if not binding:
                blocking.append(f"{source['dataset']}/{source['feed']}/{source['slot']}: {state} without binding")
                continue
            if binding['file_id'] in files:
                blocking.append(f"duplicate file binding {binding['file_id']}")
            files.add(binding['file_id'])
            versions.append(binding['source_version'])
        elif state not in UNBOUND_TERMINAL:
            blocking.append(f"{source['dataset']}/{source['feed']}/{source['slot']}: {state}")
    if blocking:
        raise NotReady(f'{len(blocking)} expected sources are not terminal: {blocking[:20]}')
    for version in versions:
        bronze.registered(version)   # unresolved duplicate versions or a manifest mismatch fail closed here
    return sorted(versions), slots, counts, snapshot['revision']


def coverage(control, selection_slots, versions, ends, as_of, frames, policy, training=True):
    """Gold coverage exactly as `Gold.run` derives it for a selection-pinned head, then the policy's reject rule.
    training: add the 28 daily training ends of every end (False when `ends` already lists them, as GoldCore asks)."""
    from storage.gold import WIDTHS, attribute_slot_quality, rejected_slots
    from storage.coverage import Coverage
    slots = {(r['source']['dataset'], r['source']['feed'], r['source']['slot']): r for r in selection_slots}
    versions = set(versions)
    rows = []
    for end in sorted({e - timedelta(days=k) for e in ends for k in range(29 if training else 1)}):
        for width in WIDTHS:
            for dataset in ('events', 'mentions', 'gkg'):
                missing, quality = 0, True
                for offset in range(width // 15):
                    stamp = (end - timedelta(minutes=width) + timedelta(minutes=15 * offset)).strftime('%Y%m%d%H%M%S')
                    for feed in ('main', 'translingual'):
                        row = slots.get((dataset, feed, stamp))
                        binding = row.get('binding') if row else None
                        present = bool(binding and row['acquisition'] in BOUND and binding['source_version'] in versions
                                       and utc(binding['registered_at']) <= as_of)
                        missing += int(not present)
                        quality &= bool(not row or row['quality_complete'])
                rows.append((end, width, dataset, missing, missing == 0, quality))
    if policy == 'm05-v1':
        # The archive path has no publisher parser-reject counts: parser rejects are quarantined rows here.
        if frames['quarantine'].limit(1).count():
            rows = [(e, w, d, m, s, False) for e, w, d, m, s, q in rows]
        return rows
    sources = control.rows('sources')
    rejected = {(r.file_version_id, r.dataset) for r in
                frames['quarantine'].select('file_version_id', 'dataset').distinct().toLocalIterator()}
    return attribute_slot_quality(rows, rejected_slots(sources, rejected))


# Oracle window rows whose arrays carry information the m05-v3 layout does not persist in the row itself (A14):
# anything other than A03 label / A04 event rows (served from evidence) with empty arrays, or A05 coordinate rows whose
# one-element evidence equals the dimension. Must be empty for the dropped arrays to lose nothing.
ARRAYS_NOT_REDUNDANT = ("NOT ((metric='A03' AND dimension_kind<>'total') OR (metric='A04' AND dimension_kind='event')) "
                        "AND NOT (size(sources)=0 AND (size(evidence)=0 OR (metric='A05' AND dimension_kind='coordinate' "
                        "AND evidence=array(dimension))))")


def masked(frame, name):
    """Comparison projection: generation dropped; the oracle's sources/evidence arrays dropped (m05-v3, A14:
    A03 label / A04 event drill-down is the evidence table, every other array is redundant, see
    ARRAYS_NOT_REDUNDANT)."""
    return frame.drop('generation_id', 'sources', 'evidence')


@contextmanager
def disk_checkpoints():
    """While the oracle runs: DataFrame.localCheckpoint() without an explicit level stores DISK_ONLY instead of Spark's
    memory-first default, so a large checkpointed partition is streamed from disk, never unrolled on the executor heap
    (cloud M6 attempt e: the oracle's own localCheckpoint ran out of heap). The oracle's code (storage.gold.Gold) is
    unchanged; only where its materialization is stored differs. Restored on exit."""
    from pyspark import StorageLevel
    from pyspark.sql.classic.dataframe import DataFrame
    original = DataFrame.localCheckpoint

    def on_disk(self, eager=True, storageLevel=None):
        return original(self, eager, storageLevel or StorageLevel.DISK_ONLY)
    DataFrame.localCheckpoint = on_disk
    try:
        yield
    finally:
        DataFrame.localCheckpoint = original


DRILL_KEY = ('window_end', 'width_minutes', 'metric', 'dimension_kind', 'dimension')


def evidence_drilldown(spark, evidence, oracle_windows, ends):
    """A03 label / A04 event drill-down (window computation G9) as exploded rows: for the oracle's by-reference rows
    at `ends` (already restricted to the produced cadence), the key set, the distinct (key, source_name) pairs and the
    distinct (key, document_identifier) pairs rebuilt from the evidence rows equal the oracle's, both ways. The
    oracle's arrays are sort_array(collect_set(...)): sorted distinct sets without nulls, so this is the array
    equality without building any array (the array form ran out of heap at two-day scale)."""
    from pyspark.sql import functions as F
    from storage import gold_cells as cells
    from storage.gold_assembly import BY_REFERENCE
    window = cells.requests(spark, ends)
    start = F.col('window_end') - F.make_interval(F.lit(0), F.lit(0), F.lit(0), F.lit(0), F.lit(0), F.col('width_minutes'), F.lit(0))
    rebuilt = (window.join(evidence, (evidence.q >= start) & (evidence.q < window.window_end))
               .select('window_end', 'width_minutes', F.when(F.col('family') == 'gkg_label', 'A03').otherwise('A04').alias('metric'),
                       F.col('kind').alias('dimension_kind'), F.col('label').alias('dimension'), 'source_name',
                       'document_identifier'))
    reference = oracle_windows.filter(BY_REFERENCE)
    # Restrict the rebuilt side to the (end, width) pairs the oracle frame covers (its cadence).
    rebuilt = rebuilt.join(reference.select('window_end', 'width_minutes').distinct(), ['window_end', 'width_minutes'], 'left_semi')
    key = list(DRILL_KEY)
    pairs = {'keys': (rebuilt.select(*key).distinct(), reference.select(*key).distinct()),
             'sources': (rebuilt.filter(F.col('source_name').isNotNull()).select(*key, F.col('source_name').alias('v')).distinct(),
                         reference.select(*key, F.explode('sources').alias('v')).distinct()),
             'documents': (rebuilt.filter(F.col('document_identifier').isNotNull())
                           .select(*key, F.col('document_identifier').alias('v')).distinct(),
                           reference.select(*key, F.explode('evidence').alias('v')).distinct())}
    result = {}
    for label, (a, b) in pairs.items():
        result[label] = {'rows': b.count(), 'only_rebuilt': a.exceptAll(b).count(), 'only_oracle': b.exceptAll(a).count()}
    result['pass'] = all(v['only_rebuilt'] == v['only_oracle'] == 0 for v in result.values())
    return result


class Bootstrap:
    def __init__(self, settings, bronze, spark, spec, *, writer=None, fault=lambda point: None):
        """bronze: canonical-role Bronze (Silver/Gold/records). writer: ingestion-role Bronze for the frozen batch
        (the existing role split: only ingestion writes `batches` and batch manifests); defaults to `bronze`."""
        self.spec = validate_spec(spec)
        self.settings, self.bronze, self.spark, self.fault = settings, bronze, spark, fault
        self.writer = writer or bronze
        self.c = bronze.control
        self.key = 'bootstrap:' + self.spec['bootstrap_id']
        self.timings = {}

    # -- record ----------------------------------------------------------------------------------------------------
    def record(self):
        record = self.c.get('heads', self.key)
        if record and record['spec'] != json.loads(serialize(self.spec)):
            raise ValueError('Bootstrap identity reused with a different spec')
        return record

    def save(self, record, **updates):
        record.update(updated_at=now(), **updates)
        self.c.put('heads', self.key, record)
        return record

    def timed(self, name, action):
        begun = time.monotonic()
        try:
            return action()
        finally:
            self.timings[name] = round(time.monotonic() - begun, 3)

    def run(self):
        record = self.record()
        if record and record['state'] == 'COMPLETE':
            return record
        if record and record.get('abandoned_operation'):
            raise RuntimeError('Bootstrap was abandoned (its Silver operation is retired); use a new bootstrap id')
        record = record or {'id': self.key, 'kind': 'bprime-bootstrap', 'spec': json.loads(serialize(self.spec)),
                            'state': 'RUNNING', 'stage': 'NEW', 'created_at': now(), 'attempts': []}
        record['attempts'].append({'started_at': now(), 'pid': os.getpid(), 'from_stage': record['stage']})
        self.save(record, state='RUNNING')
        try:
            if record['stage'] == 'NEW':
                record = self.timed('prepare', lambda: self.prepare(record))
            if record['stage'] == 'PREPARED':
                record = self.timed('bronze_to_silver', lambda: self.silver(record))
            if record['stage'] == 'SILVER':
                with self.c.owner('canonical'):   # single canonical writer, as Gold.run
                    record = self.timed('silver_to_gold', lambda: self.gold(record))
            if record['stage'] == 'GOLD':
                record = self.timed('validation', lambda: self.validate(record))
            if record['stage'] == 'VALIDATED':
                with self.c.owner('canonical'):
                    record = self.complete(record)
            record['attempts'][-1].update(result='COMPLETE', timings=self.timings, finished_at=now())
            return self.save(record)
        except BaseException as exc:
            latest = self.c.get('heads', self.key) or record
            latest['attempts'][-1].update(result=type(exc).__name__, error=str(exc)[:1000], timings=self.timings,
                                          finished_at=now())
            if latest['state'] != 'COMPLETE':
                latest['state'] = 'FAILED'
            self.save(latest)
            raise

    # -- 1. inventory and frozen batch -------------------------------------------------------------------------
    def prepare(self, record):
        spec = self.spec
        versions, slots, counts, revision = inventory(self.c, self.bronze, spec)
        if not versions:
            raise NotReady('No registered source version in the range')
        code_revision, digest = artifact()
        batch_id = 'bpb_' + identity('bprime-bootstrap-batch-v1', spec['bootstrap_id'], revision, versions)[:24]
        self.writer.freeze(batch_id, versions, code_revision, digest, spec['selection_id'])
        self.fault('FROZEN')
        ends = ends_for(spec['start'], spec['watermark'])
        plan = {'batch_id': batch_id, 'selection_revision': revision, 'dispositions': counts,
                'versions': len(versions), 'versions_sha256': sha256(serialize(versions)),
                'code_revision': code_revision, 'artifact_digest': digest, 'as_of': now(),
                'range': {'start': utc(spec['start']).isoformat(), 'watermark': utc(spec['watermark']).isoformat(),
                          'slots': int((utc(spec['watermark']) - utc(spec['start'])) / timedelta(minutes=15))},
                'ends': {'count': len(ends), 'first': ends[0].isoformat(), 'last': ends[-1].isoformat()},
                'unbound': [s for s in slots if s['state'] in UNBOUND_TERMINAL]}
        return self.save(record, stage='PREPARED', plan=plan)

    # -- 2. Silver -------------------------------------------------------------------------------------------------
    def silver(self, record):
        from dataclasses import replace
        from storage.silver import Silver
        from storage.bprime_tables import initialize_silver
        settings = replace(self.settings, namespace=self.spec['silver_namespace'])
        batch_id = record['plan']['batch_id']
        operation = identity('silver-operation-v1', batch_id, settings.namespace)
        if not self.c.get('operations', operation):
            self._require_fresh(settings.namespace)
        initialize_silver(self.spark, 'lake.' + settings.namespace)
        result = Silver(settings, self.bronze, self.spark).ingest(
            batch_id, fault=lambda point: self.fault('SILVER:' + point), partitions=self.spec['partitions'])
        head = self.c.get('heads', settings.namespace)
        if result['state'] != 'COMPLETE' or not head or head['operation_id'] != result['id']:
            raise RuntimeError('Silver operation did not produce the namespace head')
        self.fault('SILVER_COMMITTED')
        silver = {'operation': result['id'], 'snapshot_vector': head['snapshot_vector'], 'counts': head['counts'],
                  'canonical_counts': head['canonical_counts']}
        return self.save(record, stage='SILVER', silver=silver)

    def _require_fresh(self, namespace, generation=None):
        """Isolation: a bootstrap never writes into a namespace holding rows it did not write. With `generation`,
        a non-empty table is accepted only if this generation's receipted commit is on its lineage."""
        from storage.spark import committed_step
        tables = [r.tableName for r in self.spark.sql(f'SHOW TABLES IN lake.{namespace}').collect()] \
            if self._namespace_exists(namespace) else []
        for table in tables:
            name = f'lake.{namespace}.{table}'
            if self.spark.table(name).limit(1).count() and not (
                    generation and committed_step(self.spark, name, generation, table, generation)):
                raise RuntimeError(f'Namespace {namespace} holds foreign rows in {table}; a bootstrap needs a fresh namespace')

    def _namespace_exists(self, namespace):
        return any(r[0] == namespace for r in self.spark.sql('SHOW NAMESPACES IN lake').collect())

    def frames(self, record):
        from dataclasses import replace
        from storage.silver import Silver
        settings = replace(self.settings, namespace=self.spec['silver_namespace'])
        head, frames = Silver(settings, self.bronze, self.spark).read_head()
        if head['operation_id'] != record['silver']['operation'] or head['snapshot_vector'] != record['silver']['snapshot_vector']:
            raise RuntimeError('Silver head changed since the Silver stage; the bootstrap input is no longer pinned')
        return frames

    def generation(self, record):
        spec = self.spec
        return identity('bprime-bootstrap-gold-v1', spec['bootstrap_id'], record['plan']['batch_id'],
                        record['silver']['operation'], spec['quality_policy'], spec['output_contract'])

    # -- 3. Gold -----------------------------------------------------------------------------------------------------
    def core(self):
        from storage.gold_core import GoldCore
        return GoldCore(self.spark, self.c, self.bronze.objects, namespace=self.spec['gold_namespace'],
                        manifest_root=self.settings.warehouse, files_per_day=self.spec['gold_files_per_day'],
                        mode=self.spec['gold_mode'], cadence=self.spec['gold_cadence'],
                        fault=lambda point: self.fault('GOLD:' + point))

    def gold(self, record):
        from storage.gold_core import SilverSnapshot
        spec = self.spec
        frames = self.frames(record)
        ends, generation = ends_for(spec['start'], spec['watermark']), self.generation(record)
        core = self.core()
        gold = record.get('gold')
        if gold is None:
            # Isolation: the first attempt needs a fresh namespace (no head, no rows); later attempts resume the
            # Gold core publication they started (same plan, same publication id).
            if core.head():
                raise RuntimeError(f"Gold namespace {spec['gold_namespace']} already has a published head")
            self._require_fresh(spec['gold_namespace'])
            gold = {'generation': generation, 'mode': spec['gold_mode'], 'started_at': now()}
            record = self.save(record, gold=gold)
        elif gold['generation'] != generation:
            raise RuntimeError('Gold generation identity changed between attempts')
        silver = SilverSnapshot({'namespace': spec['silver_namespace'], 'operation': record['silver']['operation'],
                                 'snapshot_vector': record['silver']['snapshot_vector']}, frames)
        batch = self.c.get('batches', record['plan']['batch_id'])
        selection = self._selection(record)
        as_of = utc(record['plan']['as_of'])
        result = core.run(silver, [e - timedelta(minutes=15) for e in ends], clock=utc(spec['watermark']),
                          start=utc(spec['start']),
                          coverage=lambda all_ends: coverage(self.c, selection, batch['bound']['versions'], all_ends,
                                                             as_of, frames, spec['quality_policy'], training=False))
        if result.get('generation_state') != 'ACCEPTED':
            raise RuntimeError(f"Gold core publication not accepted: {result.get('generation_state')} "
                               f"{result.get('rejection_reason', '')}")
        manifest = core.manifest(result['manifest_ref'])
        gold.update(publication=result['id'], manifest_ref=result['manifest_ref'],
                    hash_policy_version=manifest['hash_policy_version'], persistence_mode=manifest['persistence_mode'],
                    receipts={n: {k: manifest['tables'][n][k] for k in ('table_identifier', 'table_uuid', 'snapshot_id',
                                                                        'row_count', 'content_hash')}
                              for n in GOLD_TABLES})
        return self.save(record, stage='GOLD', gold=gold)

    def _selection(self, record):
        from storage.coverage import Coverage
        snapshot = Coverage(self.c).snapshot(self.spec['selection_id'])
        if snapshot['revision'] != record['plan']['selection_revision']:
            raise RuntimeError('Selection changed after the batch was frozen')
        return snapshot['slots']

    def _in_lineage(self, table, receipt):
        from storage.spark import table_identity
        if table_identity(self.spark, table)['table_uuid'] != receipt['table_uuid']:
            raise RuntimeError('Gold table identity changed since its receipt')
        if receipt['snapshot_id'] is None:
            return True
        ancestors = {r[0] for r in self.spark.sql(f'SELECT snapshot_id FROM {table}.history WHERE is_current_ancestor=true').collect()}
        return receipt['snapshot_id'] in ancestors

    # -- 4. validation --------------------------------------------------------------------------------------------------
    def validate(self, record):
        from pyspark.sql import functions as F
        frames = self.frames(record)
        checks = {}
        batch = self.c.get('batches', record['plan']['batch_id'])
        manifests = {v: self.bronze.registered(v) for v in batch['bound']['versions']}
        rows = (frames['observations'].select('file_version_id', 'row_number')
                .unionByName(frames['quarantine'].select('file_version_id', 'row_number')))
        per = {r.file_version_id: r for r in rows.groupBy('file_version_id').agg(
            F.count('*').alias('n'), F.countDistinct('row_number').alias('d'),
            F.min('row_number').alias('lo'), F.max('row_number').alias('hi')).collect()}
        bad = []
        for v, m in manifests.items():
            r = per.get(v)
            if m['valid_empty']:
                if r is not None:
                    bad.append(v)
            elif r is None or not (r.n == r.d == r.hi and r.lo == 1):
                bad.append(v)
        foreign = sorted(set(per) - set(manifests))
        checks['silver_accounting'] = {'pass': not bad and not foreign, 'versions': len(manifests),
                                       'rows': sum(r.n for r in per.values()), 'bad_versions': bad[:20],
                                       'foreign_versions': foreign[:20],
                                       'rule': 'per version: rows = distinct row numbers = max row number, min 1'}
        dup = {n: frames[n].groupBy('business_key').count().filter('count>1').count() for n in ('events', 'mentions', 'gkg')}
        checks['canonical_keys_unique'] = {'pass': not any(dup.values()), 'duplicates': dup}
        prefix = 'lake.' + self.spec['gold_namespace']
        from storage.spark import table_identity
        lineage = {n: self._in_lineage(f'{prefix}.{n}', r) for n, r in record['gold']['receipts'].items()}
        head = self.core().head() or {}
        checks['gold_receipts'] = {'pass': all(lineage.values()) and set(lineage) == set(GOLD_TABLES)
                                   and head.get('publication_id') == record['gold']['publication']
                                   and head.get('manifest_ref') == record['gold']['manifest_ref'],
                                   'tables': lineage, 'head_publication': head.get('publication_id')}
        # The handoff reads current tables: nothing may have been written after a receipt.
        later = {n: table_identity(self.spark, f'{prefix}.{n}')['snapshot_id'] for n, r in record['gold']['receipts'].items()
                 if r['snapshot_id'] is not None and table_identity(self.spark, f'{prefix}.{n}')['snapshot_id'] != r['snapshot_id']}
        checks['gold_unchanged_since_receipt'] = {'pass': not later, 'changed_tables': sorted(later)}
        # Integrity checks above always run. The oracle comparison (Gold.compute at the oracle ends) is the expensive
        # differential check (ADR-009 Decision 2: such checks may move to qualification runs); spec `reconcile_oracle`
        # false records it as skipped, never as passed.
        if self.spec['reconcile_oracle']:
            checks['oracle'] = self.reconcile(record, frames)
        else:
            skipped = {'skipped': True, 'reason': 'spec reconcile_oracle = false'}
        failed = [k for k, v in checks.items() if not v['pass']]
        record = self.save(record, validation={'checks': checks, 'at': now(), 'failed': failed,
                                               'oracle_reconciled': self.spec['reconcile_oracle'],
                                               **({} if self.spec['reconcile_oracle'] else {'oracle': skipped})})
        if failed:
            raise ValidationFailed(f'Bootstrap validation failed: {failed}')
        self.fault('VALIDATED')
        return self.save(record, stage='VALIDATED')

    def reconcile(self, record, frames):
        """G3–G5, G9 at the oracle ends: persisted Gold == Gold.compute over the same Silver and coverage, at the
        windows the bootstrap produces (`gold_cadence`). The oracle (unchanged) runs under `disk_checkpoints`; its
        outputs are cached DISK_ONLY; the drill-down is compared as exploded rows (`evidence_drilldown`)."""
        from pyspark import StorageLevel
        from pyspark.sql import functions as F
        from processing.comparison import B_PRIME_ATOL, B_PRIME_RTOL, compare_all
        from storage.gold import Gold
        from storage.gold_assembly import cadence_filter
        spec = self.spec
        ends = ends_for(spec['start'], spec['watermark'])
        wanted = spec['oracle_ends']
        sample = (ends if wanted == 'all' else [ends[-1]] if wanted == 'watermark' else sorted({utc(e) for e in wanted}))
        if not set(sample) <= set(ends):
            raise ValueError('Oracle ends must lie in the bootstrap range')
        batch = self.c.get('batches', record['plan']['batch_id'])
        as_of = utc(record['plan']['as_of'])
        rows = coverage(self.c, self._selection(record), batch['bound']['versions'], sample, as_of, frames,
                        spec['quality_policy'])
        manifest, published = self.core().read()
        if manifest['publication_id'] != record['gold']['publication']:
            raise RuntimeError('The Gold head is not the bootstrap publication')
        engine = object.__new__(Gold)
        engine.spark = self.spark
        held = []
        try:
            with disk_checkpoints():
                oracle = engine.compute(frames, sample, as_of, self.generation(record), rows,
                                        spec['quality_policy'], spec['output_contract'])
                oracle = {n: cadence_filter(f, spec['gold_cadence']).persist(StorageLevel.DISK_ONLY) for n, f in oracle.items()}
                held += list(oracle.values())
                result = {'ends': len(sample), 'cadence': spec['gold_cadence'], 'tables': {}}
                for name in ('windows', 'baselines', 'bursts'):
                    o = masked(oracle[name], name)
                    c = masked(published[name], name).filter(F.col('window_end').isin(sample)).select(*o.columns)
                    exact = (c.exceptAll(o).count(), o.exceptAll(c).count())
                    item = {'rows': c.count(), 'oracle_rows': o.count(), 'only_bootstrap': exact[0], 'only_oracle': exact[1]}
                    if exact != (0, 0):
                        tolerant = compare_all(c, o, atol=B_PRIME_ATOL, rtol=B_PRIME_RTOL)
                        item['b_prime_tolerance'] = {k: tolerant[k] for k in ('result', 'mismatch_count')}
                    item['pass'] = exact == (0, 0) or item['b_prime_tolerance']['result'] == 'PASS'
                    result['tables'][name] = item
                result['widths'] = sorted(r[0] for r in oracle['windows'].select('width_minutes').distinct().collect())
                result['evidence'] = evidence_drilldown(self.spark, published['evidence'], oracle['windows'], sample)
                unexplained = oracle['windows'].filter(ARRAYS_NOT_REDUNDANT).count()
                result['dropped_arrays'] = {'pass': unexplained == 0, 'rows_not_redundant': unexplained}
                result['quality_complete'] = {str(r[0]): r[1] for r in oracle['windows'].groupBy('quality_complete').count().collect()}
        finally:
            for frame in held:
                frame.unpersist()
        result['pass'] = (all(t['pass'] for t in result['tables'].values()) and result['evidence']['pass']
                          and result['dropped_arrays']['pass'])
        return result

    # -- 5. completion ------------------------------------------------------------------------------------------------
    def complete(self, record):
        self.fault('BEFORE_COMPLETE')
        spec = self.spec
        with self.c.transaction():
            current = self.c.get('heads', self.key)
            head = self.c.get('heads', spec['silver_namespace'])
            if (current['stage'] != 'VALIDATED' or not head or head['operation_id'] != record['silver']['operation']
                    or head['snapshot_vector'] != record['silver']['snapshot_vector']):
                raise RuntimeError('Bootstrap inputs changed after validation; completion refused')
            if spec['ledger_id']:
                record['ledger'] = self._ledger(record)
            record.update(state='COMPLETE', stage='COMPLETE', completed_at=now())
            self.c.put('heads', self.key, record)
        self.fault('COMPLETED')
        return record

    def _ledger(self, record):
        """Data flow §6.1 'committed through W': every expected source below W HISTORICAL_COMMITTED or MISSING."""
        from storage.coverage import Coverage
        from ingestion.downloader.sources import Source
        snapshot = Coverage(self.c).snapshot(self.spec['selection_id'])
        written = {'HISTORICAL_COMMITTED': 0, 'MISSING': 0}
        evidence = {'bootstrap_id': self.spec['bootstrap_id'], 'batch_id': record['plan']['batch_id'],
                    'silver_operation': record['silver']['operation'], 'gold_generation': record['gold']['generation']}
        for row in snapshot['slots']:
            source = Source(**row['source'])
            binding = row.get('binding') if row['acquisition'] in BOUND else None
            state = 'HISTORICAL_COMMITTED' if binding else 'MISSING'
            self.c.connection.execute(
                '''INSERT INTO m04.slot_ledger(ledger_id,file_id,dataset,feed,slot,file_version_id,state,acquisition,consumed,history)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s::jsonb,%s::jsonb) ON CONFLICT DO NOTHING''',
                (self.spec['ledger_id'], source.file_id, source.dataset, source.feed, source.slot,
                 binding['source_version'] if binding else None, state,
                 json.dumps({'object_uri': binding['object_uri'], 'sha256': binding['sha256']} if binding else None),
                 json.dumps(evidence) if binding else None,
                 json.dumps([{'state': state, 'bootstrap': self.spec['bootstrap_id'],
                              **({} if binding else {'disposition': row['acquisition']})}])))
            existing = self.c.connection.execute(
                'SELECT state, file_version_id FROM m04.slot_ledger WHERE ledger_id=%s AND dataset=%s AND feed=%s AND slot=%s',
                (self.spec['ledger_id'], source.dataset, source.feed, source.slot)).fetchone()
            if (existing['state'], existing['file_version_id']) != (state, binding['source_version'] if binding else None):
                raise RuntimeError(f'Ledger already records {source.key} differently; handoff state conflicts')
            written[state] += 1
        return written


def run_cli(spec_path, *, fault_spec=None, ivy=None):
    from dataclasses import replace
    from storage.bronze.remote import Bronze
    from storage.config import Settings
    from storage.control import Control
    from storage.objects import Objects
    from storage.spark import session
    spec = json.loads(open(spec_path).read())
    # STAGE or STAGE:kill; stage names may themselves contain ':' (e.g. SILVER:COMMITTED:observations).
    stage, mode = ((fault_spec[:-5], 'kill') if (fault_spec or '').endswith(':kill') else (fault_spec or '', 'raise'))

    def fault(point):
        if point == stage:
            if mode == 'kill':
                os._exit(137)
            raise InterruptedError('Injected bootstrap failure at ' + point)
    settings = Settings.environment('CANONICAL')
    ingestion = Settings.environment('INGESTION')
    begun = time.monotonic()
    options = {'spark.ui.enabled': 'false', 'spark.sql.catalog.lake.cache-enabled': 'false',
               'spark.driver.memory': os.environ.get('BPRIME_DRIVER_MEMORY', '2g'),
               'spark.sql.shuffle.partitions': os.environ.get('BPRIME_SHUFFLE_PARTITIONS', '8')}
    if ivy:
        from pathlib import Path
        options['spark.jars.ivy'] = str(Path(ivy).resolve())
    if os.environ.get('BPRIME_EVENT_LOG'):   # stage metrics (shuffle, spill, input) for measurement runs
        options.update({'spark.eventLog.enabled': 'true', 'spark.eventLog.dir': os.environ['BPRIME_EVENT_LOG']})
    spark = session(settings, options=options)
    startup = time.monotonic() - begun
    control = Control(settings.control_dsn)
    writer_control = Control(ingestion.control_dsn)
    try:
        bootstrap = Bootstrap(settings, Bronze(settings, Objects(settings, role='OWNER'), control), spark, spec,
                              writer=Bronze(ingestion, Objects(ingestion, role='BRONZE'), writer_control), fault=fault)
        bootstrap.timings['spark_startup'] = round(startup, 3)
        record = bootstrap.run()
        print(json.dumps({'state': record['state'], 'stage': record['stage'], 'timings': bootstrap.timings}))
        return 0
    finally:
        control.close()
        writer_control.close()
        spark.stop()


if __name__ == '__main__':
    import argparse
    parser = argparse.ArgumentParser(description='B′ M6 historical bootstrap (one bounded range)')
    parser.add_argument('spec')
    parser.add_argument('--fault')
    parser.add_argument('--ivy')
    a = parser.parse_args()
    sys.exit(run_cli(a.spec, fault_spec=a.fault, ivy=a.ivy))
