"""Canonical Iceberg ingestion and isolated historical rebuild from remote Bronze.

Silver layout (ADR-010, storage/docs/data-contracts.md "Silver tables"):
- `observations`: thin identity/provenance index, one row per accepted source occurrence (`OBSERVATION_SCHEMA`). It holds
  no source payload: the original evidence is the immutable Bronze archive addressed by (`file_version_id`,
  `row_number`); `payload_hash` is the normal-path payload fingerprint.
- `quarantine`: complete normalized rejected rows (`SCHEMA`), with raw bytes where the archive path has them.
- `events` / `mentions` / `gkg`: canonical rows (`CANONICAL_SCHEMA`), built key-scoped from the batch's full rows and the
  existing canonical rows (`Silver._canonical`); Bronze is read only to verify a new DISPUTED key or to recover a
  chosen row that neither source holds.
"""
from datetime import datetime
from dataclasses import replace
import json

from storage.control import FINISHED, now, canonical
from storage.manifests import artifact, identity
from storage.normalize import normalize, POLICY
from storage.spark import execute, table_identity, committed_step

# Normalized row in flight (archive or Kafka input) and the `quarantine` table.
SCHEMA = '''row_id STRING, dataset STRING, feed STRING, file_id STRING, file_version_id STRING,
source_uri STRING, source_sha256 STRING, member STRING, row_number BIGINT, parser_version STRING,
policy_version STRING, ingested_at TIMESTAMP, business_key STRING,
payload_hash STRING, observed_at TIMESTAMP, occurred_on DATE, event_id BIGINT, gkg_record_id STRING,
collection_id INT, document_identifier STRING, source_name STRING, event_code STRING,
event_base_code STRING, event_root_code STRING, action_country STRING, action_latitude DOUBLE,
action_longitude DOUBLE, themes ARRAY<STRING>, persons ARRAY<STRING>, organizations ARRAY<STRING>,
source_fields ARRAY<STRING>, quality_flags ARRAY<STRING>, rejection_reason STRING, raw_b64 STRING'''
# Thin observation index (ADR-010): identity, provenance locator, canonical-choice order, payload fingerprint.
OBSERVATION_COLUMNS = ('row_id', 'dataset', 'feed', 'file_version_id', 'row_number', 'observed_at', 'business_key',
                       'payload_hash', 'gkg_record_id', 'ingested_at')
OBSERVATION_SCHEMA = '''row_id STRING, dataset STRING, feed STRING, file_version_id STRING, row_number BIGINT,
observed_at TIMESTAMP, business_key STRING, payload_hash STRING, gkg_record_id STRING, ingested_at TIMESTAMP'''
# Canonical rows: the normalized row without raw bytes (never present on accepted rows), plus status and occurrences.
CANONICAL_SCHEMA = SCHEMA.replace(', raw_b64 STRING', '') + ', status STRING, source_occurrences BIGINT'
DATASETS = ('events', 'mentions', 'gkg')
IMMUTABLE_EXCLUDED = ('ingested_at', 'raw_b64')   # operational clock; raw bytes are absent on the transport path
REUSED = 'RECORD_ID_REUSED'
# Archive-reader tasks are bin-packed by compressed size so no task (and no partition of the cached input) grows
# with the batch: cloud attempt d (2026-12-13) read 2.73 GB in 16 tasks; the cached ~1 GB partitions were evicted
# and re-unrolled onto a 3 GiB executor heap (OutOfMemoryError). An archive larger than the target is one task.
READ_TASK_BYTES = 16 * 2**20
BROADCAST_ROWS = 2_000_000   # narrow side (keys/row ids) broadcast up to this many rows; above it Spark plans the join
# ADR-011 canonical GKG field retention: positions of `source_fields` (GKG 2.1, 27 fields) kept in canonical `gkg`.
# Kept: identity/provenance 0-4; base labels 7, 11, 13 (A03/A07); enhanced themes/persons/organizations offsets 8, 12,
# 14 (documented proximity policy); locations 9, 10 (documented countries-mentioned dimension); all names 23
# (documented entity-alias policy). Pruned to null: counts 5, 6; tone 15; enhanced dates 16; GCAM 17; images/embeds
# 18-21; quotations 22; amounts 24; translation info 25; extras XML 26. Bronze keeps every field.
GKG_RETAINED = (0, 1, 2, 3, 4, 7, 8, 9, 10, 11, 12, 13, 14, 23)
GKG_FIELDS = 27
GKG_PROJECTION = 'array({})'.format(', '.join(
    f'source_fields[{i}]' if i in GKG_RETAINED else 'CAST(NULL AS STRING)' for i in range(GKG_FIELDS)))


def disk_only():
    from pyspark import StorageLevel
    return StorageLevel.DISK_ONLY


def reader_groups(manifests, partitions=None):
    """Consecutive groups of source manifests, each at most READ_TASK_BYTES of compressed archive (one archive per
    group if larger). `partitions` can only raise read parallelism (smaller groups), never enlarge a group. A manifest
    without a recorded size is a group of its own."""
    sizes = [int(m.get('compressed_size_bytes') or 0) for m in manifests]
    target = READ_TASK_BYTES
    if partitions:
        target = min(target, max(1, -(-sum(sizes) // partitions)))
    groups, current, size = [], [], 0
    for m, b in zip(manifests, sizes):
        b = b or target
        if current and size + b > target:
            groups.append(current)
            current, size = [], 0
        current.append(m)
        size += b
    if current:
        groups.append(current)
    return groups


def archive_rows(manifests, settings, ingested_at):
    """Executor entry point: one bounded disk spool per archive; no driver collection."""
    import zipfile
    from storage.objects import Objects
    from storage.bronze.remote import validate
    from ingestion.downloader.sources import Source
    objects = Objects(settings, role='OWNER')
    for manifest in manifests:
        source = Source(manifest['dataset'], manifest['feed'], manifest['source_slot_utc'],
                        manifest['source_filename'], manifest['source_url'])
        with objects.download(manifest['object_uri'], manifest['sha256'], manifest['compressed_size_bytes']) as path:
            validate(path, source)
            with zipfile.ZipFile(path) as archive, archive.open(manifest['zip_member']) as rows:
                for number, raw in enumerate(rows, 1):
                    yield normalize(raw, manifest, number, ingested_at)


def activate_rebuild(control, bronze, candidate_namespace, expected_operation):
    """Select a completed candidate vector under canonical ownership."""
    with control.owner('canonical'), control.transaction():
        current = control.get('heads', 'active-silver')
        previous = current['operation_id'] if current else 'NONE'
        if previous != expected_operation:
            raise ValueError('Active head changed')
        candidate = control.get('heads', candidate_namespace)
        if not candidate:
            raise ValueError('No completed candidate head')
        candidate_operation = control.get('operations', candidate['operation_id'])
        if not candidate_operation or candidate_operation['state'] != 'COMPLETE':
            raise RuntimeError('Candidate operation is not complete')
        candidate_batch = bronze.load_batch(candidate_operation['batch_id'])
        for source in candidate_batch['sources']:
            bronze.registered(source['file_version_id'])
        if any(r['state'] not in FINISHED for r in control.rows('operations')):
            raise RuntimeError('Unresolved canonical operation')
        result = {**candidate, 'namespace': candidate_namespace,
                  'previous': current, 'id': 'active-silver'}
        control.put('heads', 'active-silver', result)
        from storage.repairs import invalidate
        invalidate(control,'activate:'+candidate['operation_id'],silver_head='active-silver')
        for dirty in control.rows('dirty'):
            if dirty.get('requires_rebuild'):
                dirty.update(requires_rebuild=False, resolved_by=candidate['operation_id'])
                control.put('dirty', dirty['id'], dirty)
    return result


def source_rows(requests, settings):
    """Executor entry point of the targeted Bronze retrieval: re-normalize selected rows of immutable archives.

    requests: [(manifest, {row_number: ingested_at})]. One bounded download per archive; only the requested rows are
    normalized (the others are only enumerated, to keep row numbers aligned)."""
    import zipfile
    from storage.objects import Objects
    from storage.bronze.remote import validate
    from ingestion.downloader.sources import Source
    objects = Objects(settings, role='OWNER')
    for manifest, wanted in requests:
        source = Source(manifest['dataset'], manifest['feed'], manifest['source_slot_utc'],
                        manifest['source_filename'], manifest['source_url'])
        with objects.download(manifest['object_uri'], manifest['sha256'], manifest['compressed_size_bytes']) as path:
            validate(path, source)
            with zipfile.ZipFile(path) as archive, archive.open(manifest['zip_member']) as rows:
                for number, raw in enumerate(rows, 1):
                    if number in wanted:
                        yield normalize(raw, manifest, number, wanted[number])


def canonical_sql(rows, dataset):
    """Reference canonical relation for one dataset, recomputed over the FULL normalized rows of ALL observations
    (ADR-004 D2). Not used on the write path (`Silver._canonical` is key-scoped over the thin index); it is the
    independent oracle, fed with rows re-derived from Bronze (`processing.batch.reference`) or test fixtures.

    Identical payloads (equal `payload_hash`) under one business key collapse (VALID, source_occurrences=n); distinct
    payloads are DISPUTED. The displayed variant follows explicit provenance order, not row_id hash order. GKG rows
    whose source GKGRECORDID maps to more than one (collection, document) are flagged RECORD_ID_REUSED; the flag is
    recomputed globally, so later reuse flags both rows.
    """
    if dataset not in DATASETS:
        raise ValueError('Unknown canonical dataset')
    reuse = ('' if dataset != 'gkg' else f""", reused AS (
          SELECT gkg_record_id FROM obs GROUP BY gkg_record_id
          HAVING count(DISTINCT struct(collection_id, document_identifier)) > 1)""")
    flags = ('v.quality_flags' if dataset != 'gkg' else
             "CASE WHEN r.gkg_record_id IS NULL THEN v.quality_flags "
             f"ELSE array_union(v.quality_flags, array('{REUSED}')) END")
    join = '' if dataset != 'gkg' else ' LEFT JOIN reused r ON v.gkg_record_id=r.gkg_record_id'
    fields = 'v.source_fields' if dataset != 'gkg' else GKG_PROJECTION.replace('source_fields', 'v.source_fields')
    return f"""WITH obs AS (SELECT * FROM {rows} WHERE dataset='{dataset}'), variants AS (
          SELECT *, count(*) OVER (PARTITION BY business_key) AS source_occurrences,
            row_number() OVER (PARTITION BY business_key
              ORDER BY observed_at, feed, file_version_id, row_number) AS choice
          FROM obs
        ), conflicts AS (
          SELECT business_key, count(DISTINCT payload_hash) AS variants FROM obs GROUP BY business_key
        ){reuse}
        SELECT v.* EXCEPT (choice, quality_flags, raw_b64, source_fields), {fields} AS source_fields, {flags} AS quality_flags,
          CASE WHEN c.variants>1 THEN 'DISPUTED' ELSE 'VALID' END AS status
        FROM variants v JOIN conflicts c ON v.business_key=c.business_key{join} WHERE v.choice=1"""


def thin_layout(spark, table):
    """True when `table` (an observations table) has the ADR-010 thin layout."""
    return tuple(spark.table(table).columns) == OBSERVATION_COLUMNS


class Silver:
    def __init__(self, settings, bronze, spark):
        self.settings, self.bronze, self.spark = settings, bronze, spark
        self.control = bronze.control
        self.prefix = 'lake.' + settings.namespace
        # Targeted Bronze retrieval, [(file_version_id, row_number, ingested_at)] -> DataFrame(SCHEMA); replaceable
        # in tests. Every call is counted in `self.retrieved`, reported in the operation record.
        self.fetch = self._bronze_fetch
        self.retrieved = {}

    def read_head(self, namespace=None):
        """Resolve once; never mix current tables across incomplete operations."""
        head_key = namespace or self.settings.namespace
        head = self.control.get('heads', head_key)
        if not head:
            raise ValueError('No completed canonical head')
        scope = head.get('namespace', head_key)
        operation = self.control.get('operations', head['operation_id'])
        if not operation or operation['state'] != 'COMPLETE':
            raise RuntimeError('Head references an incomplete operation')
        frames = {}
        for name, receipt in head['snapshot_vector'].items():
            table = 'lake.' + scope + '.' + name
            if table_identity(self.spark, table)['table_uuid'] != receipt['table_uuid']:
                raise RuntimeError('Head table identity changed')
            reader = self.spark.read.format('iceberg')
            if receipt['snapshot_id'] is None:
                # Pin an actually empty result/schema, never a lazy latest-table read.
                from pyspark.sql.types import StructType
                frames[name] = self.spark.createDataFrame([], StructType.fromJson(json.loads(receipt['schema_json'])))
            else:
                columns = [field['name'] for field in json.loads(receipt['schema_json'])['fields']]
                frames[name] = reader.option('versionAsOf', receipt['snapshot_id']).load(table).select(columns)
        return head, frames

    def initialize(self):
        s, p = self.spark, self.prefix
        s.sql(f'CREATE NAMESPACE IF NOT EXISTS {p}')
        for name, schema in (('observations', OBSERVATION_SCHEMA), ('quarantine', SCHEMA)):
            s.sql(f'''CREATE TABLE IF NOT EXISTS {p}.{name} ({schema}) USING iceberg
                       PARTITIONED BY (days(observed_at)) TBLPROPERTIES ('format-version'='2')''')
        for name in DATASETS:
            s.sql(f'''CREATE TABLE IF NOT EXISTS {p}.{name} ({CANONICAL_SCHEMA}) USING iceberg
                      PARTITIONED BY (days(observed_at)) TBLPROPERTIES ('format-version'='2')''')
        self.require_thin()

    def require_thin(self):
        """Refuse a namespace written with the pre-ADR-010 wide observations layout (no in-place migration)."""
        if not thin_layout(self.spark, self.prefix + '.observations'):
            raise RuntimeError('Silver namespace has the pre-ADR-010 observations layout; write a new namespace '
                               '(ADR-010 migration) instead of mixing layouts')

    def _step(self, operation, step, sql, expected, fault=lambda point: None):
        name = self.prefix + '.' + step
        record = self.control.get('operations', operation)
        digest = record['input_digest']
        receipt = record['receipts'].get(step)
        if receipt:
            current = table_identity(self.spark, name)
            if current['table_uuid'] != receipt['table_uuid']:
                raise RuntimeError('Receipt table UUID mismatch')
            if receipt['snapshot_id'] is not None:
                ancestors = [r[0] for r in self.spark.sql(
                    f'SELECT snapshot_id FROM {name}.history WHERE is_current_ancestor=true').collect()]
                if receipt['snapshot_id'] not in ancestors:
                    raise RuntimeError('Receipt snapshot not on current lineage; restore/rollback needs reconciliation')
            return
        found = committed_step(self.spark, name, operation, step, digest)
        if not found:
            if record.get('state') == 'UNRESOLVED' and record.get('active_step') == step:
                raise RuntimeError('Unknown commit lacks snapshot evidence; preserve UNRESOLVED for explicit repair')
            before = table_identity(self.spark, name)
            record['state'] = 'RUNNING'
            record['active_step'] = step
            self.control.put('operations', operation, record)
            try:
                execute(self.spark, sql, operation, step, digest)
                fault('COMMITTED:' + step)
                found = committed_step(self.spark, name, operation, step, digest)
                if not found:
                    # A true no-op can omit a new snapshot. Verify desired state, don't invent one.
                    after = table_identity(self.spark, name)
                    if before['snapshot_id'] != after['snapshot_id'] or not expected():
                        raise RuntimeError('No commit evidence and desired-state validation failed')
                    found = {**after, 'no_change': True}
            except BaseException as exc:
                record.update(state='UNRESOLVED', error=type(exc).__name__, active_step=step)
                self.control.put('operations', operation, record)
                raise
        if not expected():
            raise RuntimeError('Committed step differs from planned desired state')
        record['receipts'][step] = found
        self.control.put('operations', operation, record)

    def ingest(self, batch_id, operation_id=None, fault=lambda point: None, partitions=None):
        """Archive-reader tasks: `reader_groups` (at most READ_TASK_BYTES compressed per task; each task streams one
        archive at a time). `partitions` can only raise read parallelism. Read layout only; the operation identity and
        input digest do not depend on it."""
        manifest = self.bronze.load_batch(batch_id)
        if manifest['artifact_digest'] != artifact()[1]:
            raise ValueError('Current code differs from frozen batch artifact; use the pinned code or freeze a new batch')
        if manifest['identity_policy_version'] != POLICY:
            raise ValueError('Unsupported identity policy')
        manifests = [self.bronze.registered(m['file_version_id']) for m in manifest['sources']]
        operation = operation_id or identity('silver-operation-v1', batch_id, self.settings.namespace)
        bound = identity('silver-input-v1', manifest, self.settings.namespace)
        stamp = datetime.fromisoformat(manifest['created_at_utc'])
        settings = replace(self.settings, control_dsn='', catalog_password='')
        groups = reader_groups(manifests, partitions)
        rdd = self.spark.sparkContext.parallelize(groups, max(1, len(groups))).mapPartitions(
            lambda part: archive_rows((m for group in part for m in group), settings, stamp))
        incoming = self.spark.createDataFrame(rdd, SCHEMA)
        return self.apply(batch_id, incoming, {'kind':'archive','manifest':manifest}, operation, bound, fault=fault)

    def apply(self, batch_id, incoming, input_plan, operation, bound=None, *, fault=lambda point: None, owner=None):
        """Apply a bounded normalized frame using the existing canonical protocol.

        Input plan carries immutable transport ranges; batch remains source inventory.
        """
        manifest = self.bronze.load_batch(batch_id)
        if manifest['artifact_digest'] != artifact()[1] or manifest['identity_policy_version'] != POLICY:
            raise ValueError('Input artifact/policy differs from frozen inventory')
        bound = bound or identity('silver-normalized-input-v1', batch_id, input_plan, self.settings.namespace)
        # Disk only: reading a cached block back never unrolls it onto the executor heap (scratch is plentiful).
        incoming = self.deduplicate(incoming).persist(disk_only())
        # Hold the same canonical lock through validation and commit. A definite
        # input rejection precedes owner/operation allocation and leaves prior state intact.
        with self.control.lock('canonical'):
            try:
                versions = self.versions(incoming)
                columns = incoming.columns
                # Whole-archive input: a file version already ingested is skipped as a unit (content-addressed
                # versions: same id, same bytes). Fixed at operation creation, so a retry does not see its own
                # commits as duplicates. Stream input lands versions in parts and keeps the row-level anti-join.
                prior_record = self.control.get('operations', operation)
                skipped = ((prior_record or {}).get('skipped_versions') if prior_record else
                           self.ingested_versions(versions) if input_plan['kind'] == 'archive' else [])
                if skipped:
                    from pyspark.sql import functions as F
                    done = self.spark.createDataFrame([(v,) for v in skipped], 'file_version_id STRING')
                    incoming = incoming.join(F.broadcast(done), 'file_version_id', 'left_anti').select(*columns)
                self.reject_persisted_conflicts(incoming, versions)
            except BaseException:
                incoming.unpersist()
                raise
            with canonical(self.control, owner):
                unfinished = [r for r in self.control.rows('operations')
                              if r.get('state') not in FINISHED and r['id'] != operation]
                if unfinished:
                    raise RuntimeError('Another canonical operation is unfinished; reconcile it first')
                self.initialize()
                if self.control.get('heads', self.settings.namespace) and any(
                        r.get('requires_rebuild') for r in self.control.rows('dirty')):
                    raise RuntimeError('Source resolution requires an isolated rebuild before further canonical ingestion')
                record = self.control.get('operations', operation)
                if record and record['state'] == 'RETIRED':
                    raise RuntimeError('Operation was retired or abandoned; freeze a new batch into a fresh namespace')
                if record and record['input_digest'] != bound:
                    raise ValueError('Operation identity reused with different input')
                if record and record['state'] == 'COMPLETE':
                    incoming.unpersist()
                    return record
                record = record or {'id': operation, 'batch_id': batch_id, 'input_digest': bound,
                                     'namespace': self.settings.namespace, 'state': 'PENDING', 'input_plan': input_plan,
                                     'receipts': {}, 'created_at': now(), 'skipped_versions': skipped or [],
                                     'lifecycle': [{'state': 'PENDING', 'at': now()}], 'base_snapshots': {
                                         n: table_identity(self.spark, self.prefix + '.' + n)
                                         for n in ('observations', 'quarantine', *DATASETS)}}
                if record.get('state') != 'PENDING':   # a retry of a FAILED/UNRESOLVED operation
                    record.setdefault('lifecycle', []).append({'state': 'RETRY', 'from': record['state'], 'at': now()})
                self.control.put('operations', operation, record)
                try:
                    incoming.createOrReplaceTempView('m04_incoming')
                    counts = {r['rejection_reason'] or 'ACCEPTED': r['count'] for r in
                              incoming.groupBy('rejection_reason').count().collect()}
                    self.observe(operation, 'm04_incoming', versions, fault, after=fault)
                    input_versions = None if input_plan['kind'] == 'archive' else set(versions)
                    # The batch's full rows are the source of new canonical rows (the index holds no payload), so
                    # the cached input lives until the canonical steps are done.
                    for name in DATASETS:
                        self.canonical_step(operation, name, incoming, versions, fault, after=fault)
                    self.spark.catalog.dropTempView('m04_incoming')
                    incoming.unpersist()
                    record = self.control.get('operations', operation)
                    canonical_counts = {}
                    for name in DATASETS:
                        statuses = {r['status']: r['count'] for r in self.spark.table(
                            self.prefix + '.' + name).groupBy('status').count().collect()}
                        duplicates = self.spark.sql(f'''SELECT coalesce(sum(n-1),0) duplicates FROM
                            (SELECT count(*) n FROM {self.prefix}.observations WHERE dataset='{name}'
                             GROUP BY business_key,payload_hash)''').first()['duplicates']
                        canonical_counts[name] = {'status_counts': statuses, 'duplicate_occurrences': duplicates}
                        if name == 'gkg':  # ADR-004 D2.2: reported, never hidden
                            canonical_counts[name]['record_id_reused_rows'] = self.spark.table(self.prefix + '.gkg').filter(
                                f"array_contains(quality_flags, '{REUSED}')").count()
                    changed = any(receipt['snapshot_id'] != record['base_snapshots'][name]['snapshot_id']
                                  for name, receipt in record['receipts'].items())
                    record.update(state='COMPLETE', counts=counts, canonical_counts=canonical_counts,
                                  bronze_rows=dict(self.retrieved), input_changed=changed, completed_at=now(),
                                  input_versions=len(versions))
                    record.setdefault('lifecycle', []).append({'state': 'COMPLETE', 'at': record['completed_at']})
                    with self.control.transaction():
                        self.control.put('operations', operation, record)
                        if changed:
                            self.control.put('dirty', operation, {'id': operation, 'kind': 'silver-input-change',
                                'scope': 'all windows depending on this snapshot vector',
                                'old_snapshot_vector': record['base_snapshots'],
                                'receipts': record['receipts'], 'batch_id': batch_id})
                        previous_head=self.control.get('heads',self.settings.namespace)
                        source_versions=sorted((set(manifest['versions']) if input_plan['kind']=='archive' else
                            input_versions)|
                            set((previous_head or {}).get('source_versions',[])))
                        self.control.put('heads', self.settings.namespace, {'id': self.settings.namespace,
                            'operation_id': operation, 'snapshot_vector': record['receipts'],
                            'counts': counts, 'canonical_counts': canonical_counts,'source_versions':source_versions,
                            **({'input_kind':'stream','complete_source_versions':(previous_head or {}).get('complete_source_versions',[])}
                               if input_plan['kind']!='archive' else {})})
                        # Even a no-op fact commit can add valid-empty/source evidence to the pinned input.
                        from storage.repairs import invalidate
                        invalidate(self.control, 'silver:'+operation, silver_head=self.settings.namespace)
                    return record
                except BaseException as exc:
                    record = self.control.get('operations', operation)
                    if record['state'] != 'UNRESOLVED':
                        record.update(state='FAILED', error=type(exc).__name__, failed_at=now())
                    record.setdefault('lifecycle', []).append({'state': record['state'], 'error': type(exc).__name__,
                                                               'at': now()})
                    self.control.put('operations', operation, record)
                    raise
                finally:
                    self.spark.catalog.dropTempView('m04_incoming')
                    incoming.unpersist()

    # -- shared narrow-key building blocks (bulk `apply` and `IncrementalSilver.apply_batch`) --------------------------
    def deduplicate(self, incoming):
        """Fail closed on one occurrence identity with different content; drop exact replays.

        Only the row ids themselves are shuffled. Full rows are compared, and deduplicated, for duplicated row ids
        only (replays are rare); an input without duplicates is returned unchanged, with no wide shuffle."""
        from pyspark.sql import functions as F
        duplicated = incoming.groupBy('row_id').count().filter('count > 1').select('row_id').persist()
        try:
            n = duplicated.count()
            if not n:
                return incoming
            ids = F.broadcast(duplicated) if n <= BROADCAST_ROWS else duplicated
            copies = incoming.join(ids, 'row_id', 'left_semi')
            immutable = [c for c in incoming.columns if c not in IMMUTABLE_EXCLUDED]
            if copies.groupBy('row_id').agg(
                    F.countDistinct(F.to_json(F.struct(*immutable))).alias('n'),
                    F.countDistinct('raw_b64').alias('raw_variants')).filter('n>1 OR raw_variants>1').limit(1).count():
                raise ValueError('Conflicting payloads under one source occurrence identity')
            # Keep the copy that carries raw bytes when one does (archive path); identical otherwise.
            from pyspark.sql.window import Window
            chosen = copies.withColumn('_r', F.row_number().over(
                Window.partitionBy('row_id').orderBy(F.col('raw_b64').desc_nulls_last()))).filter('_r = 1').drop('_r')
            return incoming.join(ids, 'row_id', 'left_anti').unionByName(chosen).select(*incoming.columns)
        finally:
            duplicated.unpersist()

    def ingested_versions(self, versions):
        """The batch's file versions already present in observations or quarantine: a narrow distinct scan of the
        `file_version_id` column restricted to the batch's versions."""
        if not self._exists('observations'):
            return []
        scope = self.scope(versions)
        return sorted(r[0] for r in self.spark.sql(
            f'''SELECT file_version_id FROM {self.prefix}.observations WHERE file_version_id IN ({scope})
                UNION SELECT file_version_id FROM {self.prefix}.quarantine WHERE file_version_id IN ({scope})''').collect())

    @staticmethod
    def versions(incoming):
        return sorted(r[0] for r in incoming.select('file_version_id').distinct().collect())

    @staticmethod
    def scope(versions):
        return ','.join("'" + v.replace("'", "''") + "'" for v in versions) or "''"

    def _exists(self, name):
        # Spark's tableExists also probes views; JDBC V0 has no view schema.
        catalog = self.spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergCatalog(self.spark._jsparkSession, 'lake')
        identifier = self.spark._jvm.org.apache.iceberg.catalog.TableIdentifier.parse(self.settings.namespace + '.' + name)
        return catalog.tableExists(identifier)

    def reject_persisted_conflicts(self, incoming, versions):
        """An already persisted occurrence (same row_id, hence same source version) with different content fails
        closed. Observations compare the thin columns, which are a function of the source row (payload_hash covers
        the typed source vector); quarantine keeps full rows and compares them all."""
        from pyspark.sql import functions as F
        scope = self.scope(versions)
        for name in ('observations', 'quarantine'):
            if not self._exists(name):
                continue
            if name == 'observations':
                self.require_thin()
                columns = [c for c in OBSERVATION_COLUMNS if c not in IMMUTABLE_EXCLUDED]
            else:
                columns = [c for c in incoming.columns if c not in IMMUTABLE_EXCLUDED]
            prior = self.spark.sql(f'SELECT * FROM {self.prefix}.{name} WHERE file_version_id IN ({scope})')
            same = F.struct(*[F.col('i.' + c) for c in columns]).eqNullSafe(F.struct(*[F.col('p.' + c) for c in columns]))
            conflict = ~same
            if name == 'quarantine':
                conflict = conflict | (F.col('i.raw_b64').isNotNull() & F.col('p.raw_b64').isNotNull()
                                       & ~F.col('i.raw_b64').eqNullSafe(F.col('p.raw_b64')))
            if incoming.select(*columns, 'raw_b64').alias('i').join(prior.alias('p'), F.col('i.row_id') == F.col('p.row_id')) \
                    .filter(conflict).limit(1).count():
                raise ValueError('Conflicting payloads under one persisted source occurrence identity')

    def _prior_ids(self, name, versions, snapshot_id, dataset=None):
        """Row ids of `name` restricted to the batch's source versions, as of `snapshot_id` (None: empty)."""
        from pyspark.sql import functions as F
        if snapshot_id is None:
            return self.spark.createDataFrame([], 'row_id STRING')
        frame = (self.spark.read.format('iceberg').option('versionAsOf', snapshot_id).load(self.prefix + '.' + name)
                 .filter(F.col('file_version_id').isin(list(versions))))
        if dataset:
            frame = frame.filter(F.col('dataset') == dataset)
        return frame.select('row_id')

    def _broadcastable(self, frame):
        """(frame, rows) with a broadcast hint when the narrow frame is small enough. The frame stays cached
        until `_release` (end of the canonical step), so its count and later joins read it once."""
        from pyspark.sql import functions as F
        frame = frame.persist()
        self.__dict__.setdefault('_held', []).append(frame)
        rows = frame.count()
        return (F.broadcast(frame) if rows <= BROADCAST_ROWS else frame), rows

    def _release(self):
        for frame in self.__dict__.pop('_held', []):
            frame.unpersist()

    def observe(self, operation, view, versions, fault, *, after):
        """Observations (thin projection) and quarantine (full rows): append the batch's not yet persisted
        occurrences. The anti-join reads only the row ids of the batch's own source versions (row_id is a function
        of the version), broadcast, so the batch's wide rows are not shuffled."""
        p, scope = self.prefix, self.scope(versions)
        for name, predicate in (('observations', 'rejection_reason IS NULL'),
                                ('quarantine', 'rejection_reason IS NOT NULL')):
            # Explicit column list in table order: INSERT is positional.
            select = ', '.join('i.' + c for c in self.spark.table(f'{p}.{name}').columns)
            sql = f'''INSERT INTO {p}.{name} SELECT /*+ BROADCAST(t) */ {select} FROM {view} i LEFT ANTI JOIN
                      (SELECT row_id FROM {p}.{name} WHERE file_version_id IN ({scope})) t ON i.row_id=t.row_id
                      WHERE i.{predicate}'''
            expected = lambda name=name, predicate=predicate: self.spark.sql(f'''
                SELECT /*+ BROADCAST(t) */ i.row_id FROM {view} i LEFT ANTI JOIN
                (SELECT row_id FROM {p}.{name} WHERE file_version_id IN ({scope})) t ON i.row_id=t.row_id
                WHERE i.{predicate}''').limit(1).count() == 0
            self._step(operation, name, sql, expected, fault)
            after(name)

    def canonical_step(self, operation, name, incoming, versions, fault, *, after, before_merge=None):
        """Key-scoped canonical recomputation of one dataset (data flow §4.1, ADR-010). Returns |K|.

        Δ = the batch's accepted rows of `name` that were not observations before this operation (base snapshot, so
        a retry recomputes the same Δ). K = keys(Δ) (events, mentions), or for GKG every key sharing a GKGRECORDID
        with Δ (the RECORD_ID_REUSED closure). Per key of K, from the thin index only: occurrences, distinct payload
        hashes and the first occurrence in provenance order. The chosen row's payload comes from Δ (new rows) or from
        the key's existing canonical row (otherwise unchanged); multi-occurrence keys (rare) are the only ones joined,
        broadcast. `before_merge(desired, current)` receives the narrow desired/current rows of K before the MERGE.
        """
        try:
            return self._canonical_step(operation, name, incoming, versions, fault, after, before_merge)
        finally:
            self._release()

    def _canonical_step(self, operation, name, incoming, versions, fault, after, before_merge):
        from pyspark.sql import functions as F
        p, s = self.prefix, self.spark
        record = self.control.get('operations', operation)
        base = record['base_snapshots']['observations']['snapshot_id']
        prior, _ = self._broadcastable(self._prior_ids('observations', versions, base, name))
        delta = (incoming.filter((F.col('dataset') == name) & F.col('rejection_reason').isNull())
                 .join(prior, 'row_id', 'left_anti').drop('raw_b64'))
        index = s.table(p + '.observations').filter(F.col('dataset') == name)
        if name == 'gkg':
            records, _ = self._broadcastable(delta.select('gkg_record_id').distinct())
            scope = index.join(records, 'gkg_record_id', 'left_semi')
        else:
            keys, _ = self._broadcastable(delta.select('business_key').distinct())
            scope = index.join(keys, 'business_key', 'left_semi')
        scope = scope.select(*OBSERVATION_COLUMNS).persist(disk_only())
        try:
            stats = scope.groupBy('business_key').agg(
                F.count(F.lit(1)).alias('source_occurrences'), F.countDistinct('payload_hash').alias('variants'),
                F.min(F.struct('observed_at', 'feed', 'file_version_id', 'row_number', 'row_id', 'ingested_at')).alias('first'))
            special = stats.filter('source_occurrences > 1').select(
                'business_key', F.col('first.row_id').alias('chosen'), 'source_occurrences', 'variants', 'first')
            special, n_special = self._broadcastable(special)
            keys, n_keys = self._broadcastable(scope.select('business_key').distinct())
            delta_ids, _ = self._broadcastable(delta.select('row_id'))
            # Existing canonical rows of K; a row whose row_id is in Δ (a retry after this MERGE) comes from Δ.
            existing = (s.table(p + '.' + name).join(keys, 'business_key', 'left_semi')
                        .join(delta_ids, 'row_id', 'left_anti').persist(disk_only()))
            pick = lambda frame: (frame.join(special.drop('first'), 'business_key', 'left')
                                  .filter(F.col('chosen').isNull() | (F.col('row_id') == F.col('chosen'))))
            base_flags = F.array_remove('quality_flags', REUSED) if name == 'gkg' else F.col('quality_flags')
            new_part = pick(delta)
            old_part = pick(existing.drop('status', 'source_occurrences').withColumn('quality_flags', base_flags))
            rows = new_part.unionByName(old_part)
            # A chosen first occurrence held by neither side (e.g. a canonical row lost outside this protocol) is
            # re-derived from Bronze, never guessed.
            missing = (special.select('business_key', 'chosen', 'first')
                       .join(rows.select(F.col('row_id').alias('chosen')), 'chosen', 'left_anti').collect())
            if missing:
                found = self.fetch([(m['first']['file_version_id'], m['first']['row_number'], m['first']['ingested_at'])
                                    for m in missing], name).drop('raw_b64')
                rows = rows.unionByName(pick(found))
            self._verify_disputes(name, scope, special, existing)
            self._verify_repeats(name, scope, special, delta, existing)
            if name == 'gkg':   # ADR-011 retention; idempotent on existing (already pruned) canonical rows
                rows = rows.withColumn('source_fields', F.expr(GKG_PROJECTION))
            status = F.when(F.coalesce('variants', F.lit(1)) > 1, 'DISPUTED').otherwise('VALID')
            rows = (rows.withColumn('status', status)
                    .withColumn('source_occurrences', F.coalesce('source_occurrences', F.lit(1)).cast('bigint')))
            if name == 'gkg':
                reused, _ = self._broadcastable(scope.groupBy('gkg_record_id').agg(
                    F.countDistinct('business_key').alias('n')).filter('n > 1').select('gkg_record_id', F.lit(True).alias('_reused')))
                rows = (rows.join(reused, 'gkg_record_id', 'left').withColumn('quality_flags', F.when(
                    F.col('_reused'), F.array_union('quality_flags', F.array(F.lit(REUSED)))).otherwise(F.col('quality_flags'))))
            columns = s.table(p + '.' + name).columns
            desired = rows.select(columns)
            desired.createOrReplaceTempView('sv_desired')
            narrow_cols = ('business_key', 'row_id', 'status', 'source_occurrences', 'quality_flags', 'observed_at', 'event_id')
            plan = desired.select(*narrow_cols)
            current = lambda: s.table(p + '.' + name).join(keys, 'business_key', 'left_semi').select(*narrow_cols)
            # Cached frames reading the canonical table are released before its MERGE: a write re-caches every
            # cached plan over the table (an extra execution, and the entry no longer matches for unpersist). The
            # desired relation is identical before and after the MERGE (Δ from the base snapshot; existing rows of
            # Δ excluded), so the post-commit check re-evaluates it.
            narrow = plan.persist()
            try:
                if narrow.count() != n_keys or narrow.select('business_key').distinct().count() != n_keys:
                    raise RuntimeError('Canonical recomputation does not yield exactly one row per touched key')
                if before_merge:
                    before_merge(narrow, current())
            finally:
                narrow.unpersist()
                existing.unpersist()
            try:
                sql = f'''MERGE INTO {p}.{name} t USING sv_desired s ON t.business_key=s.business_key
                          WHEN MATCHED AND (t.row_id<>s.row_id OR t.status<>s.status OR
                             t.source_occurrences<>s.source_occurrences OR NOT (t.quality_flags <=> s.quality_flags))
                             THEN UPDATE SET *
                          WHEN NOT MATCHED THEN INSERT *'''
                # Narrow desired-state check: a canonical row's payload is fixed by its row_id (validated above).
                expected = lambda: (plan.exceptAll(current()).limit(1).count() == 0 and
                                    current().exceptAll(plan).limit(1).count() == 0)
                self._step(operation, name, sql, expected, fault)
                after(name)
                return n_keys
            finally:
                s.catalog.dropTempView('sv_desired')
        finally:
            scope.unpersist()

    def _verify_disputes(self, name, scope, special, existing):
        """A key becoming DISPUTED (distinct payload hashes, not DISPUTED before) is verified against Bronze: one
        representative row per (key, payload_hash) is re-derived from its immutable source row; its re-derived hash
        must equal the indexed one and the typed source vectors must actually differ. Already DISPUTED keys were
        verified when they became DISPUTED. Any contradiction fails closed."""
        from pyspark.sql import functions as F
        from storage.normalize import typed_fields
        before = existing.select('business_key', F.col('status').alias('_was'))
        candidates = (special.filter('variants > 1').select('business_key').join(before, 'business_key', 'left')
                      .filter(F.col('_was').isNull() | (F.col('_was') != 'DISPUTED')).select('business_key'))
        reps = (scope.join(candidates, 'business_key', 'left_semi').groupBy('business_key', 'payload_hash')
                .agg(F.min(F.struct('file_version_id', 'row_number', 'ingested_at')).alias('r')).collect())
        if not reps:
            return
        fetched = {(r['file_version_id'], r['row_number']): r for r in self.fetch(
            [(r['r']['file_version_id'], r['r']['row_number'], r['r']['ingested_at']) for r in reps], name).collect()}
        vectors = {}
        for r in reps:
            row = fetched[(r['r']['file_version_id'], r['r']['row_number'])]
            if row['business_key'] != r['business_key'] or row['payload_hash'] != r['payload_hash']:
                raise RuntimeError('Bronze re-derivation contradicts the observation index for a DISPUTED candidate')
            vectors.setdefault(r['business_key'], set()).add(json.dumps(typed_fields(name, list(row['source_fields'])),
                                                                        default=str))
        if any(len(v) < 2 for v in vectors.values()):
            raise RuntimeError('Distinct payload hashes without a distinct source payload in Bronze')

    def _verify_repeats(self, name, scope, special, delta, existing):
        """Equal payload hashes are never taken as proof of equal payloads (data contracts: "collisions require
        comparing complete typed values"). For every key receiving a new occurrence that shares a payload hash with
        another occurrence of the key, the complete typed source vectors of the group are compared: the new rows are
        in hand, the key's canonical row too; a prior non-canonical occurrence of the hash is re-derived from Bronze
        (rare). Unequal typed values under one hash fail closed."""
        from pyspark.sql import functions as F
        from storage.normalize import typed_fields
        repeated = (scope.groupBy('business_key', 'payload_hash').count().filter('count > 1')
                    .join(special.select('business_key'), 'business_key', 'left_semi')
                    .join(delta.select('business_key', 'payload_hash'), ['business_key', 'payload_hash'], 'left_semi')
                    .select('business_key', 'payload_hash').persist())
        try:
            if not repeated.count():
                return
            columns = ['business_key', 'payload_hash', 'source_fields']
            # Canonical GKG keeps only the ADR-011 fields, so its row cannot stand for the full typed vector.
            holders = existing if name != 'gkg' else existing.limit(0)
            rows = (delta.join(repeated, ['business_key', 'payload_hash'], 'left_semi').select(*columns)
                    .unionByName(holders.join(repeated, ['business_key', 'payload_hash'], 'left_semi').select(*columns)))
            # A group with prior members needs one prior representative (prior members were verified among
            # themselves when added): the key's canonical row when it carries the hash, else Bronze (rare).
            prior = (scope.join(delta.select('row_id'), 'row_id', 'left_anti')
                     .join(repeated, ['business_key', 'payload_hash'], 'left_semi'))
            need = (prior.join(holders.select('business_key', 'payload_hash'), ['business_key', 'payload_hash'], 'left_anti')
                    .groupBy('business_key', 'payload_hash')
                    .agg(F.min(F.struct('file_version_id', 'row_number', 'ingested_at')).alias('r')).collect())
            if need:
                fetched = self.fetch([(r['r']['file_version_id'], r['r']['row_number'], r['r']['ingested_at'])
                                      for r in need], name)
                rows = rows.unionByName(fetched.select(*columns))
            vectors = rows.rdd.map(lambda r: ((r['business_key'], r['payload_hash']),
                                              json.dumps(typed_fields(name, list(r['source_fields'])), default=str)))
            if vectors.distinct().map(lambda kv: (kv[0], 1)).reduceByKey(lambda a, b: a + b) \
                    .filter(lambda kv: kv[1] > 1).take(1):
                raise RuntimeError('Equal payload hashes over unequal typed source values under one business key')
        finally:
            repeated.unpersist()

    def _bronze_fetch(self, locators, name):
        """Targeted retrieval of normalized rows [(file_version_id, row_number, ingested_at)] from immutable Bronze."""
        wanted = {}
        for version, number, ingested_at in locators:
            wanted.setdefault(version, {})[int(number)] = ingested_at
        requests = [(self.bronze.registered(v), rows) for v, rows in sorted(wanted.items())]
        settings = replace(self.settings, control_dsn='', catalog_password='')
        rdd = self.spark.sparkContext.parallelize(requests, max(1, min(len(requests), 16))).mapPartitions(
            lambda part: source_rows(part, settings))
        # Targeted retrieval is rare and bounded (representatives, missing chosen rows): the rows are collected once
        # and returned as a small local frame, so nothing is cached and the archives are read once.
        rows = rdd.collect()
        if len(rows) != sum(len(v) for v in wanted.values()):
            raise RuntimeError('Targeted Bronze retrieval did not find every requested source row')
        self.retrieved[name] = self.retrieved.get(name, 0) + len(rows)
        return self.spark.createDataFrame(rows, SCHEMA)
