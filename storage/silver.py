"""Canonical Iceberg ingestion and isolated historical rebuild from remote Bronze."""
from datetime import datetime
from dataclasses import replace
import json

from storage.control import now, canonical
from storage.manifests import artifact, identity
from storage.normalize import normalize, POLICY
from storage.spark import execute, table_identity, committed_step

SCHEMA = '''row_id STRING, dataset STRING, feed STRING, file_id STRING, file_version_id STRING,
source_uri STRING, source_sha256 STRING, member STRING, row_number BIGINT, parser_version STRING,
policy_version STRING, ingested_at TIMESTAMP, business_key STRING, equality_payload STRING,
payload_hash STRING, observed_at TIMESTAMP, occurred_on DATE, event_id BIGINT, gkg_record_id STRING,
collection_id INT, document_identifier STRING, source_name STRING, event_code STRING,
event_base_code STRING, event_root_code STRING, action_country STRING, action_latitude DOUBLE,
action_longitude DOUBLE, themes ARRAY<STRING>, persons ARRAY<STRING>, organizations ARRAY<STRING>,
source_fields ARRAY<STRING>, quality_flags ARRAY<STRING>, rejection_reason STRING, raw_b64 STRING'''
DATASETS = ('events', 'mentions', 'gkg')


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
        if any(r['state'] != 'COMPLETE' for r in control.rows('operations')):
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


def canonical_sql(observations, dataset):
    """Canonical relation for one dataset, recomputed over ALL observations (ADR-004 D2).

    Identical payloads under one business key collapse (VALID, source_occurrences=n); distinct
    payloads are DISPUTED. The displayed variant follows explicit provenance order, not row_id
    hash order. GKG rows whose source GKGRECORDID maps to more than one (collection, document)
    are flagged RECORD_ID_REUSED; the flag is recomputed globally, so later reuse flags both rows.
    """
    if dataset not in DATASETS:
        raise ValueError('Unknown canonical dataset')
    reuse = ('' if dataset != 'gkg' else f""", reused AS (
          SELECT gkg_record_id FROM obs GROUP BY gkg_record_id
          HAVING count(DISTINCT struct(collection_id, document_identifier)) > 1)""")
    flags = ('v.quality_flags' if dataset != 'gkg' else
             "CASE WHEN r.gkg_record_id IS NULL THEN v.quality_flags "
             "ELSE array_union(v.quality_flags, array('RECORD_ID_REUSED')) END")
    join = '' if dataset != 'gkg' else ' LEFT JOIN reused r ON v.gkg_record_id=r.gkg_record_id'
    return f"""WITH obs AS (SELECT * FROM {observations} WHERE dataset='{dataset}'), variants AS (
          SELECT *, count(*) OVER (PARTITION BY business_key) AS source_occurrences,
            row_number() OVER (PARTITION BY business_key
              ORDER BY observed_at, feed, file_version_id, row_number) AS choice
          FROM obs
        ), conflicts AS (
          SELECT business_key, count(DISTINCT equality_payload) AS variants FROM obs GROUP BY business_key
        ){reuse}
        SELECT v.* EXCEPT (choice, quality_flags), {flags} AS quality_flags,
          CASE WHEN c.variants>1 THEN 'DISPUTED' ELSE 'VALID' END AS status
        FROM variants v JOIN conflicts c ON v.business_key=c.business_key{join} WHERE v.choice=1"""


class Silver:
    def __init__(self, settings, bronze, spark):
        self.settings, self.bronze, self.spark = settings, bronze, spark
        self.control = bronze.control
        self.prefix = 'lake.' + settings.namespace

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
        for name in ('observations', 'quarantine'):
            s.sql(f'''CREATE TABLE IF NOT EXISTS {p}.{name} ({SCHEMA}) USING iceberg
                       PARTITIONED BY (days(observed_at)) TBLPROPERTIES ('format-version'='2')''')
        for name in DATASETS:
            s.sql(f'''CREATE TABLE IF NOT EXISTS {p}.{name} ({SCHEMA},
                      status STRING, source_occurrences BIGINT) USING iceberg
                      PARTITIONED BY (days(observed_at)) TBLPROPERTIES ('format-version'='2')''')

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

    def ingest(self, batch_id, operation_id=None, fault=lambda point: None):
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
        rdd = self.spark.sparkContext.parallelize(manifests, max(1, min(len(manifests), 2))).mapPartitions(
            lambda partition: archive_rows(partition, settings, stamp))
        incoming = self.spark.createDataFrame(rdd, SCHEMA)
        return self.apply(batch_id, incoming, {'kind':'archive','manifest':manifest}, operation, bound, fault=fault)

    def apply(self, batch_id, incoming, input_plan, operation, bound=None, *, fault=lambda point: None, owner=None):
        """Apply a bounded normalized frame using the existing canonical protocol.

        Input plan carries immutable transport ranges; batch remains source inventory.
        """
        from pyspark.sql import functions as F
        manifest = self.bronze.load_batch(batch_id)
        if manifest['artifact_digest'] != artifact()[1] or manifest['identity_policy_version'] != POLICY:
            raise ValueError('Input artifact/policy differs from frozen inventory')
        bound = bound or identity('silver-normalized-input-v1', batch_id, input_plan, self.settings.namespace)
        # Ingestion clocks are operational; raw bytes may be absent on transport.
        immutable = [c for c in incoming.columns if c not in ('ingested_at', 'raw_b64')]
        if incoming.groupBy('row_id').agg(
                F.countDistinct(F.to_json(F.struct(*immutable))).alias('n'),
                F.countDistinct('raw_b64').alias('raw_variants')).filter('n>1 OR raw_variants>1').limit(1).count():
            raise ValueError('Conflicting payloads under one source occurrence identity')
        incoming = incoming.dropDuplicates(['row_id']).persist()
        # Hold the same canonical lock through validation and commit. A definite
        # input rejection precedes owner/operation allocation and leaves prior state intact.
        with self.control.lock('canonical'):
            try:
                for name in ('observations', 'quarantine'):
                    table = self.prefix + '.' + name
                    # Spark's tableExists also probes views; JDBC V0 has no view schema.
                    catalog = self.spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergCatalog(
                        self.spark._jsparkSession, 'lake')
                    identifier = self.spark._jvm.org.apache.iceberg.catalog.TableIdentifier.parse(
                        self.settings.namespace + '.' + name)
                    if not catalog.tableExists(identifier):
                        continue
                    prior = self.spark.table(table).alias('p')
                    current = incoming.alias('i')
                    same = F.struct(*[F.col('i.' + c) for c in immutable]).eqNullSafe(
                        F.struct(*[F.col('p.' + c) for c in immutable]))
                    raw_conflict = (F.col('i.raw_b64').isNotNull() & F.col('p.raw_b64').isNotNull()
                                    & ~F.col('i.raw_b64').eqNullSafe(F.col('p.raw_b64')))
                    if current.join(prior, F.col('i.row_id') == F.col('p.row_id')).filter(
                            ~same | raw_conflict).limit(1).count():
                        raise ValueError('Conflicting payloads under one persisted source occurrence identity')
            except BaseException:
                incoming.unpersist()
                raise
            with canonical(self.control, owner):
                unfinished = [r for r in self.control.rows('operations')
                              if r.get('state') != 'COMPLETE' and r['id'] != operation]
                if unfinished:
                    raise RuntimeError('Another canonical operation is unfinished; reconcile it first')
                self.initialize()
                if self.control.get('heads', self.settings.namespace) and any(
                        r.get('requires_rebuild') for r in self.control.rows('dirty')):
                    raise RuntimeError('Source resolution requires an isolated rebuild before further canonical ingestion')
                record = self.control.get('operations', operation)
                if record and record['input_digest'] != bound:
                    raise ValueError('Operation identity reused with different input')
                if record and record['state'] == 'COMPLETE':
                    return record
                record = record or {'id': operation, 'batch_id': batch_id, 'input_digest': bound,
                                     'namespace': self.settings.namespace, 'state': 'PENDING', 'input_plan': input_plan,
                                     'receipts': {}, 'created_at': now(), 'base_snapshots': {
                                         n: table_identity(self.spark, self.prefix + '.' + n)
                                         for n in ('observations', 'quarantine', *DATASETS)}}
                self.control.put('operations', operation, record)
                try:
                    incoming.createOrReplaceTempView('m04_incoming')
                    counts = {r['rejection_reason'] or 'ACCEPTED': r['count'] for r in
                              incoming.groupBy('rejection_reason').count().collect()}
                    for name, predicate in (('observations', 'rejection_reason IS NULL'),
                                            ('quarantine', 'rejection_reason IS NOT NULL')):
                        sql = f'''MERGE INTO {self.prefix}.{name} t USING
                             (SELECT * FROM m04_incoming WHERE {predicate}) s ON t.row_id=s.row_id
                             WHEN NOT MATCHED THEN INSERT *'''
                        expected = lambda name=name, predicate=predicate: self.spark.sql(f'''
                            SELECT i.row_id FROM m04_incoming i LEFT ANTI JOIN {self.prefix}.{name} t
                            ON i.row_id=t.row_id WHERE i.{predicate}''').limit(1).count() == 0
                        self._step(operation, name, sql, expected, fault)
                        fault(name)
                    for name in DATASETS:
                        # Full canonical relation is intentionally the correctness reference first.
                        # Equality compares complete payload, not hash alone, across all dates/feeds.
                        candidates = self.spark.sql(canonical_sql(f'{self.prefix}.observations', name))
                        # Reorder exactly to the table's explicit schema before UPDATE/INSERT *.
                        columns = self.spark.table(self.prefix + '.' + name).columns
                        candidates.select(columns).createOrReplaceTempView('m04_candidate')
                        desired = self.spark.table('m04_candidate').persist()
                        desired.createOrReplaceTempView('m04_desired')
                        try:
                            sql = f'''MERGE INTO {self.prefix}.{name} t USING m04_desired s
                               ON t.business_key=s.business_key
                               WHEN MATCHED AND (t.row_id<>s.row_id OR t.status<>s.status OR
                                  t.source_occurrences<>s.source_occurrences OR
                                  NOT (t.quality_flags <=> s.quality_flags)) THEN UPDATE SET *
                               WHEN NOT MATCHED THEN INSERT *'''
                            expected = lambda name=name, desired=desired: (
                                desired.exceptAll(self.spark.table(self.prefix + '.' + name)).limit(1).count() == 0
                                and self.spark.table(self.prefix + '.' + name).exceptAll(desired).limit(1).count() == 0)
                            self._step(operation, name, sql, expected, fault)
                            fault(name)
                        finally:
                            desired.unpersist()
                    record = self.control.get('operations', operation)
                    canonical_counts = {}
                    for name in DATASETS:
                        statuses = {r['status']: r['count'] for r in self.spark.table(
                            self.prefix + '.' + name).groupBy('status').count().collect()}
                        duplicates = self.spark.sql(f'''SELECT coalesce(sum(n-1),0) duplicates FROM
                            (SELECT count(*) n FROM {self.prefix}.observations WHERE dataset='{name}'
                             GROUP BY business_key,equality_payload)''').first()['duplicates']
                        canonical_counts[name] = {'status_counts': statuses, 'duplicate_occurrences': duplicates}
                        if name == 'gkg':  # ADR-004 D2.2: reported, never hidden
                            canonical_counts[name]['record_id_reused_rows'] = self.spark.table(self.prefix + '.gkg').filter(
                                "array_contains(quality_flags, 'RECORD_ID_REUSED')").count()
                    changed = any(receipt['snapshot_id'] != record['base_snapshots'][name]['snapshot_id']
                                  for name, receipt in record['receipts'].items())
                    record.update(state='COMPLETE', counts=counts, canonical_counts=canonical_counts,
                                  input_changed=changed, completed_at=now())
                    with self.control.transaction():
                        self.control.put('operations', operation, record)
                        if changed:
                            self.control.put('dirty', operation, {'id': operation, 'kind': 'silver-input-change',
                                'scope': 'all windows depending on this snapshot vector',
                                'old_snapshot_vector': record['base_snapshots'],
                                'receipts': record['receipts'], 'batch_id': batch_id})
                        previous_head=self.control.get('heads',self.settings.namespace)
                        source_versions=sorted((set(manifest['versions']) if input_plan['kind']=='archive' else
                            {r.file_version_id for r in incoming.select('file_version_id').distinct().collect()})|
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
                        self.control.put('operations', operation, record)
                    raise
                finally:
                    incoming.unpersist()
