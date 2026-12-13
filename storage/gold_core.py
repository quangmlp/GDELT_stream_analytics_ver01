"""Standalone B′ Gold core on Iceberg: one entry point for bulk and incremental Gold (window computation §3–§7).

    GoldCore.run(silver, changed_quarters)   with silver = SilverSnapshot(identity, frames)

    Q*  changed quarters (bulk: every quarter of the range; incremental: the quarters whose canonical rows, coverage
        or quality changed)
    D   occurrences added to or removed from occ(Q*)
    S   Q* ∪ successors of D within the 95-quarter lookback (their gaps change)
    E   affected ends: affected_ends(S, w) per width plus baseline dependents E + d days (d = 1…28), within
        (range start, clock]
    →   endpoint assembly (storage.gold_assembly, m05-v3) for E from the stored cells

Tables (namespace ``lake.<namespace>``; Iceberg format 2, merge-on-read deletes, explicit file layout; the q tables are
partitioned by day, the outputs by (day, width)):

| table | grain | rewritten for |
|---|---|---|
| occ | (q, family, kind, label, item) | Q* |
| evidence | (q, qrev, family, kind, label, collection_id, document_identifier, source_name) | new qrevs of Q*; stale qrevs removed unless a retained release pins them |
| cells_distinct | (q, family, kind, label, gap) → n | S |
| cells_event_counts | (q, kind, dimension) → n | Q* |
| cells_event_coords | (q, dimension) → latitude, longitude | Q* |
| windows, baselines, bursts | m05-v3 rows keyed by (window_end, width_minutes, …) | E |

Every table holds the current state. A publication changes it per table with receipted Iceberg commits (persistence
mode ``full``, the default and the audit mode):
1. the candidate rows are materialized once in ``<namespace>_work`` and their multiset-sha256-sum-v2 lanes taken;
2. ``DELETE`` of the rewritten scope (merge-on-read: position delete files, untouched data files stay), then
   ``INSERT`` with an explicit layout (both tagged with the publication id and step, so a retry never repeats a
   committed step);
3. compaction (tagged ``<table>:compact``) of every day whose partitions hold more than ``max_files_per_partition``
   data plus delete files, verified by equal v2 lanes of those days before and after;
4. verification of the committed snapshot: the rows in scope equal the candidate (count and v2 lanes, so stored ==
   computed), no duplicate keys in scope, and the full-table row count equals the receipted count; the full-table
   v2 lanes are carried forward additively (previous − removed + written).
Output cadence (ADR-012): ``full`` (default; every width at every affected end) or ``natural`` (windows, baselines and
bursts only for on-cadence (end, width): 15m every quarter, 1h at :00, 24h at 00:00). The quarter tables (occ, evidence,
cells) are computed and stored for every quarter either way.
Persistence mode ``lean`` (ADR-009 O1, the first publication of a namespace only, e.g. the M6 bootstrap) skips step 1:
the rows are counted while they are written (Spark ``Observation``); step 4 checks count == the INSERT commit's
``added-records`` == the committed scope count, no duplicate keys, the full-table count, and takes the v2 lanes of
the committed scope as the receipt. It does not prove that the stored values are the computed values; ``full`` does.
Then a ``gdelt-gold-core-v1`` manifest with the exact snapshot id of every table is written and verified, and the
Gold head is swapped in one control transaction, only if it still equals the head the publication started from.
Readers resolve the head to the manifest and read every table at its pinned snapshot, so partially applied
publications are never visible. The ``<namespace>_work`` tables are dropped (purged) once a publication is terminal
(accepted, rejected or abandoned); a crashed publication keeps them for its retry.

Recovery: a failed run is retried with the same arguments (same publication id) and resumes. A different
publication is refused while one is unfinished; ``abandon`` marks it failed, after which the next publication first
rolls every table back to the head manifest's snapshots. A rejected (stale) publication is rolled back the same way.

Scope: quality policy m05-v2 only (A11). Its quality attribution is per quarter, so Q* covers it; m05-v1's global
quality flags are not slot-incremental. No serving, streaming or Kafka here.
"""
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
import json
import re
import uuid

from storage.control import now
from storage.gold import (HASH_V2, MULTISET_LANES, SCHEMAS_V3, WIDTHS, aligned, multiset_lanes, multiset_value, utc)
from storage import gold_assembly as assembly
from storage import gold_cells as cells
from storage.manifests import artifact, identity, serialize, sha256, verify_manifest

MANIFEST_SCHEMA = 'gdelt-gold-core-v1'
PUBLICATION_POLICY = 'gold-core-publication-v1'
QUALITY_POLICY = 'm05-v2'
Q = timedelta(minutes=15)
BASELINE_DAYS = 28
DONE = ('COMPLETE', 'FAILED')
MODES = ('full', 'lean')
DAY_MICROS = 86_400_000_000

# name -> (DDL, time column, unique key)
INTERMEDIATE = {
    'occ': ('q TIMESTAMP, family STRING, kind STRING, label STRING, '
            'item STRUCT<event_id: BIGINT, collection_id: BIGINT, document_identifier: STRING>',
            'q', ('q', 'family', 'kind', 'label', 'item')),
    'cells_distinct': ('q TIMESTAMP, family STRING, kind STRING, label STRING, gap INT, n BIGINT',
                       'q', ('q', 'family', 'kind', 'label', 'gap')),
    'cells_event_counts': ('q TIMESTAMP, kind STRING, dimension STRING, n BIGINT', 'q', ('q', 'kind', 'dimension')),
    'cells_event_coords': ('q TIMESTAMP, dimension STRING, action_latitude DOUBLE, action_longitude DOUBLE',
                           'q', ('q', 'dimension')),
    'evidence': ('q TIMESTAMP, qrev STRING, family STRING, kind STRING, label STRING, collection_id BIGINT, '
                 'document_identifier STRING, source_name STRING',
                 'q', ('q', 'qrev', 'family', 'kind', 'label', 'collection_id', 'document_identifier', 'source_name')),
}
OUTPUT_KEYS = {'windows': ('window_end', 'width_minutes', 'metric', 'dimension_kind', 'dimension'),
               'baselines': ('window_end', 'width_minutes', 'dimension_kind', 'dimension'),
               'bursts': ('window_end', 'width_minutes', 'dimension_kind', 'dimension')}
TABLES = {**INTERMEDIATE, **{n: (SCHEMAS_V3[n], 'window_end', k) for n, k in OUTPUT_KEYS.items()}}
ORDER = ('occ', 'cells_distinct', 'cells_event_counts', 'cells_event_coords', 'evidence', 'windows', 'baselines', 'bursts')
TABLE_PROPERTIES = {'format-version': '2',
                    # The writer controls the layout (see _layout); Iceberg must not reshuffle it.
                    'write.distribution-mode': 'none',
                    # Row-level deletes write position delete files instead of rewriting the touched data files;
                    # _compact bounds the files per partition.
                    'write.delete.mode': 'merge-on-read',
                    'write.update.mode': 'merge-on-read',
                    'write.merge.mode': 'merge-on-read',
                    'write.target-file-size-bytes': str(128 * 1024 * 1024)}
# Per-table additions. evidence: small row groups, so a reader holds little of a day's evidence file at once (cloud M6
# attempt e: a validation read of a large evidence row group ran out of executor heap).
TABLE_EXTRA_PROPERTIES = {'evidence': {'write.parquet.row-group-size-bytes': str(16 * 1024 * 1024)}}


@dataclass(frozen=True)
class SilverSnapshot:
    """A pinned canonical Silver input: ``identity`` names it (e.g. Silver head operation and snapshot vector);
    ``frames`` are the canonical ``events``, ``mentions``, ``gkg`` and ``quarantine`` read at that snapshot."""
    identity: dict
    frames: dict


def _literal(values):
    return ', '.join(f"TIMESTAMP '{utc(v).strftime('%Y-%m-%d %H:%M:%S')}'" for v in values)


def _iso(value):
    return utc(value).isoformat()


class GoldCore:
    def __init__(self, spark, control, objects, *, namespace, manifest_root, files_per_day=1, mode='full',
                 max_files_per_partition=16, cadence='full', fault=lambda point: None):
        if not re.fullmatch(r'[a-z][a-z0-9_]{0,40}', namespace):
            raise ValueError('Gold core requires a valid namespace')
        if spark.conf.get('spark.sql.session.timeZone') != 'UTC':
            raise ValueError('Gold core requires a UTC Spark session')
        if files_per_day < 1:
            raise ValueError('files_per_day must be positive')
        if mode not in MODES:
            raise ValueError('Gold core persistence mode must be full or lean')
        if max_files_per_partition <= files_per_day:
            raise ValueError('max_files_per_partition must exceed files_per_day')
        if cadence not in assembly.CADENCES:
            raise ValueError('Gold core output cadence must be full or natural')
        self.cadence = cadence
        self.spark, self.control, self.objects, self.fault = spark, control, objects, fault
        self.namespace, self.files_per_day, self.mode = namespace, files_per_day, mode
        self.max_files = max_files_per_partition
        self.prefix, self.work = 'lake.' + namespace, 'lake.' + namespace + '_work'
        self.head_key = 'gold-core:' + namespace
        self.manifest_root = manifest_root.rstrip('/')

    # -- head and manifests -----------------------------------------------------------------------------------------
    def head(self):
        return self.control.get('heads', self.head_key)

    def manifest(self, ref):
        return verify_manifest(self.objects.read(ref['uri']), ref['sha256'], MANIFEST_SCHEMA)

    def read(self, include_evidence=True):
        """(manifest, {table: DataFrame at the pinned snapshot}) of the accepted head; evidence restricted to the
        quarter revisions the manifest pins."""
        from pyspark.sql import functions as F
        head = self.head()
        if not head:
            raise ValueError('No accepted Gold core head')
        manifest = self.manifest(head['manifest_ref'])
        if manifest['publication_id'] != head['publication_id']:
            raise RuntimeError('Gold core head and manifest disagree')
        frames = {name: self._at(name, manifest['tables'][name]['snapshot_id']) for name in ORDER}
        if include_evidence:
            pinned = self.spark.createDataFrame([(v,) for v in sorted(set(manifest['evidence_revisions'].values()))], 'qrev STRING')
            frames['evidence'] = frames['evidence'].join(F.broadcast(pinned), 'qrev').select(*frames['evidence'].columns)
        return manifest, frames

    def _at(self, name, snapshot_id):
        table = f'{self.prefix}.{name}'
        if snapshot_id is None:
            return self.spark.createDataFrame([], TABLES[name][0])
        return self.spark.read.format('iceberg').option('versionAsOf', snapshot_id).load(table)

    # -- entry point ----------------------------------------------------------------------------------------------
    def run(self, silver, changed_quarters, *, clock, coverage, start=None, retain=()):
        """Publish Gold for ``changed_quarters`` (Q*) over the pinned ``silver``.

        clock: analytical as-of clock (UTC); every end and every quarter's slot end must be <= clock.
        coverage(all_ends) -> coverage rows (storage.gold.coverage_rows layout plus m05-v2 rule (a)) for the
            current and 28-day training ends the assembly requests.
        start: range start, required for the first (bulk) publication of the namespace; ends are > start.
        retain: manifest refs of active pinned releases whose evidence quarter revisions must stay readable.
        """
        clock = utc(clock)
        quarters = sorted({aligned(q) for q in changed_quarters})
        if any(q + Q > clock for q in quarters):
            raise ValueError('Changed quarters must be complete at the clock')
        head = self.head()
        previous = self.manifest(head['manifest_ref']) if head else None
        if previous is None:
            if start is None:
                raise ValueError('The first publication of a namespace needs its range start')
            start = aligned(start)
        else:
            if start is not None and aligned(start) != utc(previous['range_start']):
                raise ValueError('Range start differs from the published range')
            start = utc(previous['range_start'])
            if clock < utc(previous['clock']):
                raise ValueError('Clock moved backwards')
        if any(q < start for q in quarters):
            raise ValueError('Changed quarters must lie in the published range')
        retained = sorted({v for ref in retain for v in self.manifest(ref)['evidence_revisions'].values()})
        plan = {'namespace': self.namespace, 'range_start': _iso(start), 'clock': _iso(clock),
                'changed_quarters': [_iso(q) for q in quarters], 'silver': json.loads(serialize(silver.identity)),
                'previous': head['manifest_ref'] if head else None, 'quality_policy': QUALITY_POLICY,
                'output_contract': 'm05-v3', 'hash_policy_version': HASH_V2, 'retained_evidence_revisions': retained,
                'persistence_mode': self.mode, 'output_cadence': self.cadence, 'artifact_digest': artifact()[1]}
        # The request without the head it starts from: a retry after a crash that followed an accepted head swap
        # finds its own publication at the head instead of publishing the same request again on top of it.
        request = identity(PUBLICATION_POLICY + ':request', {k: v for k, v in plan.items() if k != 'previous'})
        if head and head.get('request') == request:
            self._drop_work()
            return self.control.get('operations', head['publication_id'])
        if previous is not None and self.mode == 'lean':
            # ADR-009 O1 (2026-12-13) covers the bulk publication only; incremental publications stay audited.
            raise ValueError('lean persistence is approved for the first (bulk) publication of a namespace only')
        plan['request'] = request
        publication = identity(PUBLICATION_POLICY, plan)
        record = self.control.get('operations', publication)
        if record and record['state'] in DONE:
            self._drop_work()
            return record
        for other in self.control.rows('operations'):
            if (other.get('kind') == 'gold-core' and other.get('namespace') == self.namespace
                    and other['id'] != publication and other['state'] not in DONE):
                raise RuntimeError(f"Unfinished Gold core publication {other['id']}; retry it or abandon it first")
        self._create_tables()
        if record is None:
            self._align(previous)
            record = {'id': publication, 'kind': 'gold-core', 'namespace': self.namespace, 'state': 'PENDING',
                      'plan': plan, 'expected_previous': head, 'receipts': {}, 'candidates': {}, 'created_at': now()}
            self.control.put('operations', publication, record)
        elif record['plan'] != plan:
            raise ValueError('Gold core publication input changed')
        frames = silver.frames
        self._intermediates(record, previous, frames, quarters, retained)
        self._outputs(record, previous, frames, clock, start, coverage)
        record = self._publish(record, previous, silver)
        self._drop_work()
        return record

    def abandon(self, publication):
        record = self.control.get('operations', publication)
        if not record or record['state'] in DONE:
            raise ValueError('Only an unfinished Gold core publication can be abandoned')
        record.update(state='FAILED', generation_state='ABANDONED', completed_at=now())
        self.control.put('operations', publication, record)
        self._drop_work()
        return record

    def _drop_work(self):
        """Purge the work namespace (candidates, assembly intermediates); only terminal publications call this."""
        if not self.spark.sql(f"SHOW NAMESPACES IN lake LIKE '{self.namespace}_work'").collect():
            return
        for row in self.spark.sql(f'SHOW TABLES IN {self.work}').collect():
            self.spark.sql(f'DROP TABLE IF EXISTS {self.work}.{row.tableName} PURGE')
        self.spark.sql(f'DROP NAMESPACE IF EXISTS {self.work}')

    # -- tables -----------------------------------------------------------------------------------------------------
    def _create_tables(self):
        self.spark.sql(f'CREATE NAMESPACE IF NOT EXISTS {self.prefix}')
        self.spark.sql(f'CREATE NAMESPACE IF NOT EXISTS {self.work}')
        for name in ORDER:
            ddl, time_column, _ = TABLES[name]
            props = ', '.join(f"'{k}'='{v}'" for k, v in {**TABLE_PROPERTIES, **TABLE_EXTRA_PROPERTIES.get(name, {})}.items())
            partitions = f'days({time_column})' + (', width_minutes' if name in OUTPUT_KEYS else '')
            self.spark.sql(f'CREATE TABLE IF NOT EXISTS {self.prefix}.{name} ({ddl}) USING iceberg '
                           f'PARTITIONED BY ({partitions}) TBLPROPERTIES ({props})')

    def _align(self, previous):
        """Before a new publication: every table equals the head manifest (abandoned or rejected writes undone)."""
        from storage.spark import table_identity
        for name in ORDER:
            table = f'{self.prefix}.{name}'
            pinned = previous['tables'][name]['snapshot_id'] if previous else None
            current = table_identity(self.spark, table)['snapshot_id']
            if current == pinned:
                continue
            if pinned is not None:
                self.spark.sql(f"CALL lake.system.rollback_to_snapshot('{self.namespace}.{name}', {pinned})")
            elif self.spark.table(table).limit(1).count():
                # Nothing was ever published for this table: its rows are unpublished leftovers.
                self.spark.sql(f'DELETE FROM {table}')

    def _layout(self, frame, name, scope_days):
        """Explicit write layout: tasks hashed by (day[, width][, file slot]), rows clustered by partition and sorted
        by key inside each task, so a commit writes at most files_per_day files per partition (day for the q tables,
        (day, width) for the outputs), whatever tasks the hash puts together."""
        from pyspark.sql import functions as F
        _, time_column, keys = TABLES[name]
        partition = [F.to_date(F.col(time_column))] + ([F.col('width_minutes')] if name in OUTPUT_KEYS else [])
        parts = list(partition)
        if self.files_per_day > 1:
            parts.append(F.pmod(F.xxhash64(*[F.col(k) for k in keys]), F.lit(self.files_per_day)))
        n = max(1, scope_days * (len(WIDTHS) if name in OUTPUT_KEYS else 1) * self.files_per_day)
        return frame.repartition(n, *parts).sortWithinPartitions(*partition, *keys)

    def _compact(self, record, name, step):
        """Bound the files per partition: bin-pack every day holding a partition with more than max_files data plus
        delete files (tagged, so a retry finds it), and prove it preserved those days' rows (v2 lanes)."""
        from pyspark.sql import functions as F
        from storage.spark import table_identity
        table, time_column = f'{self.prefix}.{name}', TABLES[name][1]
        found = step('compact')
        plan = record.setdefault('compactions', {}).get(name)
        if found is None:
            rows = self.spark.sql(f'SELECT partition, file_count, position_delete_file_count FROM {table}.partitions').collect()
            days = sorted({r.partition[0] for r in rows if r.file_count + r.position_delete_file_count > self.max_files})
            if not days:
                return None
            plan = record['compactions'][name] = {'days': [d.isoformat() for d in days],
                                                  'from_snapshot': table_identity(self.spark, table)['snapshot_id']}
            self.control.put('operations', record['id'], record)
            jvm = self.spark._jvm
            E = jvm.org.apache.iceberg.expressions.Expressions
            where = None
            for day in days:
                lo = int(datetime.combine(day, datetime.min.time(), timezone.utc).timestamp()) * 1_000_000
                one = getattr(E, 'and')(E.greaterThanOrEqual(time_column, lo), E.lessThan(time_column, lo + DAY_MICROS))
                where = one if where is None else getattr(E, 'or')(where, one)
            iceberg = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(self.spark._jsparkSession, table)
            (jvm.org.apache.iceberg.spark.actions.SparkActions.get(self.spark._jsparkSession).rewriteDataFiles(iceberg)
             .filter(where).binPack().option('rewrite-all', 'true').option('remove-dangling-deletes', 'true')
             .snapshotProperty('m04.operation', record['id']).snapshotProperty('m04.step', name + ':compact')
             .snapshotProperty('m04.input', record['id']).execute())
            found = step('compact')
            if found is None:
                raise RuntimeError(f'Gold core compaction outcome unknown for {table}; inspect snapshot metadata')
            self.fault(name + ':compact')
        if not plan.get('verified'):
            days = F.to_date(F.col(time_column)).isin([date.fromisoformat(d) for d in plan['days']])
            if (multiset_lanes(self._at(name, plan['from_snapshot']).filter(days))
                    != multiset_lanes(self._at(name, found['snapshot_id']).filter(days))):
                raise RuntimeError(f'{table}: compaction changed the rows of the compacted days')
            plan.update(verified=True, snapshot_id=found['snapshot_id'])
            self.control.put('operations', record['id'], record)
        return found

    def _replace(self, record, previous, name, build, delete_where, insert_where, scope_days):
        """Receipted DELETE(scope) + INSERT(candidate) [+ compaction] of one table, verified on the committed snapshot."""
        from pyspark.sql import Observation, functions as F
        from storage.spark import committed_step, execute, table_identity
        if record['receipts'].get(name, {}).get('verified'):
            return record['receipts'][name]
        publication, table = record['id'], f'{self.prefix}.{name}'
        lean = record['plan']['persistence_mode'] == 'lean'
        step = lambda s: committed_step(self.spark, table, publication, f'{name}:{s}', publication)
        schema = self.spark.table(table).schema
        cast = lambda frame: frame.select(*[F.col(f.name).cast(f.dataType) for f in schema])
        inserted = step('insert')
        candidate = record['candidates'].get(name)
        if not inserted:
            frame = cast(build())
            if not lean:
                frame.writeTo(f'{self.work}.{name}').using('iceberg').createOrReplace()
                frame = self.spark.table(f'{self.work}.{name}')
                count, sums = multiset_lanes(frame)
                candidate = record['candidates'][name] = {'rows': count, 'sums': sums}
                self.control.put('operations', publication, record)
            if delete_where and not step('delete'):
                execute(self.spark, f'DELETE FROM {table} WHERE {delete_where}', publication, name + ':delete', publication)
                self.fault(name + ':delete')
            if lean or candidate['rows']:
                if lean:
                    # Rows counted while the writer consumes them (no extra pass); independent of commit metadata.
                    observation = Observation(f'gold_core_{name}_{uuid.uuid4().hex}')
                    frame = frame.observe(observation, F.count(F.lit(1)).alias('rows'))
                self._layout(frame, name, scope_days).createOrReplaceTempView('gold_core_candidate')
                columns = ', '.join(f.name for f in schema)
                execute(self.spark, f'INSERT INTO {table} ({columns}) SELECT {columns} FROM gold_core_candidate',
                        publication, name + ':insert', publication)
                inserted = step('insert')
                if lean:
                    candidate = record['candidates'][name] = {'rows': int(observation.get['rows'])}
                    self.control.put('operations', publication, record)
                if not inserted and candidate['rows']:
                    raise RuntimeError(f'Gold core commit outcome unknown for {table}; inspect snapshot metadata')
                if inserted:
                    self.fault(name + ':insert')
        elif candidate is None:
            if not lean:
                raise RuntimeError(f'{table}: committed insert without a recorded candidate receipt')
            # Lean, crashed between the commit and its count receipt: count the same deterministic candidate again.
            candidate = record['candidates'][name] = {'rows': cast(build()).count()}
            self.control.put('operations', publication, record)
        if inserted:
            summary = self.spark.sql(f"SELECT summary FROM {table}.snapshots WHERE snapshot_id = {inserted['snapshot_id']}").first()['summary']
            if int(summary.get('added-records', 0)) != candidate['rows']:
                raise RuntimeError(f"{table}: the insert commit added {summary.get('added-records')} rows, "
                                   f"{candidate['rows']} were computed")
        compacted = self._compact(record, name, step)
        snapshot = (compacted or inserted or table_identity(self.spark, table))['snapshot_id']
        committed = self._at(name, snapshot)
        scoped = committed.filter(insert_where) if insert_where else committed.limit(0)
        written = multiset_lanes(scoped)
        if (written[0] != candidate['rows']) if lean else (written != (candidate['rows'], candidate['sums'])):
            raise RuntimeError(f'{table}: committed rows differ from the computed candidate')
        keys = list(TABLES[name][2])
        if scoped.groupBy(*keys).count().filter('count > 1').limit(1).count():
            raise RuntimeError(f'{table}: duplicate keys in the committed scope')
        before = previous['tables'][name] if previous else {'row_count': 0, 'sums': [0] * MULTISET_LANES, 'snapshot_id': None}
        removed = (multiset_lanes(self._at(name, before['snapshot_id']).filter(delete_where))
                   if delete_where and before['snapshot_id'] is not None else (0, [0] * MULTISET_LANES))
        rows = before['row_count'] - removed[0] + written[0]
        sums = [b - r + w for b, r, w in zip(before['sums'], removed[1], written[1])]
        if committed.count() != rows:
            raise RuntimeError(f'{table}: committed row count differs from the receipt')
        receipt = {'table_identifier': table, 'table_uuid': table_identity(self.spark, table)['table_uuid'],
                   'snapshot_id': snapshot, 'row_count': rows, 'sums': sums, 'content_hash': multiset_value(rows, sums),
                   'written_rows': written[0], 'removed_rows': removed[0], 'persistence_mode': record['plan']['persistence_mode'],
                   'verified': True}
        record['receipts'][name] = receipt
        self.control.put('operations', publication, record)
        self.fault(name + ':verified')
        return receipt

    # -- Q* -> D -> S, intermediates --------------------------------------------------------------------------------
    def _scoped(self, frames, quarters):
        """Canonical rows observed in the quarters (events stay complete: mentions' DISPUTED-event exclusion)."""
        from pyspark.sql import functions as F
        lo, hi = quarters[0], quarters[-1] + Q
        inside = lambda f: f.filter((F.col('observed_at') >= F.lit(lo)) & (F.col('observed_at') < F.lit(hi)))
        return ({'events': frames['events'], 'mentions': inside(frames['mentions']), 'gkg': inside(frames['gkg'])},
                {'events': inside(frames['events']), 'mentions': frames['mentions'], 'gkg': frames['gkg']})

    def _intermediates(self, record, previous, frames, quarters, retained):
        from pyspark.sql import functions as F
        plan_q = f'q IN ({_literal(quarters)})' if quarters else 'false'
        in_q = lambda frame: frame.filter(F.col('q').isin(quarters)) if quarters else frame.limit(0)
        days = lambda qs: len({utc(q).date() for q in qs})
        labelled, counted = self._scoped(frames, quarters) if quarters else (frames, frames)
        old_occ = self._at('occ', previous['tables']['occ']['snapshot_id'] if previous else None)
        new_part = lambda: in_q(cells.occurrences(self.spark, labelled, 'gk'))
        if 'recomputed_quarters' not in record:
            if previous is None or not quarters:
                successors = []
            else:
                scope = lambda f: in_q(f).select(*cells.OCC_SCHEMA)
                part = new_part()
                delta = scope(old_occ).exceptAll(part).unionByName(part.exceptAll(scope(old_occ))).distinct()
                new_occ = old_occ.filter(~F.col('q').isin(quarters)).unionByName(part.select(*old_occ.columns))
                successors = [cells._utc(r.successor) for r in cells.successors(new_occ, delta, quarters).collect()]
            record['recomputed_quarters'] = [_iso(q) for q in sorted(set(quarters) | set(successors))]
            self.control.put('operations', record['id'], record)
        recomputed = [utc(q) for q in record['recomputed_quarters']]
        self._replace(record, previous, 'occ', new_part, plan_q if previous else None, plan_q, days(quarters))
        occ = self._at('occ', record['receipts']['occ']['snapshot_id'])
        in_s = f'q IN ({_literal(recomputed)})' if recomputed else 'false'
        self._replace(record, previous, 'cells_distinct',
                      lambda: cells.cells_distinct(cells.gaps(occ, recomputed)) if recomputed else
                      self.spark.createDataFrame([], TABLES['cells_distinct'][0]),
                      in_s if previous else None, in_s, days(recomputed))
        self._replace(record, previous, 'cells_event_counts',
                      lambda: in_q(cells.cells_events(self.spark, counted, 'gc')).select('q', 'kind', 'dimension', 'n'),
                      plan_q if previous else None, plan_q, days(quarters))
        self._replace(record, previous, 'cells_event_coords', lambda: in_q(cells.coordinates(self.spark, counted, 'gx')),
                      plan_q if previous else None, plan_q, days(quarters))
        self._evidence(record, previous, labelled, quarters, retained, in_q)

    def _evidence(self, record, previous, labelled, quarters, retained, in_q):
        work = f'{self.work}.evidence_rows'
        rows = lambda: in_q(cells.evidence(self.spark, labelled, 'ge')).select(*cells.EVIDENCE_COLUMNS)
        if 'evidence_revisions' not in record:
            rows().writeTo(work).using('iceberg').createOrReplace()
            revisions = cells.quarter_revisions(self.spark.table(work), quarters)
            mapping = dict(previous['evidence_revisions']) if previous else {}
            mapping.update({_iso(q): v for q, v in revisions.items()})
            present = ({r.qrev for r in self._at('evidence', previous['tables']['evidence']['snapshot_id'])
                        .select('qrev').distinct().collect()} if previous else set())
            keep = set(mapping.values()) | set(retained)
            record['evidence_revisions'] = mapping
            record['evidence_new'] = sorted({revisions[q] for q in quarters} - present)
            record['evidence_stale'] = sorted(present - keep)
            self.control.put('operations', record['id'], record)
        new, stale = record['evidence_new'], record['evidence_stale']
        listed = lambda values: 'qrev IN (' + ', '.join(f"'{v}'" for v in values) + ')' if values else 'false'

        def build():
            if not self.spark.catalog.tableExists(work):
                rows().writeTo(work).using('iceberg').createOrReplace()
            mapping = {utc(q): v for q, v in record['evidence_revisions'].items() if v in set(new)}
            return cells.with_qrev(self.spark, self.spark.table(work), mapping)
        self._replace(record, previous, 'evidence', build, listed(stale) if stale else None, listed(new),
                      len({utc(q).date() for q in quarters}))

    # -- E -> assembly -> outputs -------------------------------------------------------------------------------------
    def _outputs(self, record, previous, frames, clock, start, coverage):
        recomputed = [utc(q) for q in record['recomputed_quarters']]
        affected = cells.affected_endpoints(recomputed, clock)
        ends = sorted({e for w in WIDTHS for e in affected[w] if e > start})
        record['affected_ends'] = [_iso(e) for e in ends]
        if all(record['receipts'].get(n, {}).get('verified') for n in OUTPUT_KEYS):
            return
        receipts = record['receipts']
        distinct = self._at('cells_distinct', receipts['cells_distinct']['snapshot_id'])
        events = self._at('cells_event_counts', receipts['cells_event_counts']['snapshot_id'])
        coords = self._at('cells_event_coords', receipts['cells_event_coords']['snapshot_id'])
        outputs = None

        def computed(name):
            nonlocal outputs
            if outputs is None:
                if not ends:
                    outputs = {n: self.spark.createDataFrame([], SCHEMAS_V3[n]) for n in OUTPUT_KEYS}
                else:
                    all_ends = sorted({e - timedelta(days=d) for e in ends for d in range(BASELINE_DAYS + 1)})
                    store = lambda key, frame: (frame.writeTo(f'{self.work}.{key}').using('iceberg').createOrReplace()
                                                or self.spark.table(f'{self.work}.{key}'))
                    outputs = assembly.compute(self.spark, frames, ends, coverage(all_ends), record['id'],
                                               quality_policy=QUALITY_POLICY, store=store,
                                               cells_frames=(distinct, events), coords=coords,
                                               cadence=record['plan']['output_cadence'])
            return outputs[name]
        where = f'window_end IN ({_literal(ends)})' if ends else 'false'
        days = len({e.date() for e in ends})
        for name in OUTPUT_KEYS:
            self._replace(record, previous, name, lambda name=name: computed(name),
                          where if previous else None, where, days)
        self.fault('assembled')

    # -- manifest and head ----------------------------------------------------------------------------------------
    def _publish(self, record, previous, silver):
        publication = record['id']
        if 'manifest_ref' not in record:
            tables = {n: {k: v for k, v in record['receipts'][n].items() if k != 'verified'} for n in ORDER}
            manifest = {'manifest_schema_version': MANIFEST_SCHEMA, 'publication_id': publication,
                        'namespace': self.namespace, 'range_start': record['plan']['range_start'],
                        'clock': record['plan']['clock'], 'silver': record['plan']['silver'],
                        'changed_quarters': record['plan']['changed_quarters'],
                        'recomputed_quarters': record['recomputed_quarters'], 'affected_ends': record['affected_ends'],
                        'quality_policy': QUALITY_POLICY, 'output_contract': 'm05-v3', 'hash_policy_version': HASH_V2,
                        'persistence_mode': record['plan']['persistence_mode'], 'compactions': record.get('compactions', {}),
                        'output_cadence': record['plan']['output_cadence'],
                        'previous': record['plan']['previous'], 'artifact_digest': record['plan']['artifact_digest'],
                        'tables': tables,
                        'outputs': {n: {k: tables[n][k] for k in ('table_identifier', 'table_uuid', 'snapshot_id',
                                                                  'row_count', 'content_hash')} for n in OUTPUT_KEYS},
                        'evidence_revisions': record['evidence_revisions'],
                        'retained_evidence_revisions': record['plan']['retained_evidence_revisions']}
            raw = serialize(manifest)
            ref = {'uri': f'{self.manifest_root}/gold-core-manifests/{self.namespace}/{publication}.json', 'sha256': sha256(raw)}
            self.objects.create(ref['uri'], raw, ref['sha256'], len(raw))
            self.manifest(ref)
            record['manifest_ref'] = ref
            self.control.put('operations', publication, record)
            self.fault('manifest')
        ref = record['manifest_ref']
        self.manifest(ref)
        with self.control.transaction():
            if self.control.get('heads', self.head_key) != record['expected_previous']:
                # A definite rejection, not an unknown outcome; the next publication rolls the tables back.
                record.update(state='COMPLETE', generation_state='REJECTED', rejection_reason='STALE_HEAD', completed_at=now())
                self.control.put('operations', publication, record)
                return record
            self.control.put('heads', self.head_key, {
                'id': self.head_key, 'kind': 'gold-core', 'publication_id': publication, 'manifest_ref': ref,
                'request': record['plan']['request'],
                'range_start': record['plan']['range_start'], 'clock': record['plan']['clock'],
                'silver': record['plan']['silver']})
            record.update(state='COMPLETE', generation_state='ACCEPTED', completed_at=now())
            self.control.put('operations', publication, record)
        self.fault('accepted')
        return record
