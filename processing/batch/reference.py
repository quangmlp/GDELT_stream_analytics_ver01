"""ADR-004 D3 bounded reference validation of one accepted M06 epoch (replaces the per-epoch
Bronze-to-Silver rebuild).

V3  audit-time source-row accounting: Bronze recount, exactly one disposition per row, every
    persisted parser reject re-derived from the frozen Bronze bytes (processing.accounting).
V2  canonical self-consistency on the pinned head (ADR-010: the observation index holds no payload, so the
    full rows are re-derived from the frozen Bronze archives): (a) every index row equals the Bronze
    re-normalization of its source row (thin columns) and every quarantine row re-normalizes from its own
    stored source; (b) canonical relations equal `canonical_sql` over the Bronze-derived full rows of the
    indexed occurrences; (c) occurrence invariant.
V1  batch Gold over the pinned accepted canonical Silver head, compared with the accepted
    incremental generation within the approved tolerances; every difference reported (V6).

It reuses the M04/M05 implementations, so it validates incremental orchestration and data
integrity, not analytical definitions: hand-calculated fixtures remain mandatory.
"""
import base64
from dataclasses import replace
from datetime import date, datetime, timezone
import json
from pathlib import Path
import sys
import time
import zipfile

from ingestion.parsers import RejectedRow
from ingestion.parsers.common import parse_fields
from ingestion.parsers.events import parse_event_fields
from processing.accounting import audit_source
from processing.comparison import GOLD_EXCLUSIONS, compare_all
from storage.bronze.remote import Bronze
from storage.config import Settings
from storage.control import Control, now
from storage.gold import Gold
from storage.local import atomic_json
from storage.normalize import normalize, normalize_parsed
from storage.objects import Objects
from storage.silver import DATASETS, OBSERVATION_COLUMNS, SCHEMA, Silver, archive_rows, canonical_sql

IGNORED = ('ingested_at', 'raw_b64')  # operational clock; bytes absent on the transport path (R03)


def _plain(value):
    """Spark rows may return naive UTC timestamps; normalization returns aware UTC values."""
    if isinstance(value, datetime):
        return (value.astimezone(timezone.utc) if value.tzinfo else value.replace(tzinfo=timezone.utc)).replace(tzinfo=None)
    if isinstance(value, (list, tuple)):
        return [_plain(v) for v in value]
    return value


def renormalization_mismatch(row, manifest):
    """V2a: column names whose stored value differs from re-normalizing the row's own source."""
    version, number, dataset = row['file_version_id'], row['row_number'], row['dataset']
    fields = tuple(row.get('source_fields') or ())
    if fields:
        parsed = (parse_event_fields(fields, source_id=version, row_number=number) if dataset == 'events'
                  else parse_fields(fields, version, number, dataset))
        expected = (normalize_parsed(parsed, manifest, number, row.get('ingested_at'))
                    if not isinstance(parsed, RejectedRow) else None)
    elif row.get('raw_b64'):  # archive-path parser reject: bytes are retained
        expected = normalize(base64.b64decode(row['raw_b64']), manifest, number, row.get('ingested_at'))
    else:
        return ['no source fields or raw bytes to re-derive from']
    if expected is None:
        return ['stored source fields are a parser reject']
    return sorted(k for k in expected if k not in IGNORED and _plain(expected[k]) != _plain(row.get(k)))


def _renormalize_partition(rows, manifests):
    for row in rows:
        value = row.asDict(recursive=True)
        bad = renormalization_mismatch(value, manifests[value['file_version_id']])
        if bad:
            yield (value['dataset'], value['file_version_id'], value['row_number'], tuple(bad))


def run(contract_path, directory, ivy):
    from processing.streaming.job import spark_session
    contract = json.loads(Path(contract_path).read_text())
    root = Path(directory).resolve();root.mkdir(parents=True, exist_ok=True)
    begun = time.monotonic();started = now()
    settings = replace(Settings.environment('CANONICAL'), namespace=contract['silver_namespace'])
    c = Control(settings.control_dsn);bronze = Bronze(settings, Objects(settings, role='OWNER'), c)
    head = c.get('heads', settings.namespace)
    batch = bronze.load_batch(contract['batch_id'])
    if set(head['complete_source_versions']) != set(batch['versions']):
        raise ValueError('Reference validation requires every selected source processed')
    repair = c.get('repairs', 'repair:gold:' + contract['gold_namespace'])
    if repair and repair['state'] != 'COMPLETE':
        raise ValueError('Required repairs have not completed')
    scope = c.get('heads', 'm06:scope:' + contract['gold_namespace'])
    spark = spark_session(settings, ivy)
    try:
        _, frames = Silver(settings, bronze, spark).read_head()
        manifests = {v: bronze.registered(v) for v in batch['versions']}
        # ---- V3: source-row accounting -------------------------------------------------------
        located = frames['observations'].select('file_version_id', 'row_number').unionByName(
            frames['quarantine'].select('file_version_id', 'row_number')).collect()
        silver_rows = {v: [] for v in manifests}
        for r in located:
            silver_rows.setdefault(r.file_version_id, []).append(r.row_number)
        accounting = {}
        for version, m in sorted(manifests.items()):
            publication = c.get('publications', contract['publications'][version]) or {}
            bound = publication.get('bound', {})
            total = bound.get('counts', {}).get('total')
            with bronze.objects.download(m['object_uri'], m['sha256'], m['compressed_size_bytes']) as path:
                with zipfile.ZipFile(path) as archive, archive.open(m['zip_member']) as member:
                    lines = member.readlines()
            violations = audit_source(lines, m['dataset'], version, total, silver_rows.get(version, []), bound.get('rejected'))
            accounting[version] = {'source': f"{m['dataset']}/{m['feed']}", 'total': total,
                                   'silver_rows': len(silver_rows.get(version, [])),
                                   'parser_rejects': len(bound.get('rejected') or []),
                                   'reject_reasons': sorted({r for _, r in bound.get('rejected') or []}),
                                   'violations': violations}
        # ---- V2a: index rows against Bronze; quarantine rows against their own stored source ---------------
        from pyspark.sql import functions as F
        worker = replace(settings, control_dsn='', catalog_password='')
        derived = spark.createDataFrame(spark.sparkContext.parallelize(
            sorted(manifests.values(), key=lambda m: m['file_version_id']), max(1, min(len(manifests), 64))).mapPartitions(
                lambda part: archive_rows(part, worker, None)), SCHEMA).persist()
        index = frames['observations']
        compared = [c for c in OBSERVATION_COLUMNS if c not in IGNORED and c != 'row_id']
        differs = F.array_compact(F.array(*[F.when(~F.col('o.' + c).eqNullSafe(F.col('b.' + c)), F.lit(c)) for c in compared]))
        index_bad = (index.alias('o').join(derived.filter('rejection_reason IS NULL').alias('b'),
                                           F.col('o.row_id') == F.col('b.row_id'), 'left')
                     .select(F.col('o.dataset'), F.col('o.file_version_id'), F.col('o.row_number'),
                             F.when(F.col('b.row_id').isNull(), F.array(F.lit('absent from Bronze re-derivation')))
                             .otherwise(differs).alias('bad')).filter(F.size('bad') > 0).collect())
        bad = [(r['dataset'], r['file_version_id'], r['row_number'], tuple(r['bad'])) for r in index_bad]
        bad += frames['quarantine'].rdd.mapPartitions(lambda p: _renormalize_partition(p, manifests)).collect()
        renormalization = {'rows_checked': index.count() + frames['quarantine'].count(), 'mismatch_count': len(bad),
                           'examples': [list(x[:3]) + [list(x[3])] for x in bad[:20]]}
        # ---- V2b/V2c: canonical recomputation over Bronze-derived full rows; occurrence invariant -----------
        derived.join(index.select('row_id', F.col('ingested_at').alias('_at')), 'row_id') \
            .withColumn('ingested_at', F.col('_at')).drop('_at').select(derived.columns) \
            .createOrReplaceTempView('reference_observations')
        canonical = {}
        for name in DATASETS:
            table = frames[name];columns = table.columns
            recomputed = spark.sql(canonical_sql('reference_observations', name)).select(columns)
            observed = index.filter(f"dataset='{name}'")
            stats = spark.sql(f"""SELECT (SELECT count(*) FROM reference_observations WHERE dataset='{name}') obs""").first()
            occurrences = table.agg({'source_occurrences': 'sum'}).first()[0] or 0
            missing_keys = observed.join(table, 'business_key', 'left_anti').count()
            canonical[name] = {'rows': table.count(),
                               'stored_not_recomputed': table.exceptAll(recomputed).count(),
                               'recomputed_not_stored': recomputed.exceptAll(table).count(),
                               'observations': stats['obs'], 'occurrence_sum': occurrences, 'missing_keys': missing_keys,
                               'status_counts': {r['status']: r['count'] for r in table.groupBy('status').count().collect()}}
        derived.unpersist()
        gkg = frames['gkg'].filter("array_contains(quality_flags, 'RECORD_ID_REUSED')")
        identity = {'gkg_record_id_reused_rows': gkg.count(),
                    'gkg_record_ids_reused': gkg.select('gkg_record_id').distinct().count(),
                    'gkg_disputed_rows': canonical['gkg']['status_counts'].get('DISPUTED', 0)}
        # ---- V1: bounded batch Gold over the pinned accepted canonical Silver ----------------------
        reference_namespace = 'p4_refgold_' + contract['query_epoch'][:12]
        reference_gold = Gold(settings, bronze, spark, reference_namespace)
        reference_gold.run(scope['ends'], contract['as_of'], settings.namespace)
        manifest, actual = Gold(settings, bronze, spark, contract['gold_namespace']).read()
        refmanifest, expected = reference_gold.read()
        gold = {name: compare_all(actual[name], expected[name], GOLD_EXCLUSIONS) for name in actual}
        checks = {
            'source_row_accounting': all(not a['violations'] for a in accounting.values()),
            'renormalization': renormalization['mismatch_count'] == 0,
            'canonical_recomputation': all(x['stored_not_recomputed'] == 0 and x['recomputed_not_stored'] == 0
                                           for x in canonical.values()),
            'occurrence_invariant': all(x['observations'] == x['occurrence_sum'] and x['missing_keys'] == 0
                                        for x in canonical.values()),
            'gold_reference': all(g['result'] == 'PASS' for g in gold.values()),
            'no_pending_correction': not manifest['pending_correction'] and not refmanifest['pending_correction'],
        }
        result = {'result': 'PASS' if all(checks.values()) else 'FAIL', 'schema': 'adr004-reference-v1',
                  'checks': checks, 'command': sys.argv, 'started_at': started, 'finished_at': now(),
                  'duration_seconds': time.monotonic() - begun, 'input_batch': batch['batch_id'],
                  'silver_namespace': settings.namespace, 'reference_namespace': reference_namespace,
                  'stream_generation': manifest['generation_id'], 'reference_generation': refmanifest['generation_id'],
                  'ends': scope['ends'], 'accounting': accounting, 'renormalization': renormalization,
                  'canonical': canonical, 'identity': identity, 'gold': gold,
                  'reference_input': 'pinned accepted canonical Silver head (ADR-004 D3); Bronze re-read for accounting only'}
        atomic_json(root / 'reference-result.json', result)
        print(json.dumps({k: result[k] for k in ('result', 'checks', 'identity', 'reference_namespace')}, default=str))
        if result['result'] != 'PASS':
            raise AssertionError('Reference validation failed; see reference-result.json')
    finally:
        spark.stop();c.close()
