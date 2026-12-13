"""Application commands only: no service start/stop or Docker invocation."""
import argparse
from dataclasses import replace
import json
import re

from storage.config import Settings
from storage.control import Control, TABLES
from storage.objects import Objects
from storage.bronze.remote import Bronze
from storage.manifests import artifact, serialize


def _fields(value, *names):
    return {name: value[name] for name in names if name in value}


def _snapshots(vector):
    return {table: _fields(receipt, 'snapshot_id', 'table_uuid')
            for table, receipt in vector.items()}


def _inspect_summary(table, row):
    """Presentation only: do not infer readiness or alter persisted records."""
    result = _fields(row, 'id', 'kind', 'state', 'generation_state', 'error')
    if table == 'sources':
        result.update(_fields(row.get('source', {}), 'dataset', 'feed', 'slot'))
        result.update(_fields(row, 'object_uri', 'selected_by_resolution'))
        if 'manifest_ref' in row:
            result['manifest_uri'] = row['manifest_ref'].get('uri')
        if 'quality' in row:
            quality = row['quality']
            result['quality'] = (_fields(quality, 'accepted', 'rejected', 'total', 'status')
                                 if isinstance(quality, dict) else quality)
    elif table == 'batches':
        result.update(_fields(row.get('bound', {}), 'artifact_digest', 'versions', 'selection_id'))
        if 'manifest_ref' in row:
            result['manifest_uri'] = row['manifest_ref'].get('uri')
    elif table == 'publications':
        result.update(_fields(row, 'source_version', 'cursor', 'in_flight', 'unresolved',
                              'valid_empty', 'quality', 'first_offsets', 'barriers'))
        result.update(_fields(row.get('bound', {}), 'counts'))
        result.update(_fields(row, 'destination'))
        result['attempt_count'] = len(row.get('attempts', []))
        if row.get('attempts'):
            result['last_attempt'] = _fields(row['attempts'][-1], 'id', 'state', 'cursor',
                                             'started_at', 'completed_at', 'error')
        errors = sorted({receipt['error'] for receipt in row.get('last_receipts', [])
                         if receipt.get('error')})
        if errors:
            result['delivery_errors'] = errors
    elif table in ('operations', 'heads'):
        result.update(_fields(row, 'batch_id', 'namespace', 'operation_id', 'active_step',
                              'counts', 'canonical_counts', 'input_changed', 'completed_at'))
        vector = 'receipts' if table == 'operations' else 'snapshot_vector'
        if vector in row:
            result[vector] = _snapshots(row[vector])
    elif table == 'owners':
        result.update(_fields(row, 'token', 'epoch', 'started_at', 'finished_at', 'released_at'))
    elif table == 'dirty':
        result.update(_fields(row, 'kind', 'scope', 'batch_id', 'requires_rebuild',
                              'selected_version', 'reason', 'resolved_by'))
    elif table in ('selections', 'coverage', 'repairs'):
        result.update(_fields(row, 'selection_id', 'revision', 'acquisition', 'binding',
                              'publication', 'gold_head', 'ends', 'completed_revision'))
        if table == 'selections':
            result.update(_fields(row.get('bound', {}), 'start', 'end', 'datasets', 'feeds'))
            result['expected_slots'] = len(row.get('bound', {}).get('expected', []))
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description='M04 durable Bronze / canonical Silver')
    sub = parser.add_subparsers(dest='command', required=True)
    sub.add_parser('init-control')
    sub.add_parser('init-prerequisites', help='Schema-owner setup: install only the three additive prerequisite tables')
    inspect = sub.add_parser('inspect', description=(
        'Read PostgreSQL control records without changing state. Default: concise JSON '
        'summaries; --json preserves complete records for scripts; --verbose formats '
        'complete records for reading. Inspection does not verify external services.'))
    inspect.add_argument('table', choices=TABLES)
    output = inspect.add_mutually_exclusive_group()
    output.add_argument('--json', action='store_true', help='Complete records in original compact JSON format')
    output.add_argument('--verbose', action='store_true', help='Complete records in indented JSON format')
    promote = sub.add_parser('promote')
    promote.add_argument('--root', default='.local-data')
    promote.add_argument('--version')
    promote.add_argument('--selection-id')
    freeze = sub.add_parser('freeze')
    freeze.add_argument('batch_id')
    freeze.add_argument('--versions', nargs='+', required=True)
    freeze.add_argument('--selection-id')
    publish = sub.add_parser('publish')
    publish.add_argument('version')
    publish.add_argument('--epoch', required=True)
    publish.add_argument('--bootstrap-servers', default='localhost:9092')
    publish.add_argument('--topic-prefix', default='gdelt')
    publish.add_argument('--rate', type=float, default=0)
    publish.add_argument('--selection-id')
    selection = sub.add_parser('coverage-plan', help='Freeze expected slots in PostgreSQL before local files can be lost')
    selection.add_argument('selection_id')
    selection.add_argument('--start', required=True)
    selection.add_argument('--end', required=True)
    selection.add_argument('--datasets', nargs='+', choices=('events','mentions','gkg'), default=['events','mentions','gkg'])
    selection.add_argument('--feeds', nargs='+', choices=('main','translingual'), default=['main','translingual'])
    selection.add_argument('--discovery-report', help='Optional completed Phase 1 run report; frozen source discovery evidence')
    show = sub.add_parser('coverage-show', help='Reconstruct expected slots and producer evidence from SQL; no local files/S3/Kafka needed')
    show.add_argument('selection_id')
    observe = sub.add_parser('coverage-record', help='Record explicit missing/unavailable/rejected evidence, never successful registration')
    observe.add_argument('selection_id')
    observe.add_argument('--dataset', required=True, choices=('events','mentions','gkg'))
    observe.add_argument('--feed', required=True, choices=('main','translingual'))
    observe.add_argument('--slot', required=True)
    observe.add_argument('--disposition', required=True, choices=('EXPECTED','MISSING','UNAVAILABLE','REJECTED'))
    observe.add_argument('--reason', required=True)
    reconcile = sub.add_parser('coverage-reconcile', help='Verify durable registered objects and bind explicit publication evidence; no uploads/sends')
    reconcile.add_argument('selection_id')
    reconcile.add_argument('--publications', nargs='*', default=[])
    for name in ('ingest', 'rebuild'):
        p = sub.add_parser(name)
        p.add_argument('batch_id')
        p.add_argument('--operation-id')
        if name == 'rebuild':
            p.add_argument('--candidate-namespace', required=True)
    activate = sub.add_parser('activate-rebuild')
    activate.add_argument('candidate_namespace')
    activate.add_argument('--expected-operation', required=True)
    release = sub.add_parser('release-owner')
    release.add_argument('key')
    release.add_argument('token')
    release.add_argument('--previous-owner-stopped', action='store_true', required=True)
    resolve = sub.add_parser('resolve-source')
    resolve.add_argument('version')
    resolve.add_argument('--reason', required=True)
    reconcile_op = sub.add_parser('reconcile-operation', help='Prove the outcome of an UNRESOLVED Silver step from '
                                  'Iceberg evidence; report only unless --apply (canonical owner must be STOPPED)')
    reconcile_op.add_argument('operation')
    reconcile_op.add_argument('--apply', action='store_true',
                              help='Move a proven COMMITTED/NOT_COMMITTED step to the retryable FAILED state')
    retire_op = sub.add_parser('retire-operation', help='Retire a never-started PENDING Silver operation on Iceberg '
                               'evidence; report only unless --apply (canonical owner must be STOPPED)')
    retire_op.add_argument('operation')
    retire_op.add_argument('--reason', required=True)
    retire_op.add_argument('--apply', action='store_true', help='Move a proven never-started PENDING operation to RETIRED')
    abandon_op = sub.add_parser('abandon-operation', help='Retire a FAILED, partially committed Silver operation of a '
                                'namespace without a head (bound bootstrap records become FAILED); report only unless '
                                '--apply (canonical owner must be STOPPED)')
    abandon_op.add_argument('operation')
    abandon_op.add_argument('--reason', required=True)
    abandon_op.add_argument('--apply', action='store_true', help='Move a proven abandonable FAILED operation to RETIRED')
    gold = sub.add_parser('gold', help='Compute and accept bounded Gold windows/baselines from pinned Silver')
    gold.add_argument('--ends', nargs='+', required=True, help='Quarter-hour-aligned ISO timestamps with UTC offset')
    gold.add_argument('--as-of', required=True, help='Explicit information-availability clock with UTC offset')
    gold.add_argument('--silver-head', help='Completed Silver head; default M04_NAMESPACE')
    gold.add_argument('--gold-namespace', default='gold')
    gold.add_argument('--selection-id', help='Durable expected coverage to bind to this generation')
    plan_repair = sub.add_parser('repair-plan', help='Record pending conservative recomputation for an accepted Gold namespace')
    plan_repair.add_argument('gold_namespace')
    plan_repair.add_argument('--event-id', required=True, help='Stable correction identity; reuse on retry')
    plan_repair.add_argument('--reason', required=True)
    run_repair = sub.add_parser('repair-run', help='Resume one durable bounded repair revision; no continuous scheduling')
    run_repair.add_argument('repair_id')
    run_repair.add_argument('--as-of', required=True)
    show_gold = sub.add_parser('inspect-gold', help='Read one accepted Gold manifest and its pinned table results')
    show_gold.add_argument('--gold-namespace', default='gold')
    show_gold.add_argument('--limit', type=int, default=10, help='Preview rows per table (0: counts only)')
    args = parser.parse_args(argv)
    control_role = None
    if args.command in ('ingest', 'rebuild', 'activate-rebuild', 'resolve-source', 'gold', 'inspect-gold', 'repair-plan', 'repair-run',
                        'reconcile-operation', 'retire-operation', 'abandon-operation'):
        control_role = 'CANONICAL'
    elif args.command in ('promote', 'freeze', 'publish', 'coverage-plan', 'coverage-record', 'coverage-reconcile'):
        control_role = 'INGESTION'
    elif args.command == 'release-owner':
        control_role = 'CANONICAL' if args.key == 'canonical' else 'INGESTION'
    settings = Settings.environment(control_role=control_role)
    ctl = Control(settings.control_dsn)
    try:
        if args.command == 'init-control':
            ctl.initialize()
            result = {'state': 'initialized'}
        elif args.command == 'init-prerequisites':
            ctl.initialize_prerequisites()
            result = {'state': 'initialized', 'tables': ['selections','coverage','repairs']}
        elif args.command == 'repair-plan':
            from storage.repairs import Repairs
            ctl.require_prerequisites()
            result = Repairs(ctl).plan(args.gold_namespace, args.event_id, args.reason)
        elif args.command.startswith('coverage-') and args.command!='coverage-reconcile':
            from storage.coverage import Coverage
            ledger = Coverage(ctl)
            ctl.require_prerequisites()
            if args.command == 'coverage-show':
                result = ledger.reconstruct(args.selection_id)
            elif args.command == 'coverage-record':
                result = ledger.record(args.selection_id, args.dataset, args.feed, args.slot,
                                       args.disposition, {'reason':args.reason})
            else:
                discovery = None
                if args.discovery_report:
                    from pathlib import Path
                    report = json.loads(Path(args.discovery_report).read_text())
                    if not report.get('discovery_complete'):
                        raise ValueError('Only completed discovery reports can freeze a selection')
                    discovery = report['items']
                result = ledger.create(args.selection_id, args.start, args.end,
                                       args.datasets, args.feeds, discovery)
        elif args.command == 'inspect':
            result = ctl.rows(args.table)
        elif args.command == 'release-owner':
            ctl.release_owner(args.key, args.token, args.previous_owner_stopped)
            result = {'state': 'STOPPED', 'key': args.key}
        else:
            bronze = Bronze(settings, Objects(settings, role='BRONZE'), ctl)
            if args.command == 'coverage-reconcile':
                from storage.coverage import Coverage
                ctl.require_prerequisites()
                result = Coverage(ctl).reconcile(args.selection_id, bronze, args.publications)
            elif args.command == 'promote':
                from storage.bronze.local import registrations
                from ingestion.config import resolve_paths
                from ingestion.downloader.sources import Source
                from storage.manifests import file_version
                paths = resolve_paths(args.root)
                result = []
                for metadata in registrations(paths):
                    if args.version and file_version(metadata) != args.version:
                        continue
                    if args.selection_id:
                        from storage.coverage import Coverage
                        if not Coverage(ctl).includes(args.selection_id, metadata):
                            continue
                    source = Source(**metadata['source'])
                    result.append(bronze.promote(metadata, paths.bronze / source.key / metadata['archive']))
                if not result:
                    raise ValueError('No matching Phase 1 registrations')
                if args.selection_id:
                    from storage.coverage import Coverage
                    Coverage(ctl).reconcile(args.selection_id, bronze)
            elif args.command == 'freeze':
                if not re.fullmatch(r'[a-zA-Z0-9_-]{1,100}', args.batch_id):
                    raise ValueError('Batch ID must be alphanumeric, underscore or hyphen')
                result = bronze.freeze(args.batch_id, args.versions, *artifact(), selection_id=args.selection_id)
            elif args.command == 'resolve-source':
                ctl.require_prerequisites()
                bronze.resolve(args.version, args.reason)
                result = {'selected': args.version, 'requires_isolated_rebuild': True}
            elif args.command == 'publish':
                if args.selection_id:
                    from storage.coverage import Coverage
                    if not Coverage(ctl).includes(args.selection_id, ctl.get('sources', args.version)):
                        raise ValueError('Publication source is not in the frozen selection')
                from ingestion.publisher import KafkaPublisher, KafkaSettings
                from storage.publication import publish as durable_publish
                publisher = KafkaPublisher(KafkaSettings(bootstrap_servers=args.bootstrap_servers,
                                                         topic_prefix=args.topic_prefix))
                try:
                    result = durable_publish(bronze, args.version, publisher, args.epoch, rate=args.rate)
                    if args.selection_id:
                        Coverage(ctl).reconcile(args.selection_id, bronze, [result['id']])
                finally:
                    publisher.close()
            elif args.command == 'activate-rebuild':
                from storage.silver import activate_rebuild
                ctl.require_prerequisites()
                result = activate_rebuild(ctl, bronze, args.candidate_namespace, args.expected_operation)
            elif args.command == 'reconcile-operation':
                from storage.reconcile import reconcile
                from storage.spark import session
                spark = session(settings, options={'spark.sql.catalog.lake.cache-enabled': 'false'})
                try:
                    result = reconcile(spark, ctl, args.operation, apply=args.apply)
                finally:
                    spark.stop()
            elif args.command == 'retire-operation':
                from storage.reconcile import retire
                from storage.spark import session
                spark = session(settings, options={'spark.sql.catalog.lake.cache-enabled': 'false'})
                try:
                    result = retire(spark, ctl, args.operation, reason=args.reason, apply=args.apply)
                finally:
                    spark.stop()
            elif args.command == 'abandon-operation':
                from storage.reconcile import abandon
                from storage.spark import session
                spark = session(settings, options={'spark.sql.catalog.lake.cache-enabled': 'false'})
                try:
                    result = abandon(spark, ctl, args.operation, reason=args.reason, apply=args.apply)
                finally:
                    spark.stop()
            elif args.command in ('gold', 'inspect-gold', 'repair-run'):
                from storage.gold import Gold
                from storage.spark import session
                ctl.require_prerequisites()
                if args.command == 'inspect-gold' and args.limit < 0:
                    parser.error('--limit must be nonnegative')
                work=ctl.get('repairs',args.repair_id) if args.command=='repair-run' else None
                if args.command=='repair-run' and not work:
                    raise ValueError('Unknown durable repair ID')
                namespace=args.gold_namespace if work is None else work['namespace']
                spark = session(settings)
                try:
                    engine = Gold(settings, bronze, spark, namespace)
                    if args.command in ('gold', 'repair-run'):
                        if args.command == 'gold':
                            record = engine.run(args.ends, args.as_of, args.silver_head, selection_id=args.selection_id)
                        else:
                            from storage.repairs import Repairs
                            record = Repairs(ctl).run(args.repair_id, engine, args.as_of)
                        result = {key: record[key] for key in ('id', 'state', 'generation_state', 'counts', 'manifest_ref') if key in record}
                    else:
                        manifest, frames = engine.read()
                        result = {'generation_id': manifest['generation_id'], 'pending_correction':manifest['pending_correction'],
                                  'revision_qualification':manifest['revision_qualification'], 'tables': {}}
                        for name, frame in frames.items():
                            result['tables'][name] = {
                                'table': manifest['outputs'][name]['table_identifier'],
                                'count': frame.count(),
                                'rows': [json.loads(row) for row in frame.orderBy('window_end', 'width_minutes', 'dimension_kind', 'dimension').limit(args.limit).toJSON().collect()]}
                finally:
                    spark.stop()
            else:
                from storage.spark import session
                from storage.silver import Silver
                ctl.require_prerequisites()
                if args.command == 'rebuild':
                    if args.candidate_namespace == settings.namespace:
                        raise ValueError('Rebuild requires isolated namespace')
                    settings = replace(settings, namespace=args.candidate_namespace)
                spark = session(settings)
                try:
                    result = Silver(settings, bronze, spark).ingest(args.batch_id, args.operation_id)
                finally:
                    spark.stop()
        if args.command == 'inspect' and not args.json:
            if not args.verbose:
                result = [_inspect_summary(args.table, row) for row in result]
            print(json.dumps(result, indent=2, ensure_ascii=False, allow_nan=False))
        else:
            print(serialize(result).decode(), end='')
        if args.command in ('gold', 'repair-run') and result.get('generation_state')!='ACCEPTED':
            raise SystemExit(2)
    finally:
        ctl.close()


if __name__ == '__main__':
    main()
