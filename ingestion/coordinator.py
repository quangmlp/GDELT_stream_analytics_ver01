"""Coordinate download, incremental publication, replay and offline reprocessing."""
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
import json
import logging
from pathlib import Path
import shutil
import time
import uuid

from ingestion.config import resolve_paths
from ingestion.downloader import Client, RetrievalError
from ingestion.downloader.sources import DATASETS, FEEDS, Source, discover
from ingestion.logging_setup import run_logging
from ingestion.parsers import PARSER_VERSION
from ingestion.publisher.parsing import process_archive
from ingestion.publisher import KafkaPublisher, KafkaSettings
from ingestion.publisher.archives import incremental_namespace, publish_archive
from ingestion.replay import RateLimiter
from ingestion.replay.sources import archived_selection
from ingestion.validator import digest, inspect_archive
from storage.bronze import archive_source, registrations
from storage.local import atomic_json, atomic_text, locked, now

LOGGER = logging.getLogger('ingestion.coordinator')
SUCCESS = {'archived', 'processed', 'published'}


def load_report(root, run_id):
    if not run_id.isalnum():
        raise ValueError('Invalid run ID')
    paths = resolve_paths(root)
    path = paths.manifests / 'runs' / run_id / 'report.json'
    if not path.exists():
        path = paths.root / 'runs' / run_id / 'report.json'
    return json.loads(path.read_text())


def write_run_summary(paths, report):
    lines = [f"Run: {report['run_id']}", f"Operation: {report['operation']}", f"Status: {report['state']}",
             f"Started: {report['started_at']}", f"Finished: {report['finished_at']}",
             f"Duration (this execution): {report['duration_seconds']:.3f} seconds"]
    for key in ('configuration', 'selection', 'kafka', 'rate', 'source_counts', 'statuses', 'rows', 'publication', 'metrics'):
        lines.append(key + ': ' + json.dumps(report.get(key, {}), sort_keys=True))
    if report.get('error') or report.get('discovery_error'):
        lines.append('Error: ' + report.get('error', report.get('discovery_error', '')))
    for item in report['items']:
        source = Source(**item['source'])
        lines.append(f"{source.key}: {item['status']} counts={item.get('summary', {}) and {k:item['summary'][k] for k in ('total','accepted','rejected')}}")
        if item.get('publication'):
            lines.append('  Publication: ' + json.dumps({k:v for k,v in item['publication'].items() if k != 'summary'}, sort_keys=True))
        if item.get('error'):
            lines.append('  Error: ' + item['error'])
        for name, value in item.get('artifacts', {}).items():
            lines.append(f'  {name}: {value}')
    atomic_text(paths.manifests / 'runs' / report['run_id'] / 'summary.txt', '\n'.join(lines) + '\n')


def run(root='.local-data', client=None, *, start=None, end=None, recent_hours=None,
        datasets=DATASETS, feeds=FEEDS, resume=None, reprocess=False, operation=None,
        rate=0, kafka=None, publisher=None, index_cache=None):
    paths = resolve_paths(root)
    client = client or Client()
    run_id = resume or uuid.uuid4().hex
    if not run_id.isalnum():
        raise ValueError('Invalid run ID')
    operation = operation or ('reprocess' if reprocess else 'incremental' if recent_hours is not None else 'historical')
    if publisher is not None:
        if kafka is not None and kafka != publisher.settings:
            raise ValueError('Injected publisher does not match the configured Kafka destination')
        kafka = publisher.settings
    if operation not in ('historical', 'incremental', 'replay', 'reprocess'):
        raise ValueError('Unknown ingestion operation')
    datasets, feeds = tuple(dict.fromkeys(datasets)), tuple(dict.fromkeys(feeds))
    if not datasets or not feeds or not set(datasets) <= set(DATASETS) or not set(feeds) <= set(FEEDS):
        raise ValueError('Unknown/empty datasets or feeds')
    limiter = RateLimiter(rate)
    report_path = paths.manifests / 'runs' / run_id / 'report.json'
    began, execution_start = time.monotonic(), now()
    report = None
    publication_seconds = 0.0
    published_this_execution = failed_this_execution = 0
    download_bytes = client.completed_bytes
    download_seconds = client.download_seconds
    interrupted = False
    with locked(paths.manifests), run_logging(paths.logs, run_id):
        try:
            if resume:
                report = load_report(paths, run_id)
                if not report_path.exists():
                    atomic_json(report_path, report)
                    for index in (paths.root / 'runs' / run_id).glob('*-index.txt'):
                        shutil.copyfile(index, report_path.parent / index.name)
                operation = report.get('operation', 'historical')
                rate = report.get('rate', 0)
                limiter = RateLimiter(rate)
                saved_kafka = KafkaSettings(**report['kafka']) if report.get('kafka') else None
                if kafka is not None and saved_kafka is not None and kafka != saved_kafka:
                    raise ValueError('Resume must use the original Kafka destination/configuration')
                kafka = saved_kafka or kafka
            else:
                if operation == 'incremental' and start is None and end is None:
                    hours = recent_hours if recent_hours is not None else 1
                    if not 0 < hours <= 168:
                        raise ValueError('recent_hours must be in (0,168]')
                    current = datetime.now(timezone.utc)
                    end = current.replace(minute=current.minute // 15 * 15, second=0, microsecond=0) + timedelta(minutes=15)
                    start = end - timedelta(minutes=int(hours * 4 + .999999) * 15)
                if operation != 'reprocess' and (start is None or end is None):
                    raise ValueError('Explicit historical/replay range or incremental mode required')
                if operation in ('incremental', 'replay'):
                    kafka = kafka or KafkaSettings(topic_prefix='gdelt-replay' if operation == 'replay' else 'gdelt')
                report = {'run_id': run_id, 'operation': operation, 'rate': rate,
                          'started_at': now(), 'items': [], 'discovery_complete': False,
                          'selection': {'start': start.isoformat() if start else None,
                                        'end': end.isoformat() if end else None,
                                        'datasets': list(datasets), 'feeds': list(feeds)},
                          'kafka': asdict(kafka) if kafka else None}
                atomic_json(report_path, report)
            report['operation'] = operation
            report.pop('error', None)
            LOGGER.info('Run start operation=%s selection=%s transport=%s', operation, report.get('selection'), getattr(client, 'transport', 'http'))
            if not report['discovery_complete']:
                selection = report['selection']
                if operation == 'reprocess':
                    report['items'] = [{'source': m['source'], 'status': 'archived'} for m in registrations(paths)
                                       if m['source']['dataset'] in datasets and m['source']['feed'] in feeds]
                elif operation == 'replay':
                    report['items'] = archived_selection(paths, datetime.fromisoformat(selection['start']),
                        datetime.fromisoformat(selection['end']), selection['datasets'], selection['feeds'])
                else:
                    try:
                        report['items'] = discover(report_path.parent, client,
                            datetime.fromisoformat(selection['start']), datetime.fromisoformat(selection['end']),
                            selection['datasets'], selection['feeds'], index_cache=index_cache)
                        report['indexes'] = {p.name: digest(p) for p in report_path.parent.glob('*-index.txt')}
                        report['indexes'].update({p.name: json.loads(p.read_text()) for p in report_path.parent.glob('*-index.json')})
                        report.pop('discovery_error', None)
                    except (RetrievalError, OSError, ValueError) as exc:
                        report['discovery_error'] = str(exc)
                        LOGGER.exception('Discovery failed')
                        return report
                report['discovery_complete'] = True
                atomic_json(report_path, report)
            for item in report['items']:
                item['downloaded_this_execution'] = False
                item['validated_this_execution'] = False
            # Replay/reprocess use registered bytes only; no downloader calls.
            registered = {Source(**m['source']).key: m for m in registrations(paths)}
            for item in report['items']:
                if item['status'] == 'missing':
                    LOGGER.warning('Missing interval source=%s', Source(**item['source']).key)
                    continue
                source = Source(**item['source'])
                try:
                    before = client.completed_downloads
                    if operation in ('reprocess', 'replay'):
                        metadata = registered[source.key]
                        conflicts = paths.manifests / 'sources' / source.key
                        legacy = paths.bronze / source.key
                        if list(conflicts.glob('conflict-*.json')) or list(legacy.glob('conflict-*.json')):
                            item['status'] = 'conflict'
                            continue
                        status = 'archived'
                        validation = inspect_archive(paths.bronze / source.key / metadata['archive'], source)
                        item['validation'] = asdict(validation)
                        if not validation.valid or validation.sha256 != metadata['sha256']:
                            raise ValueError(validation.reason if not validation.valid else 'Bronze checksum mismatch')
                    else:
                        try:
                            metadata, status = archive_source(paths, client, source)
                        finally:
                            item['downloaded_this_execution'] = client.completed_downloads > before
                    item['status'] = status
                    item['validated_this_execution'] = status == 'archived'
                    if operation not in ('reprocess', 'replay'):
                        item['validation'] = metadata.get('validation', {'valid': True, 'reason': 'legacy validated source'})
                    item['artifacts'] = {'bronze': str(paths.bronze / source.key / metadata['archive']),
                        'registration': str(paths.manifests / 'sources' / source.key / 'source.json'), 'sha256': metadata['sha256']}
                    if not Path(item['artifacts']['registration']).exists():
                        item['artifacts']['registration'] = str(paths.bronze / source.key / 'source.json')
                    if status != 'archived':
                        continue
                    if operation == 'historical':
                        item.pop('error', None)
                        atomic_json(report_path, report)
                        continue
                    if operation == 'reprocess':
                        summary = process_archive(paths, metadata)
                        item['status'] = 'processed'
                    else:
                        summary = process_archive(paths, metadata)
                        item['summary'] = summary
                        output = paths.intermediate / PARSER_VERSION / source.key / summary['file_version_id']
                        item['artifacts'].update({name: str(output / name) for name in ('valid.jsonl','rejected.jsonl','summary.json')})
                        atomic_json(report_path, report)
                        if publisher is None:
                            publisher = KafkaPublisher(kafka)
                        namespace = incremental_namespace(kafka) if operation == 'incremental' else 'replay-' + run_id
                        checkpoint_path = paths.manifests / 'publication' / namespace / PARSER_VERSION / summary['file_version_id'] / 'progress.json'
                        item['artifacts']['publication_progress'] = str(checkpoint_path)
                        pub_start = time.monotonic()
                        try:
                            summary, progress, checkpoint = publish_archive(paths, metadata, run_id, publisher, limiter, namespace, summary=summary)
                        except BaseException:
                            # The checkpoint is authoritative if interruption occurs within a file.
                            if checkpoint_path.exists():
                                progress = json.loads(checkpoint_path.read_text())
                                item['publication'] = progress
                                published_this_execution += progress.get('acknowledged_this_execution', 0)
                                failed_this_execution += progress.get('failed_this_execution', 0)
                            raise
                        finally:
                            publication_seconds += time.monotonic() - pub_start
                        published_this_execution += progress['acknowledged_this_execution']
                        failed_this_execution += progress['failed_this_execution']
                        item['publication'] = progress
                        item['artifacts']['publication_progress'] = checkpoint
                        item['status'] = 'published' if progress['complete'] else 'failed'
                    item['summary'] = summary
                    output = paths.intermediate / PARSER_VERSION / source.key / summary['file_version_id']
                    item['artifacts'].update({name: str(output / name) for name in ('valid.jsonl','rejected.jsonl','summary.json')})
                    item.pop('error', None)
                except Exception as exc:
                    item['status'] = getattr(exc, 'status', 'failed')
                    item['error'] = str(exc)
                    invalid = sorted((paths.manifests / 'invalid' / source.key).glob('*.json'))
                    if invalid:
                        item.setdefault('artifacts', {})['invalid_diagnostics'] = [str(p) for p in invalid]
                    LOGGER.exception('Source failure source=%s status=%s', source.key, item['status'])
                atomic_json(report_path, report)
            return report
        except BaseException as exc:
            interrupted = True
            if report is not None:
                report['error'] = str(exc) or type(exc).__name__
            LOGGER.exception('Run interrupted or failed')
            raise
        finally:
            if publisher is not None:
                publisher.close()
            if report is not None:
                elapsed = time.monotonic() - began
                report['configuration'] = {**paths.as_dict(), 'mode': 'resume' if resume else operation,
                    'transport': getattr(client, 'transport', 'http'), 'timeout': client.timeout, 'retries': client.retries}
                report['finished_at'] = now()
                report['duration_seconds'] = elapsed
                report['state'] = ('interrupted' if interrupted else 'discovery_failed' if report.get('discovery_error') else
                                   'complete' if all(i['status'] in SUCCESS for i in report['items']) else 'incomplete')
                report['statuses'] = {s:sum(i['status']==s for i in report['items']) for s in sorted({i['status'] for i in report['items']})}
                report['rows'] = {k:sum(i.get('summary',{}).get(k,0) for i in report['items']) for k in ('total','accepted','rejected')}
                report['publication'] = {'acknowledged_this_execution':published_this_execution,
                    'failed_this_execution':failed_this_execution,
                    'committed':sum(i.get('publication',{}).get('committed',0) for i in report['items'])}
                report['source_counts'] = {'expected':len(report['items']) if report['discovery_complete'] else None,
                    'discovered':sum(i['status']!='missing' for i in report['items']),
                    'validated':sum(i.get('validated_this_execution',False) for i in report['items']),
                    'downloaded_this_execution':sum(i.get('downloaded_this_execution',False) for i in report['items'])}
                report['metrics'] = {'download_bytes_this_execution':client.completed_bytes-download_bytes,
                    'download_seconds':client.download_seconds-download_seconds,
                    'download_bytes_per_second':(client.completed_bytes-download_bytes)/(client.download_seconds-download_seconds) if client.download_seconds>download_seconds else 0,
                    'publication_seconds':publication_seconds,
                    'published_records_per_second':published_this_execution/publication_seconds if publication_seconds else 0}
                report.setdefault('executions',[]).append({'started_at':execution_start,'finished_at':report['finished_at'],
                    'duration_seconds':elapsed,'state':report['state'], 'metrics':report['metrics'], 'publication':report['publication']})
                atomic_json(report_path, report)
                write_run_summary(paths, report)
                LOGGER.info('Run finished status=%s duration=%.3fs statuses=%s rows=%s publication=%s',
                            report['state'],elapsed,report['statuses'],report['rows'],report['publication'])
