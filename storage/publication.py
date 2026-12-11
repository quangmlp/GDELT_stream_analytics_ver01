"""Durable producer-side handoff; deliberately no consumer checkpoint logic."""
from dataclasses import asdict
import hashlib
import json
import tempfile
import zipfile

from ingestion.downloader.sources import Source
from ingestion.parsers import PARSER_VERSION, RejectedRow
from ingestion.publisher.parsing import PARSERS
from ingestion.publisher.kafka import message
from ingestion.replay import RateLimiter
from storage.bronze.remote import validate
from storage.control import now
from storage.manifests import identity, serialize
from storage.local import dumps


def destination(publisher, epoch):
    """Read actual metadata; a managed epoch also guards restored/truncated logs."""
    if not epoch:
        raise ValueError('Explicit destination epoch required')
    metadata = publisher.producer.list_topics(timeout=10)
    from confluent_kafka.admin import AdminClient
    from ingestion.publisher.kafka import topic_ids
    names = [publisher.settings.topic_prefix + '.' + dataset for dataset in ('events','mentions','gkg')]
    ids = topic_ids(AdminClient(publisher.settings.client_config()), names)
    topics = {}
    for dataset in ('events', 'mentions', 'gkg'):
        name = publisher.settings.topic_prefix + '.' + dataset
        topic = metadata.topics.get(name)
        if topic is None or topic.error:
            raise ValueError(f'Pre-create topic {name} before durable publication')
        topics[name] = {'id': ids[name],
                        'partitions': sorted(topic.partitions)}
    return {'epoch': epoch, 'cluster_id': metadata.cluster_id, 'topics': topics}


def retained(publisher, progress):
    """Refuse transport skipping after truncation/expiry; managed epoch is still required."""
    from confluent_kafka import TopicPartition
    from confluent_kafka.admin import AdminClient, OffsetSpec
    admin = AdminClient(publisher.settings.client_config())
    for key, barrier in progress['barriers'].items():
        topic, partition = key.rsplit(':', 1)
        tp = TopicPartition(topic, int(partition))
        low = admin.list_offsets({tp: OffsetSpec.earliest()})[tp].result().offset
        high = admin.list_offsets({tp: OffsetSpec.latest()})[tp].result().offset
        minimum = progress.get('first_offsets', {}).get(key)
        if minimum is None or low > minimum or high < barrier:
            raise RuntimeError('Publication offsets expired/truncated; recover from Bronze with a new epoch')


def publish(bronze, version, publisher, epoch, incarnation=None, rate=0, fault=lambda point: None):
    manifest = bronze.registered(version)  # no sends before this succeeds
    source = Source(manifest['dataset'], manifest['feed'], manifest['source_slot_utc'],
                    manifest['source_filename'], manifest['source_url'])
    fingerprint = destination(publisher, epoch) if incarnation is None else incarnation
    real_destination = incarnation is None
    key = identity('m04-publication-v1', version, PARSER_VERSION,
                   publisher.settings.bootstrap_servers, publisher.settings.topic_prefix, epoch)
    ctl = bronze.control
    with ctl.owner('publication:' + key):
        progress = ctl.get('publications', key)
        if progress and progress['destination'] != fingerprint:
            raise ValueError('Destination incarnation changed; choose a reviewed recovery epoch')
        progress = progress or {'id': key, 'source_version': version, 'destination': fingerprint,
                                'state': 'PENDING', 'cursor': 0, 'barriers': {}, 'attempts': []}
        # An unresolved previous session cannot safely acquire a completed-file barrier.
        if progress.get('unresolved') or progress.get('in_flight'):
            raise RuntimeError('Unresolved producer attempt: stop old producer, inspect, use new recovery epoch')
        if progress['state'] == 'COMPLETE':
            if real_destination:
                retained(publisher, progress)
            return progress
        if progress['cursor'] and real_destination:
            retained(publisher, progress)
        progress['state'] = 'PUBLISHING'
        progress['attempts'].append({'started_at': now(), 'cursor': progress['cursor']})
        ctl.put('publications', key, progress)
        limiter = RateLimiter(rate)
        with bronze.objects.download(manifest['object_uri'], manifest['sha256'],
                                     manifest['compressed_size_bytes']) as path:
            validate(path, source)
            # Disk spool permits exact output hashing and row counts before any send.
            with tempfile.TemporaryFile(mode='w+', encoding='utf-8', dir=bronze.settings.scratch_path()) as output:
                counts = {'total': 0, 'accepted': 0, 'rejected': 0}
                rejected = []  # ADR-004 D1.3: [row_number, reason_code]; bytes stay in Bronze
                digest = hashlib.sha256()
                with zipfile.ZipFile(path) as archive, archive.open(manifest['zip_member']) as rows:
                    for number, raw in enumerate(rows, 1):
                        result = PARSERS[source.dataset](raw, source_id=version, row_number=number)
                        counts['total'] += 1
                        if isinstance(result, RejectedRow):
                            counts['rejected'] += 1
                            rejected.append([number, result.reason_code])
                            continue  # original reject bytes remain authoritative in Bronze
                        counts['accepted'] += 1
                        record = {'schema_version': PARSER_VERSION, 'dataset': source.dataset,
                                  'feed': source.feed, 'file_id': source.file_id, 'file_version_id': version,
                                  'source_url': source.url, 'source_sha256': manifest['sha256'],
                                  'record': json.loads(dumps(asdict(result)))}
                        line = serialize(record)
                        digest.update(line)
                        output.write(line.decode())
                bound = {'counts': counts, 'output_sha256': digest.hexdigest(), 'rejected': rejected}
                if 'bound' in progress and progress['bound'] != bound:
                    raise ValueError('Parser output changed under existing publication identity')
                progress['bound'] = bound
                ctl.put('publications', key, progress)
                output.seek(0)
                batch = []

                def send():
                    progress['in_flight'] = True
                    ctl.put('publications', key, progress)
                    receipts = publisher.publish_batch(batch, limiter=limiter)
                    if len(receipts) != len(batch):
                        raise RuntimeError('Incomplete receipt vector')
                    progress['last_receipts'] = receipts
                    unresolved = publisher.closed or any(r.get('unresolved', False) or
                        (r['error'] and any(word in r['error'].lower() for word in ('timeout', 'timed out', 'unresolved')))
                        for r in receipts)
                    progress['unresolved'] = unresolved
                    progress['in_flight'] = unresolved
                    if unresolved or any(r['error'] is not None for r in receipts):
                        ctl.put('publications', key, progress)
                        raise RuntimeError('Publication failed/unresolved; cursor has not advanced')
                    fault('ACKNOWLEDGED')
                    for receipt in receipts:
                        partition = f"{receipt['topic']}:{receipt['partition']}"
                        progress['barriers'][partition] = max(progress['barriers'].get(partition, 0),
                                                               receipt['offset'] + 1)
                        first = progress.setdefault('first_offsets', {})
                        first[partition] = min(first.get(partition, receipt['offset']), receipt['offset'])
                    progress['cursor'] += len(batch)
                    ctl.put('publications', key, progress)
                    batch.clear()

                for index, line in enumerate(output):
                    if index < progress['cursor']:
                        continue
                    record = json.loads(line)
                    routing, value = message(record, source, key)
                    batch.append((publisher.settings.topic_prefix + '.' + source.dataset,
                                  routing, value, record['record']['row_number']))
                    if len(batch) == publisher.settings.batch_size:
                        send()
                if batch:
                    send()
                if progress['cursor'] != counts['accepted'] or publisher.closed:
                    raise RuntimeError('Publication cannot be finalized')
                progress.update(state='COMPLETE', completed_at=now(), valid_empty=manifest['valid_empty'])
                ctl.put('publications', key, progress)
                return progress
