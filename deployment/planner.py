"""C2 frozen planner and admission for one domain of successive cumulative epochs (ADR-003).

A domain has a stable Gold namespace (`p5_g_<domain>`) and an append-only list of epochs.
Each epoch freezes the domain's **cumulative** admitted population for `[start, cutoff)`
into a fresh Silver namespace (`p5_s_<key>`) and a new frozen batch (`p5_b_<key>`), keeps
every predecessor endpoint and adds its own cutoff. It never admits files dynamically:
admission is a pure function over durable inputs, and the resulting epoch manifest is
written create-only.

Admission refuses (fail closed):
- missing manifests: any expected source in `[start, cutoff)` that is neither eligible
  (REGISTERED, verified through `Bronze.registered`) nor recorded missing by C1;
- missing dependencies: a predecessor's admitted version no longer registered/eligible;
- unresolved work: acquisition not settled through the cutoff, blocked conflicts in
  scope, a non-terminal prepared epoch, or a predecessor that is not COMPLETE;
- reused bindings: an existing epoch key, Silver namespace or batch;
- mismatched predecessor: the domain's last epoch, its manifest digest, its domain or
  Gold namespace, or any of its admitted versions/endpoints differ.
Files at or after the cutoff are excluded by construction.
"""
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import re
import sys
import time
import uuid

from storage.local import atomic_json, now

DOMAIN_SCHEMA = 'gdelt-c2-domain-v1'
EPOCH_SCHEMA = 'gdelt-c2-epoch-v1'
DATASETS = ('events', 'mentions', 'gkg')
FEEDS = ('main', 'translingual')
SLOT = timedelta(minutes=15)
FINAL = ('COMPLETE',)
# C3: a frozen epoch (`availableNow`) only consumes its final Gold generation, yet every micro-batch
# rewrites the cumulative Silver tables and recomputes a full Gold generation. With the former
# min(2000, accepted//2) cap, epoch 2 (43,245 records) ran 22 batches whose per-batch cost grew with
# cumulative size (Silver 29 -> 82 s, Gold 45 -> 149 s): total time grew roughly quadratically.
# Final Silver/Gold do not depend on batching (every epoch's reference compares them to a
# single-pass batch Gold). Bound a single batch instead; the operator may lower it.
FROZEN_EPOCH_MAX_OFFSETS = 50000
# Upper safety bound for an operator override: 2x the largest single batch measured live (99,881 offsets).
MAX_FROZEN_EPOCH_OFFSETS = 200000


def frozen_max_offsets(override=None):
    """Spark maxOffsetsPerTrigger for a frozen epoch, in Kafka offsets.

    The value is frozen as requested and never derived from the accepted record count: the two are different
    units, and Spark prorates the limit per partition with floor(), so a limit exactly equal to the range
    leaves a few offsets for an extra micro-batch (smob: cap 99,881 = range -> 99,880 + 1). The admitted
    range [initial_offsets, end) stays the only input boundary (exclusive_range, availableNow, barriers);
    a cap above the range simply consumes it in one micro-batch."""
    if override is None:
        return FROZEN_EPOCH_MAX_OFFSETS
    if isinstance(override, bool) or not isinstance(override, int) or override < 1:
        raise ValueError('max_offsets override must be a positive integer')
    if override > MAX_FROZEN_EPOCH_OFFSETS:
        raise ValueError(f'max_offsets override {override} exceeds the qualified bound {MAX_FROZEN_EPOCH_OFFSETS}')
    return override


def slot_time(s):
    t = datetime.strptime(s, '%Y%m%d%H%M%S').replace(tzinfo=timezone.utc)
    if t.minute % 15 or t.second:
        raise ValueError('Slots must be quarter-hour aligned')
    return t


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def new_domain(name, start):
    if not re.fullmatch('[a-z0-9]{1,16}', name):
        raise ValueError('Domain name must be 1-16 lowercase letters or digits')
    slot_time(start)
    return {'schema': DOMAIN_SCHEMA, 'domain': name, 'gold_namespace': 'p5_g_' + name, 'start_slot': start,
            'created_at': now(), 'epochs': []}


def admit(domain, previous, cutoff, sources, supervisor, *, key, existing=()):
    """Return the epoch manifest for `[domain start, cutoff)` or raise ValueError.

    `sources` maps `dataset/feed/slot` to Bronze-verified manifests
    (`file_version_id`, `sha256`, `manifest_ref`); `supervisor` is the C1 state.
    """
    if not re.fullmatch('[0-9a-f]{12}', key):
        raise ValueError('Epoch key must be 12 lowercase hex characters')
    start, cut = slot_time(domain['start_slot']), slot_time(cutoff)
    if cut <= start:
        raise ValueError('Cutoff must follow the domain start')
    if any(e['key'] == key for e in domain['epochs']):
        raise ValueError('Binding reused: epoch key')
    silver, batch = 'p5_s_' + key, 'p5_b_' + key
    reused = sorted({key, silver, batch} & set(existing))
    if reused:
        raise ValueError('Binding reused: ' + ','.join(reused))
    # Predecessor binding.
    if domain['epochs']:
        last = domain['epochs'][-1]
        if previous is None or previous.get('key') != last['key'] or digest(previous) != last['epoch_manifest_sha256']:
            raise ValueError('Mismatched predecessor: the epoch manifest differs from the domain record')
        if previous['domain'] != domain['domain'] or previous['gold_namespace'] != domain['gold_namespace']:
            raise ValueError('Mismatched predecessor: domain or Gold namespace differs')
        if last['state'] not in FINAL:
            raise ValueError('Unresolved work: predecessor epoch ' + last['key'] + ' is ' + last['state'])
        if cut <= slot_time(previous['cutoff']):
            raise ValueError('Cutoff must advance past the predecessor cutoff')
    elif previous is not None:
        raise ValueError('Mismatched predecessor: the domain has no epochs')
    # Acquisition must be settled and unblocked through the cutoff.
    if slot_time(supervisor['cursor']) < cut:
        raise ValueError('Unresolved work: acquisition is not settled through the cutoff')
    if slot_time(supervisor['initial_cursor']) > start:
        raise ValueError('Missing manifests: acquisition starts after the domain start')
    in_scope = lambda k: start <= slot_time(k.rsplit('/', 1)[1]) < cut
    blocked = sorted(k for k in supervisor.get('blocked', {}) if in_scope(k))
    if blocked:
        raise ValueError('Unresolved work: blocked sources ' + ','.join(blocked[:5]))
    admitted, missing, slot = [], [], start
    while slot < cut:
        for dataset in DATASETS:
            for feed in FEEDS:
                k = f'{dataset}/{feed}/{slot.strftime("%Y%m%d%H%M%S")}'
                if k in supervisor.get('missing', {}):
                    missing.append(k);continue
                e, m = supervisor.get('eligible', {}).get(k), sources.get(k)
                if not e or not m:
                    raise ValueError('Missing manifests: no registered, eligible version for ' + k)
                if e['file_version_id'] != m['file_version_id'] or e['sha256'] != m['sha256']:
                    raise ValueError('Supervisor eligibility differs from Bronze for ' + k)
                admitted.append({'key': k, 'file_version_id': m['file_version_id'], 'sha256': m['sha256'],
                                 'manifest_ref': m['manifest_ref']})
        slot += SLOT
    if not admitted:
        raise ValueError('Nothing to admit')
    if previous is not None:
        now_ = {a['key']: a['file_version_id'] for a in admitted}
        for a in previous['admitted']:
            if now_.get(a['key']) != a['file_version_id']:
                raise ValueError('Missing dependencies: predecessor version changed or absent for ' + a['key'])
        if not set(previous['missing']) <= set(missing) | set(now_):
            raise ValueError('Mismatched predecessor: missing evidence changed')
    ends = sorted(set((previous or {}).get('ends', [])) | {cut.isoformat()})
    return {'schema': EPOCH_SCHEMA, 'domain': domain['domain'], 'key': key, 'sequence': len(domain['epochs']) + 1,
            'start_slot': domain['start_slot'], 'cutoff': cutoff, 'ends': ends,
            'gold_namespace': domain['gold_namespace'], 'silver_namespace': silver, 'batch_id': batch,
            'predecessor': ({'key': previous['key'], 'epoch_manifest_sha256': digest(previous),
                             'contract_sha256': domain['epochs'][-1].get('contract_sha256')} if previous else None),
            'admitted': admitted, 'missing': missing, 'supervisor_cursor': supervisor['cursor'],
            'admitted_at': now()}


def load_domain(base, name):
    path = Path(base) / 'domains' / (name + '.json')
    return (json.loads(path.read_text()) if path.is_file() else None), path


def domain_artifacts(base, domain):
    """Processing artifacts a domain's epoch chain is bound to: the recorded one plus every prepared contract's."""
    found = {domain['artifact']} if domain.get('artifact') else set()
    for epoch in domain['epochs']:
        contract = Path(base) / 'prepared' / epoch['key'] / 'contract.json'
        if not contract.is_file():
            raise ValueError('Domain epoch ' + epoch['key'] + ' has no prepared contract; artifact binding unknown')
        found.add(json.loads(contract.read_text())['artifact'])
    return found


def require_domain_artifact(base, domain, current):
    """One processing artifact per domain epoch chain; a different artifact needs a new domain."""
    bound = domain_artifacts(base, domain)
    if bound and bound != {current}:
        raise ValueError('Domain ' + domain['domain'] + ' is bound to processing artifact ' + ','.join(sorted(bound))
                         + '; a different artifact requires a new domain')


def load_epoch(base, key):
    return json.loads((Path(base) / 'epochs' / key / 'epoch.json').read_text())


def write_once(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    raw = json.dumps(value, sort_keys=True, indent=1).encode()
    with path.open('xb') as f:
        f.write(raw)
    return digest(value)


def set_epoch_state(domain, path, key, **fields):
    for e in domain['epochs']:
        if e['key'] == key:
            e.update(fields, updated_at=now())
    atomic_json(path, domain)


def prepare_epoch(c, name, cutoff, *, create_start=None, base=Path('/work'), max_offsets=None):
    """In-cluster C2 step (prepare Job identity): admit, record immutably, freeze, publish, contract."""
    from storage.local import locked
    from storage.manifests import artifact
    from serving.real import TERMINAL
    frozen_max_offsets(max_offsets)  # refuse an invalid cap before any admission or Kafka write
    base = Path(base)
    with locked(base / 'domains'):
        domain, path = load_domain(base, name)
        if domain is None:
            if create_start is None:
                raise ValueError('Unknown domain; create it with an explicit start slot')
            domain = {**new_domain(name, create_start), 'artifact': artifact()[1]};atomic_json(path, domain)
        else:
            require_domain_artifact(base, domain, artifact()[1])  # before any write to an existing domain
            if create_start is not None and create_start != domain['start_slot']:
                raise ValueError('Domain exists; its start slot cannot change')
        for state in sorted((base / 'prepared').glob('*/state.json')):
            if json.loads(state.read_text())['state'] not in TERMINAL:
                raise ValueError('Unresolved work: prepared epoch ' + state.parent.name + ' is not terminal')
        previous = load_epoch(base, domain['epochs'][-1]['key']) if domain['epochs'] else None
        supervisor = json.loads((base / 'acquisition' / 'supervisor' / 'state.json').read_text())
        from storage.bronze.remote import Bronze
        from storage.config import Settings
        from storage.control import Control
        from storage.objects import Objects
        settings = Settings.environment('INGESTION');control = Control(settings.control_dsn)
        try:
            bronze = Bronze(settings, Objects(settings, role='BRONZE'), control)
            start, cut = slot_time(domain['start_slot']), slot_time(cutoff)
            sources = {}
            for row in control.rows('sources'):
                s = row.get('source', {})
                if row['state'] == 'REGISTERED' and start <= slot_time(s['slot']) < cut:
                    m = bronze.registered(row['id'])  # verifies manifest bytes; raises on unresolved conflicts
                    sources[f"{s['dataset']}/{s['feed']}/{s['slot']}"] = {
                        'file_version_id': m['file_version_id'], 'sha256': m['sha256'], 'manifest_ref': row['manifest_ref'],
                        'manifest': m}
            existing = {e['key'] for e in domain['epochs']} | {p.name for p in (base / 'prepared').glob('*')}
            key = uuid.uuid4().hex[:12]
            for prefix, table in (('p5_s_', 'heads'), ('p5_b_', 'batches')):
                if control.get(table, prefix + key):
                    existing.add(prefix + key)
            manifest = admit(domain, previous, cutoff, sources, supervisor, key=key, existing=existing)
            sha = write_once(base / 'epochs' / key / 'epoch.json', manifest)
            domain['epochs'].append({'key': key, 'sequence': manifest['sequence'], 'cutoff': cutoff,
                                     'epoch_manifest_sha256': sha, 'state': 'ADMITTED', 'admitted_at': manifest['admitted_at']})
            atomic_json(path, domain)
            print(json.dumps({'admitted_epoch': key, 'domain': name, 'sequence': manifest['sequence'], 'cutoff': cutoff,
                              'admitted': len(manifest['admitted']), 'missing': len(manifest['missing']),
                              'ends': manifest['ends'], 'epoch_manifest_sha256': sha}, sort_keys=True), flush=True)
            try:
                result = publish_epoch(c, manifest, [sources[a['key']]['manifest'] for a in manifest['admitted']],
                                       bronze, base / 'prepared' / key, max_offsets=max_offsets)
            except BaseException as exc:
                set_epoch_state(domain, path, key, state='FAILED', error_type=type(exc).__name__)
                raise
            set_epoch_state(domain, path, key, state='PREPARED', contract_sha256=result['contract_sha256'])
            return result
        finally:
            control.close()


def publish_epoch(c, manifest, selected, bronze, directory, max_offsets=None):
    """B1's freeze/publish/offsets/exclusivity steps for a cumulative selection; prepared lifecycle unchanged."""
    from confluent_kafka.admin import AdminClient
    from ingestion.publisher.kafka import KafkaPublisher, KafkaSettings
    from ingestion.publisher.security import client_config
    from processing.evidence import snapshot
    from serving.real import end_offsets, exclusive_range, provisioned_topics
    from storage.manifests import artifact, sha256
    from storage.publication import destination, publish
    from .contract import validate
    cap = frozen_max_offsets(max_offsets)  # validated before anything is written or published
    key = manifest['key'];directory.mkdir(parents=True, exist_ok=False)
    state = {'key': key, 'domain': manifest['domain'], 'cutoff': manifest['cutoff'], 'state': 'PREPARING', 'started_at': now()}
    atomic_json(directory / 'state.json', state)
    begun = time.monotonic()
    try:
        bootstrap = f'kafka.{c["namespace"]}.svc.{c["cluster_dns"]}:9093'
        admin = AdminClient(client_config(bootstrap));topics = provisioned_topics(admin, c)
        batch = bronze.freeze(manifest['batch_id'], [a['file_version_id'] for a in manifest['admitted']], *artifact())
        producer = KafkaPublisher(KafkaSettings(bootstrap_servers=bootstrap, topic_prefix=c['topic_prefix']));publications = []
        try:
            dest = destination(producer, key)
            if dest['cluster_id'] != c['kafka_cluster_id'] or set(dest['topics']) != set(topics):
                raise ValueError('Publication destination differs from the provisioned deployment topics')
            start = end_offsets(admin, topics, c['topic_partitions'])
            state.update(state='PUBLISHING', start_offsets=start, batch_id=batch['id']);atomic_json(directory / 'state.json', state)
            for m in selected:
                publications.append(publish(bronze, m['file_version_id'], producer, key, incarnation=dest))
        finally:
            producer.close()
        end = end_offsets(admin, topics, c['topic_partitions'])
        exclusivity = exclusive_range(start, end, publications)
        accepted = sum(p['bound']['counts']['accepted'] for p in publications)
        contract = {'schema': 'm06-checkpoint-v1', 'query_epoch': key, 'bootstrap': bootstrap, 'cluster_id': dest['cluster_id'],
                    'destination': dest, 'artifact': artifact()[1], 'source_artifact': snapshot(str(directory / 'artifacts')),
                    'batch_id': batch['id'], 'publications': {p['source_version']: p['id'] for p in publications},
                    'silver_namespace': manifest['silver_namespace'], 'gold_namespace': manifest['gold_namespace'],
                    'initial_offsets': start, 'ends': manifest['ends'], 'as_of': now(),
                    'max_offsets': cap}
        validate(c, contract)
        atomic_json(directory / 'contract.json', contract)
        atomic_json(directory / 'input.json', {'started_at': state['started_at'], 'finished_at': now(), 'command': sys.argv,
            'duration_seconds': time.monotonic() - begun, 'epoch_manifest': manifest, 'source_manifests': selected,
            'frozen_batch': batch, 'publications': publications, 'accepted_transport_records': accepted,
            'offsets': {'start_inclusive': start, 'end_exclusive': end}, 'exclusivity': exclusivity})
        checksums = {n: sha256((directory / n).read_bytes()) for n in ('contract.json', 'input.json')}
        atomic_json(directory / 'checksums.json', checksums)
        atomic_json(directory / 'state.json', {**state, 'state': 'COMPLETE', 'completed_at': now(), 'end_offsets': end,
                                               'contract_sha256': checksums['contract.json']})
        print(json.dumps({'prepared_epoch': key, 'directory': str(directory), 'contract_sha256': checksums['contract.json'],
                          'contract_json': (directory / 'contract.json').read_text()}, sort_keys=True), flush=True)
        return {'key': key, 'contract_sha256': checksums['contract.json'], 'accepted': accepted,
                'offset_distance': exclusivity['records_in_range'], 'max_offsets': contract['max_offsets']}
    except BaseException as exc:
        atomic_json(directory / 'state.json', {**json.loads((directory / 'state.json').read_text()), 'state': 'FAILED',
                                               'failed_at': now(), 'error_type': type(exc).__name__})
        raise
