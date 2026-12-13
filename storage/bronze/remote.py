"""Verified immutable remote Bronze, manifests and deterministic source selection."""
from dataclasses import asdict
from datetime import timedelta
from pathlib import Path
import zipfile

from ingestion.downloader.sources import Source
from ingestion.parsers import PARSER_VERSION
from ingestion.parsers.common import timestamp
from ingestion.validator import inspect_archive
from storage.control import now
from storage.manifests import file_version, identity, serialize, sha256, verify_manifest
from storage.normalize import POLICY


def validate(path, source):
    path = Path(path)
    result = inspect_archive(path, source)
    if not result.valid:
        raise ValueError(result.reason)
    with zipfile.ZipFile(path) as archive, archive.open(result.member) as rows:
        first = rows.readline()
    # Official GDELT v2 sources are headerless. Do not infer generic CSV semantics.
    if first.split(b'\t', 1)[0].upper() in (b'GLOBALEVENTID', b'GKGRECORDID'):
        raise ValueError('UNSUPPORTED_HEADER: GDELT sources are headerless')
    return result


class Bronze:
    def __init__(self, settings, objects, control):
        self.settings, self.objects, self.control = settings, objects, control

    def promote(self, metadata, path, discovery=None, fault=lambda state: None):
        source = Source(**metadata['source'])
        version = file_version(metadata)
        with self.control.lock('acquire:' + source.file_id):
            row = self.control.get('sources', version)
            if row and row['state'] == 'REGISTERED':
                self.registered(version)  # also validates immutable manifest
                self.objects.verify(row['object_uri'], metadata['sha256'], metadata['compressed_size'])
                return row
            row = row or {'id': version, 'file_id': source.file_id, 'source': metadata['source'],
                          'sha256': metadata['sha256'], 'created_at': now(), 'state': 'DISCOVERED'}
            if row['sha256'] != metadata['sha256'] or row['source'] != metadata['source']:
                raise ValueError('Source identity reused with different metadata')

            def advance(state, **extra):
                row.update(state=state, **extra)
                row.setdefault('state_history', []).append({'state': state, 'at': now()})
                row.pop('error', None)
                self.control.put('sources', version, row)
                fault(state)

            try:
                advance('DISCOVERED')
                advance('DOWNLOADING', local_path=str(Path(path).resolve()),
                        acquisition_origin='verified Phase 1 landing import')
                result = validate(path, source)
                if result.sha256 != metadata['sha256']:
                    raise ValueError('Local archive checksum mismatch')
                if result.compressed_size > self.settings.max_archive_bytes:
                    raise ValueError('Archive exceeds configured limit')
                advance('LOCAL_VERIFIED', validation=asdict(result))
                uri = self.settings.bronze_uri(f'bronze/{source.dataset}/{source.feed}/'
                       f'date={source.slot[:4]}-{source.slot[4:6]}-{source.slot[6:8]}/'
                       f'slot={source.slot}/{result.sha256}.zip')
                advance('UPLOADING', object_uri=uri)
                with Path(path).open('rb') as stream:
                    self.objects.create(uri, stream, result.sha256, result.compressed_size)
                advance('REMOTE_PRESENT')
                self.objects.verify(uri, result.sha256, result.compressed_size)
                advance('REMOTE_VERIFIED')
                stamp = timestamp(source.slot)
                manifest = row.get('manifest') or {
                    'manifest_schema_version': 'gdelt-source-v1', 'source_manifest_id': version,
                    'file_id': source.file_id, 'file_version_id': version,
                    'dataset': source.dataset, 'feed': source.feed,
                    'source_filename': source.filename, 'source_url': source.url,
                    'source_slot_utc': source.slot, 'interval_start_utc': stamp.isoformat(),
                    'interval_end_utc': (stamp + timedelta(minutes=15)).isoformat(),
                    'sha256': result.sha256, 'compressed_size_bytes': result.compressed_size,
                    'provider_md5': source.md5, 'provider_size_bytes': source.size,
                    'object_uri': uri, 'zip_member': result.member,
                    'expanded_size_bytes': result.expanded_size, 'valid_empty': result.empty,
                    'archive_validation': {**asdict(result), 'rule_version': 'm04-archive-v1'},
                    'retrieved_at_utc': metadata['downloaded_at'], 'remote_verified_at_utc': now(),
                    'verification_method': 'GET-SHA256',
                    'retrieval_transport': metadata.get('retrieval_transport', 'legacy'),
                    'retrieval_attempt_id': identity('import', version),
                    'discovery_evidence': discovery or {'kind': 'legacy-import',
                                                      'metadata_sha256': sha256(serialize(metadata))}}
                # Freeze timestamps/content before external creation, so retries reuse exact bytes.
                row['manifest'] = manifest
                self.control.put('sources', version, row)
                raw = serialize(manifest)
                ref = {'uri': self.settings.bronze_uri(f'manifests/sources/{version}.json'),
                       'sha256': sha256(raw)}
                self.objects.create(ref['uri'], raw, ref['sha256'], len(raw))
                fault('MANIFEST_WRITTEN')
                advance('REGISTERED', manifest_ref=ref, registered_at=now())
                return row
            except BaseException as exc:
                row['error'] = type(exc).__name__ + ': ' + str(exc)
                self.control.put('sources', version, row)
                raise

    def registered(self, version):
        row = self.control.get('sources', version)
        if not row or row['state'] != 'REGISTERED':
            raise ValueError('Source is not durably registered')
        versions = (self.control.source_versions(row['file_id']) if hasattr(self.control,'source_versions') else
                    [r for r in self.control.rows('sources') if r['file_id'] == row['file_id']])
        if len(versions) > 1 and not row.get('selected_by_resolution'):
            raise ValueError('Unresolved source-version conflict')
        ref = row['manifest_ref']
        manifest = verify_manifest(self.objects.read(ref['uri']), ref['sha256'], 'gdelt-source-v1')
        if manifest != row['manifest']:
            raise ValueError('Registration/manifest mismatch')
        return manifest

    def resolve(self, version, reason):
        row = self.control.get('sources', version)
        if not row or row['state'] != 'REGISTERED' or not reason.strip():
            raise ValueError('Registered version and resolution reason required')
        with self.control.lock('acquire:' + row['file_id']), self.control.transaction():
            decision = {'selected_version': version, 'reason': reason, 'at': now()}
            for candidate in self.control.rows('sources'):
                if candidate['file_id'] == row['file_id']:
                    candidate['selected_by_resolution'] = candidate['id'] == version
                    candidate.setdefault('resolution_history', []).append(decision)
                    # UPDATE only: resolution changes registered rows and never creates one, so the canonical role's
                    # documented UPDATE grant on sources suffices (an upsert would also need INSERT).
                    self.control.update('sources', candidate['id'], candidate)
            dirty_id = identity('source-resolution', version, reason)
            self.control.put('dirty', dirty_id,
                             {'id': dirty_id, 'kind': 'source-resolution', **decision, 'requires_rebuild': True})
            from storage.repairs import invalidate
            # The existing canonical rebuild requirement remains; pending Gold repairs are durable too.
            for head in self.control.rows('heads'):
                if head.get('kind')=='gold-generation':
                    plan=self.control.get('operations',head['operation_id'])['plan']
                    versions = plan.get('source_versions')
                    if versions is None:  # Older accepted generations bind through their Silver batch.
                        silver = self.control.get('operations', plan['silver_input']['operation_id'])
                        versions = self.control.get('batches', silver['batch_id'])['bound']['versions']
                    if any(candidate['file_id']==row['file_id'] and candidate['id'] in versions
                           for candidate in self.control.rows('sources')):
                        invalidate(self.control,dirty_id,silver_head=plan['silver_head'])

    def freeze(self, batch_id, versions, revision, artifact_digest, selection_id=None):
        with self.control.lock('batch:' + batch_id):
            return self._freeze(batch_id, versions, revision, artifact_digest, selection_id)

    def _freeze(self, batch_id, versions, revision, artifact_digest, selection_id=None):
        if not versions or len(set(versions)) != len(versions):
            raise ValueError('Select a nonempty unique source set; each source may itself be empty')
        manifests = [self.registered(v) for v in sorted(versions)]
        if len({m['file_id'] for m in manifests}) != len(manifests):
            raise ValueError('Only one version per logical source may be selected')
        bound = {'versions': sorted(versions), 'parser_version': PARSER_VERSION,
                 'code_revision': revision, 'artifact_digest': artifact_digest,
                 'output_schema_version': 'm04-silver-v1', 'normalization_policy_version': POLICY,
                 'identity_policy_version': POLICY}
        coverage = None
        if selection_id:
            from storage.coverage import Coverage
            coverage = Coverage(self.control).snapshot(selection_id)
            available = {r['binding']['source_version'] for r in coverage['slots']
                         if r['binding'] and r['acquisition'] in ('REGISTERED', 'EMPTY')}
            if set(versions) != available:
                raise ValueError('Freeze must match the durable selection registered bindings')
            bound.update(selection_id=selection_id, coverage_revision=coverage['revision'])
        old = self.control.get('batches', batch_id)
        if old:
            if old['bound'] != bound:
                raise ValueError('Batch identity reused with different inputs/policy')
            self.load_batch(batch_id)
            return self.control.get('batches', batch_id)
        value = {'manifest_schema_version': 'gdelt-batch-v1', 'batch_id': batch_id,
                 'created_at_utc': now(), **bound,
                 'sources': [{'file_version_id': m['file_version_id'], 'file_id': m['file_id'],
                              'archive_sha256': m['sha256'], 'object_uri': m['object_uri'],
                              **self.control.get('sources', m['file_version_id'])['manifest_ref']}
                             for m in manifests],
                 'selection': {'slots': sorted({m['source_slot_utc'] for m in manifests}),
                               'mode': 'explicit registered selection'},
                 'coverage': {'selected': len(manifests), 'claim': 'selection-only; not interval completeness'},
                 'parsing_settings': {'format': 'headerless TSV', 'encoding': 'UTF-8 strict',
                                      'row_number': 'one-based', 'timestamp': 'UTC'},
                 'reference_versions': {}}
        if coverage:
            value['selection'] = coverage['selection']['bound']
            value['coverage'] = coverage
        raw = serialize(value)
        ref = {'uri': self.settings.bronze_uri(f'manifests/batches/{batch_id}.json'),
               'sha256': sha256(raw)}
        # Persist the frozen plan before upload to preserve timestamps across interruption.
        record = {'id': batch_id, 'bound': bound, 'manifest': value, 'manifest_ref': ref, 'state': 'PLANNED'}
        self.control.put('batches', batch_id, record)
        self.objects.create(ref['uri'], raw, ref['sha256'], len(raw))
        record['state'] = 'READY'
        self.control.put('batches', batch_id, record)
        return record

    def load_batch(self, batch_id):
        row = self.control.get('batches', batch_id)
        if not row:
            raise ValueError('Unknown batch')
        ref = row['manifest_ref']
        if row['state'] == 'PLANNED':
            raw = serialize(row['manifest'])
            self.objects.create(ref['uri'], raw, ref['sha256'], len(raw))
            row['state'] = 'READY'
            self.control.put('batches', batch_id, row)
        return verify_manifest(self.objects.read(ref['uri']), ref['sha256'], 'gdelt-batch-v1')
