"""B′ slot ledger (data flow §3): durable per-source state between Bronze, Kafka and the stream.

One row per expected source (dataset, feed, slot) and Kafka destination (`ledger_id`):

    MISSING ──► ACQUIRED ──► PUBLISHED ──► CONSUMED
                  ▲
    (insert) ─────┘

- ACQUIRED: the Bronze object and manifest are durable and registered (`Bronze.promote`).
- PUBLISHED: written only after the producer flush has acknowledged every accepted row (`storage.publication`).
  The marker carries the counts, the publisher output digest, the parser rejects and per-partition offset ranges.
- CONSUMED: written by the stream in the same PostgreSQL transaction as its batch marker, only when the committed
  Silver rows of the version reproduce the marker exactly and the stream's offsets cover every marker range.

Transitions are enforced in PostgreSQL (`storage/sql/bprime-ledger.sql`), not only here: a repeated transition is
accepted only if it is identical, a bound file version never changes, and rows are never deleted.
"""
import json

from ingestion.downloader.sources import DATASETS, FEEDS, Source, expected_source
from storage.manifests import serialize, sha256

STATES = ('MISSING', 'ACQUIRED', 'PUBLISHED', 'CONSUMED', 'HISTORICAL_COMMITTED')
TERMINAL = ('MISSING', 'CONSUMED', 'HISTORICAL_COMMITTED')


class LedgerConflict(ValueError):
    """A repeated write that differs from what the ledger already records."""


def marker(publication):
    """The immutable PUBLISHED marker, derived from a COMPLETE durable publication record."""
    if publication.get('state') != 'COMPLETE' or publication.get('in_flight') or publication.get('unresolved'):
        raise ValueError('Marker requires a complete, fully acknowledged publication')
    bound = publication['bound']
    counts = bound['counts']
    if publication['cursor'] != counts['accepted'] or counts['total'] != counts['accepted'] + counts['rejected']:
        raise ValueError('Publication cursor does not cover every accepted row')
    first = publication.get('first_offsets', {})
    ranges = {key: [first[key], end] for key, end in sorted(publication['barriers'].items())}
    if bool(counts['accepted']) != bool(ranges):
        raise ValueError('Publication offsets do not match its accepted rows')
    return {'publication_id': publication['id'], 'file_version_id': publication['source_version'],
            'destination_epoch': publication['destination']['epoch'],
            'expected_records': counts['total'], 'counts': counts, 'output_sha256': bound['output_sha256'],
            'rejected': bound['rejected'], 'valid_empty': bool(publication.get('valid_empty')),
            'ranges': ranges}


class Ledger:
    def __init__(self, control, ledger_id):
        if not ledger_id:
            raise ValueError('Ledger identity required')
        self.c, self.id = control, ledger_id

    # -- reads --------------------------------------------------------------------------------------------------
    def row(self, dataset, feed, slot):
        return self.c.connection.execute(
            'SELECT * FROM m04.slot_ledger WHERE ledger_id=%s AND dataset=%s AND feed=%s AND slot=%s',
            (self.id, dataset, feed, slot)).fetchone()

    def rows(self, state=None):
        sql = 'SELECT * FROM m04.slot_ledger WHERE ledger_id=%s' + (' AND state=%s' if state else '')
        return self.c.connection.execute(sql + ' ORDER BY slot, dataset, feed',
                                         (self.id, state) if state else (self.id,)).fetchall()

    def version_row(self, version):
        return self.c.connection.execute(
            'SELECT * FROM m04.slot_ledger WHERE ledger_id=%s AND file_version_id=%s', (self.id, version)).fetchone()

    def slots(self, datasets=DATASETS, feeds=FEEDS):
        """Per slot: COMPLETE only when every expected (dataset, feed) source is CONSUMED or MISSING.

        A slot is never complete because nothing is pending: an expected source with no ledger row is
        reported as ABSENT and keeps the slot incomplete."""
        by_slot = {}
        for r in self.rows():
            by_slot.setdefault(r['slot'], {})[(r['dataset'], r['feed'])] = r['state']
        result = {}
        for slot, states in sorted(by_slot.items()):
            expected = {(d, f): states.get((d, f), 'ABSENT') for d in datasets for f in feeds}
            complete = all(s in TERMINAL for s in expected.values())
            result[slot] = {'state': 'COMPLETE' if complete else 'INCOMPLETE',
                            'sources': {f'{d}/{f}': s for (d, f), s in sorted(expected.items())}}
        return result

    # -- writes (ingest service) -------------------------------------------------------------------------------
    def _history(self, state, **extra):
        return json.dumps([{'state': state, **extra}])

    def missing(self, dataset, feed, slot, evidence):
        """Upstream index has no such source: recorded, never treated as zero rows."""
        source = expected_source(dataset, feed, slot)
        self.c.connection.execute(
            '''INSERT INTO m04.slot_ledger(ledger_id,file_id,dataset,feed,slot,state,history)
               VALUES (%s,%s,%s,%s,%s,'MISSING',%s::jsonb) ON CONFLICT DO NOTHING''',
            (self.id, source.file_id, dataset, feed, slot, self._history('MISSING', evidence=evidence)))
        return self.row(dataset, feed, slot)

    def acquired(self, manifest, source_row):
        """Bronze object and manifest are durable; idempotent for the same version, conflict otherwise."""
        source = Source(manifest['dataset'], manifest['feed'], manifest['source_slot_utc'],
                        manifest['source_filename'], manifest['source_url'])
        evidence = {'object_uri': manifest['object_uri'], 'sha256': manifest['sha256'],
                    'compressed_size_bytes': manifest['compressed_size_bytes'],
                    'manifest_ref': source_row['manifest_ref'], 'valid_empty': manifest['valid_empty']}
        args = (self.id, source.file_id, source.dataset, source.feed, source.slot)
        with self.c.transaction():
            row = self.c.connection.execute(
                '''SELECT * FROM m04.slot_ledger WHERE ledger_id=%s AND dataset=%s AND feed=%s AND slot=%s FOR UPDATE''',
                args[:1] + args[2:]).fetchone()
            if row is None:
                self.c.connection.execute(
                    '''INSERT INTO m04.slot_ledger(ledger_id,file_id,dataset,feed,slot,file_version_id,state,acquisition,history)
                       VALUES (%s,%s,%s,%s,%s,%s,'ACQUIRED',%s::jsonb,%s::jsonb)''',
                    (*args, manifest['file_version_id'], json.dumps(evidence), self._history('ACQUIRED')))
            elif row['state'] == 'MISSING':
                self.c.connection.execute(
                    '''UPDATE m04.slot_ledger SET state='ACQUIRED', file_version_id=%s, acquisition=%s::jsonb,
                       history=history || %s::jsonb WHERE ledger_id=%s AND dataset=%s AND feed=%s AND slot=%s''',
                    (manifest['file_version_id'], json.dumps(evidence), self._history('ACQUIRED', late=True),
                     self.id, source.dataset, source.feed, source.slot))
            elif row['file_version_id'] != manifest['file_version_id']:
                raise LedgerConflict(f'Revised source version for {source.key}: {row["file_version_id"]} is recorded; '
                                     'a revision needs an explicit resolution (ADR-004), never silent replacement')
            elif row['acquisition'] != evidence:
                raise LedgerConflict('Repeated acquisition differs from the recorded evidence')
        return self.row(source.dataset, source.feed, source.slot)

    def published(self, manifest, value):
        """ACQUIRED → PUBLISHED. A repeated marker must be byte-identical; any difference is an alarm."""
        key = (self.id, manifest['dataset'], manifest['feed'], manifest['source_slot_utc'])
        with self.c.transaction():
            row = self.c.connection.execute(
                'SELECT * FROM m04.slot_ledger WHERE ledger_id=%s AND dataset=%s AND feed=%s AND slot=%s FOR UPDATE',
                key).fetchone()
            if row is None or row['file_version_id'] != manifest['file_version_id']:
                raise LedgerConflict('Marker for a version the ledger has not acquired')
            if row['state'] == 'ACQUIRED':
                self.c.connection.execute(
                    '''UPDATE m04.slot_ledger SET state='PUBLISHED', marker=%s::jsonb, history=history || %s::jsonb
                       WHERE ledger_id=%s AND dataset=%s AND feed=%s AND slot=%s''',
                    (json.dumps(value), self._history('PUBLISHED', digest=sha256(serialize(value))), *key))
            elif row['marker'] != value:
                raise LedgerConflict('Repeated marker differs from the recorded marker; affected endpoints are blocked')
        return self.row(*key[1:])

    # -- writes (stream) ---------------------------------------------------------------------------------------
    def consume(self, version, evidence):
        """PUBLISHED → CONSUMED inside the caller's transaction. Returns False if already CONSUMED identically."""
        row = self.c.connection.execute(
            'SELECT * FROM m04.slot_ledger WHERE ledger_id=%s AND file_version_id=%s FOR UPDATE',
            (self.id, version)).fetchone()
        if row is None or row['state'] not in ('PUBLISHED', 'CONSUMED'):
            raise LedgerConflict('Only a PUBLISHED version can be consumed')
        if row['state'] == 'CONSUMED':
            return False
        self.c.connection.execute(
            '''UPDATE m04.slot_ledger SET state='CONSUMED', consumed=%s::jsonb, history=history || %s::jsonb
               WHERE ledger_id=%s AND file_version_id=%s''',
            (json.dumps(evidence), self._history('CONSUMED', batch=evidence.get('batch_id')), self.id, version))
        return True


def ingest(bronze, ledger, publisher, epoch, metadata, path, *, fault=lambda point: None):
    """Ingest-service path for one source version: Bronze → ACQUIRED → Kafka → PUBLISHED.

    Every step is idempotent and resumable after a crash between any two of them:
    - `Bronze.promote` returns the existing registration for a re-delivered, identical archive (create-only objects);
    - `Ledger.acquired` accepts an identical repeat and refuses a revised version for the same source;
    - `publication.publish` resumes from its durable cursor and returns a COMPLETE record without re-sending;
    - `Ledger.published` accepts only an identical marker.
    """
    from storage.manifests import file_version
    from storage.publication import publish
    source = Source(**metadata['source'])
    recorded = ledger.row(source.dataset, source.feed, source.slot)
    if recorded and recorded['file_version_id'] not in (None, file_version(metadata)):
        # Checked before any Bronze write: registering a second version would put the consumed one into an
        # unresolved ADR-004 conflict. Revisions need the explicit resolution flow, which B′ has not specified.
        raise LedgerConflict(f'Revised source version for {source.key} refused; {recorded["file_version_id"]} is recorded')
    if recorded and recorded['state'] == 'HISTORICAL_COMMITTED':
        return recorded   # data flow §6.1: committed by the bootstrap; never re-published
    row = bronze.promote(metadata, path)
    fault('BRONZE_REGISTERED')
    version = row['id']
    manifest = bronze.registered(version)
    ledger.acquired(manifest, row)
    fault('LEDGER_ACQUIRED')
    current = ledger.version_row(version)
    if current['state'] in ('PUBLISHED', 'CONSUMED'):
        return current
    publication = publish(bronze, version, publisher, epoch)
    fault('KAFKA_PUBLISHED')
    result = ledger.published(manifest, marker(publication))
    fault('MARKER_WRITTEN')
    return result
