"""Pure Silver projection. Preserve unprojected strings and version typed equality."""
import base64
from decimal import Decimal, InvalidOperation
import math

from ingestion.parsers import RejectedRow
from ingestion.publisher.parsing import PARSERS
from storage.manifests import identity, serialize

POLICY = 'm04-v2'  # ADR-004 D2: GKG identity includes the document; drives row_id and batch binding

# Zero-based positions from the v2 codebook; codes/IDs remain strings where lexical.
EVENT_NUMERIC = {0: 'int', 2: 'int', 3: 'int', 4: 'decimal', 25: 'int', 29: 'int',
                 30: 'decimal', 31: 'int', 32: 'int', 33: 'int', 34: 'decimal',
                 35: 'int', 40: 'decimal', 41: 'decimal', 43: 'int',
                 48: 'decimal', 49: 'decimal', 51: 'int', 56: 'decimal', 57: 'decimal'}
MENTION_NUMERIC = {0: 'int', 3: 'int', 6: 'int', 7: 'int', 8: 'int',
                   9: 'int', 10: 'int', 11: 'int', 12: 'int', 13: 'decimal'}


def typed_fields(dataset, fields):
    """Stable ordered typed source vector; unknown/nested source grammar stays lossless."""
    values = list(fields)
    mapping = EVENT_NUMERIC if dataset == 'events' else MENTION_NUMERIC if dataset == 'mentions' else {2: 'int'}
    for index, kind in mapping.items():
        value = fields[index]
        if value == '':
            values[index] = None
            continue
        try:
            if len(value) > 128:
                raise ValueError('numeric token too long')
            number = Decimal(value)
            if (not number.is_finite() or abs(number.adjusted()) > 30
                    or (kind == 'int' and number != number.to_integral_value())):
                raise ValueError('nonfinite or nonintegral numeric field')
            values[index] = int(number) if kind == 'int' else format(number.normalize(), 'f')
        except (InvalidOperation, ValueError) as exc:
            raise ValueError(f'Invalid numeric source position {index}') from exc
    return values


def payload_hash(equality):
    """Payload fingerprint of a typed source vector (unchanged definition: hash of the serialized equality payload).
    The serialized payload itself is not persisted (ADR-010); Bronze re-derives it when a comparison needs it."""
    return identity('payload-v1', serialize({'policy': POLICY, 'values': equality}).decode())


def normalize(raw, manifest, row_number, ingested_at):
    dataset, version = manifest['dataset'], manifest['file_version_id']
    result = PARSERS[dataset](raw, source_id=version, row_number=row_number)
    return normalize_parsed(result, manifest, row_number, ingested_at, raw=raw)


def normalize_parsed(result, manifest, row_number, ingested_at, *, raw=None):
    """Shared typed projection; absent raw bytes remain recoverable via Bronze provenance."""
    dataset, version = manifest['dataset'], manifest['file_version_id']
    row = dict(row_id=identity('silver-occurrence-v1', version, row_number, POLICY),
               dataset=dataset, feed=manifest['feed'], file_id=manifest['file_id'],
               file_version_id=version, source_uri=manifest['object_uri'],
               source_sha256=manifest['sha256'], member=manifest['zip_member'],
               row_number=row_number, parser_version='local-v1', policy_version=POLICY,
               ingested_at=ingested_at, business_key=None,
               payload_hash=None, observed_at=None, occurred_on=None, event_id=None,
               gkg_record_id=None, collection_id=None, document_identifier=None,
               source_name=None, event_code=None, event_base_code=None, event_root_code=None,
               action_country=None, action_latitude=None, action_longitude=None,
               themes=[], persons=[], organizations=[], source_fields=[],
               quality_flags=[], rejection_reason=None, raw_b64=None)
    if isinstance(result, RejectedRow):
        row.update(rejection_reason=result.reason_code, raw_b64=base64.b64encode(raw).decode())
        return row
    fields = result.source_fields
    try:
        # Parsers preserve positive 64-bit collection IDs; physical Silver uses INT.
        # Reject before assigning the projected value so quarantine also fits SCHEMA.
        if dataset != 'events' and result.collection_id > 2**31 - 1:
            raise ValueError('Collection ID exceeds Silver INT range')
        equality = typed_fields(dataset, fields)
        if dataset == 'events':
            if equality[25] not in (None, 0, 1) or equality[29] not in (None, 1, 2, 3, 4):
                raise ValueError('Invalid IsRootEvent/QuadClass domain')
            if any(equality[i] is not None and equality[i] < 0 for i in (31, 32, 33)):
                raise ValueError('Negative coverage counter')
            row.update(business_key=str(result.event_id), event_id=result.event_id,
                       observed_at=result.first_observed_at, occurred_on=result.occurrence_date,
                       event_code=result.event_code, event_base_code=result.event_base_code,
                       event_root_code=result.event_root_code, action_country=fields[53] or None)
            for index, name, bound in ((56, 'action_latitude', 90), (57, 'action_longitude', 180)):
                if fields[index]:
                    value = float(fields[index])
                    if not math.isfinite(value) or not -bound <= value <= bound:
                        raise ValueError('Coordinate out of range')
                    row[name] = value
            if row['action_country'] is None:
                row['quality_flags'].append('UNKNOWN_ACTION_COUNTRY')
        elif dataset == 'mentions':
            if equality[10] not in (None, 0, 1) or (equality[11] is not None and not 0 <= equality[11] <= 100):
                raise ValueError('Invalid InRawText/confidence domain')
            row.update(business_key=identity('mention-v1', equality), event_id=result.event_id,
                       observed_at=result.mention_observed_at, collection_id=result.collection_id,
                       source_name=result.source_name, document_identifier=result.document_identifier)
        else:
            # ADR-004 D2: GKGRECORDID is reused upstream (translingual serial restart), so the canonical
            # identity is (record ID, collection, exact document identifier); the source ID is kept.
            row.update(business_key=identity('gkg-v2', result.record_id, result.collection_id, result.document_identifier),
                       gkg_record_id=result.record_id,
                       observed_at=result.document_observation_proxy_at,
                       collection_id=result.collection_id, source_name=result.source_name,
                       document_identifier=result.document_identifier,
                       themes=sorted(set(filter(None, result.themes))),
                       persons=sorted(set(filter(None, result.persons))),
                       organizations=sorted(set(filter(None, result.organizations))))
        row['payload_hash'] = payload_hash(equality)
        row['source_fields'] = list(fields)
    except ValueError as exc:
        row.update(business_key=None, rejection_reason='INVALID_TYPED_FIELD: ' + str(exc),
                   raw_b64=base64.b64encode(raw).decode() if raw is not None else None,
                   source_fields=list(fields))
    return row
