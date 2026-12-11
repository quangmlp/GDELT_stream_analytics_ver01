"""Validate the published projection against the same source-field parser."""
from dataclasses import asdict
import json

from ingestion.downloader.sources import Source
from ingestion.parsers import PARSER_VERSION, RejectedRow
from ingestion.parsers.events import parse_event_fields
from ingestion.parsers.common import parse_fields
from ingestion.publisher.kafka import message
from storage.local import dumps
from storage.normalize import normalize_parsed


def decode(value, manifests, ingested_at):
    envelope = json.loads(bytes(value).decode('utf-8'))
    if envelope.get('envelope_version') != 'gdelt-kafka-v1' or envelope.get('schema_version') != PARSER_VERSION:
        raise ValueError('Unsupported envelope/parser version')
    manifest = manifests[envelope['file_version_id']]
    source = Source(manifest['dataset'],manifest['feed'],manifest['source_slot_utc'],
                    manifest['source_filename'],manifest['source_url'])
    number = envelope['row_number']
    if type(number) is not int or number < 1:
        raise ValueError('Invalid source row number')
    fields = envelope['record']['source_fields']
    width = {'events':61,'mentions':16,'gkg':27}[source.dataset]
    if not isinstance(fields,list) or len(fields)!=width or any(
            not isinstance(f,str) or any(c in f for c in '\t\r\n') for f in fields):
        raise ValueError('Invalid source field vector')
    result = (parse_event_fields(tuple(fields),source_id=manifest['file_version_id'],row_number=number)
              if source.dataset=='events' else parse_fields(tuple(fields),manifest['file_version_id'],number,source.dataset))
    if isinstance(result,RejectedRow):
        raise ValueError('Envelope contains parser-rejected fields')
    record = {'schema_version':PARSER_VERSION,'dataset':source.dataset,'feed':source.feed,
              'file_id':source.file_id,'file_version_id':manifest['file_version_id'],
              'source_url':source.url,'source_sha256':manifest['sha256'],
              'record':json.loads(dumps(asdict(result)))}
    _, expected = message(record,source,envelope['run_id'])
    if json.loads(expected)!=envelope:
        raise ValueError('Envelope projection/provenance differs from source fields')
    return normalize_parsed(result,manifest,number,ingested_at)


def decode_partition(rows, manifests, ingested_at, *, settings=None, evidence_prefix=None):
    for row in rows:
        try:
            yield decode(row.value,manifests,ingested_at)
        except Exception as exc:
            if settings is not None and evidence_prefix:
                import base64
                from storage.manifests import serialize,sha256
                from storage.objects import Objects
                evidence={'topic':row.topic,'partition':row.partition,'offset':row.offset,
                          'raw_b64':base64.b64encode(bytes(row.value or b'')).decode(),
                          'error_type':type(exc).__name__}
                raw=serialize(evidence)
                uri=evidence_prefix.rstrip('/')+f'/{row.topic}/{row.partition}/{row.offset}.json'
                Objects(settings,role='OWNER').create(uri,raw,sha256(raw),len(raw))
            # A preserved malformed row is not a successfully processed source row.
            raise ValueError('Malformed transport input; evidence retained, checkpoint held') from exc
