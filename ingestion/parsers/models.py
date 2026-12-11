from dataclasses import dataclass
from datetime import datetime

@dataclass(frozen=True)
class RejectedRow:
    source_id: str
    row_number: int
    raw_row: bytes
    reason_code: str
    diagnostic: str


@dataclass(frozen=True)
class ParsedMention:
    event_id: int
    event_first_observed_at: datetime
    mention_observed_at: datetime
    collection_id: int
    source_name: str
    document_identifier: str
    source_fields: tuple[str, ...]
    source_id: str
    row_number: int

@dataclass(frozen=True)
class ParsedGKG:
    record_id: str
    document_observation_proxy_at: datetime
    collection_id: int
    source_name: str
    document_identifier: str
    themes: tuple[str, ...]
    persons: tuple[str, ...]
    organizations: tuple[str, ...]
    source_fields: tuple[str, ...]
    source_id: str
    row_number: int
