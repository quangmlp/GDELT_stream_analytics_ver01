from .common import _parse
from .models import ParsedMention, RejectedRow

def parse_mention_row(raw_row: bytes, *, source_id: str, row_number: int) -> ParsedMention | RejectedRow:
    return _parse(raw_row, source_id, row_number, 16, "mentions")
