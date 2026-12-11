from .common import _parse
from .models import ParsedGKG, RejectedRow

def parse_gkg_row(raw_row: bytes, *, source_id: str, row_number: int) -> ParsedGKG | RejectedRow:
    return _parse(raw_row, source_id, row_number, 27, "gkg")
