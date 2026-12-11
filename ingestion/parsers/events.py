"""Pure parser for the headerless, 61-field GDELT 2.0 Events format."""

from dataclasses import dataclass
from datetime import date, datetime, timezone
from .models import RejectedRow


@dataclass(frozen=True)
class ParsedEvent:
    event_id: int
    occurrence_date: date
    first_observed_at: datetime
    event_code: str
    event_base_code: str
    event_root_code: str
    source_fields: tuple[str, ...]
    source_id: str
    row_number: int


def _ascii_digits(value: str) -> bool:
    return bool(value) and value.isascii() and value.isdecimal()


def parse_event_row(
    raw_row: bytes, *, source_id: str, row_number: int
) -> ParsedEvent | RejectedRow:
    """Parse one row without I/O, mutation, clock access, or deduplication.

    Caller arguments must be bytes, a string source ID, and a positive integer
    row number. Invalid caller arguments raise TypeError/ValueError; malformed
    source data returns RejectedRow. Only one terminal LF or CRLF is removed.
    Code validation is syntactic, not a CAMEO dictionary/hierarchy lookup.
    """
    if not isinstance(raw_row, bytes) or not isinstance(source_id, str):
        raise TypeError("raw_row must be bytes and source_id must be str")
    if type(row_number) is not int:
        raise TypeError("row_number must be an integer")
    if row_number < 1:
        raise ValueError("row_number must be positive")

    def reject(reason: str, diagnostic: str) -> RejectedRow:
        return RejectedRow(source_id, row_number, raw_row, reason, diagnostic)

    try:
        text = raw_row.decode("utf-8", errors="strict")
    except UnicodeDecodeError:
        return reject("INVALID_UTF8", "Row is not valid UTF-8")

    if text.endswith("\r\n"):
        text = text[:-2]
    elif text.endswith("\n"):
        text = text[:-1]
    if "\n" in text or "\r" in text:
        return reject("INVALID_ROW_STRUCTURE", "Expected one row with LF, CRLF, or no terminator")
    fields = tuple(text.split("\t"))
    if len(fields) != 61:
        return reject("INVALID_COLUMN_COUNT", f"Expected 61 fields, received {len(fields)}")

    return parse_event_fields(fields, source_id=source_id, row_number=row_number, raw_row=raw_row)


def parse_event_fields(fields, *, source_id, row_number, raw_row=b''):
    """Project validated source fields without synthesizing original row bytes."""
    def reject(reason, diagnostic):
        return RejectedRow(source_id, row_number, raw_row, reason, diagnostic)
    # Zero-based source positions in the GDELT Events 2.0 codebook order.
    identifier = fields[0]
    # Bound length before int conversion (also avoids interpreter digit limits).
    if not _ascii_digits(identifier) or len(identifier) > 19:
        return reject("INVALID_EVENT_ID", "GLOBALEVENTID must be a positive signed 64-bit integer")
    event_id = int(identifier)
    if not 0 < event_id <= 2**63 - 1:
        return reject("INVALID_EVENT_ID", "GLOBALEVENTID must be a positive signed 64-bit integer")

    sql_date = fields[1]
    if len(sql_date) != 8 or not _ascii_digits(sql_date):
        return reject("INVALID_SQLDATE", "SQLDATE must be a valid YYYYMMDD date")
    try:
        occurrence_date = date(int(sql_date[:4]), int(sql_date[4:6]), int(sql_date[6:8]))
    except ValueError:
        return reject("INVALID_SQLDATE", "SQLDATE must be a valid YYYYMMDD date")

    date_added = fields[59]
    if len(date_added) != 14 or not _ascii_digits(date_added):
        return reject("INVALID_DATEADDED", "DATEADDED must be a valid YYYYMMDDHHMMSS UTC timestamp")
    try:
        first_observed_at = datetime(
            int(date_added[:4]), int(date_added[4:6]), int(date_added[6:8]),
            int(date_added[8:10]), int(date_added[10:12]), int(date_added[12:14]),
            tzinfo=timezone.utc,
        )
    except ValueError:
        return reject("INVALID_DATEADDED", "DATEADDED must be a valid YYYYMMDDHHMMSS UTC timestamp")

    for index, name in ((26, "EVENT_CODE"), (27, "EVENT_BASE_CODE"), (28, "EVENT_ROOT_CODE")):
        if not _ascii_digits(fields[index]):
            return reject(f"INVALID_{name}", f"{name} must contain nonempty ASCII digits")

    return ParsedEvent(
        event_id, occurrence_date, first_observed_at,
        fields[26], fields[27], fields[28], fields, source_id, row_number,
    )
