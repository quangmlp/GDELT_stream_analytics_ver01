"""Shared existing structure checks for the Mentions/GKG projections."""
from datetime import datetime, timezone
import re
from .events import _ascii_digits
from .models import RejectedRow, ParsedMention, ParsedGKG
def timestamp(value: str) -> datetime:
    if len(value) != 14 or not _ascii_digits(value):
        raise ValueError("Expected YYYYMMDDHHMMSS UTC")
    return datetime(int(value[:4]), int(value[4:6]), int(value[6:8]),
                    int(value[8:10]), int(value[10:12]), int(value[12:14]), tzinfo=timezone.utc)

def _parse(raw_row, source_id, row_number, width, dataset):
    if not isinstance(raw_row, bytes) or not isinstance(source_id, str):
        raise TypeError("Expected bytes and string provenance")
    if type(row_number) is not int or row_number < 1:
        raise ValueError("Expected positive row number")
    def reject(code, message):
        return RejectedRow(source_id, row_number, raw_row, code, message)
    try:
        text = raw_row.decode("utf-8")
    except UnicodeDecodeError:
        return reject("INVALID_UTF8", "Row is not valid UTF-8")
    text = text[:-2] if text.endswith("\r\n") else text[:-1] if text.endswith("\n") else text
    if "\n" in text or "\r" in text:
        return reject("INVALID_ROW_STRUCTURE", "Expected a single row")
    f = tuple(text.split("\t"))
    if len(f) != width:
        return reject("INVALID_COLUMN_COUNT", f"Expected {width} fields, received {len(f)}")
    return parse_fields(f, source_id, row_number, dataset, raw_row=raw_row)


def parse_fields(f, source_id, row_number, dataset, *, raw_row=b''):
    """Shared projection of structurally validated fields for archive and envelope paths."""
    def reject(code, message):
        return RejectedRow(source_id, row_number, raw_row, code, message)
    def number(value):
        if not _ascii_digits(value) or len(value) > 19 or not 0 < int(value) <= 2**63-1:
            raise ValueError("Expected positive signed 64-bit integer")
        return int(value)
    field = "RECORD_ID" if dataset == "gkg" else "EVENT_ID"
    try:
        if dataset == "mentions":
            event_id = number(f[0])
            field = "EVENT_TIME_DATE"
            event_time = timestamp(f[1])
            field = "MENTION_TIME_DATE"
            observed = timestamp(f[2])
            field = "COLLECTION_ID"
            collection = number(f[3])
            field = "DOCUMENT_IDENTIFIER"
            if not f[5]:
                raise ValueError("Missing document identifier")
            return ParsedMention(event_id, event_time, observed, collection, f[4], f[5], f, source_id, row_number)
        if not re.fullmatch(r"[0-9]{14}-(?:T)?[0-9]+", f[0]):
            raise ValueError("Expected GKG timestamp-serial identifier")
        timestamp(f[0].split("-")[0])
        field = "GKG_DATE"
        observed = timestamp(f[1])
        field = "COLLECTION_ID"
        collection = number(f[2])
        field = "DOCUMENT_IDENTIFIER"
        if not f[4]:
            raise ValueError("Missing document identifier")
        # Base lists use semicolons. Preserve repeats/interior empty entries;
        # remove only the optional terminal separator, never normalize labels.
        def labels(value):
            return tuple(value.removesuffix(";").split(";")) if value else ()
        return ParsedGKG(f[0], observed, collection, f[3], f[4], labels(f[7]),
                         labels(f[11]), labels(f[13]), f, source_id, row_number)
    except ValueError as exc:
        return reject("INVALID_" + field, str(exc))
