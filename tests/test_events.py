"""Synthetic normalized-format fixtures, not downloaded news records."""

import unittest
from datetime import date, datetime, timezone

from ingestion.parsers import ParsedEvent, RejectedRow, parse_event_row


def fields():
    # Deliberately literal positions: fixture does not import parser mappings.
    result = [""] * 61
    result[0] = "123456789"
    result[1] = "20161108"
    result[6] = "  Example Actor — Việt Nam  "
    result[26:29] = ["0251", "025", "02"]
    result[59] = "20261106073000"
    return result


def parse(raw):
    return parse_event_row(raw, source_id="synthetic-events", row_number=7)


class EventParserTests(unittest.TestCase):
    def test_valid_projection_and_all_fields(self):
        original = fields()
        result = parse("\t".join(original).encode())
        self.assertIsInstance(result, ParsedEvent)
        self.assertEqual(result.event_id, 123456789)
        self.assertEqual(result.occurrence_date, date(2016, 11, 8))
        self.assertEqual(result.first_observed_at, datetime(2026, 11, 6, 7, 30, tzinfo=timezone.utc))
        self.assertIs(result.first_observed_at.tzinfo, timezone.utc)
        self.assertEqual((result.event_code, result.event_base_code, result.event_root_code), ("0251", "025", "02"))
        self.assertEqual(result.source_fields, tuple(original))
        self.assertEqual(len(result.source_fields), 61)
        self.assertTrue(all(isinstance(f, str) for f in result.source_fields))
        self.assertEqual((result.source_id, result.row_number), ("synthetic-events", 7))

    def test_terminators_and_trailing_empty_field(self):
        raw = "\t".join(fields()).encode()
        for ending in (b"", b"\n", b"\r\n"):
            with self.subTest(ending=ending):
                self.assertEqual(parse(raw + ending), parse(raw))
                self.assertEqual(parse(raw + ending).source_fields[-1], "")

    def test_optional_values_are_not_validated_or_stripped(self):
        row = fields()
        row[56] = "not-a-coordinate"
        row[60] = "  preserved  "
        self.assertEqual(parse("\t".join(row).encode()).source_fields, tuple(row))

    def assert_rejected(self, raw, reason):
        result = parse(raw)
        self.assertIsInstance(result, RejectedRow)
        self.assertEqual(result.reason_code, reason)
        self.assertEqual(result.raw_row, raw)
        self.assertEqual((result.source_id, result.row_number), ("synthetic-events", 7))
        self.assertTrue(result.diagnostic)
        self.assertEqual(result, parse(raw))

    def test_invalid_utf8(self):
        self.assert_rejected("\t".join(fields()).encode() + b"\xff\r\n", "INVALID_UTF8")

    def test_column_counts(self):
        for row in ([], fields()[:-1], fields() + [""]):
            with self.subTest(count=len(row)):
                self.assert_rejected("\t".join(row).encode(), "INVALID_COLUMN_COUNT")

    def test_invalid_required_values(self):
        cases = {
            0: ("INVALID_EVENT_ID", ["", "0", "-1", "+1", "1.0", " 1", "١", str(2**63), "9" * 5000]),
            1: ("INVALID_SQLDATE", ["", "2026116", "20260229", "20261301", "00000101", "20261106 ", "２０２６１１０６"]),
            59: ("INVALID_DATEADDED", ["", "2026110607300", "202611060730000", "20260229073000", "20261106240000", "20261106076000", "20261106073060", "00001106073000"]),
            26: ("INVALID_EVENT_CODE", ["", " 0251", "02x", "０２５１"]),
            27: ("INVALID_EVENT_BASE_CODE", ["", "025 ", "-025", "a"]),
            28: ("INVALID_EVENT_ROOT_CODE", ["", "02.0", "+02", "\u00a002"]),
        }
        for index, (reason, values) in cases.items():
            for value in values:
                with self.subTest(index=index, value=value[:30]):
                    row = fields()
                    row[index] = value
                    self.assert_rejected("\t".join(row).encode(), reason)

    def test_valid_leap_date_and_integer_boundary(self):
        row = fields()
        row[0] = str(2**63 - 1)
        row[1] = "20240229"
        row[59] = "20240229235959"
        result = parse("\t".join(row).encode())
        self.assertEqual(result.event_id, 2**63 - 1)
        self.assertEqual(result.occurrence_date, date(2024, 2, 29))
        self.assertEqual(result.first_observed_at.second, 59)

    def test_repeated_input_and_error_precedence(self):
        raw = "\t".join(fields()).encode()
        self.assertEqual(parse(raw), parse(raw))
        row = fields()
        row[0] = row[1] = row[59] = ""
        self.assert_rejected("\t".join(row).encode(), "INVALID_EVENT_ID")

    def test_embedded_line_breaks_and_bare_cr(self):
        raw = "\t".join(fields()).encode()
        for changed in (raw + b"\r", raw + b"\n\n", raw.replace(b"Example", b"Ex\nample")):
            with self.subTest(raw=changed):
                self.assert_rejected(changed, "INVALID_ROW_STRUCTURE")

    def test_provenance_does_not_change_projection(self):
        raw = "\t".join(fields()).encode()
        result = parse_event_row(raw, source_id="other-source", row_number=1)
        self.assertEqual(result.source_fields, parse(raw).source_fields)
        self.assertEqual((result.source_id, result.row_number), ("other-source", 1))

    def test_invalid_caller_arguments(self):
        for bad in (0, -1):
            with self.assertRaises(ValueError):
                parse_event_row(b"", source_id="s", row_number=bad)
        for bad in (True, "1"):
            with self.assertRaises(TypeError):
                parse_event_row(b"", source_id="s", row_number=bad)
        with self.assertRaises(TypeError):
            parse_event_row("", source_id="s", row_number=1)


if __name__ == "__main__":
    unittest.main()
