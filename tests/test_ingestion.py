"""Offline fixtures exercise the complete six-stream pipeline; no public network."""
from contextlib import redirect_stdout
from datetime import datetime, timezone
import base64
import hashlib
import io
import json
from pathlib import Path
import tempfile
import unittest
import urllib.error
from unittest.mock import patch
import zipfile

from ingestion.parsers.events import ParsedEvent, RejectedRow
from ingestion.parsers import parse_gkg_row, parse_mention_row
from ingestion.downloader.sources import BASE, Source, discover, expected_source
from ingestion.downloader import Client, RetrievalError
from ingestion.validator import validate_zip
from ingestion.coordinator import run as coordinator_run
from ingestion.publisher.parsing import process_archive
from storage.bronze import archive_source

from ingestion.cli import main
from test_events import fields
from kafka_helpers import fake_publisher


def run(root, client=None, **kwargs):
    # Existing parsing/integration cases now exercise incremental publication.
    if not kwargs.get("reprocess") and "operation" not in kwargs:
        kwargs["operation"] = "incremental"
    kwargs.setdefault("publisher", fake_publisher())
    return coordinator_run(root, client, **kwargs)


STAMP = "20261106000000"
START = datetime(2026, 11, 6, tzinfo=timezone.utc)
END = datetime(2026, 11, 6, 0, 15, tzinfo=timezone.utc)


def mention():
    f = [""] * 16
    f[:6] = ["123456789", "20261105000000", STAMP, "1", "example.test", "https://example.test/a"]
    return f


def gkg():
    f = [""] * 27
    f[:5] = [STAMP + "-T1", STAMP, "1", "example.test", "https://example.test/a"]
    f[7], f[11], f[13] = "THEME_A;THEME_B;THEME_A;", "Name, With Comma;Other;", "Org;"
    f[8] = "ENHANCED_RAW,123;"
    return f


def zip_bytes(raw):
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr("source.CSV", raw)
    return out.getvalue()


class Response(io.BytesIO):
    def __init__(self, data):
        super().__init__(data)
        self.headers = {"Content-Length": str(len(data))}
        self.status = 200


class Network:
    def __init__(self):
        self.data = {}
        self.calls = []
        self.sources = []
        lists = {"main": [], "translingual": []}
        for dataset, factory in (("events", fields), ("mentions", mention), ("gkg", gkg)):
            for feed in lists:
                s = expected_source(dataset, feed, STAMP)
                raw = "\t".join(factory()).encode() + b"\r\n" + b"invalid\xff\n"
                blob = zip_bytes(raw)
                self.data[s.url] = blob
                lists[feed].append(f"{len(blob)} {hashlib.md5(blob).hexdigest()} {s.url}\n")
                self.sources.append(s)
        for feed, entries in lists.items():
            self.data[BASE + ("masterfilelist.txt" if feed == "main" else "masterfilelist-translation.txt")] = "".join(entries).encode()

    def __call__(self, url, timeout):
        self.calls.append(url)
        item = self.data.get(url)
        if isinstance(item, BaseException):
            raise item
        if item is None:
            raise urllib.error.HTTPError(url, 404, "missing", {}, None)
        return Response(item)

    def client(self, retries=0):
        return Client(self, retries=retries, sleep=lambda _: None)


class ParserTests(unittest.TestCase):
    def test_projections_and_nested_fields(self):
        m = parse_mention_row("\t".join(mention()).encode(), source_id="s", row_number=1)
        self.assertEqual(m.event_id, 123456789)
        self.assertEqual(m.mention_observed_at, START)
        self.assertEqual(m.event_first_observed_at.day, 5)
        g = parse_gkg_row("\t".join(gkg()).encode(), source_id="s", row_number=1)
        self.assertEqual(g.themes, ("THEME_A", "THEME_B", "THEME_A"))
        self.assertEqual(g.persons, ("Name, With Comma", "Other"))
        self.assertEqual(g.source_fields, tuple(gkg()))
        self.assertEqual(g.document_observation_proxy_at, START)

    def test_common_structure_and_determinism(self):
        for parser, factory in ((parse_mention_row, mention), (parse_gkg_row, gkg)):
            raw = "\t".join(factory()).encode()
            for ending in (b"", b"\n", b"\r\n"):
                self.assertEqual(parser(raw + ending, source_id="s", row_number=3), parser(raw, source_id="s", row_number=3))
            for bad, reason in ((raw+b"\xff", "INVALID_UTF8"), (raw+b"\t", "INVALID_COLUMN_COUNT"), (b"", "INVALID_COLUMN_COUNT"), (raw+b"\r", "INVALID_ROW_STRUCTURE")):
                result = parser(bad, source_id="s", row_number=3)
                self.assertIsInstance(result, RejectedRow)
                self.assertEqual((result.raw_row, result.reason_code), (bad, reason))

    def test_required_fields(self):
        for parser, factory, indexes in ((parse_mention_row, mention, (0,1,2,3,5)), (parse_gkg_row, gkg, (0,1,2,4))):
            for index in indexes:
                for value in ("", "bad"):
                    f = factory(); f[index] = value
                    result = parser("\t".join(f).encode(), source_id="s", row_number=1)
                    # Document identifiers may be non-URL citations, so 'bad' is not malformed.
                    if index == indexes[-1] and value:
                        continue
                    self.assertIsInstance(result, RejectedRow, (parser, index, value))
        f = gkg(); f[1] = "0"
        self.assertEqual(parse_gkg_row("\t".join(f).encode(), source_id="s", row_number=1).reason_code, "INVALID_GKG_DATE")


class PipelineTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.network = Network()

    def ingest(self, **kwargs):
        return run(self.root, self.network.client(), start=START, end=END, **kwargs)

    def test_six_stream_end_to_end_repeated_and_reprocess(self):
        report = self.ingest()
        self.assertEqual(report["statuses"], {"published": 6})
        self.assertEqual(report["rows"], {"total":12, "accepted":6, "rejected":6})
        zips = list((self.root / "bronze").rglob("*.zip"))
        before = {str(p): p.read_bytes() for p in (self.root / "intermediate").rglob("*") if p.is_file()}
        for p in (self.root / "manifests" / "sources").rglob("source.json"):
            m = json.loads(p.read_text())
            self.assertEqual((self.root / "bronze" / m["source"]["dataset"] / m["source"]["feed"] / m["source"]["slot"] / m["archive"]).read_bytes(), self.network.data[m["source"]["url"]])
            self.assertEqual(m["validation_status"], "validated")
        rejection = json.loads(next((self.root / "intermediate").rglob("rejected.jsonl")).read_text().strip())
        self.assertEqual(base64.b64decode(rejection["record"]["raw_row"]), b"invalid\xff\n")
        self.assertTrue(rejection["file_version_id"])
        self.ingest()
        self.assertEqual(len(list((self.root / "bronze").rglob("*.zip"))), len(zips))
        self.network.data.clear()  # reprocessing and completed resume must not require network
        replay = run(self.root, self.network.client(), reprocess=True)
        self.assertEqual(replay["rows"], report["rows"])
        self.assertEqual(before, {str(p): p.read_bytes() for p in (self.root / "intermediate").rglob("*") if p.is_file()})
        self.assertEqual(run(self.root, self.network.client(), resume=report["run_id"])["rows"], report["rows"])

    def test_failed_download_retry_resume(self):
        url = self.network.sources[0].url
        good = self.network.data[url]
        self.network.data[url] = urllib.error.HTTPError(url, 404, "not ready", {}, None)
        report = self.ingest()
        self.assertEqual(report["statuses"], {"published":5, "unavailable":1})
        self.assertEqual(len(list((self.root / "manifests" / "sources").rglob("source.json"))), 5)
        self.network.data[url] = good
        self.assertEqual(run(self.root, self.network.client(), resume=report["run_id"])["statuses"], {"published":6})

    def test_missing_interval_is_not_empty(self):
        report = run(self.root, self.network.client(), start=START, end=END.replace(minute=30))
        self.assertEqual(report["statuses"], {"missing":6, "published":6})
        self.assertEqual(report["rows"]["total"], 12)

    def test_incremental_uses_both_independent_feed_snapshots(self):
        with patch("ingestion.coordinator.datetime") as clock:
            clock.now.return_value = START
            clock.fromisoformat.side_effect = datetime.fromisoformat
            report = run(self.root, self.network.client(), recent_hours=.25)
        self.assertEqual(report["statuses"], {"published":6})

    def test_interruption_after_archive_registration(self):
        from ingestion.coordinator import process_archive as real_process
        with patch("ingestion.coordinator.process_archive", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                self.ingest()
        report_file = next((self.root / "manifests" / "runs").glob("*/report.json"))
        report = json.loads(report_file.read_text())
        self.assertEqual(len(list((self.root / "manifests" / "sources").rglob("source.json"))), 1)
        with patch("ingestion.coordinator.process_archive", real_process):
            recovered = run(self.root, self.network.client(), resume=report["run_id"])
        self.assertEqual(recovered["statuses"], {"published":6})

    def test_validation_errors_do_not_register(self):
        s = self.network.sources[0]
        for blob in (b"not a zip", zip_bytes(b"hello")[:-5]):
            self.network.data[s.url] = blob
            with self.assertRaises((ValueError, zipfile.BadZipFile)):
                archive_source(self.root, self.network.client(), s)
            self.assertFalse(list((self.root / "manifests" / "sources").rglob("source.json")))
        blob = zip_bytes(b"row")
        self.network.data[s.url] = blob
        for size, md5 in ((1, None), (len(blob), "0"*32)):
            bad = Source(s.dataset,s.feed,s.slot,s.filename,s.url,size,md5)
            with self.assertRaises(ValueError):
                archive_source(self.root, self.network.client(), bad)

    def test_conflicting_content_keeps_original(self):
        s = self.network.sources[0]
        first, _ = archive_source(self.root, self.network.client(), s)
        self.network.data[s.url] = zip_bytes(b"changed")
        blob = self.network.data[s.url]
        changed = Source(s.dataset,s.feed,s.slot,s.filename,s.url,len(blob),hashlib.md5(blob).hexdigest())
        second, status = archive_source(self.root, self.network.client(), changed)
        self.assertEqual(status, "conflict")
        directory = self.root / "bronze" / s.key
        self.assertEqual(json.loads((self.root / "manifests" / "sources" / s.key / "source.json").read_text())["sha256"], first["sha256"])
        self.assertTrue((directory/second["archive"]).exists())

    def test_client_retries_and_classifies(self):
        url = self.network.sources[0].url
        for code, status, calls in ((404,"unavailable",3),(500,"failed",3),(403,"failed",1)):
            self.network.calls.clear()
            self.network.data[url] = urllib.error.HTTPError(url,code,"test",{},None)
            with self.assertRaises(RetrievalError) as caught:
                self.network.client(retries=2).download(url,self.root/"temporary")
            self.assertEqual(caught.exception.status, status)
            self.assertEqual(len(self.network.calls), calls)

    def test_discovery_failure_can_resume(self):
        url = BASE + "masterfilelist-translation.txt"
        good = self.network.data.pop(url)
        report = self.ingest()
        self.assertIn("discovery_error", report)
        self.assertFalse(list((self.root / "manifests" / "sources").rglob("source.json")))
        self.network.data[url] = good
        resumed = run(self.root, self.network.client(), resume=report["run_id"])
        self.assertEqual(resumed["statuses"], {"published": 6})
        self.assertEqual(len(resumed["indexes"]), 2)

    def test_partial_response_and_timeout_are_failed(self):
        for kind in ("partial", "timeout"):
            calls = []
            def opener(url, timeout):
                calls.append(url)
                if kind == "timeout":
                    raise TimeoutError("timeout")
                response = Response(b"short")
                response.headers["Content-Length"] = "100"
                return response
            with self.assertRaises(RetrievalError) as caught:
                Client(opener, retries=1, sleep=lambda _: None).download("unused", self.root / "partial")
            self.assertEqual(caught.exception.status, "failed")
            self.assertEqual(len(calls), 2)

    def test_interrupted_parsing_leaves_no_completed_output(self):
        from ingestion.publisher.parsing import PARSERS
        original = PARSERS["events"]
        with patch.dict(PARSERS, {"events": lambda *a, **k: (_ for _ in ()).throw(KeyboardInterrupt())}):
            with self.assertRaises(KeyboardInterrupt):
                self.ingest()
        self.assertFalse(list((self.root / "intermediate").rglob("summary.json")))
        report_file = next((self.root / "manifests" / "runs").glob("*/report.json"))
        report = json.loads(report_file.read_text())
        self.assertIs(PARSERS["events"], original)
        self.assertEqual(run(self.root, self.network.client(), resume=report["run_id"])["rows"]["total"],12)

    def test_multi_member_zip_and_corrupt_existing_archive(self):
        out = io.BytesIO()
        with zipfile.ZipFile(out,"w") as archive:
            archive.writestr("a", b"one")
            archive.writestr("b", b"two")
        source = self.network.sources[0]
        self.network.data[source.url] = out.getvalue()
        with self.assertRaises(ValueError):
            archive_source(self.root,self.network.client(),source)
        self.network = Network()
        report = self.ingest()
        archive = next((self.root / "bronze").rglob("*.zip"))
        archive.write_bytes(b"damaged")
        resumed = run(self.root,self.network.client(),resume=report["run_id"])
        self.assertEqual(resumed["statuses"], {"failed":1,"published":5})

    def test_subset_and_manifest_validation(self):
        report = self.ingest(datasets=("gkg", "gkg"), feeds=("translingual", "translingual"))
        self.assertEqual(report["statuses"], {"published":1})
        self.assertEqual(report["items"][0]["source"]["feed"], "translingual")
        self.network.data[BASE+"masterfilelist.txt"] = b"malformed\n"
        report = self.ingest()
        self.assertIn("discovery_error",report)

    def test_historical_discovery_ignores_reported_directory_entries(self):
        for name in ("masterfilelist.txt", "masterfilelist-translation.txt"):
            url = BASE + name
            self.network.data[url] = (b"http://data.gdeltproject.org/gdeltv2/\n" +
                                      self.network.data[url] + BASE.encode() + b"\r\n")
        with self.assertLogs("ingestion.downloader.sources", level="WARNING") as logs:
            report = coordinator_run(self.root, self.network.client(), start=START, end=END)
        self.assertEqual(report["statuses"], {"archived": 6})
        self.assertEqual(report["state"], "complete")
        self.assertEqual(len(logs.output), 2)
        self.assertTrue(all("count=2" in line for line in logs.output))
        for feed in ("main", "translingual"):
            snapshot = self.root / "manifests" / "runs" / report["run_id"] / f"{feed}-index.txt"
            self.assertIn(b"http://data.gdeltproject.org/gdeltv2/\n", snapshot.read_bytes())

    def test_other_malformed_manifest_entries_still_fail_with_context(self):
        for bad in (b"malformed\n", b"http://data.gdeltproject.org/gdeltv2/unknown.zip\n"):
            self.network.data[BASE + "masterfilelist.txt"] = b"\n" + bad
            report = coordinator_run(self.root, self.network.client(), start=START, end=END)
            self.assertEqual(report["state"], "discovery_failed")
            self.assertIn("main manifest entry at line 2", report["discovery_error"])
            self.assertFalse(list((self.root / "manifests" / "sources").rglob("source.json")))

    def test_empty_source_and_output_corruption(self):
        source = self.network.sources[0]
        self.network.data[source.url] = zip_bytes(b"")
        metadata, _ = archive_source(self.root, self.network.client(), source)
        summary = process_archive(self.root, metadata)
        self.assertEqual([summary[k] for k in ("total", "accepted", "rejected")],[0,0,0])
        output = next((self.root / "intermediate").rglob("valid.jsonl"))
        output.write_text("corrupted")
        with self.assertRaises(ValueError):
            process_archive(self.root, metadata)
        self.assertEqual(output.read_text(), "corrupted")

    def test_cli_all_modes(self):
        with patch("ingestion.cli.Client", return_value=self.network.client()), patch("ingestion.coordinator.KafkaPublisher", side_effect=lambda settings: fake_publisher()), redirect_stdout(io.StringIO()) as out:
            self.assertEqual(main(["--root",str(self.root),"--log-dir",str(self.root / "logs"),"historical","--start","2026-11-06","--end","2026-11-06T00:15:00Z"]),0)
            run_id=json.loads(out.getvalue())["run_id"]
            self.assertEqual(main(["--root",str(self.root),"--log-dir",str(self.root / "logs"),"summary",run_id]),0)
            self.assertEqual(main(["--root",str(self.root),"--log-dir",str(self.root / "logs"),"resume",run_id]),0)
            self.assertEqual(main(["--root",str(self.root),"--log-dir",str(self.root / "logs"),"reprocess"]),0)
            with patch("ingestion.coordinator.datetime") as clock:
                clock.now.return_value = START
                clock.fromisoformat.side_effect = datetime.fromisoformat
                self.assertEqual(main(["--root",str(self.root),"--log-dir",str(self.root / "logs"),"incremental","--hours","0.25"]),0)
        with self.assertRaises(ValueError):
            run(self.root,self.network.client(), operation="historical")


if __name__ == "__main__":
    unittest.main()
