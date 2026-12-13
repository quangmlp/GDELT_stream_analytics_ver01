"""Official manifest selection and expected quarter-hour source identities."""
import logging
from dataclasses import asdict, dataclass
from datetime import timedelta, timezone
import hashlib
import json
import re
from ingestion.parsers.common import timestamp

LOGGER = logging.getLogger("ingestion.downloader.sources")

BASE = "https://data.gdeltproject.org/gdeltv2/"
DATASETS = ("events", "mentions", "gkg")
FEEDS = ("main", "translingual")
SUFFIX = {"events": "export.CSV.zip", "mentions": "mentions.CSV.zip", "gkg": "gkg.csv.zip"}
@dataclass(frozen=True)
class Source:
    dataset: str
    feed: str
    slot: str
    filename: str
    url: str
    size: int | None = None
    md5: str | None = None

    @property
    def key(self) -> str:
        return f"{self.dataset}/{self.feed}/{self.slot}"

    @property
    def file_id(self) -> str:
        value = ["gdelt-file-v1", self.dataset, self.feed, self.slot, self.filename]
        return hashlib.sha256(json.dumps(value, separators=(",", ":")).encode()).hexdigest()

def expected_source(dataset: str, feed: str, slot: str) -> Source:
    name = slot + (".translation." if feed == "translingual" else ".") + SUFFIX[dataset]
    return Source(dataset, feed, slot, name, BASE + name)

def manifest_entry(line: str) -> Source:
    fields = line.split()
    if len(fields) != 3:
        raise ValueError("Malformed GDELT manifest entry: expected size, MD5 and URL")
    size, md5, url = fields
    match = re.fullmatch(r"https?://data\.gdeltproject\.org/gdeltv2/([0-9]{14})(\.translation)?\.(export\.CSV|mentions\.CSV|gkg\.csv)\.zip", url)
    if not match or not re.fullmatch("[0-9a-fA-F]{32}", md5) or not size.isdecimal():
        raise ValueError("Malformed GDELT manifest entry")
    slot, translation, kind = match.groups()
    stamp = timestamp(slot)
    if stamp.minute % 15 or stamp.second:
        raise ValueError("Manifest timestamp is not quarter-hour aligned")
    dataset = {"export.CSV": "events", "mentions.CSV": "mentions", "gkg.csv": "gkg"}[kind]
    return Source(dataset, "translingual" if translation else "main", slot,
                  url.rsplit("/", 1)[1], url.replace("http://", "https://", 1), int(size), md5.lower())

def _read_lines(path):
    with open(path, encoding="utf-8") as stream:
        yield from stream


def discover(root, client, start, end, datasets=DATASETS, feeds=FEEDS, index_cache=None):
    """Snapshot official master lists, returning expected slots including gaps.

    With `index_cache` (C1), each list comes from the verified incremental cache and the run keeps a
    `<feed>-index.json` provenance record instead of a full per-run copy.
    """
    if start.tzinfo is None or end.tzinfo is None or start >= end:
        raise ValueError("Expected increasing timezone-aware range")
    start, end = start.astimezone(timezone.utc), end.astimezone(timezone.utc)
    if any(t.minute % 15 or t.second or t.microsecond for t in (start, end)):
        raise ValueError("Range bounds must be quarter-hour aligned")
    LOGGER.info("Discovery range=%s..%s datasets=%s feeds=%s", start, end, datasets, feeds)
    discovered = {}
    for feed in feeds:
        url = BASE + ("masterfilelist-translation.txt" if feed == "translingual" else "masterfilelist.txt")
        directory_entries = 0
        if index_cache is not None:
            path, provenance = index_cache.fetch(url)
            (root / f"{feed}-index.json").write_text(json.dumps(provenance, sort_keys=True))
            lines = _read_lines(path)
        else:
            lines = client.lines(url, root / f"{feed}-index.txt")
        for line_number, line in enumerate(lines, 1):
            if not line.strip():
                continue
            # Real master lists contain bare directory URLs without file metadata.
            # These identify no source interval; preserve the snapshot and report them.
            if line.strip() in (BASE, BASE.replace("https://", "http://", 1)):
                directory_entries += 1
                continue
            try:
                source = manifest_entry(line)
            except ValueError as exc:
                raise ValueError(f"Invalid {feed} manifest entry at line {line_number}: {exc}") from exc
            if source.feed != feed:
                raise ValueError("Manifest feed mismatch")
            if source.dataset not in datasets or not start <= timestamp(source.slot) < end:
                continue
            previous = discovered.get(source.key)
            if previous and previous != source:
                raise ValueError(f"Conflicting manifest entries: {source.key}")
            discovered[source.key] = source
        if directory_entries:
            LOGGER.warning("Ignored bare directory entries feed=%s count=%d manifest=%s",
                           feed, directory_entries, url)
    result = []
    slot = start
    while slot < end:
        for dataset in datasets:
            for feed in feeds:
                expected = expected_source(dataset, feed, slot.strftime("%Y%m%d%H%M%S"))
                result.append({"source": asdict(discovered.get(expected.key, expected)),
                               "status": "discovered" if expected.key in discovered else "missing"})
        slot += timedelta(minutes=15)
    for item in result:
        LOGGER.log(logging.WARNING if item["status"] == "missing" else logging.INFO, "Source interval=%s status=%s", Source(**item["source"]).key, item["status"])
    return result
