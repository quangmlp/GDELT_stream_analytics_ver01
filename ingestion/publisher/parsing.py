"""Rebuildable JSONL processing of registered Bronze archives."""
import logging
from dataclasses import asdict
import hashlib
import json
import os
from pathlib import Path
import shutil
import tempfile
import zipfile
from ingestion.downloader.sources import Source
from ingestion.parsers import RejectedRow, parse_event_row, parse_gkg_row, parse_mention_row, PARSER_VERSION
from ingestion.validator import digest, validate_zip
from ingestion.config import resolve_paths
from storage.local import atomic_json, dumps

LOGGER = logging.getLogger("ingestion.publisher.parsing")

PARSERS = {"events": parse_event_row, "mentions": parse_mention_row, "gkg": parse_gkg_row}


def process_archive(root: Path, metadata: dict) -> dict:
    paths = resolve_paths(root)
    source = Source(**metadata["source"])
    path = paths.bronze / source.key / metadata["archive"]
    if digest(path) != metadata["sha256"]:
        raise ValueError("Bronze checksum mismatch")
    validate_zip(path, source)
    version_id = hashlib.sha256(json.dumps(["gdelt-file-version-v1", source.file_id, metadata["sha256"]], separators=(",", ":")).encode()).hexdigest()
    target = paths.intermediate / PARSER_VERSION / source.key / version_id
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = Path(tempfile.mkdtemp(dir=target.parent, prefix=".parse-"))
    LOGGER.info("Parse start source=%s archive=%s", source.key, path)
    counts = {"total": 0, "accepted": 0, "rejected": 0}
    try:
        with zipfile.ZipFile(path) as archive, archive.open(metadata["member"]) as rows, (temporary / "valid.jsonl").open("w", encoding="utf-8") as valid, (temporary / "rejected.jsonl").open("w", encoding="utf-8") as rejected:
            for number, raw in enumerate(rows, 1):
                result = PARSERS[source.dataset](raw, source_id=version_id, row_number=number)
                bad = isinstance(result, RejectedRow)
                if bad:
                    LOGGER.warning("Rejected source=%s row=%d reason=%s", source.key, number, result.reason_code)
                if number % 10000 == 0:
                    LOGGER.info("Parse progress source=%s rows=%d", source.key, number)
                record = {"schema_version": PARSER_VERSION, "dataset": source.dataset, "feed": source.feed,
                          "file_id": source.file_id, "file_version_id": version_id,
                          "source_url": source.url, "source_sha256": metadata["sha256"], "record": asdict(result)}
                (rejected if bad else valid).write(dumps(record) + "\n")
                counts["total"] += 1
                counts["rejected" if bad else "accepted"] += 1
            for output in (valid, rejected):
                output.flush()
                os.fsync(output.fileno())
        summary = {**counts, "schema_version": PARSER_VERSION, "file_version_id": version_id,
                   "source": asdict(source), "sha256": metadata["sha256"],
                   "outputs": {name: digest(temporary / name) for name in ("valid.jsonl", "rejected.jsonl")}}
        atomic_json(temporary / "summary.json", summary)
        if target.exists():
            for name in ("summary.json", "valid.jsonl", "rejected.jsonl"):
                if digest(target / name) != digest(temporary / name):
                    raise ValueError("Existing parsed output differs; change parser version or investigate corruption")
        else:
            os.replace(temporary, target)
        LOGGER.info("Parse complete source=%s counts=%s output=%s", source.key, counts, target)
        return summary
    finally:
        if temporary.exists():
            shutil.rmtree(temporary)
