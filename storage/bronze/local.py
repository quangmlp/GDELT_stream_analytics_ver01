"""Local immutable ZIP archive and atomic source registration."""
import logging
from dataclasses import asdict
from datetime import timedelta
import json
import os
from pathlib import Path
import tempfile
from ingestion.downloader.sources import Source
from ingestion.downloader import Client
from ingestion.parsers.common import timestamp
from ingestion.validator import digest, inspect_archive, validate_zip
from storage.local import now, atomic_json
from ingestion.config import resolve_paths

LOGGER = logging.getLogger("ingestion.bronze")

def archive_source(root: Path, client: Client, source: Source) -> tuple[dict, str]:
    paths = resolve_paths(root)
    directory = paths.bronze / source.key
    directory.mkdir(parents=True, exist_ok=True)
    registration = paths.manifests / "sources" / source.key
    registration.mkdir(parents=True, exist_ok=True)
    metadata_path = registration / "source.json"
    # Read old registrations without moving or rewriting any original ZIP bytes.
    legacy = directory / "source.json"
    if not metadata_path.exists() and legacy.exists():
        atomic_json(metadata_path, json.loads(legacy.read_text()))
        for conflict in directory.glob("conflict-*.json"):
            atomic_json(registration / conflict.name, json.loads(conflict.read_text()))
    if metadata_path.exists():
        metadata = json.loads(metadata_path.read_text())
        if list(registration.glob("conflict-*.json")):
            LOGGER.warning("Bronze conflict source=%s registration=%s", source.key, metadata_path)
            return metadata, "conflict"
        path = directory / metadata["archive"]
        unchanged = (source.md5 is None or source.md5 == metadata["md5"]) and (source.size is None or source.size == metadata["compressed_size"])
        receipt_path = registration / "pruned.json"
        if not path.exists():
            # C1: the landing copy may be pruned only after Bronze verified and registered the same bytes.
            if not receipt_path.exists():
                raise ValueError("Landing archive missing without a verified Bronze receipt")
            receipt = json.loads(receipt_path.read_text())
            if receipt.get("state") != "REGISTERED" or receipt.get("sha256") != metadata["sha256"]:
                raise ValueError("Pruned landing receipt does not match the registration")
            if unchanged:
                LOGGER.info("Bronze reuse source=%s pruned landing, verified receipt sha256=%s", source.key, metadata["sha256"])
                return metadata, "archived"
            # Upstream changed after pruning: download below; the existing registration makes it a conflict.
        else:
            if digest(path) != metadata["sha256"]:
                raise ValueError("Existing Bronze checksum mismatch")
            if unchanged:
                validate_zip(path, source)
                LOGGER.info("Bronze reuse source=%s archive=%s sha256=%s", source.key, path, metadata["sha256"])
                return metadata, "archived"
    with tempfile.NamedTemporaryFile(dir=directory, prefix=".download-", delete=False) as out:
        temporary = Path(out.name)
    try:
        client.download(source.url, temporary)
        validation = inspect_archive(temporary, source)
        if not validation.valid:
            raise ValueError(validation.reason)
        member = validation.member
        sha = digest(temporary)
        destination = directory / f"{sha}.zip"
        if destination.exists():
            if digest(destination) != sha:
                raise ValueError("Corrupt content-addressed archive")
        else:
            os.replace(temporary, destination)
        metadata = {"source": asdict(source), "file_id": source.file_id,
                    "sha256": sha, "md5": digest(destination, "md5"),
                    "compressed_size": destination.stat().st_size, "downloaded_at": now(),
                    "interval_start": timestamp(source.slot).isoformat(),
                    "interval_end": (timestamp(source.slot) + timedelta(minutes=15)).isoformat(),
                    "validation_status": "validated",
                    "validation": asdict(validation),
                    "retrieval_transport": getattr(client, "transport", "http"), "archive": destination.name, "member": member}
        if metadata_path.exists():
            atomic_json(registration / f"conflict-{sha}.json", metadata)
            LOGGER.warning("Bronze conflict source=%s registration=%s", source.key, metadata_path)
            return metadata, "conflict"
        atomic_json(metadata_path, metadata)
        LOGGER.info("Bronze registered source=%s archive=%s registration=%s sha256=%s", source.key, destination, metadata_path, sha)
        return metadata, "archived"
    except BaseException as exc:
        # Preserve nonempty invalid/partial transfers for diagnosis, never register them.
        if temporary.exists() and temporary.stat().st_size:
            sha = digest(temporary)
            invalid = paths.bronze / "_invalid" / source.key / f"{sha}.zip"
            invalid.parent.mkdir(parents=True, exist_ok=True)
            if invalid.exists():
                if digest(invalid) != sha:
                    raise ValueError("Corrupt quarantined archive") from exc
            else:
                os.replace(temporary, invalid)
            atomic_json(paths.manifests / "invalid" / source.key / f"{sha}.json",
                        {"source": asdict(source), "path": str(invalid), "sha256": sha,
                         "validation": asdict(inspect_archive(invalid, source)),
                         "status": "invalid_or_incomplete", "error": str(exc), "observed_at": now()})
            LOGGER.error("Invalid/partial archive retained source=%s path=%s error=%s", source.key, invalid, exc)
        raise
    finally:
        temporary.unlink(missing_ok=True)


def registrations(root):
    """Enumerate new registrations, falling back to legacy records by source key."""
    paths = resolve_paths(root)
    selected = {}
    for base in (paths.bronze, paths.manifests / "sources"):
        for path in sorted(base.glob("*/*/*/source.json")):
            metadata = json.loads(path.read_text())
            selected[Source(**metadata["source"]).key] = metadata
    return [selected[key] for key in sorted(selected)]
