"""Parse immutable Bronze then publish acknowledged batches with local checkpoints."""
import hashlib
import json
import logging
import os
import time

from ingestion.config import resolve_paths
from ingestion.downloader.sources import Source
from ingestion.parsers import PARSER_VERSION
from ingestion.publisher.parsing import process_archive
from storage.local import atomic_json, dumps, now
from .kafka import message

LOGGER = logging.getLogger("ingestion.publisher")


def incremental_namespace(settings):
    destination = dumps([settings.bootstrap_servers, settings.topic_prefix])
    return "incremental-" + hashlib.sha256(destination.encode()).hexdigest()[:24]


def publish_archive(root, metadata, run_id, publisher, limiter, namespace, *, summary=None):
    if os.environ.get('M04_REQUIRE_DURABLE') == '1':
        raise RuntimeError('M04 durable mode requires python -m storage publish; local checkpoints cannot authorize publication')
    paths = resolve_paths(root)
    source = Source(**metadata["source"])
    # This validates the archive again, and atomically regenerates/verifies JSONL.
    summary = summary if summary is not None else process_archive(paths, metadata)
    output = paths.intermediate / PARSER_VERSION / source.key / summary["file_version_id"]
    directory = paths.manifests / "publication" / namespace / PARSER_VERSION / summary["file_version_id"]
    directory.mkdir(parents=True, exist_ok=True)
    checkpoint = directory / "progress.json"
    progress = (json.loads(checkpoint.read_text()) if checkpoint.exists() else
                {"committed": 0, "acknowledged": 0, "failed": 0, "attempts": 0,
                 "complete": False, "source": metadata["source"], "sha256": metadata["sha256"]})
    progress["summary"] = summary
    progress["acknowledged_this_execution"] = 0
    progress["failed_this_execution"] = 0
    if progress["complete"]:
        LOGGER.info("Publication already complete source=%s checkpoint=%s", source.key, checkpoint)
        return summary, progress, str(checkpoint)
    progress["attempts"] += 1
    attempt = progress["attempts"]
    began = time.monotonic()
    successes = failures = 0
    receipts_path = directory / f"deliveries-{attempt}.jsonl"
    batch = []

    def send(receipts_file):
        nonlocal successes, failures
        receipts = publisher.publish_batch(batch, limiter=limiter)
        acked = sum(r["error"] is None for r in receipts)
        failed = len(receipts) - acked
        successes += acked
        failures += failed
        for receipt in receipts:
            receipts_file.write(dumps({**receipt, "source": source.key, "run_id": run_id}) + "\n")
        receipts_file.flush()
        os.fsync(receipts_file.fileno())
        progress["acknowledged"] += acked
        progress["failed"] += failed
        progress["acknowledged_this_execution"] += acked
        progress["failed_this_execution"] += failed
        if not failed:
            progress["committed"] += len(batch)
        progress["updated_at"] = now()
        atomic_json(checkpoint, progress)
        LOGGER.info("Publication batch source=%s acknowledged=%d failed=%d committed=%d checkpoint=%s",
                    source.key, acked, failed, progress["committed"], checkpoint)
        return not failed

    # Persist attempt before opening receipts; reruns never overwrite prior diagnostics.
    atomic_json(checkpoint, progress)
    try:
        with (output / "valid.jsonl").open(encoding="utf-8") as stream, receipts_path.open("x", encoding="utf-8") as receipts_file:
            skip = progress["committed"]
            for index, line in enumerate(stream):
                if index < skip:
                    continue
                record = json.loads(line)
                key, value = message(record, source, run_id)
                batch.append((publisher.settings.topic_prefix + "." + source.dataset, key, value,
                              record["record"]["row_number"]))
                if len(batch) >= publisher.settings.batch_size:
                    if not send(receipts_file):
                        return summary, progress, str(checkpoint)
                    batch.clear()
            if batch and not send(receipts_file):
                return summary, progress, str(checkpoint)
        progress["complete"] = progress["committed"] == summary["accepted"]
        atomic_json(checkpoint, progress)
        return summary, progress, str(checkpoint)
    finally:
        elapsed = time.monotonic() - began
        LOGGER.info("Publication finished source=%s acknowledged=%d failed=%d seconds=%.3f records_per_second=%.3f",
                    source.key, successes, failures, elapsed, successes / elapsed if elapsed else 0)
