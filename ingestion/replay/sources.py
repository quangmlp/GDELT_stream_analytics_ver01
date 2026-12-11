"""Select and order previously registered archives; replay never downloads data."""
from dataclasses import asdict

from ingestion.downloader.sources import DATASETS, FEEDS, expected_source
from ingestion.parsers.common import timestamp
from storage.bronze import registrations
from datetime import timedelta, timezone


def archived_selection(root, start, end, datasets=DATASETS, feeds=FEEDS):
    if start is None or end is None or start.tzinfo is None or end.tzinfo is None or start >= end:
        raise ValueError("Replay requires an increasing UTC range")
    start, end = start.astimezone(timezone.utc), end.astimezone(timezone.utc)
    if any(t.minute % 15 or t.second or t.microsecond for t in (start, end)):
        raise ValueError("Replay bounds must be quarter-hour aligned")
    available = {tuple(m['source'][k] for k in ('dataset', 'feed', 'slot')): m for m in registrations(root)}
    items = []
    slot = start
    while slot < end:
        for dataset in sorted(datasets):
            for feed in sorted(feeds):
                source = expected_source(dataset, feed, slot.strftime('%Y%m%d%H%M%S'))
                metadata = available.get((dataset, feed, source.slot))
                items.append({'source': metadata['source'] if metadata else asdict(source),
                              'status': 'archived' if metadata else 'missing'})
        slot += timedelta(minutes=15)
    return items
