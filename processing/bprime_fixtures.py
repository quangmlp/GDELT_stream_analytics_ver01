"""Synthetic B′ qualification sources: explicit fixtures in year 2031, never labeled as downloaded news.

Each slot has the 6 expected sources (events, mentions, gkg × main, translingual). The content is built to
exercise, across slots: identical repeats (VALID, source_occurrences 2), payload conflicts (DISPUTED, ADR-007
rule (b)), mentions of an event that later turns DISPUTED (rule (c)), GKG record-ID reuse (RECORD_ID_REUSED on a
key committed in an earlier slot), a parser reject (never published), a normalization reject (quarantine), a
valid-empty source and a source recorded MISSING upstream.
"""
from dataclasses import asdict
from pathlib import Path
import zipfile

from ingestion.downloader.sources import DATASETS, FEEDS, Source, expected_source
from storage.local import now
from storage.manifests import sha256

SLOTS = [f'20310101{h:02d}{m:02d}00' for h in range(3) for m in (0, 15, 30, 45)][:10]
COUNTRIES = ['US', 'FR', 'VN', 'BR', '']
ROOTS = [('140', '14'), ('010', '01'), ('190', '19'), ('043', '04')]
MISSING = {('mentions', 'translingual', SLOTS[3])}          # recorded MISSING, never acquired
EMPTY = {('events', 'translingual', SLOTS[3])}               # valid-empty archive


def _event(event_id, slot, k, tone='1.5'):
    f = [''] * 61
    code, root = ROOTS[k % len(ROOTS)]
    f[0], f[1] = str(event_id), slot[:8]
    f[25], f[26], f[27], f[28], f[29] = '1', code, code[:3], root, str(1 + k % 4)
    f[30], f[31], f[32], f[33], f[34] = '2.5', '3', '1', '3', tone
    f[53] = COUNTRIES[k % len(COUNTRIES)]
    if k % 3:
        f[56], f[57] = str(10.0 + k), str(100.0 + k)
    f[59], f[60] = slot, f'https://fixture.invalid/event/{event_id}'
    return f


def _mention(event_id, slot, doc, minute=1, confidence='80'):
    f = [''] * 16
    observed = slot[:10] + f'{minute:02d}' + '00'
    f[:6] = [str(event_id), slot, observed, '1', f'source{doc % 4}.fixture', f'https://fixture.invalid/doc/{doc}']
    f[10], f[11] = '1', confidence
    return f


def _gkg(record, slot, doc, k):
    f = [''] * 27
    f[:5] = [record, slot, '1', f'source{doc % 4}.fixture', f'https://fixture.invalid/doc/{doc}']
    f[7] = ';'.join(['THEME_' + 'ABCDE'[(k + i) % 5] for i in range(1 + k % 3)]) + ';'
    f[11] = f'person {k % 3};'
    f[13] = f'org {k % 2};'
    return f


def slots_from(day, count=10):
    """`count` consecutive quarter slots starting at `day` (YYYYMMDD); the same pattern as SLOTS."""
    from datetime import datetime, timedelta
    start = datetime.strptime(day, '%Y%m%d')
    return [(start + timedelta(minutes=15 * k)).strftime('%Y%m%d%H%M%S') for k in range(count)]


def content(dataset, feed, slot, slots=SLOTS):
    """Rows (bytes) of one synthetic source."""
    if (dataset, feed, slots.index(slot)) == ('events', 'translingual', 3):
        return b''
    s = slots.index(slot)
    base = 1_000_000 + s * 100 + (50 if feed == 'translingual' else 0)
    rows = []
    if dataset == 'events':
        for k in range(6):
            rows.append(_event(base + k, slot, k + s))
        if s == 1 and feed == 'main':
            rows.append(_event(1_000_000 + 1, slot, 1, tone='-4.0'))   # slot-0 event, different payload → DISPUTED
            rows.append(['bad'] * 10)                                    # parser reject: INVALID_COLUMN_COUNT
        if feed == 'translingual' and s in (0, 2):
            rows.append(_event(1_000_000 + s * 100 + 2, slot, 2 + s))   # identical repeat of a main event → VALID x2
    elif dataset == 'mentions':
        for k in range(6):
            rows.append(_mention(base + k, slot, base + k, minute=1 + k))
            rows.append(_mention(base + k, slot, base + k + 1000, minute=2 + k))
        if s == 0 and feed == 'main':
            rows.append(_mention(1_000_000 + 1, slot, 7777, minute=9))  # mention of the event disputed in slot 1
        if s == 1 and feed == 'main':
            rows.append(_mention(base, slot, 8888, confidence='150'))    # normalization reject → quarantine
        if s == 2 and feed == 'main':
            rows.append(_mention(1_000_000 + 100 + 3, slot, 9999, minute=4))  # cross-slot mention of a slot-1 event
    else:
        serial = 'T' if feed == 'translingual' else ''
        for k in range(5):
            rows.append(_gkg(f'{slot}-{serial}{k + 1}', slot, base + k, k + s))
        if s == 2 and feed == 'main':
            # Record ID of a slot-1 main document, different document: RECORD_ID_REUSED on both keys.
            rows.append(_gkg(f'{slots[1]}-2', slot, 5555, 1))
    return b''.join('\t'.join(r).encode() + b'\n' for r in rows)


def archive(root, dataset, feed, slot, raw=None, tag='', slots=SLOTS):
    """Write the fixture ZIP (official member/filename shape, fixture URL) and return (metadata, path)."""
    official = expected_source(dataset, feed, slot)
    source = Source(dataset, feed, slot, official.filename, f'https://fixture.invalid/bprime{tag}/{official.filename}')
    directory = Path(root) / (tag or 'base') / slot
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / official.filename
    if not path.exists():
        with zipfile.ZipFile(path, 'w', zipfile.ZIP_DEFLATED) as z:
            info = zipfile.ZipInfo(official.filename.removesuffix('.zip'), date_time=(2031, 1, 1, 0, 0, 0))
            z.writestr(info, content(dataset, feed, slot, slots) if raw is None else raw)
    metadata = {'source': asdict(source), 'sha256': sha256(path.read_bytes()), 'compressed_size': path.stat().st_size,
                'downloaded_at': now(), 'retrieval_transport': 'synthetic-bprime-local-qualification'}
    return metadata, path


def expected(slot):
    return [(d, f) for d in DATASETS for f in FEEDS]
