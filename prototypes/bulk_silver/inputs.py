"""Identical, deterministic input population for the bulk-Silver assessment (local, read-only).

Real GDELT v2 archives from the R03 audit set (32 hourly slots x 6 feeds). Manifests are synthesized with the
same fields storage.normalize reads, so the current parser (oracle) and the prototype see the same provenance.
"""
from pathlib import Path

from ingestion.downloader.sources import Source, expected_source
from storage.manifests import identity, sha256

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / '.local-data/audits/r03-identity-audit-20261208/data'
SUFFIX = {'export.CSV.zip': 'events', 'mentions.CSV.zip': 'mentions', 'gkg.csv.zip': 'gkg'}


def manifests(slots=None, datasets=('events', 'mentions', 'gkg')):
    out = []
    for path in sorted(DATA.glob('*.zip')):
        slot, rest = path.name.split('.', 1)
        feed = 'translingual' if rest.startswith('translation.') else 'main'
        dataset = SUFFIX[rest.removeprefix('translation.')]
        if dataset not in datasets or (slots is not None and slot not in slots):
            continue
        source = expected_source(dataset, feed, slot)
        assert source.filename == path.name, path
        digest = sha256(path.read_bytes())
        out.append({'dataset': dataset, 'feed': feed, 'source_slot_utc': slot, 'source_filename': source.filename,
                    'source_url': source.url, 'file_id': source.file_id,
                    'file_version_id': identity('gdelt-file-version-v1', source.file_id, digest),
                    'object_uri': 'file://' + str(path), 'sha256': digest, 'path': str(path),
                    'compressed_size_bytes': path.stat().st_size, 'zip_member': path.name.removesuffix('.zip')})
    return out


def source(manifest):
    return Source(manifest['dataset'], manifest['feed'], manifest['source_slot_utc'],
                  manifest['source_filename'], manifest['source_url'])


def all_slots():
    return sorted({p.name.split('.', 1)[0] for p in DATA.glob('*.zip')})
