"""Versioned deterministic JSON bytes. Hashes are external to the payload."""
import hashlib
import json
from pathlib import Path
import subprocess
from ingestion.downloader.sources import Source


def serialize(value):
    return (json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(',', ':'),
                       allow_nan=False) + '\n').encode('utf-8')


def sha256(value):
    return hashlib.sha256(value).hexdigest()


def identity(*parts):
    return sha256(json.dumps(parts, ensure_ascii=False, separators=(',', ':'),
                            allow_nan=False).encode())


def file_version(metadata):
    source = Source(**metadata['source'])
    return identity('gdelt-file-version-v1', source.file_id, metadata['sha256'])


def verify_manifest(raw, digest, schema):
    if sha256(raw) != digest:
        raise ValueError('Manifest checksum mismatch')
    value = json.loads(raw)
    if value.get('manifest_schema_version') != schema or serialize(value) != raw:
        raise ValueError('Unsupported or noncanonical manifest encoding')
    return value


def artifact():
    root = Path(__file__).resolve().parent.parent
    checksum = hashlib.sha256()
    for directory in ('ingestion', 'storage', 'processing'):
        for path in sorted(p for p in (root / directory).rglob('*') if p.is_file() and
                           (p.suffix in ('.py', '.java', '.sql') or
                            p.name in ('requirements.txt', 'runtime-versions.json'))):
            checksum.update(str(path.relative_to(root)).encode() + b'\0' + path.read_bytes())
    path = root / 'requirements.txt'
    checksum.update(b'requirements.txt\0' + path.read_bytes())
    revision = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=root, text=True).strip()
    return revision, checksum.hexdigest()
