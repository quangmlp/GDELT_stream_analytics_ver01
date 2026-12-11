"""Retain exact unhashed-directory-relative source bytes behind a run artifact."""
from pathlib import Path

from storage.config import ROOT
from storage.local import atomic_json
from storage.manifests import artifact,sha256


def snapshot(directory='.local-data/phase3/artifacts'):
    revision,digest=artifact();root=Path(directory)/digest
    files={}
    paths=[p for d in ('ingestion','storage','processing') for p in (ROOT/d).rglob('*') if p.is_file() and
           (p.suffix in ('.py','.java','.sql') or p.name in ('requirements.txt','runtime-versions.json'))]
    for path in paths+[ROOT/'requirements.txt']:
        relative=path.relative_to(ROOT);raw=path.read_bytes();target=root/relative
        target.parent.mkdir(parents=True,exist_ok=True)
        if target.exists():
            if target.read_bytes()!=raw:raise ValueError('Retained source artifact differs')
        else:
            with target.open('xb') as out:out.write(raw)
        files[str(relative)]=sha256(raw)
    if not (root/'manifest.json').exists():
        atomic_json(root/'manifest.json',{'artifact_digest':digest,'revision':revision,'files':files})
    return str(root.resolve())
