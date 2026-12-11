"""Explicit synthetic archive fixtures; never labeled as downloaded news."""
from dataclasses import asdict
from pathlib import Path
import zipfile

from ingestion.downloader.sources import Source
from storage.local import now
from storage.manifests import sha256


def rows(dataset, stamp='20261101000000', count=1, theme='X', prefix='m06'):
    for n in range(count):
        if dataset=='events':
            f=['']*61
            f[0:2]=[str(900000000+n),stamp[:8]]
            f[26:29]=['140','140','14']
            f[53]='US';f[59]=stamp
        elif dataset=='mentions':
            f=['']*16
            f[:6]=['900000000',stamp,stamp,'1','fixture.test',f'https://fixture.test/{prefix}/{n}']
        else:
            f=['']*27
            f[:5]=[stamp+'-'+str(n+1),stamp,'1','fixture.test',f'https://fixture.test/{prefix}/{n}']
            f[7]=theme+';' if theme else ''
        yield '\t'.join(f).encode()+b'\n'


def promote_fixture(bronze, root, key, dataset, stamp, raw, feed='main'):
    root=Path(root);root.mkdir(parents=True,exist_ok=True)
    source=Source(dataset,feed,stamp,f'{stamp}.p3_{key}.{feed}.{dataset}.CSV.zip',
                  f'https://fixture.invalid/{key}/{stamp}/{feed}/{dataset}.zip')
    path=root/source.filename
    if not path.exists():
        with zipfile.ZipFile(path,'w',zipfile.ZIP_DEFLATED) as archive:
            archive.writestr('source.CSV',raw)
    metadata={'source':asdict(source),'sha256':sha256(path.read_bytes()),
              'compressed_size':path.stat().st_size,'downloaded_at':now(),
              'retrieval_transport':'synthetic-m06-verification'}
    return bronze.promote(metadata,path)
