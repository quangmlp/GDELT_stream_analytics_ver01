"""Create an isolated, checksummed A1 image context. Never invoke a container CLI."""
import argparse
from datetime import datetime
from email.parser import BytesParser
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import zipfile
import zlib

ROOT = Path(__file__).resolve().parents[1]
PYTHON_SOURCE = ('Python-3.14.4.tar.xz',
                 'd923c51303e38e249136fc1bdf3568d56ecb03214efdef48516176d3d7faaef8')
# Retained trusted Launchpad build 33884705; see the A1 guide for provenance.
JDK = {
    'openjdk-17-jdk-headless_17.0.21.0.3+1-1~26.04.1_amd64.deb':
        'f2ca258bc05fbefbffacd2c019011f76a64f51cb85bd4586d26c12374066cf74',
    'openjdk-17-jre-headless_17.0.21.0.3+1-1~26.04.1_amd64.deb':
        '09b806fb68456085299d7b63686ba66a6c96fd06237b03c659168671507e28a1',
}


def digest(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def write_json(path, value):
    path.write_text(json.dumps(value, sort_keys=True, indent=2) + '\n')


SOURCE_DIRECTORIES = ('ingestion', 'storage', 'processing', 'serving', 'deployment')


def allowlisted(relative):
    """The single runtime-source allowlist predicate, for working files and Git trees alike."""
    path = Path(relative)
    if str(path) == 'requirements.txt':
        return True
    if not path.parts or path.parts[0] not in SOURCE_DIRECTORIES:
        return False
    if path.suffix in ('.py', '.java', '.sql') or path.name in ('requirements.txt', 'runtime-versions.json'):
        return True
    if path.parent == Path('serving/dashboard') and path.suffix == '.json':
        return True
    if str(path) == 'deployment/images/a1-qualified-inputs.json':
        return True
    return path.is_relative_to('serving/dashboard/provisioning') and path.suffix == '.yaml'


def source_paths(root):
    """Explicit runtime allowlist; never copy .env, host Git config or local data."""
    root = Path(root)
    paths = [root / 'requirements.txt']
    for directory in SOURCE_DIRECTORIES:
        paths += [p for p in (root / directory).rglob('*')
                  if (p.is_file() or p.is_symlink()) and allowlisted(p.relative_to(root))]
    for path in paths:
        if path.is_symlink() or not path.resolve().is_relative_to(root.resolve()):
            raise ValueError('Source symlinks/external paths are not supported: ' + str(path))
    return sorted(set(paths))


def git(root, *args):
    """Read-only Git query; optional index refresh locks are disabled."""
    result = subprocess.run(['git', '--no-optional-locks', '-C', str(root), *args], capture_output=True)
    if result.returncode:
        raise ValueError('Git query failed: git ' + ' '.join(args[:2]))
    return result.stdout


def git_blob(data):
    return hashlib.sha1(b'blob ' + str(len(data)).encode() + b'\0' + data).hexdigest()


def head_revision(root):
    revision = git(root, 'rev-parse', '--verify', 'HEAD^{commit}').decode().strip()
    if not re.fullmatch('[0-9a-f]{40}', revision):
        raise ValueError('A1 currently supports SHA-1 Git repositories only')
    return revision


def committed_source(root, revision):
    """HEAD path -> blob ID for every allowlisted path, rejecting non-regular entries."""
    tree = {}
    for entry in git(root, 'ls-tree', '-r', '-z', revision, '--', *SOURCE_DIRECTORIES, 'requirements.txt').split(b'\0'):
        if not entry:
            continue
        meta, name = entry.split(b'\t', 1)
        mode, kind, obj = meta.decode().split()
        relative = name.decode()
        if not allowlisted(relative):
            continue
        if kind != 'blob' or mode not in ('100644', '100755'):
            raise ValueError('Exported source must be regular committed files: ' + relative)
        tree[relative] = obj
    return tree


def require_clean_source(root, revision):
    """Refuse any working-tree state that could make exported bytes differ from HEAD."""
    status = git(root, 'status', '--porcelain=v1', '-z', '--untracked-files=all', '--ignored=no',
                 '--', *SOURCE_DIRECTORIES, 'requirements.txt')
    entries = [x.decode(errors='replace') for x in status.split(b'\0') if x]
    if entries:
        raise ValueError('Exported source is not clean at HEAD (commit or remove these first): ' + ', '.join(entries[:10]))
    tree = committed_source(root, revision)
    working = {str(p.relative_to(root)) for p in source_paths(root)}
    # Ignored files are invisible to status, but the allowlist would still copy them.
    extra, missing = sorted(working - set(tree)), sorted(set(tree) - working)
    if extra:
        raise ValueError('Allowlisted source files are untracked or ignored: ' + ', '.join(extra[:10]))
    if missing:
        raise ValueError('Tracked source files are missing from the working tree: ' + ', '.join(missing[:10]))
    return tree


def exported_artifact(output):
    """Execute the EXPORTED artifact implementation against the exported bytes."""
    environment = {'PATH': os.environ.get('PATH', '/usr/bin:/bin'), 'PYTHONPATH': str(output),
                   'PYTHONDONTWRITEBYTECODE': '1', 'HOME': os.environ.get('HOME', str(output))}
    observed = subprocess.run(
        [sys.executable, '-B', '-c', 'import json; from storage.manifests import artifact; print(json.dumps(artifact()))'],
        cwd=output, env=environment, capture_output=True, text=True)
    if observed.returncode:
        raise ValueError('Exported artifact implementation failed')
    revision, value = json.loads(observed.stdout)
    return revision, value


def export_source(root, output):
    """Export exactly the HEAD blobs of the allowlist, with only the HEAD commit object.

    The revision is recorded only after every copied byte is proved equal to its HEAD
    blob and HEAD itself is unchanged; the artifact is computed from the export.
    """
    root = Path(root).resolve()
    if Path(git(root, 'rev-parse', '--show-toplevel').decode().strip()).resolve() != root:
        raise ValueError('Export root must be a Git work-tree top level')
    destination = output.resolve()
    if destination == root or any(destination.is_relative_to(root / d)
            for d in (*SOURCE_DIRECTORIES, '.git')):
        raise ValueError('Generated output must be outside runtime source and Git directories')
    revision = head_revision(root)
    tree = require_clean_source(root, revision)
    raw = git(root, 'cat-file', 'commit', revision)
    obj = b'commit ' + str(len(raw)).encode() + b'\0' + raw
    if hashlib.sha1(obj).hexdigest() != revision:
        raise ValueError('Git commit object does not match HEAD')
    output.mkdir(parents=True, exist_ok=False)
    for relative in sorted(tree):
        target = output / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(root / relative, target)
    # Verify what was actually written, so a concurrent edit cannot pass unnoticed.
    changed = sorted(r for r, blob in tree.items() if git_blob((output / r).read_bytes()) != blob)
    if changed:
        raise ValueError('Source changed during export; exported bytes differ from HEAD: ' + ', '.join(changed[:10]))
    if head_revision(root) != revision:
        raise ValueError('HEAD moved during export')
    git_directory = output / '.git'
    (git_directory / 'objects' / revision[:2]).mkdir(parents=True)
    (git_directory / 'refs').mkdir()
    (git_directory / 'HEAD').write_text(revision + '\n')
    (git_directory / 'config').write_text('[core]\nrepositoryformatversion = 0\nbare = false\n')
    (git_directory / 'objects' / revision[:2] / revision[2:]).write_bytes(zlib.compress(obj))
    observed = subprocess.check_output(
        ['git', 'rev-parse', 'HEAD'], cwd=output, text=True).strip()
    if observed != revision:
        raise ValueError('Exported Git revision differs')
    exported_revision, expected = exported_artifact(output)
    if exported_revision != revision:
        raise ValueError('Exported artifact revision differs')
    return {'revision': revision, 'processing_artifact': expected, 'git_blobs': tree,
            'files': {str(p.relative_to(output)): digest(p)
                      for p in sorted(output.rglob('*')) if p.is_file()}}


def name(value):
    return re.sub('[-_.]+', '-', value).lower()


def python_pins(root):
    pins = {}
    for file in ('requirements.txt', 'storage/requirements.txt'):
        for line in (root / file).read_text().splitlines():
            if not line.strip() or line.startswith(('#', '-r ')):
                continue
            package, version = line.split('==')
            package = name(package.split('[')[0])
            if package in pins and pins[package] != version:
                raise ValueError('Conflicting dependency pins')
            pins[package] = version
    pins['psycopg-binary'] = pins['psycopg']
    return pins


def wheels(directory, pins):
    result = {}
    for path in sorted(directory.iterdir()):
        if (not re.fullmatch(r'[A-Za-z0-9_.+-]+\.whl', path.name) or
                not path.is_file() or path.is_symlink()):
            raise ValueError('Wheelhouse must contain regular wheels only: ' + str(path))
        with zipfile.ZipFile(path) as archive:
            metadata = [n for n in archive.namelist() if n.endswith('.dist-info/METADATA')]
            if len(metadata) != 1:
                raise ValueError('Expected exactly one wheel metadata record')
            value = BytesParser().parsebytes(archive.read(metadata[0]))
        if not value['Name'] or not value['Version']:
            raise ValueError('Wheel metadata requires Name and Version')
        package, version = name(value['Name']), value['Version']
        if package in result or pins.get(package) != version:
            raise ValueError('Unexpected, duplicated or wrong-version wheel: ' + path.name)
        result[package] = {'path': path, 'version': version, 'sha256': digest(path)}
    if set(result) != set(pins):
        raise ValueError('Missing wheels: ' + ', '.join(sorted(set(pins) - set(result))))
    return result


def inputs(args):
    if not re.fullmatch(r'ubuntu(?::26\.04)?@sha256:[0-9a-f]{64}', args.base_image):
        raise ValueError('Supply an immutable ubuntu[:26.04]@sha256:<digest> for linux/amd64')
    if not re.fullmatch(r'\d{8}T\d{6}Z', args.apt_snapshot):
        raise ValueError('APT snapshot must have form YYYYMMDDTHHMMSSZ')
    datetime.strptime(args.apt_snapshot, '%Y%m%dT%H%M%SZ')
    selected = []
    for path, expected in [(args.python_source, PYTHON_SOURCE[1]),
                           *((args.jdk_directory / n, h) for n, h in JDK.items())]:
        if path.is_symlink() or digest(path) != expected:
            raise ValueError('Trusted runtime input checksum differs: ' + path.name)
        selected.append((path, 'inputs/' + path.name))
    if args.python_source.name != PYTHON_SOURCE[0]:
        raise ValueError('Use the pinned Python source filename')
    if (not re.fullmatch('[0-9a-f]{64}', args.ca_certificates_sha256) or
            args.ca_certificates_deb.is_symlink() or
            digest(args.ca_certificates_deb) != args.ca_certificates_sha256):
        raise ValueError('Bootstrap CA package requires its verified SHA-256')
    selected.append((args.ca_certificates_deb, 'inputs/ca-certificates.deb'))
    wheelset = wheels(args.wheelhouse, python_pins(ROOT))
    selected += [(v['path'], 'inputs/wheels/' + v['path'].name) for v in wheelset.values()]
    ivy = args.ivy.resolve()
    required = ['org.apache.iceberg_iceberg-spark-runtime-4.1_2.13-1.12.0.jar',
                'org.apache.iceberg_iceberg-aws-bundle-1.12.0.jar',
                'org.postgresql_postgresql-42.7.8.jar',
                'org.apache.spark_spark-sql-kafka-0-10_2.13-4.1.3.jar']
    for filename in required:
        if not (ivy / 'jars' / filename).is_file():
            raise ValueError('Missing pinned Ivy artifact: ' + filename)
    for directory in ('cache', 'jars'):
        if not (ivy / directory).is_dir():
            raise ValueError('Both Ivy cache and jars directories are required')
        for path in sorted((ivy / directory).rglob('*')):
            if path.is_symlink():
                raise ValueError('Ivy symlinks are not supported')
            if not path.is_file():
                continue
            if not re.fullmatch(r'[A-Za-z0-9_./+~:@=-]+', str(path.relative_to(ivy))):
                raise ValueError('Unsafe Ivy input filename')
            if path.suffix not in ('.jar', '.xml', '.original', '.properties', '.css', '.xsl', '.html'):
                raise ValueError('Unexpected Ivy input: ' + str(path))
            selected.append((path, 'inputs/ivy/' + str(path.relative_to(ivy))))
    return selected, wheelset


def prepare(args):
    selected, wheelset = inputs(args)  # Validate before creating any output.
    if args.output.exists():
        raise ValueError('Output exists; use a new build context')
    if args.output.resolve().is_relative_to(ROOT / 'deployment'):
        raise ValueError('Place generated context outside deployment/, preferably .local-data/')
    if args.dry_run:
        return {'result': 'VALIDATED_INPUTS', 'files': len(selected), 'build_executed': False}
    args.output.mkdir(parents=True)
    marker = args.output / 'INCOMPLETE'
    marker.write_text('Preparation incomplete; do not build this context.\n')
    source = export_source(ROOT, args.output / 'source')
    for path, relative in selected:
        target = args.output / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(path, target)
        if target.name in JDK and digest(target) != JDK[target.name]:
            raise ValueError('JDK changed during context preparation')
        if target.name == PYTHON_SOURCE[0] and digest(target) != PYTHON_SOURCE[1]:
            raise ValueError('Python source changed during context preparation')
    lock = ''.join(f"{n}=={v['version']} --hash=sha256:{v['sha256']}\n"
                   for n, v in sorted(wheelset.items()))
    (args.output / 'inputs/python.lock').write_text(lock)
    recipe = (ROOT / 'deployment/images/application.Dockerfile').read_text()
    recipe = recipe.replace('@@BASE_IMAGE@@', args.base_image).replace('@@APT_SNAPSHOT@@', args.apt_snapshot)
    (args.output / 'Dockerfile').write_text(recipe)
    shutil.copyfile(ROOT / 'deployment/images/fetch-apt.sh', args.output / 'fetch-apt.sh')
    (args.output / '.dockerignore').write_text('# Context is allowlisted; retain INCOMPLETE for the build guard.\n')
    manifest = {'schema': 'gdelt-a1-build-v1', 'source': source,
                'base_image': args.base_image, 'apt_snapshot': args.apt_snapshot,
                'ca_certificates_sha256': args.ca_certificates_sha256,
                'platform': 'linux/amd64', 'python_packages': python_pins(ROOT),
                'runtime_pins': json.loads((ROOT / 'storage/runtime-versions.json').read_text()),
                'runtime_sources': {'python': 'https://www.python.org/downloads/release/python-3144/',
                                    'jdk': 'https://launchpad.net/~openjdk-security/+archive/ubuntu/ppa/+build/33884705'},
                'input_trust': 'Python/JDK checked against recorded upstream hashes; wheels/Ivy operator-supplied and hash-frozen',
                'files': {str(p.relative_to(args.output)): digest(p)
                          for p in sorted(args.output.rglob('*')) if p.is_file() and p != marker}}
    write_json(args.output / 'build-manifest.json', manifest)
    # Include the manifest itself in the build-time checksum verification.
    checksums = {**manifest['files'], 'build-manifest.json': digest(args.output / 'build-manifest.json')}
    (args.output / 'checksums.sha256').write_text(''.join(f'{h}  {p}\n' for p, h in sorted(checksums.items())))
    marker.unlink()
    return {'result': 'PREPARED', 'directory': str(args.output),
            'manifest_sha256': digest(args.output / 'build-manifest.json'), 'build_executed': False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='command', required=True)
    export = sub.add_parser('export-source')
    export.add_argument('--output', type=Path, required=True)
    context = sub.add_parser('prepare')
    for key in ('python-source', 'jdk-directory', 'wheelhouse', 'ivy', 'output', 'ca-certificates-deb'):
        context.add_argument('--' + key, type=Path, required=True)
    context.add_argument('--base-image', required=True)
    context.add_argument('--apt-snapshot', required=True)
    context.add_argument('--ca-certificates-sha256', required=True)
    context.add_argument('--dry-run', action='store_true')
    args = parser.parse_args()
    try:
        result = export_source(ROOT, args.output) if args.command == 'export-source' else prepare(args)
    except (OSError, ValueError, zipfile.BadZipFile) as error:
        parser.exit(2, str(error) + '\n')
    print(json.dumps(result, sort_keys=True))


if __name__ == '__main__':
    main()
