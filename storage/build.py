"""Compile the SQL metadata bridge using local JARs; never download runtimes."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess

from storage.config import BUILD_PROFILE, PACKAGES, ROOT, VERSIONS, check_python, check_java_home


def checksum(path):
    with path.open('rb') as source:
        return hashlib.file_digest(source, 'sha256').hexdigest()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--iceberg-jar', type=Path, help='Existing matching Iceberg Spark runtime JAR')
    parser.add_argument('--sha256', help='Publisher SHA-256; otherwise read <jar>.sha256')
    args = parser.parse_args(argv)
    check_python()
    check_java_home()
    import pyspark
    if pyspark.__version__ != VERSIONS['spark']:
        raise ValueError(f"Build requires PySpark {VERSIONS['spark']}; got {pyspark.__version__}")
    build = ROOT / '.local-data' / 'm04-build' / BUILD_PROFILE
    jars = Path(pyspark.__file__).parent / 'jars'
    _, name, version = PACKAGES[0].split(':')
    filename = f'{name}-{version}.jar'
    dependency = args.iceberg_jar or next((p for p in (build / filename, jars / filename) if p.is_file()), None)
    if dependency is None or not dependency.is_file():
        parser.error('Supply an existing matching --iceberg-jar; this command does not download dependencies')
    sidecar = dependency.with_suffix('.jar.sha256')
    expected = args.sha256 or (sidecar.read_text().split()[0] if sidecar.is_file() else None)
    actual = checksum(dependency)
    if expected is None or actual != expected:
        parser.error('A matching publisher --sha256 or adjacent .jar.sha256 is required')
    build.mkdir(parents=True, exist_ok=True)
    classes = build / 'classes'
    classes.mkdir(exist_ok=True)
    # AWS/JDBC are execution dependencies; neither is needed to compile this wrapper.
    classpath = os.pathsep.join([str(jars / '*'), str(dependency.resolve())])
    tools = Path(os.environ['JAVA_HOME']) / 'bin' if os.environ.get('JAVA_HOME') else None
    subprocess.run([str(tools / 'javac') if tools else 'javac', '--release', '17', '-cp', classpath,
                    '-d', str(classes), str(ROOT / 'storage/jvm/Commit.java')], check=True)
    jar = build / 'm04-commit.jar'
    subprocess.run([str(tools / 'jar') if tools else 'jar', '--create', '--file', str(jar),
                    '-C', str(classes), '.'], check=True)
    evidence = {'profile': BUILD_PROFILE, 'artifacts': [
        {'coordinate': PACKAGES[0], 'path': str(dependency.resolve()), 'sha256': actual}],
        'bridge_sha256': checksum(jar)}
    (build / 'artifacts.json').write_text(json.dumps(evidence, indent=2) + '\n')
    print('M04_COMMIT_JAR=' + str(jar))


if __name__ == '__main__':
    main()
