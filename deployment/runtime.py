"""Service-free A1 fingerprint and Spark worker probe; never accept pipeline data."""
import argparse
import importlib.metadata
import json
import os
from pathlib import Path
import platform
import re
import socket
import subprocess
import sys

from deployment.package import digest, python_pins, write_json
from storage.config import ROOT, PACKAGES, VERSIONS, check_python, check_jvm
from storage.manifests import artifact

MANIFEST = Path('/opt/a1/build-manifest.json')
RECORD = Path('/opt/a1/runtime.json')


def verify_files(root, files):
    for relative, expected in files.items():
        path = Path(relative)
        if path.is_absolute() or '..' in path.parts:
            raise ValueError('Unsafe manifest path')
        target = root / path
        if (not target.resolve().is_relative_to(root.resolve()) or target.is_symlink() or
                not target.is_file() or digest(target) != expected):
            raise ValueError('Packaged file differs: ' + relative)


def identity():
    check_python()
    # Versions in dist-info are insufficient: exercise actual imports/native bindings.
    import boto3
    import psycopg
    import confluent_kafka
    import pyspark
    import storage.silver
    import processing.streaming.envelopes
    import serving.source
    java = Path(os.environ['JAVA_HOME']) / 'bin/java'
    properties = subprocess.run([str(java), '-XshowSettings:properties', '-version'],
                                text=True, capture_output=True, check=True)
    match = re.search(r'^\s*java.runtime.version = (.+)$', properties.stderr, re.M)
    if not match:
        raise ValueError('Cannot identify worker-selected Java runtime')
    check_jvm(VERSIONS['spark'], VERSIONS['scala'], match[1])
    return {'host': socket.gethostname(), 'pid': os.getpid(),
            'python': platform.python_version(), 'executable': str(Path(sys.executable).resolve()),
            'prefix': sys.prefix, 'machine': platform.machine(),
            'java_runtime': match[1], 'java_binary_sha256': digest(java),
            'packages': {n: importlib.metadata.version(n) for n in python_pins(ROOT)},
            'revision': artifact()[0], 'processing_artifact': artifact()[1]}


def runtime_files():
    java = Path(os.environ['JAVA_HOME'])
    files = [Path(sys.executable).resolve(), java / 'bin/java', java / 'bin/javac',
             java / 'lib/modules', Path(os.environ['M04_COMMIT_JAR'])]
    for directory in (java / 'conf', java / 'lib/security'):
        files += [p for p in directory.resolve().rglob('*') if p.is_file()]
    for directory in (Path(os.environ['SPARK_HOME']) / 'jars', Path('/opt/ivy/jars')):
        files += list(directory.glob('*.jar'))
    files.append(Path('/opt/a1/os-packages.tsv'))
    return {str(p): digest(p) for p in sorted(set(files))}


def inspect_runtime():
    manifest = json.loads(MANIFEST.read_text())
    verify_files(ROOT, manifest['source']['files'])
    current = identity()
    if (current['revision'] != manifest['source']['revision'] or
            current['processing_artifact'] != manifest['source']['processing_artifact'] or
            current['packages'] != manifest['python_packages']):
        raise ValueError('Source revision/artifact or Python dependency inventory differs')
    if current['machine'] != 'x86_64':
        raise ValueError('A1 requires Linux/amd64')
    result = subprocess.run([str(Path(os.environ['JAVA_HOME']) / 'bin/java'),
                             '-XshowSettings:properties', '-version'],
                            text=True, capture_output=True, check=True)
    match = re.search(r'^\s*java.runtime.version = (.+)$', result.stderr, re.M)
    if not match:
        raise ValueError('Cannot identify exact Java runtime')
    scala = list((Path(os.environ['SPARK_HOME']) / 'jars').glob('scala-library-*.jar'))
    if len(scala) != 1:
        raise ValueError('Expected one Scala library')
    scala_version = scala[0].name.removeprefix('scala-library-').removesuffix('.jar')
    check_jvm(current['packages']['pyspark'], scala_version, match[1])
    current.update(java=match[1], scala=scala_version, files=runtime_files(),
                   build_manifest_sha256=digest(MANIFEST))
    return current


def verify():
    expected = json.loads(RECORD.read_text())
    actual = inspect_runtime()
    for key in ('python', 'executable', 'prefix', 'machine', 'packages', 'revision',
                'processing_artifact', 'java_runtime', 'java_binary_sha256',
                'java', 'scala', 'files', 'build_manifest_sha256'):
        if actual[key] != expected[key]:
            raise ValueError('Installed runtime fingerprint differs: ' + key)
    return actual


def worker_identity(partition):
    # An ordinary Python RDD exercises the actual worker launcher and imports.
    list(partition)
    yield identity()


def compare_workers(driver, workers, min_hosts):
    if min_hosts < 1 or not workers:
        raise ValueError('At least one observed worker is required')
    for worker in workers:
        for key in ('python', 'executable', 'prefix', 'machine', 'packages',
                    'revision', 'processing_artifact', 'java_runtime', 'java_binary_sha256'):
            if driver[key] != worker[key]:
                raise ValueError('Driver/worker identity differs: ' + key)
    hosts = sorted({w['host'] for w in workers})
    if len(hosts) < min_hosts:
        raise ValueError(f'Only {len(hosts)} worker hosts observed; required {min_hosts}')
    return hosts


def probe(args):
    driver = verify()
    from pyspark.sql import SparkSession
    from processing.streaming.job import KAFKA_PACKAGE
    import storage.spark  # Import the actual application module.
    builder = (SparkSession.builder.master(args.master).appName('gdelt-a1-runtime-probe')
               .config('spark.jars.ivy', str(args.ivy.resolve()))
               .config('spark.jars.packages', ','.join((*PACKAGES, KAFKA_PACKAGE)))
               .config('spark.jars', os.environ['M04_COMMIT_JAR'])
               .config('spark.pyspark.python', os.environ['PYSPARK_PYTHON'])
               .config('spark.executorEnv.PYSPARK_PYTHON', os.environ['PYSPARK_PYTHON'])
               .config('spark.executorEnv.PYTHONPATH', str(ROOT))
               .config('spark.ui.enabled', 'false'))
    if args.master.startswith('local['):
        builder = (builder.config('spark.driver.host', '127.0.0.1')
                   .config('spark.driver.bindAddress', '127.0.0.1'))
    spark = builder.getOrCreate()
    try:
        java = spark._jvm.java.lang.System.getProperty('java.runtime.version')
        scala = spark._jvm.scala.util.Properties.versionNumberString()
        check_jvm(spark.version, scala, java)
        for class_name in ('gdelt.storage.Commit', 'org.apache.iceberg.spark.SparkCatalog',
                           'org.postgresql.Driver', 'org.apache.spark.sql.kafka010.KafkaSourceProvider'):
            spark._jvm.java.lang.Thread.currentThread().getContextClassLoader().loadClass(class_name)
        workers = spark.sparkContext.parallelize(range(args.partitions), args.partitions).mapPartitions(worker_identity).collect()
        hosts = compare_workers(driver, workers, args.min_hosts)
        result = {'result': 'PASS', 'scope': 'runtime/imports only; no data-service qualification',
                  'master': args.master, 'driver': driver, 'workers': workers,
                  'observed_worker_hosts': hosts, 'minimum_hosts': args.min_hosts,
                  'host_meaning': 'container hostnames; physical node placement requires separate cluster evidence',
                  'spark_application_id': spark.sparkContext.applicationId}
        args.output.parent.mkdir(parents=True, exist_ok=True)
        if args.output.exists():
            raise ValueError('Probe output exists; preserve previous evidence')
        write_json(args.output, result)
        return {'result': 'PASS', 'output': str(args.output), 'observed_worker_hosts': hosts}
    finally:
        spark.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='command', required=True)
    sub.add_parser('record', help='Build-time only: freeze effective installed runtime')
    sub.add_parser('verify', help='Read-only installed-runtime verification')
    checking = sub.add_parser('probe', help='Spark Python tasks; no Kafka/S3/catalog requests')
    checking.add_argument('--master', required=True)
    checking.add_argument('--ivy', type=Path, default=Path('/opt/ivy'))
    checking.add_argument('--partitions', type=int, default=16)
    checking.add_argument('--min-hosts', type=int, default=1)
    checking.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    try:
        if args.command == 'record':
            if RECORD.exists():
                raise ValueError('Runtime record already exists')
            write_json(RECORD, inspect_runtime())
            result = {'result': 'RECORDED', 'path': str(RECORD)}
        elif args.command == 'verify':
            result = verify()
            result = {k: v for k, v in result.items() if k != 'files'}
        else:
            if args.partitions < 1 or args.min_hosts < 1:
                raise ValueError('Positive partitions and minimum-host count required')
            result = probe(args)
    except (OSError, ValueError) as error:
        parser.exit(2, str(error) + '\n')
    print(json.dumps(result, sort_keys=True))


if __name__ == '__main__':
    main()
