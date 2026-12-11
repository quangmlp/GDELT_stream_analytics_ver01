"""Opt-in application acceptance against user-managed services. Never operates services."""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import resource
import subprocess
import sys
import time
import uuid

from storage.config import Settings
from storage.control import Control
from storage.objects import Objects, location
from storage.manifests import serialize, sha256
from storage.spark import session, execute, table_identity, committed_step

CASES = ('C01', 'C02', 'C03', 'C04', 'C05', 'C06', 'C07', 'C08', 'C09',
         'B01', 'B02', 'S01', 'S02', 'S03', 'R01', 'R02')


class Blocked(RuntimeError):
    pass


def synthetic_source(bronze, content=b'', member='source.CSV'):
    """Disposable real-endpoint fixture, visibly distinct from downloaded GDELT."""
    from ingestion.downloader.sources import Source
    import io
    import zipfile
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, 'w') as archive:
        archive.writestr(member, content)
    data = buffer.getvalue()
    source = Source('events', 'main', '20000101000000', 'acceptance-' + uuid.uuid4().hex + '.zip',
                    'fixture://m04-acceptance')
    path = bronze.settings.scratch_path() / source.filename
    path.write_bytes(data)
    metadata = {'source': vars(source), 'sha256': sha256(data), 'compressed_size': len(data),
                'downloaded_at': datetime.now(timezone.utc).isoformat(),
                'retrieval_transport': 'synthetic acceptance fixture'}
    return path, metadata


def check(value, message):
    if not value:
        raise AssertionError(message)


def object_case(objects, settings):
    client = objects.client
    bucket = os.environ.get('M04_TEST_BUCKET')
    if not bucket or bucket == settings.bronze_bucket:
        raise Blocked('Set M04_TEST_BUCKET to a disposable admin-owned bucket, never Bronze')
    key = 'acceptance/' + uuid.uuid4().hex
    uri = f's3://{bucket}/{key}'
    data = b'0123456789' * 100
    objects.create(uri, data, sha256(data), len(data))
    check(objects.head(uri)['ContentLength'] == len(data), 'HEAD size')
    response = client.get_object(Bucket=bucket, Key=key, Range='bytes=2-5')
    try:
        check(response['Body'].read() == b'2345', 'Range GET')
    finally:
        response['Body'].close()
    check(client.list_objects_v2(Bucket=bucket, Prefix=key)['KeyCount'] == 1, 'LIST')
    upload = client.create_multipart_upload(Bucket=bucket, Key=key + '.partial')['UploadId']
    client.upload_part(Bucket=bucket, Key=key + '.partial', UploadId=upload, PartNumber=1, Body=b'part')
    client.abort_multipart_upload(Bucket=bucket, Key=key + '.partial', UploadId=upload)
    upload = client.create_multipart_upload(Bucket=bucket, Key=key + '.multipart')['UploadId']
    part = client.upload_part(Bucket=bucket, Key=key + '.multipart', UploadId=upload, PartNumber=1, Body=data)
    client.complete_multipart_upload(Bucket=bucket, Key=key + '.multipart', UploadId=upload,
                                    MultipartUpload={'Parts': [{'PartNumber': 1, 'ETag': part['ETag']}]})
    objects.verify(uri + '.multipart', sha256(data), len(data))
    for target in (key, key + '.multipart'):
        client.delete_object(Bucket=bucket, Key=target)
    return {'bytes': len(data), 'sha256': sha256(data), 'operations': 'PUT HEAD GET Range LIST DELETE multipart-complete/abort',
            'restart': 'NOT RUN; C05 is separate'}


def spark_case(case, settings, phase, probe):
    spark = session(settings)
    try:
        namespace = 'lake.' + settings.namespace
        spark.sql(f'CREATE NAMESPACE IF NOT EXISTS {namespace}')
        name = namespace + '.fixture'
        if case == 'C01':
            spark.sql(f'CREATE TABLE {name} (id BIGINT, value STRING) USING iceberg')
            execute(spark, f"INSERT INTO {name} VALUES (1,'A'),(2,'B')", 'C01', 'append', 'fixture-v1')
            before = table_identity(spark, name)
            probe.write_text(json.dumps({'name': name, 'identity': before}))
            spark.stop()
            # A new interpreter/JVM must reopen the same catalog registration.
            subprocess.run([sys.executable, '-m', 'storage.acceptance', '--reopen', str(probe)], check=True)
            return before
        if case == 'C05':
            if phase == 'before':
                check(spark.catalog.tableExists(name), 'Run C01 first with this namespace')
                data = {'name': name, 'identity': table_identity(spark, name),
                        'rows': [r.asDict() for r in spark.table(name).orderBy('id').collect()]}
                probe.write_text(json.dumps(data))
                raise Blocked('Baseline saved. User must restart/restore services, then run --phase after')
            data = json.loads(probe.read_text())
            check(table_identity(spark, data['name']) == data['identity'], 'Identity/snapshot changed after restart/restore')
            check([r.asDict() for r in spark.table(data['name']).orderBy('id').collect()] == data['rows'], 'Rows changed')
            raise Blocked('Persistence comparison passed; attach actual restart and metadata/object restore procedures before marking full C05 PASS')
        if case in ('C03', 'C04', 'C07', 'C08'):
            spark.sql(f'CREATE TABLE {name} (id BIGINT, value STRING) USING iceberg')
            execute(spark, f"INSERT INTO {name} VALUES (1,'A'),(2,'B')", case, 'append', 'fixture-v1')
            old = table_identity(spark, name)
            merge = f"""MERGE INTO {name} t USING (SELECT 2L id, 'B2' value UNION ALL SELECT 3L,'C') s
                        ON t.id=s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"""
            execute(spark, merge, case, 'merge', 'fixture-v1')
            execute(spark, merge, case, 'merge-repeat', 'fixture-v1')
            execute(spark, f'DELETE FROM {name} WHERE id=1', case, 'delete', 'fixture-v1')
            check([(r.id, r.value) for r in spark.table(name).orderBy('id').collect()] == [(2, 'B2'), (3, 'C')], 'C03 logical rows')
            if case == 'C04':
                check([(r.id, r.value) for r in spark.read.option('versionAsOf', old['snapshot_id']).table(name).orderBy('id').collect()]
                      == [(1, 'A'), (2, 'B')], 'Old snapshot rows')
                spark.sql(f'ALTER TABLE {name} ADD COLUMN optional_value STRING')
                check(spark.table(name).filter('optional_value IS NOT NULL').count() == 0, 'Nullable field')
                typed = namespace + '.types'
                spark.sql(f'CREATE TABLE {typed} (at TIMESTAMP, labels ARRAY<STRING>) USING iceberg')
                execute(spark, f"INSERT INTO {typed} VALUES (TIMESTAMP '2026-11-06 00:00:00', array('025','Việt Nam'))", case, 'types', 'fixture-v1')
                row = spark.table(typed).first()
                check(row.labels == ['025', 'Việt Nam'] and row.at == datetime(2026, 11, 6), 'UTC/string/nested round trip')
            evidence = {step: committed_step(spark, name, case, step, 'fixture-v1')
                        for step in ('append', 'merge', 'delete')}
            if case in ('C07', 'C08'):
                check(all(evidence.values()), 'Actual write paths lack required commit metadata')
            if case == 'C08':
                from storage.silver import Silver
                from types import SimpleNamespace
                ctl = Control(settings.control_dsn)
                operation = 'c08-' + uuid.uuid4().hex
                try:
                    ctl.put('operations', operation, {'id': operation, 'input_digest': 'fixture-v1',
                                                      'state': 'PENDING', 'receipts': {}})
                    silver = Silver(settings, SimpleNamespace(control=ctl), spark)
                    sql = f"INSERT INTO {name} VALUES (4,'D')"
                    expected = lambda: spark.table(name).filter('id=4').count() == 1
                    def lost(point):
                        raise ConnectionError('injected lost receipt after real commit')
                    try:
                        silver._step(operation, 'fixture', sql, expected, fault=lost)
                    except ConnectionError:
                        pass
                    check(ctl.get('operations', operation)['state'] == 'UNRESOLVED', 'Unknown state not preserved')
                    # The same INSERT must NOT be executed again: recovery finds snapshot metadata.
                    silver._step(operation, 'fixture', sql, expected)
                    recovered = ctl.get('operations', operation)['receipts']['fixture']
                    check(spark.table(name).filter('id=4').count() == 1, 'Recovery blindly repeated append')
                    item = ctl.get('operations', operation)
                    item['state'] = 'COMPLETE'
                    ctl.put('operations', operation, item)
                    evidence['lost_receipt_recovered'] = recovered
                finally:
                    ctl.close()
            return {'old': old, 'steps': evidence, 'final': table_identity(spark, name)}
        raise Blocked('Unknown Spark case')
    finally:
        spark.stop()


def run(case, settings, args):
    if case == 'C06':
        raise Blocked('Historical strict storage-immutability probes are outside prototype acceptance; '
                      'use tests/test_bronze_append_only.py. No overwrite/delete probe was executed')
    if case == 'C02':
        result = object_case(Objects(settings), settings)
        # This subtest does not include the user-operated restart required by full C02.
        return {'subtests': result, 'acceptance_status': 'BLOCKED',
                'remaining': 'Attach restart persistence evidence from the C05 procedure'}
    if case in ('C01', 'C03', 'C04', 'C05', 'C07', 'C08'):
        return spark_case(case, settings, args.phase, Path(args.probe))
    ctl = Control(settings.control_dsn)
    try:
        from storage.bronze.remote import Bronze
        bronze = Bronze(settings, Objects(settings), ctl)
        if case in ('B02', 'R01'):
            from storage.manifests import file_version
            from storage.publication import publish
            results = []
            boundaries = ('REMOTE_VERIFIED',) if case == 'B02' else (
                'DISCOVERED', 'LOCAL_VERIFIED', 'UPLOADING', 'REMOTE_PRESENT',
                'REMOTE_VERIFIED', 'MANIFEST_WRITTEN', 'REGISTERED')
            for boundary in boundaries:
                path, metadata = synthetic_source(bronze)
                version = file_version(metadata)
                def fault(state):
                    if state == boundary:
                        raise ConnectionError('injected acquisition interruption')
                try:
                    bronze.promote(metadata, path, fault=fault)
                except ConnectionError:
                    pass
                before = ctl.get('sources', version)
                check(before is not None, 'No durable failure state')
                if boundary != 'REGISTERED':
                    try:
                        publish(bronze, version, None, 'acceptance')
                    except ValueError:
                        pass
                    else:
                        raise AssertionError('Unregistered source reached publisher')
                resumed = bronze.promote(metadata, path)
                check(resumed['state'] == 'REGISTERED', 'Acquisition did not resume')
                results.append({'boundary': boundary, 'before': before['state'],
                                'after': resumed['state'], 'version': version})
            return {'real_control_object_boundary_faults': results,
                    **({'acceptance_status': 'BLOCKED', 'remaining': 'Attach C08 canonical interruption and stopped-owner transfer evidence'}
                       if case == 'R01' else {})}
        if case == 'S03':
            import boto3
            bronze_client = boto3.client('s3', endpoint_url=settings.endpoint, region_name=settings.region,
                aws_access_key_id=os.environ['M04_BRONZE_ACCESS_KEY'],
                aws_secret_access_key=os.environ['M04_BRONZE_SECRET_KEY'])
            bronze = Bronze(settings, Objects(settings, bronze_client), ctl)
            from storage.manifests import artifact
            from storage.manifests import file_version
            versions, invalid = [], []
            for content, member, expected in ((b'', 'source.CSV', 'empty'),
                    (b'bad\xff\n', 'source.CSV', 'quarantine'),
                    (b'', 'notes.txt', 'invalid'),
                    (b'GLOBALEVENTID\tSQLDATE\n', 'source.CSV', 'invalid')):
                path, metadata = synthetic_source(bronze, content, member)
                try:
                    row = bronze.promote(metadata, path)
                except ValueError:
                    check(expected == 'invalid', 'Valid fixture rejected')
                    invalid.append(ctl.get('sources', file_version(metadata)))
                else:
                    check(expected != 'invalid', 'Invalid fixture registered')
                    versions.append(row['id'])
                    if expected == 'empty':
                        check(row['manifest']['valid_empty'], 'Empty member not explicit')
            for data in (b'', b'corrupt ZIP'):
                path, metadata = synthetic_source(bronze)
                path.write_bytes(data)
                metadata.update(sha256=sha256(data), compressed_size=len(data))
                try:
                    bronze.promote(metadata, path)
                except ValueError:
                    invalid.append(ctl.get('sources', file_version(metadata)))
                else:
                    raise AssertionError('Corrupt/zero-byte ZIP registered')
            batch = 's03_' + uuid.uuid4().hex
            bronze.freeze(batch, versions, *artifact())
            canonical_dsn = os.environ.get('M04_CANONICAL_DSN')
            if not canonical_dsn:
                raise Blocked('M04_CANONICAL_DSN required for quarantine/empty Silver checks')
            canonical = Control(canonical_dsn)
            spark = session(settings)
            try:
                from storage.silver import Silver
                result = Silver(settings, Bronze(settings, Objects(settings), canonical), spark).ingest(batch)
                check(result['counts'] == {'INVALID_UTF8': 1}, 'Empty/rejected Silver accounting')
                return {'operation': result, 'invalid_sources': invalid}
            finally:
                spark.stop()
                canonical.close()
        if case in ('B01', 'C09'):
            if not args.version:
                raise Blocked('--version of a promoted real Phase 1 source required')
            m = bronze.registered(args.version)
            check(m['retrieval_transport'] == 'http', 'Real source, not a synthetic fixture, required')
            with bronze.objects.download(m['object_uri'], m['sha256'], m['compressed_size_bytes']) as path:
                from storage.bronze.remote import validate
                from ingestion.downloader.sources import Source
                source = Source(m['dataset'], m['feed'], m['source_slot_utc'], m['source_filename'], m['source_url'])
                check(validate(path, source).member == m['zip_member'], 'Member provenance')
                evidence = {'manifest': m, 'registration': ctl.get('sources', args.version)['state']}
                if case == 'C09':
                    import zipfile
                    from storage.normalize import normalize
                    with zipfile.ZipFile(path) as archive, archive.open(m['zip_member']) as rows:
                        raw = next(rows, None)
                        check(raw is not None, 'Representative provenance case requires a nonempty source')
                        row = normalize(raw, m, 1, None)
                        check(row['row_number'] == 1 and row['member'] == m['zip_member'] and
                              row['source_sha256'] == m['sha256'], 'Raw source/member/row provenance')
                        evidence['first_row_provenance'] = {k: row[k] for k in (
                            'row_id', 'row_number', 'member', 'source_sha256', 'source_uri', 'rejection_reason')}
                return evidence
        if case in ('S01', 'S02'):
            if not args.batch:
                raise Blocked('--batch frozen real-source input required')
            frozen = bronze.load_batch(args.batch)
            check(any(bronze.registered(s['file_version_id'])['retrieval_transport'] == 'http'
                      for s in frozen['sources']), 'Representative real HTTP source required')
            from storage.silver import Silver
            spark = session(settings)
            try:
                silver = Silver(settings, bronze, spark)
                first = silver.ingest(args.batch)
                second = silver.ingest(args.batch)
                check(first['receipts'] == second['receipts'], 'Repeated operation changed receipts')
                counts = {name: spark.table(silver.prefix + '.' + name).count()
                          for name in ('observations', 'quarantine', 'events', 'mentions', 'gkg')}
                for name in ('events', 'mentions', 'gkg'):
                    check(spark.sql(f'SELECT business_key FROM {silver.prefix}.{name} GROUP BY business_key HAVING count(*)>1').count() == 0,
                          'Duplicate business keys')
                if args.expected_accepted is None or args.expected_rejected is None:
                    raise Blocked('Supply independent --expected-accepted and --expected-rejected counts')
                check(counts['observations'] == args.expected_accepted and counts['quarantine'] == args.expected_rejected,
                      'Independent accepted/rejected counts do not match')
                if case == 'S02':
                    if not args.reference_namespace or args.reference_namespace == settings.namespace:
                        raise Blocked('S02 needs an isolated namespace and --reference-namespace')
                    for name in ('observations', 'quarantine', 'events', 'mentions', 'gkg'):
                        actual = spark.table(silver.prefix + '.' + name)
                        expected = spark.table('lake.' + args.reference_namespace + '.' + name)
                        check(actual.exceptAll(expected).limit(1).count() == 0 and expected.exceptAll(actual).limit(1).count() == 0,
                              'Isolated rebuild differs from pinned reference')
                return {'operation': first, 'table_counts': counts,
                        'limitation': 'Compare isolated rebuild to the same pinned input reference; no Kafka source used'}
            finally:
                spark.stop()
        if case == 'R02':
            result = {name: ctl.rows(name) for name in ('sources', 'operations', 'publications', 'owners', 'heads', 'dirty')}
            if not result['sources'] or not result['operations'] or not result['heads']:
                raise Blocked('Populate acquisition and Silver operations before checking progress evidence')
            return result
        raise Blocked('Unsupported case')
    finally:
        ctl.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--case', choices=CASES)
    parser.add_argument('--output', default='.local-data/m04-evidence.json')
    parser.add_argument('--phase', choices=('before', 'after'), default='before')
    parser.add_argument('--probe', default='.local-data/m04-restart-probe.json')
    parser.add_argument('--version')
    parser.add_argument('--batch')
    parser.add_argument('--expected-accepted', type=int)
    parser.add_argument('--expected-rejected', type=int)
    parser.add_argument('--reference-namespace')
    parser.add_argument('--reopen')
    args = parser.parse_args()
    settings = Settings.environment()
    if args.reopen:
        data = json.loads(Path(args.reopen).read_text())
        spark = session(settings)
        try:
            check(table_identity(spark, data['name']) == data['identity'], 'Fresh process table identity')
            check([(r.id, r.value) for r in spark.table(data['name']).orderBy('id').collect()] == [(1, 'A'), (2, 'B')], 'Fresh process rows')
        finally:
            spark.stop()
        return
    if not args.case:
        parser.error('--case required')
    started = time.monotonic()
    report = {'case': args.case, 'at': datetime.now(timezone.utc).isoformat(), 'command': sys.argv,
              'status': 'NOT RUN'}
    try:
        report['evidence'] = run(args.case, settings, args)
        report['status'] = report['evidence'].get('acceptance_status', 'PASS')
    except Blocked as exc:
        report.update(status='BLOCKED', reason=str(exc))
    except Exception as exc:
        report.update(status='FAIL', error_type=type(exc).__name__, reason=str(exc))
    report.update(duration_seconds=time.monotonic() - started,
                  python_peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                  limitation='RSS is Python only; capture JVM/services/host and restart evidence separately')
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_bytes(serialize(report))
    print(serialize(report).decode(), end='')
    if report['status'] != 'PASS':
        raise SystemExit(1)


if __name__ == '__main__':
    main()
