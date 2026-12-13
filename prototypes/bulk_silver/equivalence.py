"""Row-level equivalence: native prototype (+ Python fallback) vs the existing parser (oracle), all Silver columns.

Usage: python -m prototypes.bulk_silver.equivalence OUT.json [SLOTS]   (real archives + synthetic edge cases)
"""
import hashlib
import json
import sys
import tempfile
import zipfile
from datetime import datetime, timezone
from pathlib import Path

from prototypes.bulk_silver import native
from prototypes.bulk_silver.inputs import all_slots, manifests as real_manifests
from storage.manifests import identity

STAMP = datetime(2026, 12, 12, tzinfo=timezone.utc)


def oracle_rows(partition):
    import zipfile
    from storage.normalize import normalize
    for m in partition:
        with zipfile.ZipFile(m['path']) as archive, archive.open(m['zip_member']) as lines:
            for number, raw in enumerate(lines, 1):
                yield normalize(raw, m, number, STAMP)


def compare(spark, manifests, partitions=8):
    from storage.silver import SCHEMA
    oracle = spark.createDataFrame(spark.sparkContext.parallelize(manifests, partitions).mapPartitions(oracle_rows), SCHEMA)
    parsed = native.silver_rows(spark, manifests, STAMP, partitions).persist()
    fast = parsed.filter('_fast').drop('_fast', '_raw')
    candidate = fast.unionByName(native.python_fallback(parsed, manifests, STAMP))
    only_oracle = oracle.exceptAll(candidate).persist()
    only_native = candidate.exceptAll(oracle).persist()
    report = {
        'oracle_rows': oracle.count(), 'native_rows': candidate.count(),
        'fast_rows': fast.count(), 'fallback_rows': parsed.filter('NOT _fast').count(),
        'only_oracle': only_oracle.count(), 'only_native': only_native.count(),
        'by_dataset': {r['dataset']: r['count'] for r in oracle.groupBy('dataset').count().collect()},
        'rejections': {r['rejection_reason'] or 'ACCEPTED': r['count'] for r in
                       oracle.groupBy('rejection_reason').count().collect()},
        'samples_only_oracle': [r.asDict() for r in only_oracle.limit(3).collect()],
        'samples_only_native': [r.asDict() for r in only_native.limit(3).collect()]}
    for frame in (parsed, only_oracle, only_native):
        frame.unpersist()
    return report


# ---------------------------------------------------------------- synthetic edge cases
def _template(dataset):
    m = next(x for x in real_manifests(all_slots()[:1]) if x['dataset'] == dataset and x['feed'] == 'main')
    with zipfile.ZipFile(m['path']) as archive:
        return archive.read(m['zip_member']).split(b'\n', 1)[0].decode().split('\t')


def _set(fields, **changes):
    out = list(fields)
    for k, v in changes.items():
        out[int(k[1:])] = v
    return '\t'.join(out).encode()


def edge_lines():
    e, m, g = _template('events'), _template('mentions'), _template('gkg')
    ev = [_set(e)] + [_set(e, **{f'p{i}': v}) for i, v in [
        (0, '0'), (0, '007'), (0, '9223372036854775808'), (0, '12345678901234567890'), (0, 'x1'),
        (1, '20230229'), (1, '00000101'), (1, '2026010'), (59, '20261231235960'), (59, '00000101000000'),
        (26, ''), (27, 'a'), (28, '0x'), (25, '1.5'), (25, '2'), (25, '1.000'), (29, '5'), (31, '-1'),
        (4, '1.500'), (4, '00.50'), (4, '-0.0'), (4, '1e5'), (4, ' 5'), (4, '+5'), (4, '5.'),
        (30, '-2.50'), (30, '1234567890123456789'), (56, '91'), (56, '-90'), (57, '181'), (57, '-180.0'),
        (56, '45.5'), (53, ''), (5, 'Name "quoted" \\ back'), (6, 'ünï€ode'), (6, 'ctl\x01char'),
        (34, '0.000'), (40, '-0.5'), (41, '100')]] + [_set(e, p56='12', p57='200'), _set(e, p56='95', p57='200')]
    me = [_set(m)] + [_set(m, **{f'p{i}': v}) for i, v in [
        (0, '-5'), (1, '20261301000000'), (2, 'x'), (3, '2147483648'), (3, '0'), (5, ''), (10, '2'),
        (11, '101'), (11, '100'), (13, '0.50'), (4, 'src "q"'), (13, '1E2')]]
    gk = [_set(g)] + [_set(g, **{f'p{i}': v}) for i, v in [
        (0, 'bad'), (0, '20261212000000-T7'), (0, '20261312000000-1'), (1, '2026'), (2, '2147483648'),
        (2, '0007'), (4, ''), (7, 'B;A;A;;'), (7, ';'), (7, ''), (11, 'z;y;'), (13, 'Ü;a'),
        (3, 'q"uote\\')]]
    common = [b'', b'a\rb', b'too\tfew', b'only']
    bad = [b'\xff\xfe bad utf8', b'\xed\xa0\x80 surrogate']  # invalid UTF-8: the whole file goes to the oracle
    return {'events': ev + common, 'mentions': me + common, 'gkg': gk + common,
            'events-bad': ev[:3] + bad, 'gkg-bad': gk[:3] + bad}


def edge_manifests(root):
    out = []
    for key, lines in edge_lines().items():
        dataset = key.split('-')[0]
        for variant, joiner, tail in (('lf', b'\n', b'\n'), ('crlf', b'\r\n', b'\r\n'), ('noeol', b'\n', b'')):
            name = f'edge-{key}-{variant}.csv'
            path = Path(root) / (name + '.zip')
            with zipfile.ZipFile(path, 'w', zipfile.ZIP_DEFLATED) as archive:
                archive.writestr(name, joiner.join(lines) + tail)
            data = path.read_bytes()
            digest = hashlib.sha256(data).hexdigest()
            out.append({'dataset': dataset, 'feed': 'main', 'file_id': identity('edge', name),
                        'file_version_id': identity('edge-version', name, digest), 'object_uri': 'file://' + str(path),
                        'sha256': digest, 'path': str(path), 'compressed_size_bytes': len(data), 'zip_member': name,
                        'source_slot_utc': '20261212000000', 'source_filename': name + '.zip', 'source_url': 'edge'})
    return out


def main(out, slot_count='4'):
    from prototypes.bulk_silver.spark_common import session
    work = Path(out).with_suffix('.work')
    spark = session(work / 'warehouse', 4, '3g', 'equivalence')
    with tempfile.TemporaryDirectory() as root:
        report = {'edge': compare(spark, edge_manifests(root), 4)}
    if slot_count == 'edge':
        spark.stop()
        Path(out).write_text(json.dumps(report, indent=1, default=str))
        print('edge', json.dumps({x: y for x, y in report['edge'].items() if not x.startswith('samples')}, default=str))
        return
    lo, hi = (int(x) for x in slot_count.split(':')) if ':' in slot_count else (0, int(slot_count))
    report['real'] = compare(spark, real_manifests(all_slots()[lo:hi]), 8)
    report['real']['slots'] = all_slots()[lo:hi]
    spark.stop()
    Path(out).write_text(json.dumps(report, indent=1, default=str))
    for k, v in report.items():
        print(k, json.dumps({x: y for x, y in v.items() if not x.startswith('samples')}, default=str))
        for s in v['samples_only_oracle'][:2] + v['samples_only_native'][:2]:
            print('  SAMPLE', json.dumps({x: y for x, y in s.items() if x not in ('source_fields',)}, default=str)[:900])


if __name__ == '__main__':
    main(*sys.argv[1:])
