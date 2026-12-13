"""R1: P11 replay of quality policy m05-v2 on the real P11 input (ADR-007 §7.6, window computation §10).

P11 = domain cday, epoch 2 (8bb9ab9aa30f): 48 Bronze file versions, slots 2026-12-10 01:45..03:30,
ends 02:45 and 03:45, as_of 2026-12-10T05:00:26.094099Z. Its accepted publication is ClickHouse scope p5_g_cday,
publication 80676727..., generation f012ce88... (m05-v1, dense).

Steps (local, read-only towards the cluster):
1. Inputs: the 48 Bronze objects (downloaded from GCS); every SHA-256 equals its object name, and the derived
   file_version_ids equal the 48 accounting keys of the cluster's epoch-2 reference result.
2. Silver: the existing parser (storage.normalize) through the bulk canonical path (qualified 0/0 against
   canonical_sql); counts checked against the cluster's reference canonical counts.
3. Input fidelity: Gold.compute m05-v1 dense (unchanged reference) against the served rows, every column
   (arrays as count + SHA-256 of their '\\n'-joined values), multiset in both directions.
4. R1: Gold.compute m05-v2 on the same Silver; quality_complete per (end, width, population) against the
   ADR-007 §4 prediction (145,257 of 211,116); every other windows column unchanged from m05-v1.

Usage: python -m prototypes.replay.p11 WORK  (WORK holds bronze_raw/, bronze_uris.txt and served/*.jsonl)
"""
import hashlib
import json
import re
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
EVIDENCE = ROOT / '.local-data/a9-p11-20261210'
ENDS = [datetime(2026, 12, 10, 2, 45, tzinfo=timezone.utc), datetime(2026, 12, 10, 3, 45, tzinfo=timezone.utc)]
AS_OF = datetime(2026, 12, 10, 5, 0, 26, 94099, tzinfo=timezone.utc)
GENERATION = 'f012ce88047af864e4b7210980aded78a333c28080b00292f6668a331892ecad'
TS = 'yyyy-MM-dd HH:mm:ss.SSSSSS'
KEYS = {'windows': ('window_end', 'width_minutes', 'metric', 'dimension_kind', 'dimension'),
        'baselines': ('window_end', 'width_minutes', 'dimension_kind', 'dimension'),
        'bursts': ('window_end', 'width_minutes', 'dimension_kind', 'dimension')}


def manifests(work):
    """Manifest dicts (bulk_silver.inputs format) for the downloaded objects; provenance asserted."""
    from ingestion.downloader.sources import expected_source
    from storage.manifests import identity, sha256
    uris = {Path(u).name: u for u in (work / 'bronze_uris.txt').read_text().split()}
    out = []
    for path in sorted((work / 'bronze_raw').glob('*.zip')):
        uri = uris[path.name]
        dataset, feed, slot = re.search(r'/bronze/(events|mentions|gkg)/(main|translingual)/date=[0-9-]+/slot=([0-9]{14})/', uri).groups()
        digest = sha256(path.read_bytes())
        if digest + '.zip' != path.name:
            raise ValueError(f'SHA-256 mismatch for {uri}')
        source = expected_source(dataset, feed, slot)
        out.append({'dataset': dataset, 'feed': feed, 'source_slot_utc': slot, 'source_filename': source.filename,
                    'source_url': source.url, 'file_id': source.file_id,
                    'file_version_id': identity('gdelt-file-version-v1', source.file_id, digest),
                    'object_uri': uri, 'sha256': digest, 'path': str(path),
                    'compressed_size_bytes': path.stat().st_size, 'zip_member': source.filename.removesuffix('.zip')})
    return out


def coverage(manifests, quarantine, policy):
    """Gold.run's coverage for a stream head: coverage_rows, then the policy's parser-reject rule."""
    from datetime import timedelta
    from storage.gold import attribute_slot_quality, coverage_rows, rejected_slots
    sources = [{'id': m['file_version_id'], 'state': 'REGISTERED', 'registered_at': AS_OF.isoformat(),
                'source': {'dataset': m['dataset'], 'feed': m['feed'], 'slot': m['source_slot_utc']}} for m in manifests]
    all_ends = sorted({e - timedelta(days=k) for e in ENDS for k in range(29)})
    rows = coverage_rows(all_ends, AS_OF, sources, {m['file_version_id'] for m in manifests})
    if policy == 'm05-v1':
        return [(e, w, d, m, s, False) for e, w, d, m, s, q in rows] if quarantine else rows
    return attribute_slot_quality(rows, rejected_slots(sources, quarantine))


def projected(spark, name, frame):
    """Rows in the served export's projection, as plain Python values."""
    from pyspark.sql import functions as F
    frame = frame.withColumn('window_end', F.date_format('window_end', TS))
    if name == 'windows':
        for c in ('sources', 'evidence'):
            frame = frame.withColumn('n_' + c, F.size(c)).withColumn(c + '_sha', F.sha2(F.array_join(c, '\n'), 256)).drop(c)
    if name == 'baselines':
        frame = (frame.withColumn('training_cutoff', F.date_format('training_cutoff', TS))
                 .withColumn('training_ends', F.transform('training_ends', lambda x: F.date_format(x, TS))))
    return [r.asDict(recursive=True) for r in frame.toLocalIterator()]


def canon(row):
    return tuple(sorted((k, tuple(v) if isinstance(v, list) else v) for k, v in row.items()))


def compare(local, served, name):
    """Multiset equality on every exported column; float columns must be bit-identical."""
    a, b = Counter(map(canon, local)), Counter(map(canon, served))
    only_local, only_served = a - b, b - a
    keys = KEYS[name]
    by_key = lambda rows: Counter(tuple(r[k] for k in keys) for r in rows)
    return {'local_rows': len(local), 'served_rows': len(served),
            'duplicate_keys_local': sum(v - 1 for v in by_key(local).values() if v > 1),
            'duplicate_keys_served': sum(v - 1 for v in by_key(served).values() if v > 1),
            'only_local': sum(only_local.values()), 'only_served': sum(only_served.values()),
            'examples_only_local': [dict(r) for r in list(only_local)[:3]],
            'examples_only_served': [dict(r) for r in list(only_served)[:3]]}


def main(work):
    work = Path(work)
    from prototypes.bulk_silver.spark_common import session
    from prototypes.bulk_silver.bulk import run as bulk_run
    from processing.spark_stages import Stages
    from storage.gold import Gold
    result = {'generation': GENERATION, 'ends': [e.isoformat() for e in ENDS], 'as_of': AS_OF.isoformat()}
    ms = manifests(work)
    reference = json.loads((EVIDENCE / 'e2-11-reference-result.json').read_text())
    expected = set(reference['accounting'])
    got = {m['file_version_id'] for m in ms}
    result['inputs'] = {'files': len(ms), 'bytes': sum(m['compressed_size_bytes'] for m in ms),
                        'slots': sorted({m['source_slot_utc'] for m in ms}),
                        'file_versions_equal_reference_accounting': got == expected,
                        'sha256_set': hashlib.sha256(''.join(sorted(m['sha256'] for m in ms)).encode()).hexdigest()}
    if got != expected:
        raise SystemExit(f'input mismatch: {len(got - expected)} extra, {len(expected - got)} missing')
    spark = session(work / 'warehouse', 4, '6g', 'p11-r1')
    prefix = 'lake.silver'
    for n in ('observations', 'quarantine', 'events', 'mentions', 'gkg'):
        spark.sql(f'DROP TABLE IF EXISTS {prefix}.{n} PURGE')
    bulk_run(spark, prefix, ms, 8, Stages(spark), 'python')
    frames = {n: spark.table(f'{prefix}.{n}') for n in ('events', 'mentions', 'gkg', 'quarantine', 'observations')}
    counts = {n: frames[n].count() for n in frames}
    status = {n: {r['status']: r['count'] for r in frames[n].groupBy('status').count().collect()} for n in ('events', 'mentions', 'gkg')}
    quarantine = {(r.file_version_id, r.dataset) for r in frames['quarantine'].select('file_version_id', 'dataset').distinct().collect()}
    canonical = reference['canonical']
    result['silver'] = {'counts': counts, 'status': status,
                        'quarantine_sources': sorted(f'{d}:{m["source_slot_utc"]}/{m["feed"]}' for v, d in quarantine
                                                     for m in ms if m['file_version_id'] == v),
                        'reference_canonical': {k: {'rows': v['rows'], 'observations': v['observations']} for k, v in canonical.items()},
                        'equal_reference_counts': all(counts[k] == canonical[k]['rows'] for k in canonical)
                        and counts['observations'] == sum(v['observations'] for v in canonical.values())}
    engine = object.__new__(Gold)
    engine.spark = spark
    outputs = {}
    for policy in ('m05-v1', 'm05-v2'):
        out = engine.compute(frames, ENDS, AS_OF, GENERATION, coverage(ms, quarantine, policy), quality_policy=policy)
        outputs[policy] = {name: projected(spark, name, frame) for name, frame in out.items()}
    served = {name: [json.loads(line) for line in (work / 'served' / f'{name}.jsonl').open()] for name in KEYS}
    result['m05_v1_vs_served'] = {name: compare(outputs['m05-v1'][name], served[name], name) for name in KEYS}
    # R1: per-group quality_complete under m05-v2 against the ADR-007 §4 prediction.
    groups = Counter()
    for r in outputs['m05-v2']['windows']:
        groups[(r['window_end'], r['width_minutes'], r['population'])] += 0
        if r['quality_complete']:
            groups[(r['window_end'], r['width_minutes'], r['population'])] += 1
    rows = Counter((r['window_end'], r['width_minutes'], r['population']) for r in outputs['m05-v2']['windows'])
    prediction = [json.loads(line) for line in (ROOT / '.local-data/optA-20261210/q1-scoped-quality-prediction.jsonl').open()]
    table = []
    for p in prediction:
        key = (p['end_'], p['w'], p['population'])
        table.append({'end': p['end_'], 'width': p['w'], 'population': p['population'], 'rows': rows[key],
                      'predicted_rows': p['rows'], 'quality_complete': groups[key], 'predicted_quality_complete': p['q_true_scoped']})
    result['r1'] = {'groups': table, 'rows': sum(rows.values()),
                    'quality_complete': sum(groups.values()),
                    'groups_match': all(t['rows'] == t['predicted_rows'] and t['quality_complete'] == t['predicted_quality_complete'] for t in table),
                    'groups_covered': len(table) == len(rows)}
    # m05-v2 must change only quality_complete in windows (formulas and filters preserved, ADR-007 §7.2).
    strip = lambda rows: Counter(canon({k: v for k, v in r.items() if k != 'quality_complete'}) for r in rows)
    v1, v2 = strip(outputs['m05-v1']['windows']), strip(outputs['m05-v2']['windows'])
    result['r1']['windows_equal_except_quality'] = {'only_v1': sum((v1 - v2).values()), 'only_v2': sum((v2 - v1).values())}
    result['r1']['disputed_rows'] = {n: status[n].get('DISPUTED', 0) for n in status}
    result['r1']['eligibility'] = {policy: dict(Counter(r['eligibility'] for r in outputs[policy]['bursts'])) for policy in outputs}
    result['r1']['baseline_support'] = {policy: dict(Counter(r['support'] for r in outputs[policy]['baselines'])) for policy in outputs}
    (work / 'r1-result.json').write_text(json.dumps(result, indent=1, default=str))
    with (work / 'm05-v2-windows-quality.jsonl').open('w') as f:
        for r in outputs['m05-v2']['windows']:
            f.write(json.dumps({k: r[k] for k in KEYS['windows'] + ('population', 'quality_complete', 'source_complete')}) + '\n')
    spark.stop()
    print(json.dumps({k: result[k] for k in ('inputs', 'silver')}, default=str)[:1500])
    print(json.dumps({n: {k: v for k, v in c.items() if not k.startswith('examples')} for n, c in result['m05_v1_vs_served'].items()}))
    print(json.dumps({k: v for k, v in result['r1'].items() if k != 'groups'}, default=str))


if __name__ == '__main__':
    main(sys.argv[1])
