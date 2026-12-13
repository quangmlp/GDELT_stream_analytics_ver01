"""Bounded A01–A07 over pinned Silver; no streaming scheduler or consumer."""
from datetime import datetime, timedelta, timezone
import hashlib
import json
import math
import re

from storage.control import FINISHED, now, canonical
from storage.manifests import artifact, identity, serialize, sha256, verify_manifest
from storage.objects import Objects
from storage.silver import Silver
from storage.spark import execute, table_identity, committed_step
from storage import repairs

POLICY = 'm05-v1'
# ADR-007 §7: window-scoped quality. Opt-in; m05-v1 stays the default legacy policy.
QUALITY_POLICIES = ('m05-v1', 'm05-v2')
WIDTHS = (15, 60, 1440)
OUTPUTS = ('windows', 'baselines', 'bursts')


def missing_source_names(frame):
    """Diagnostic only: preserve exact stored names, classify whitespace as missing."""
    from pyspark.sql import functions as F, types as T
    missing = F.udf(lambda value: value is None or not value.strip(), T.BooleanType())
    return frame.filter("collection_id=1 AND status='VALID'").filter(missing(F.col('source_name'))).count()
WINDOW_SCHEMA = '''generation_id STRING, window_end TIMESTAMP, width_minutes INT,
metric STRING, dimension_kind STRING, dimension STRING, count BIGINT, denominator BIGINT,
share DOUBLE, hhi DOUBLE, coverage DOUBLE, latitude DOUBLE, longitude DOUBLE,
sources ARRAY<STRING>, evidence ARRAY<STRING>, missing_sources BIGINT,
source_complete BOOLEAN, quality_complete BOOLEAN, population STRING'''
BASELINE_SCHEMA = '''generation_id STRING, window_end TIMESTAMP, width_minutes INT,
dimension_kind STRING, dimension STRING, support BIGINT, mean_share DOUBLE,
stddev_share DOUBLE, training_cutoff TIMESTAMP, training_ends ARRAY<TIMESTAMP>'''
BURST_SCHEMA = '''generation_id STRING, window_end TIMESTAMP, width_minutes INT,
dimension_kind STRING, dimension STRING, count BIGINT, denominator BIGINT, share DOUBLE,
support BIGINT, expected DOUBLE, excess DOUBLE, lift DOUBLE, score DOUBLE,
eligibility STRING, rank INT'''
SCHEMAS = dict(windows=WINDOW_SCHEMA, baselines=BASELINE_SCHEMA, bursts=BURST_SCHEMA)
# m05-v3 persisted layout (ADR-008 A14; window computation §3/§6): window rows without the sources/evidence arrays.
# A03 label and A04 event drill-down is served from the per-quarter evidence table; the A05 coordinate row's
# one-element evidence array equals its dimension (the event id). Gold.compute (the oracle) and the legacy dense-v1
# path keep SCHEMAS unchanged; so does the serving compatibility boundary.
WINDOW_SCHEMA_V3 = WINDOW_SCHEMA.replace('\nsources ARRAY<STRING>, evidence ARRAY<STRING>, ', '\n')
SCHEMAS_V3 = dict(windows=WINDOW_SCHEMA_V3, baselines=BASELINE_SCHEMA, bursts=BURST_SCHEMA)

# Baseline/burst SQL shared by every output contract. The dense rendering is the exact m05-v1
# text; m05-v3 (window computation §7) only parameterizes the label set and its join.
BASELINE_SQL = '''WITH labels AS (
          {labels}
        ), samples AS (
          SELECT r.window_end,r.width_minutes,l.dimension_kind,l.dimension,h.window_end training_end,
          try_divide(coalesce(d.count,0),h.denominator) p
          FROM m05_requests r {label_join} JOIN m05_document_totals h
          ON h.width_minutes=r.width_minutes AND h.window_end>=r.window_end-INTERVAL 28 DAYS
          AND h.window_end<=r.window_end-INTERVAL 1 DAY
          AND pmod(unix_timestamp(r.window_end)-unix_timestamp(h.window_end),86400)=0
          LEFT JOIN m05_all_windows d ON d.window_end=h.window_end AND d.width_minutes=h.width_minutes
          AND d.metric='A03' AND d.dimension_kind=l.dimension_kind AND d.dimension=l.dimension
          WHERE r.current AND h.source_complete AND h.quality_complete AND h.denominator>0
          AND h.window_end <= r.window_end - make_interval(0,0,0,0,0,r.width_minutes,0)
        ) SELECT r.window_end,r.width_minutes,l.dimension_kind,l.dimension,count(s.p) support,
          avg(s.p) mean_share,stddev_samp(s.p) stddev_share,
          r.window_end - make_interval(0,0,0,0,0,r.width_minutes,0) training_cutoff,
          sort_array(collect_set(s.training_end)) training_ends
          FROM m05_requests r {label_join} LEFT JOIN samples s
          ON s.window_end=r.window_end AND s.width_minutes=r.width_minutes
          AND s.dimension_kind=l.dimension_kind AND s.dimension=l.dimension WHERE r.current
          GROUP BY r.window_end,r.width_minutes,l.dimension_kind,l.dimension'''
BURST_SQL = '''WITH values AS (
          SELECT b.*,coalesce(d.count,0) count,t.denominator,
          try_divide(coalesce(d.count,0),t.denominator) share,
          t.denominator*b.mean_share expected,coalesce(d.count,0)-t.denominator*b.mean_share excess,
          t.source_complete AND t.quality_complete eligible
          FROM m05_baselines b JOIN m05_document_totals t USING(window_end,width_minutes)
          LEFT JOIN m05_all_windows d ON d.window_end=b.window_end AND d.width_minutes=b.width_minutes
          AND d.metric='A03' AND d.dimension_kind=b.dimension_kind AND d.dimension=b.dimension
        ), scored AS (SELECT *,CASE WHEN eligible AND denominator>0 AND support>=7
          THEN (share-mean_share)/greatest(stddev_share,0.0001) END score,
          CASE WHEN eligible AND denominator>0 AND support>=7 THEN (share+0.0001)/(mean_share+0.0001)-1 END lift,
          CASE WHEN NOT eligible THEN 'INCOMPLETE_OR_DEGRADED' WHEN denominator=0 THEN 'NO_DOCUMENTS'
          WHEN support<7 THEN 'INSUFFICIENT_HISTORY' WHEN count>=10 AND excess>=5 THEN 'RANKED' ELSE 'BELOW_THRESHOLD' END eligibility
          FROM values)
          SELECT window_end,width_minutes,dimension_kind,dimension,count,denominator,share,support,
          expected,excess,lift,score,eligibility,
          CASE WHEN eligibility='RANKED' THEN cast(sum(CASE WHEN eligibility='RANKED' THEN 1 ELSE 0 END)
          OVER(PARTITION BY window_end,width_minutes,dimension_kind ORDER BY score DESC,excess DESC,dimension) as int) END rank FROM scored'''
DENSE_LABELS = ("SELECT DISTINCT dimension_kind,dimension FROM m05_all_windows WHERE metric='A03' AND dimension_kind<>'total'", 'CROSS JOIN labels l')
# Sparse m05-v3: only labels with a positive current count at their own (E, w).
SPARSE_LABELS = ("SELECT DISTINCT window_end,width_minutes,dimension_kind,dimension FROM m05_all_windows "
                 "WHERE metric='A03' AND dimension_kind<>'total' AND count>0",
                 'JOIN labels l ON l.window_end=r.window_end AND l.width_minutes=r.width_minutes')
# Counted-row predicates and identities shared by Gold.compute (the oracle) and storage.gold_cells.
# Aliases: e (events), m (mentions), g (gkg); {events} is the canonical events relation.
COUNTED_EVENT = "status='VALID'"
COUNTED_MENTION = """m.collection_id=1 AND m.status='VALID' AND NOT EXISTS
          (SELECT 1 FROM {events} e WHERE e.event_id=m.event_id AND e.status='DISPUTED')"""
COUNTED_GKG = "g.status='VALID' AND g.collection_id=1"
DOC = 'struct({a}.collection_id,{a}.document_identifier)'
LABEL_KINDS = (('theme', 'themes'), ('person', 'persons'), ('organization', 'organizations'))
OUTPUT_CONTRACTS = ('dense-v1', 'm05-v3')
DENSE = 'dense-v1'


def utc(value):
    value = value if isinstance(value, datetime) else datetime.fromisoformat(value.replace('Z', '+00:00'))
    if value.tzinfo is None:
        raise ValueError('Supply an explicit UTC offset for analytical clocks')
    return value.astimezone(timezone.utc)


def aligned(value):
    value = utc(value)
    if value.minute % 15 or value.second or value.microsecond:
        raise ValueError('Window ends must align to UTC quarter hours')
    return value


def affected_ends(times, width):
    """Union old/new contributions: t < T <= t+W; explicit bounded repair helper."""
    result = set()
    for value in times:
        value = utc(value)
        end = value.replace(minute=value.minute // 15 * 15, second=0, microsecond=0) + timedelta(minutes=15)
        while end <= value + timedelta(minutes=width):
            result.add(end)
            end += timedelta(minutes=15)
    return sorted(result)


def burst_values(x, total, shares, eligible=True):
    """Independent scalar boundary for documented baseline arithmetic and thresholds."""
    n = len(shares)
    mean = sum(shares) / n if n else None
    std = math.sqrt(sum((p - mean) ** 2 for p in shares) / (n - 1)) if n > 1 else None
    p = x / total if total else None
    expected = total * mean if mean is not None else None
    excess = x - expected if expected is not None else None
    score = (p - mean) / max(std, .0001) if eligible and total and n >= 7 else None
    lift = (p + .0001) / (mean + .0001) - 1 if score is not None else None
    status = ('INCOMPLETE_OR_DEGRADED' if not eligible else 'NO_DOCUMENTS' if not total
              else 'INSUFFICIENT_HISTORY' if n < 7 else 'RANKED' if x >= 10 and excess >= 5
              else 'BELOW_THRESHOLD')
    return dict(support=n, mean_share=mean, stddev_share=std, expected=expected,
                excess=excess, score=score, lift=lift, eligibility=status)


def coverage_rows(ends, as_of, sources, versions, feeds=('main', 'translingual')):
    """Only pinned, registered, available source versions establish bounded coverage."""
    slots = {}
    for row in sources:
        if row['id'] not in versions or row.get('state') != 'REGISTERED':
            continue
        if utc(row.get('registered_at', row.get('created_at'))) > as_of:
            continue
        source = row['source']
        slots.setdefault((source['dataset'], source['feed'], source['slot']), []).append(row)
    rows = []
    for end in ends:
        for width in WIDTHS:
            for dataset in ('events', 'mentions', 'gkg'):
                missing, quality = 0, True
                start = end - timedelta(minutes=width)
                for offset in range(width // 15):
                    slot = (start + timedelta(minutes=offset * 15)).strftime('%Y%m%d%H%M%S')
                    for feed in feeds:
                        matches = slots.get((dataset, feed, slot), [])
                        missing += int(len(matches) != 1)
                        for row in matches:
                            q = row.get('quality')
                            if q == 'DEGRADED' or isinstance(q, dict) and q.get('rejected', 0):
                                quality = False
                rows.append((end, width, dataset, missing, missing == 0, quality))
    return rows


def output_contract_value(value):
    if value not in OUTPUT_CONTRACTS:
        raise ValueError('Unsupported Gold output contract: %r' % (value,))
    return value


def quality_policy_value(value):
    if value not in QUALITY_POLICIES:
        raise ValueError('Unsupported Gold quality policy: %r' % (value,))
    return value


def rejected_slots(sources, rejected_versions):
    """m05-v2 rule (a): map file versions with rejects/quarantine to (dataset, slot).

    ADR-007 §7.5 assumes rejected rows lie inside their source file slot. A version whose
    slot is not registered cannot be attributed: it degrades its whole dataset
    (slot None), never fewer windows.
    """
    known = {row['id']: (row['source']['dataset'], row['source']['slot']) for row in sources
             if isinstance(row.get('source'), dict) and row['source'].get('slot')}
    result = set()
    for version, dataset in rejected_versions:
        slot = known.get(version)
        if slot and dataset in (None, slot[0]):
            result.add(slot)
        else:
            result.update((name, None) for name in ((dataset,) if dataset else ('events', 'mentions', 'gkg')))
    return result


def attribute_slot_quality(coverage, degraded):
    """Clear quality on windows [E-w, E) whose quarter slots include a degraded (dataset, slot)."""
    globally = {d for d, slot in degraded if slot is None}
    result = []
    for end, width, dataset, missing, complete, quality in coverage:
        if quality and dataset in globally:
            quality = False
        elif quality:
            start = end - timedelta(minutes=width)
            quality = not any((dataset, (start + timedelta(minutes=15 * k)).strftime('%Y%m%d%H%M%S')) in degraded
                              for k in range(width // 15))
        result.append((end, width, dataset, missing, complete, quality))
    return result


# Sorted row hashes the driver receives per partition: driver memory stays bounded whatever the output size.
DIGEST_PARTITION_ROWS = 262144
# Hashes per block an executor sends to the driver (65,536 x 65 bytes = 4.3 MB per block).
DIGEST_BLOCK_ROWS = 65536


def row_hash(columns):
    """Column expression: SHA-256 (hex) of the canonical JSON of ``columns`` in sorted name order, nulls as null."""
    from pyspark.sql import functions as F
    return F.sha2(F.to_json(F.struct(*[F.col(c) for c in sorted(columns)]), options={'ignoreNullFields': 'false'}), 256)


def _row_hashes(frame):
    """Per-row SHA-256 (hex) of the canonical JSON: columns in sorted name order, nulls written as null."""
    return frame.select(row_hash(frame.columns).alias('row'))


def _row_hash_bytes(frame):
    """The same per-row SHA-256 as _row_hashes, as 32-byte BINARY: half the bytes to persist and shuffle."""
    from pyspark.sql import functions as F
    return frame.select(F.unhex(row_hash(frame.columns)).alias('row'))


def logical_digest(frame, partition_rows=DIGEST_PARTITION_ROWS, block_rows=DIGEST_BLOCK_ROWS):
    """(row count, SHA-256 over the sorted per-row hex hashes, each followed by a newline).

    Hash sorted SHA-256 logical-row digests; never return large JSON payloads to Python. The value is
    identical to logical_digest_reference: order- and partitioning-independent, duplicates counted with
    multiplicity. Row hashes are computed once (the reference's global sort evaluated the wide projection
    twice, once for range sampling) and spilled to disk as 32-byte BINARY values. They are then range-partitioned
    into ceil(count / partition_rows) sorted partitions. Spark orders BINARY by unsigned bytes, lexicographically;
    for equal-length values that is the order of their lowercase hex strings, so the sort equals the reference's.
    Each sorted partition is turned back into lowercase hex in the JVM (a per-row projection, which keeps partition
    and within-partition order). Executors join each partition's hashes, in order, into blocks of
    at most block_rows lines ("<hex>\\n" each); the driver feeds the blocks to SHA-256 in partition order, one
    partition at a time. SHA-256 is a streaming hash, so update(b1); update(b2) equals update(b1 + b2): the input
    bytes are exactly the reference's, block boundaries do not matter. Partition k holds only hashes below those of
    partition k+1 (range partitioning), and toLocalIterator yields partitions by index, so the concatenation is
    the global sort. The driver holds one partition's blocks (about partition_rows x 65 bytes) at a time.
    """
    from pyspark import StorageLevel
    from pyspark.sql import functions as F
    hashes = _row_hash_bytes(frame).persist(StorageLevel.DISK_ONLY)
    try:
        count = hashes.count()
        digest, seen = hashlib.sha256(), 0
        if count:
            ordered = _sorted_partitions(hashes, count, partition_rows).select(F.lower(F.hex('row')).alias('row'))
            seen = _digest_blocks(ordered, digest, block_rows)
        if seen != count:
            raise RuntimeError(f'Digest stream returned {seen} of {count} row hashes')
        return count, digest.hexdigest()
    finally:
        hashes.unpersist()


def _blocks(rows, block_rows):
    """Executor side: ordered hashes of one partition -> (lines, '<hex>\\n...') blocks, order kept."""
    lines = []
    for row in rows:
        lines.append(row[0])
        if len(lines) == block_rows:
            yield len(lines), '\n'.join(lines) + '\n'
            lines = []
    if lines:
        yield len(lines), '\n'.join(lines) + '\n'


def _digest_blocks(ordered, digest, block_rows):
    """Feed the ordered blocks to ``digest``; returns the number of hashes consumed."""
    seen = 0
    blocks = ordered.rdd.mapPartitions(lambda rows: _blocks(rows, block_rows))
    for lines, block in blocks.toLocalIterator(prefetchPartitions=False):
        digest.update(block.encode('ascii'))
        seen += lines
    return seen


def _sorted_partitions(hashes, count, partition_rows):
    """Globally sorted hashes in ascending partition order, about partition_rows per partition."""
    return hashes.repartitionByRange(max(1, -(-count // partition_rows)), 'row').sortWithinPartitions('row')


def logical_digest_reference(frame):
    """Previous implementation (one global orderBy; partition size grows with output). Differential tests only."""
    values = _row_hashes(frame).orderBy('row')
    digest, count = hashlib.sha256(), 0
    for row in values.toLocalIterator():
        digest.update(row.row.encode() + b'\n')
        count += 1
    return count, digest.hexdigest()


# ---------------------------------------------------------------- content hash policies (ADR-009 O2)
HASH_V1 = 'sorted-row-sha256-v1'
HASH_V2 = 'multiset-sha256-sum-v2'
MULTISET_LANES = 8
MULTISET_MAX_ROWS = 2 ** 31 - 1  # exact BIGINT lane sums: 8 x 32-bit lanes x fewer than 2**31 rows < 2**63


def multiset_lane_columns(columns):
    """The 8 unsigned 32-bit lanes of the v1 row hash (same canonical JSON and SHA-256 as row_hash)."""
    from pyspark.sql import functions as F
    h = row_hash(columns)
    return [F.conv(F.substring(h, 1 + 8 * j, 8), 16, 10).cast('bigint') for j in range(MULTISET_LANES)]


def multiset_value(count, sums):
    """Final v2 value from the row count and the exact lane sums."""
    if count < 0 or len(sums) != MULTISET_LANES:
        raise ValueError('Invalid multiset lanes')
    text = HASH_V2 + '\n' + str(int(count)) + '\n' + ''.join(f'{int(s)}\n' for s in sums)
    return hashlib.sha256(text.encode('ascii')).hexdigest()


def _require_utc(spark):
    if spark.conf.get('spark.sql.session.timeZone') != 'UTC':
        raise ValueError(f'{HASH_V2} requires a UTC Spark session (to_json formats timestamps in the session zone)')


def multiset_lanes(frame):
    """(row count, [8 exact lane sums]) of ``frame``: one aggregation pass, no sort, no shuffle of rows."""
    from pyspark.sql import functions as F
    _require_utc(frame.sparkSession)
    lanes = multiset_lane_columns(frame.columns)
    row = frame.select(*[lane.alias(f'l{j}') for j, lane in enumerate(lanes)]).agg(
        F.count(F.lit(1)).alias('n'), *[F.coalesce(F.sum(f'l{j}'), F.lit(0)).alias(f's{j}') for j in range(MULTISET_LANES)]).first()
    if row['n'] > MULTISET_MAX_ROWS:
        raise ValueError(f'{HASH_V2} is defined for fewer than 2**31 rows')
    return int(row['n']), [int(row[f's{j}']) for j in range(MULTISET_LANES)]


def multiset_digest(frame):
    """(row count, multiset-sha256-sum-v2) of ``frame``.

    Row hash: exactly v1's per-row SHA-256 of the canonical JSON (row_hash). The 256-bit hash is split into 8
    unsigned 32-bit lanes and each lane is summed exactly over all rows. Integer addition is commutative and
    associative, so the value does not depend on partitioning, task order, retries or AQE, and duplicate rows add
    again (multiplicity kept; never XOR). Final value: SHA-256 of '<version>\\n<count>\\n<s0>\\n...<s7>\\n'.
    Threat model (accepted, ADR-009 O2): integrity against accidental faults only. Additive multiset hashes admit
    crafted collisions (generalized birthday / k-sum), so v2 is not a defence against adversarially chosen rows.
    Shared with v1: to_json writes timestamps to milliseconds and INT/BIGINT identically.
    """
    count, sums = multiset_lanes(frame)
    return count, multiset_value(count, sums)


def multiset_reference(hex_hashes):
    """Independent pure-Python v2 aggregation from per-row hex hashes (tests only)."""
    hex_hashes = list(hex_hashes)
    sums = [sum(int(h[8 * j:8 * j + 8], 16) for h in hex_hashes) for j in range(MULTISET_LANES)]
    return len(hex_hashes), multiset_value(len(hex_hashes), sums)


DIGESTS = {HASH_V1: logical_digest, HASH_V2: multiset_digest}


def content_digest(frame, version):
    """(row count, value) under the named hash policy; unknown or missing versions are refused."""
    if version not in DIGESTS:
        raise ValueError(f'Unknown hash policy version: {version!r}')
    return DIGESTS[version](frame)


def verify_content(frame, version, rows, value):
    """True when ``frame`` has exactly the receipted content under ``version`` (refuses unknown versions)."""
    return content_digest(frame, version) == (rows, value)


class Gold:
    def __init__(self, settings, bronze, spark, namespace='gold'):
        if not re.fullmatch(r'[a-z][a-z0-9_]{0,47}', namespace) or namespace == settings.namespace:
            raise ValueError('Gold requires a valid namespace distinct from Silver')
        self.settings, self.bronze, self.spark = settings, bronze, spark
        self.control, self.namespace = bronze.control, namespace
        self.prefix, self.head_key = 'lake.' + namespace, 'gold:' + namespace
        self.objects = Objects(settings, role='OWNER')

    def compute(self, frames, ends, as_of, generation, coverage, quality_policy=POLICY, output_contract=DENSE):
        """Spark performs filtering, exact distinct and grouping before bounded result hashing.

        m05-v2 replaces the population-wide disclosure with ADR-007 §7.2 rules (b) and (c);
        rule (a) arrives slot-attributed in ``coverage`` (see Gold.run).
        output_contract 'm05-v3' keeps baseline/burst rows only for labels with a positive current
        count (window computation §7); windows rows and every formula are unchanged.
        """
        from pyspark.sql import functions as F
        quality_policy = quality_policy_value(quality_policy)
        output_contract = output_contract_value(output_contract)
        all_ends = sorted({end - timedelta(days=k) for end in ends for k in range(29)})
        requests = [(end, width, end in ends) for end in all_ends for width in WIDTHS]
        self.spark.createDataFrame(requests, 'window_end TIMESTAMP, width_minutes INT, current BOOLEAN').createOrReplaceTempView('m05_requests')
        self.spark.createDataFrame(coverage, 'window_end TIMESTAMP, width_minutes INT, dataset STRING, missing_sources LONG, source_complete BOOLEAN, quality_complete BOOLEAN').createOrReplaceTempView('m05_coverage')
        for name in ('events', 'mentions', 'gkg'):
            frames[name].createOrReplaceTempView('m05_' + name)
        # In-window first, then exact identities. struct avoids delimiter/key collisions.
        self.spark.sql('''SELECT r.*, e.* FROM m05_requests r CROSS JOIN m05_events e
          WHERE e.observed_at < r.window_end AND
          e.observed_at >= r.window_end - make_interval(0,0,0,0,0,r.width_minutes,0)''').createOrReplaceTempView('m05_event_rows')
        self.spark.sql("SELECT * FROM m05_event_rows WHERE " + COUNTED_EVENT).createOrReplaceTempView('m05_e')
        self.spark.sql('''SELECT r.*, m.*, ''' + DOC.format(a='m') + ''' doc
          FROM m05_requests r CROSS JOIN m05_mentions m
          WHERE m.observed_at < r.window_end AND m.observed_at >= r.window_end - make_interval(0,0,0,0,0,r.width_minutes,0)
          AND ''' + COUNTED_MENTION.replace('{events}', 'm05_events')).createOrReplaceTempView('m05_m')
        self.spark.sql('''SELECT r.*, g.*, ''' + DOC.format(a='g') + ''' doc
          FROM m05_requests r CROSS JOIN m05_gkg g WHERE ''' + COUNTED_GKG + '''
          AND g.observed_at < r.window_end AND g.observed_at >= r.window_end - make_interval(0,0,0,0,0,r.width_minutes,0)''').createOrReplaceTempView('m05_g')
        self.spark.sql('''SELECT window_end,width_minutes,doc,source_name,document_identifier,
          'theme' dimension_kind,explode(themes) dimension FROM m05_g UNION ALL
          SELECT window_end,width_minutes,doc,source_name,document_identifier,'person',explode(persons) FROM m05_g UNION ALL
          SELECT window_end,width_minutes,doc,source_name,document_identifier,'organization',explode(organizations) FROM m05_g''').createOrReplaceTempView('m05_labels')
        # Explicit zero-population rows for every requested end; dimensions never carried forward.
        self.spark.sql('''SELECT r.window_end,r.width_minutes,
          coalesce(e.E,0) E,coalesce(g.N,0) N,coalesce(m.M,0) M,coalesce(m.A,0) A
          FROM m05_requests r LEFT JOIN
          (SELECT window_end,width_minutes,count(DISTINCT event_id) E FROM m05_e GROUP BY window_end,width_minutes) e
          USING(window_end,width_minutes) LEFT JOIN
          (SELECT window_end,width_minutes,count(DISTINCT doc) N FROM m05_g GROUP BY window_end,width_minutes) g
          USING(window_end,width_minutes) LEFT JOIN
          (SELECT window_end,width_minutes,count(DISTINCT struct(event_id,doc)) M,count(DISTINCT doc) A
          FROM m05_m GROUP BY window_end,width_minutes) m USING(window_end,width_minutes)''').createOrReplaceTempView('m05_totals')
        self.spark.sql('''SELECT window_end,width_minutes,coalesce(action_country,'UNKNOWN') dimension,
          count(DISTINCT event_id) n FROM m05_e GROUP BY window_end,width_minutes,action_country''').createOrReplaceTempView('m05_countries')
        self.spark.sql('''SELECT t.window_end,t.width_minutes,t.E,
          coalesce(sum(CASE WHEN c.dimension<>'UNKNOWN' THEN c.n ELSE 0 END),0) K,
          sum(CASE WHEN c.dimension<>'UNKNOWN' THEN cast(c.n as double)*c.n ELSE 0 END) squares
          FROM m05_totals t LEFT JOIN m05_countries c USING(window_end,width_minutes)
          GROUP BY t.window_end,t.width_minutes,t.E''').createOrReplaceTempView('m05_geo')
        # One union schema before attaching per-population completeness/quality.
        queries = [
            "SELECT window_end,width_minutes,'A01' metric,'total' dimension_kind,'ALL' dimension,E count,E denominator,cast(null as double) share,cast(null as double) hhi,cast(null as double) coverage,cast(null as double) latitude,cast(null as double) longitude,cast(array() as array<string>) sources,cast(array() as array<string>) evidence,cast(0 as bigint) missing_sources,true source_complete,true quality_complete,'events_feed_union_v1' population FROM m05_totals",
            "SELECT c.window_end,c.width_minutes,'A01','country',c.dimension,c.n,t.E,try_divide(c.n,t.E),null,null,null,null,array(),array(),0,true,true,'events_feed_union_v1' FROM m05_countries c JOIN m05_totals t USING(window_end,width_minutes)",
            "SELECT window_end,width_minutes,'A03','total','ALL',N,N,try_divide(N,N),null,null,null,null,array(),array(),0,true,true,'web_documents_v1' FROM m05_totals",
            "SELECT l.window_end,l.width_minutes,'A03',l.dimension_kind,l.dimension,count(DISTINCT l.doc),t.N,try_divide(count(DISTINCT l.doc),t.N),null,null,null,null,sort_array(collect_set(l.source_name)),sort_array(collect_set(l.document_identifier)),0,true,true,'web_documents_v1' FROM m05_labels l JOIN m05_totals t USING(window_end,width_minutes) GROUP BY l.window_end,l.width_minutes,l.dimension_kind,l.dimension,t.N",
            "SELECT window_end,width_minutes,'A04','pairs','ALL',M,A,try_divide(M,A),null,null,null,null,array(),array(),0,true,true,'web_mentions_v1' FROM m05_totals",
            "SELECT window_end,width_minutes,'A04','documents','ALL',A,A,try_divide(A,A),null,null,null,null,array(),array(),0,true,true,'web_mentions_v1' FROM m05_totals",
            "SELECT m.window_end,m.width_minutes,'A04','event',cast(m.event_id as string),count(DISTINCT m.doc),t.M,try_divide(count(DISTINCT m.doc),t.M),null,null,null,null,sort_array(collect_set(m.source_name)),sort_array(collect_set(m.document_identifier)),0,true,true,'web_mentions_v1' FROM m05_m m JOIN m05_totals t USING(window_end,width_minutes) GROUP BY m.window_end,m.width_minutes,m.event_id,t.M",
            "SELECT window_end,width_minutes,'A05','concentration','ALL',K,E,try_divide(K,E),try_divide(squares,K*K),try_divide(K,E),null,null,array(),array(),0,true,true,'events_feed_union_v1' FROM m05_geo",
            "SELECT c.window_end,c.width_minutes,'A05','country',c.dimension,c.n,g.K,try_divide(c.n,g.K),null,try_divide(g.K,g.E),null,null,array(),array(),0,true,true,'events_feed_union_v1' FROM m05_countries c JOIN m05_geo g USING(window_end,width_minutes) WHERE c.dimension<>'UNKNOWN'",
            "SELECT t.window_end,t.width_minutes,'A05','coordinate_coverage','ALL',count(e.event_id),t.E,try_divide(count(e.event_id),t.E),null,try_divide(count(e.event_id),t.E),null,null,array(),array(),0,true,true,'events_feed_union_v1' FROM m05_totals t LEFT JOIN m05_e e ON e.window_end=t.window_end AND e.width_minutes=t.width_minutes AND e.action_latitude IS NOT NULL AND e.action_longitude IS NOT NULL GROUP BY t.window_end,t.width_minutes,t.E",
            "SELECT e.window_end,e.width_minutes,'A05','coordinate',cast(e.event_id as string),cast(1 as bigint),g.E,null,null,try_divide(g.K,g.E),e.action_latitude,e.action_longitude,array(),array(cast(e.event_id as string)),0,true,true,'events_feed_union_v1' FROM m05_e e JOIN m05_geo g USING(window_end,width_minutes) WHERE e.action_latitude IS NOT NULL AND e.action_longitude IS NOT NULL",
        ]
        for kind, column in (('root','event_root_code'),('base','event_base_code'),('action','event_code')):
            queries.append(f"SELECT e.window_end,e.width_minutes,'A02','{kind}',coalesce(e.{column},'UNKNOWN'),count(DISTINCT e.event_id),t.E,try_divide(count(DISTINCT e.event_id),t.E),null,null,null,null,array(),array(),0,true,true,'events_feed_union_v1' FROM m05_e e JOIN m05_totals t USING(window_end,width_minutes) GROUP BY e.window_end,e.width_minutes,e.{column},t.E")
        raw = self.spark.sql(' UNION ALL '.join(queries))
        all_windows = self._qualify(raw, frames, quality_policy)
        # Truncate the repeated aggregate/self-join plan in this bounded Spark job.
        # This is local batch materialization, not a streaming checkpoint or recovery authority.
        all_windows = all_windows.localCheckpoint(eager=True)
        all_windows.createOrReplaceTempView('m05_all_windows')
        self.spark.sql("SELECT * FROM m05_all_windows WHERE metric='A03' AND dimension_kind='total'").createOrReplaceTempView('m05_document_totals')
        baseline, bursts = self._baselines_and_bursts(*(DENSE_LABELS if output_contract == DENSE else SPARSE_LABELS))
        current = all_windows.join(self.spark.table('m05_requests').filter('current').select('window_end','width_minutes'), ['window_end','width_minutes'])
        result = dict(windows=current, baselines=baseline, bursts=bursts)
        return {name: frame.withColumn('generation_id', F.lit(generation)).select(*[field.name for field in self.spark.createDataFrame([], SCHEMAS[name]).schema]) for name,frame in result.items()}

    def _qualify(self, raw, frames, quality_policy):
        """Attach per-population coverage and quality (m05-v1 or m05-v2) to raw window rows.

        Shared by compute() and the replay assembler; requires the m05_requests, m05_coverage and m05_<dataset>
        views compute() registers.
        """
        from pyspark.sql import functions as F
        raw.createOrReplaceTempView('m05_raw')
        all_windows = self.spark.sql('''SELECT r.* EXCEPT(missing_sources,source_complete,quality_complete),
          c.missing_sources,c.source_complete,c.quality_complete FROM m05_raw r JOIN m05_coverage c
          ON r.window_end=c.window_end AND r.width_minutes=c.width_minutes AND c.dataset=
          CASE r.population WHEN 'events_feed_union_v1' THEN 'events' WHEN 'web_documents_v1' THEN 'gkg' ELSE 'mentions' END''')
        if quality_policy == 'm05-v1':
            # Any excluded source rows are disclosed conservatively, even when their timestamp is unavailable.
            degraded = {name: frames[name].filter("status<>'VALID'").limit(1).count() > 0 for name in ('events','mentions','gkg')}
            quarantine = frames['quarantine'].limit(1).count() > 0
            bad_populations = [population for dataset,population in (('events','events_feed_union_v1'),('mentions','web_mentions_v1'),('gkg','web_documents_v1')) if degraded[dataset] or quarantine or dataset=='mentions' and degraded['events']]
            all_windows = all_windows.withColumn('quality_complete', F.col('quality_complete') & ~F.col('population').isin(bad_populations))
        else:
            # m05-v2 (b): canonical DISPUTED rows by observation quarter, per dataset.
            # (c): VALID collection-1 mentions referencing a DISPUTED event (the rows the
            # A04 NOT EXISTS exclusion removes), attributed to the mention's quarter.
            # A DISPUTED row without an observation time cannot be placed: degrade the dataset everywhere.
            self.spark.sql('''SELECT 'events' dataset,observed_at FROM m05_events WHERE status='DISPUTED' UNION ALL
              SELECT 'mentions',observed_at FROM m05_mentions WHERE status='DISPUTED' UNION ALL
              SELECT 'gkg',observed_at FROM m05_gkg WHERE status='DISPUTED' UNION ALL
              SELECT 'mentions',m.observed_at FROM m05_mentions m LEFT SEMI JOIN
                (SELECT event_id FROM m05_events WHERE status='DISPUTED') d ON m.event_id=d.event_id
              WHERE m.collection_id=1 AND m.status='VALID' ''').createOrReplaceTempView('m05_degraded_rows')
            self.spark.sql('''SELECT DISTINCT r.window_end,r.width_minutes,d.dataset FROM m05_requests r
              JOIN m05_degraded_rows d ON d.observed_at IS NULL OR (d.observed_at < r.window_end AND
              d.observed_at >= r.window_end - make_interval(0,0,0,0,0,r.width_minutes,0))''').createOrReplaceTempView('m05_degraded_windows')
            all_windows.createOrReplaceTempView('m05_attributed')
            all_windows = self.spark.sql('''SELECT a.* EXCEPT(quality_complete),
              a.quality_complete AND d.dataset IS NULL quality_complete FROM m05_attributed a
              LEFT JOIN m05_degraded_windows d ON d.window_end=a.window_end AND d.width_minutes=a.width_minutes
              AND d.dataset=CASE a.population WHEN 'events_feed_union_v1' THEN 'events'
                WHEN 'web_documents_v1' THEN 'gkg' ELSE 'mentions' END''')
        return all_windows

    def _baselines_and_bursts(self, labels, label_join):
        """Existing baseline/burst SQL over a label set; requires the views compute() registered."""
        # Include genuine zeros for absent labels only in eligible N>0 historical windows.
        baseline = self.spark.sql(BASELINE_SQL.replace('{labels}', labels).replace('{label_join}', label_join))
        baseline = baseline.localCheckpoint(eager=True)
        baseline.createOrReplaceTempView('m05_baselines')
        return baseline, self.spark.sql(BURST_SQL)

    def densify(self, sparse, generation):
        """Test/reconciliation densifier (window computation §7.4.5).

        Call directly after compute(..., output_contract='m05-v3') in the same session. Omitted rows
        are regenerated with the same SQL over the dense label set and unioned with the sparse rows.
        """
        from pyspark.sql import functions as F
        dense = self.spark.sql(f"SELECT r.window_end,r.width_minutes,l.dimension_kind,l.dimension FROM m05_requests r "
                               f"CROSS JOIN ({DENSE_LABELS[0]}) l WHERE r.current").alias('l')
        present = sparse['baselines'].alias('s')
        same = [F.col('l.' + k).eqNullSafe(F.col('s.' + k)) for k in ('window_end', 'width_minutes', 'dimension_kind', 'dimension')]
        dense.join(present, same[0] & same[1] & same[2] & same[3], 'left_anti').createOrReplaceTempView('m05_missing_labels')
        baseline, bursts = self._baselines_and_bursts('SELECT * FROM m05_missing_labels', SPARSE_LABELS[1])
        result = dict(sparse)
        for name, frame in (('baselines', baseline), ('bursts', bursts)):
            names = [field.name for field in sparse[name].schema]
            result[name] = sparse[name].unionByName(frame.withColumn('generation_id', F.lit(generation)).select(*names))
        return result

    def run(self, ends, as_of, silver_head=None, fault=lambda stage: None, *, selection_id=None, repair=None, owner=None, claim=None,
            quality_policy=POLICY, output_contract=DENSE):
        quality_policy = quality_policy_value(quality_policy)
        output_contract = output_contract_value(output_contract)
        ends = sorted(set(aligned(end) for end in ends))
        as_of = utc(as_of)
        if not ends or max(ends)>as_of:
            raise ValueError('Supply window ends at or before the explicit as-of clock')
        silver_head = silver_head or self.settings.namespace
        if any(row.get('requires_rebuild') for row in self.control.rows('dirty')):
            raise RuntimeError('Source resolution requires an approved isolated Silver rebuild/activation before Gold repair')
        if repair:
            work=self.control.get('repairs',repair['id'])
            if not work or work['revision']!=repair['revision']:
                raise ValueError('Repair plan invalidated before computation; retry the pending revision')
            if work.get('completed_revision')==repair['revision']:
                return self.control.get('operations',work['generation_id'])
        with canonical(self.control, owner):
            if any(r['state'] not in FINISHED and r.get('kind')!='gold-generation' for r in self.control.rows('operations')):
                raise RuntimeError('Reconcile unfinished Silver operations before Gold')
            head,frames = Silver(self.settings,self.bronze,self.spark).read_head(silver_head)
            batch = self.control.get('operations',head['operation_id'])['batch_id']
            frozen = self.control.get('batches',batch)
            versions = set(frozen['bound']['versions']) | set(head.get('source_versions', []))
            # Accumulated observations can reference earlier batches; never certify sources outside pinned input.
            versions.update(r.file_version_id for r in frames['observations'].select('file_version_id').distinct().toLocalIterator())
            complete_versions = (set(head['complete_source_versions']) if head.get('input_kind')=='stream' else versions)
            # Freeze coverage and its independent revisions from one writer-fenced view.
            with repairs.fence(self.control, versions, selection_id, repair):
                sources = self.control.rows('sources')
                all_ends = sorted({end-timedelta(days=k) for end in ends for k in range(29)})
                coverage = coverage_rows(all_ends,as_of,sources,complete_versions)
                if selection_id:
                    from storage.coverage import Coverage
                    snapshot = Coverage(self.control).snapshot(selection_id)
                    slots = {(r['source']['dataset'],r['source']['feed'],r['source']['slot']):r for r in snapshot['slots']}
                    coverage = []
                    for end in all_ends:
                        for width in WIDTHS:
                            for dataset in ('events','mentions','gkg'):
                                missing, quality = 0, True
                                for offset in range(width//15):
                                    stamp=(end-timedelta(minutes=width)+timedelta(minutes=15*offset)).strftime('%Y%m%d%H%M%S')
                                    for feed in ('main','translingual'):
                                        row=slots.get((dataset,feed,stamp))
                                        binding=row.get('binding') if row else None
                                        present=bool(binding and row['acquisition'] in ('REGISTERED','EMPTY') and
                                                     binding['source_version'] in complete_versions and utc(binding['registered_at'])<=as_of)
                                        missing+=int(not present)
                                        quality &= bool(not row or row['quality_complete'])
                                coverage.append((end,width,dataset,missing,missing==0,quality))
                revision_bindings = repairs.bindings(self.control, silver_head, versions, selection_id)
                if quality_policy == 'm05-v1':
                    if any(head.get('parser_rejections',{}).values()):
                        # Match the bounded path's conservative global quarantine quality policy.
                        coverage=[(e,w,d,m,s,False) for e,w,d,m,s,q in coverage]
                else:
                    # m05-v2 (a): parser rejects and quarantined rows degrade only windows containing their slot.
                    rejected={(v,None) for v,n in head.get('parser_rejections',{}).items() if n}
                    rejected.update((r.file_version_id,r.dataset) for r in
                                    frames['quarantine'].select('file_version_id','dataset').distinct().toLocalIterator())
                    coverage=attribute_slot_quality(coverage,rejected_slots(sources,rejected))
            # The legacy plan is unchanged; only the opt-in policy alters the policy value (and identity).
            plan = {'policy': quality_policy, 'silver_head': silver_head, 'silver_input': head,
                    'ends': [e.isoformat() for e in ends], 'as_of': as_of.isoformat(),
                    'namespace': self.namespace, 'artifact_digest': artifact()[1],
                    'selection_id':selection_id, 'source_versions':sorted(versions),
                    'revision_bindings':revision_bindings, 'repair':repair,
                    'coverage': [[e.isoformat(),w,d,m,s,q] for e,w,d,m,s,q in coverage]}
            if output_contract != DENSE:
                # Absent for the legacy dense contract, so its plan and generation identity are unchanged.
                plan['output_contract'] = output_contract
            plan['dependencies']={'current_ends':plan['ends'],
                 'training_ends':sorted({(end-timedelta(days=k)).isoformat() for end in ends for k in range(1,29)}),
                 'corrects_generations':repairs.dependency_inventory(self.control,self.namespace)['generations'] if repair else []}
            if claim is not None:
                from processing.streaming.control import validate_claim
                if claim['ends']!=plan['ends'] or claim['as_of']!=plan['as_of'] or claim['silver_head']!=silver_head:
                    raise ValueError('M06 claim scope/clock differs from Gold plan')
                validate_claim(self.control,claim,head)
                # PostgreSQL JSONB reorders object keys. Bind the same canonical
                # representation on first execution and receipt recovery.
                plan['claim']=json.loads(serialize(claim))
            generation = identity('gold-generation-v1',plan)
            if any(r['state'] not in FINISHED and r['id']!=generation for r in self.control.rows('operations')):
                raise RuntimeError('Reconcile unfinished canonical generation before starting another')
            record = self.control.get('operations',generation)
            if record and record['state']=='COMPLETE':
                return record
            previous = self.control.get('heads',self.head_key)
            record = record or {'id':generation,'kind':'gold-generation','state':'PENDING',
                                'generation_state':'PLANNED','plan':plan,'receipts':{},'created_at':now(),
                                'expected_previous':previous}
            if record['plan']!=plan:
                raise ValueError('Generation input changed')
            self.control.put('operations',generation,record)
            outputs = (self.compute(frames,ends,as_of,generation,coverage)
                       if (quality_policy, output_contract) == (POLICY, DENSE)
                       else self.compute(frames,ends,as_of,generation,coverage,quality_policy,output_contract))
            self.spark.sql('CREATE NAMESPACE IF NOT EXISTS '+self.prefix)
            inventory={}
            for name,frame in outputs.items():
                frame=frame.persist()
                try:
                    keys=['generation_id','window_end','width_minutes','dimension_kind','dimension']
                    if name=='windows':keys.append('metric')
                    if frame.groupBy(*keys).count().filter('count>1').limit(1).count():
                        raise RuntimeError('Duplicate Gold dimensional keys')
                    count,digest=logical_digest(frame)
                    table=self.prefix+'.'+name
                    self.spark.sql(f'CREATE TABLE IF NOT EXISTS {table} ({SCHEMAS[name]}) USING iceberg PARTITIONED BY (days(window_end))')
                    found=committed_step(self.spark,table,generation,name,generation)
                    if not found:
                        existing=self.spark.table(table)
                        existing=existing.filter(existing.generation_id==generation)
                        if existing.limit(1).count():
                            raise RuntimeError('Unreceipted Gold rows; reconcile commit history before retry')
                        if count:
                            frame.createOrReplaceTempView('m05_output')
                            execute(self.spark,f'INSERT INTO {table} SELECT * FROM m05_output',generation,name,generation)
                            found=committed_step(self.spark,table,generation,name,generation)
                            if not found:
                                raise RuntimeError('Gold commit outcome unknown; inspect snapshot metadata')
                        else:
                            found=table_identity(self.spark,table)
                    persisted=(self.spark.read.format('iceberg').option('versionAsOf',found['snapshot_id']).load(table)
                               if found['snapshot_id'] is not None else self.spark.table(table))
                    actual=persisted.filter(persisted.generation_id==generation)
                    if logical_digest(actual)!=(count,digest):
                        raise RuntimeError('Gold receipt/content mismatch')
                    inventory[name]={**found,'table_identifier':table,'row_count':count,'content_hash':digest,
                                     'empty_result':count==0,'generation_filter':generation}
                    record['receipts'][name]=inventory[name]
                    record['generation_state']='STAGED'
                    self.control.put('operations',generation,record)
                    fault(name)
                finally:
                    frame.unpersist()
            exclusions={}
            for name in ('events','mentions','gkg'):
                exclusions[name]={'status_counts':{r.status:r['count'] for r in frames[name].groupBy('status').count().toLocalIterator()}}
                if name!='events':
                    exclusions[name]['web_observations_without_source_name']=missing_source_names(frames[name])
            exclusions['quarantined_rows']=frames['quarantine'].count()
            manifest={'manifest_schema_version':'gdelt-gold-v1','generation_id':generation,
                      'created_at_utc':record['created_at'],'plan':plan,'required_outputs':list(OUTPUTS),
                      'outputs':inventory,'expected_previous':record['expected_previous'],'pinned_input_quality':exclusions,
                      'hash_policy_version':'sorted-row-sha256-v1','baseline_policy':{'days':28,'minimum_support':7,'epsilon':.0001,'sigma_floor':.0001,'minimum_count':10,'minimum_excess':5}}
            raw=serialize(manifest)
            ref={'uri':self.settings.warehouse.rstrip('/')+'/gold-manifests/'+generation+'.json','sha256':sha256(raw)}
            self.objects.create(ref['uri'],raw,ref['sha256'],len(raw))
            verify_manifest(self.objects.read(ref['uri']),ref['sha256'],'gdelt-gold-v1')
            record.update(generation_state='VALIDATED',manifest_ref=ref)
            self.control.put('operations',generation,record)
            fault('manifest')
            with repairs.fence(self.control, versions, selection_id, repair), self.control.transaction():
                stale = (self.control.get('heads',silver_head)!=head or
                         self.control.get('heads',self.head_key)!=record['expected_previous'] or
                         repairs.pending(self.control, plan, repair))
                if claim is not None:
                    from processing.streaming.control import validate_claim
                    validate_claim(self.control,claim,head)
                if stale:
                    # Every write is already verified. This is a definite rejection, not an unknown commit.
                    record.update(state='COMPLETE',generation_state='REJECTED',rejection_reason='STALE_REVISIONS',completed_at=now())
                    self.control.put('operations',generation,record)
                    if repair:
                        work=self.control.get('repairs',repair['id'])
                        work.update(state='PENDING',updated_at=now())
                        for attempt in work['attempts']:
                            if attempt['revision']==repair['revision']:
                                attempt.update(state='REJECTED',generation_id=generation)
                        self.control.put('repairs',work['id'],work)
                    return record
                pointer={'id':self.head_key,'kind':'gold-generation','operation_id':generation,
                         'generation_id':generation,'manifest_ref':ref,'counts':{n:v['row_count'] for n,v in inventory.items()},
                         'selection_id':selection_id,'revision_bindings':revision_bindings}
                record.update(state='COMPLETE',generation_state='ACCEPTED',counts=pointer['counts'],completed_at=now())
                self.control.put('operations',generation,record)
                self.control.put('heads',self.head_key,pointer)
                repairs.complete(self.control,repair,generation)
                outstanding=self.control.get('repairs','repair:'+self.head_key)
                if not repair and outstanding and outstanding['state']!='COMPLETE':
                    repairs.invalidate(self.control,'published-scope:'+generation,gold_head=self.head_key)
            fault('accepted')
            return record

    def read(self):
        pointer=self.control.get('heads',self.head_key)
        if not pointer:
            raise ValueError('No accepted Gold generation')
        record=self.control.get('operations',pointer['operation_id'])
        if not record or record.get('generation_state')!='ACCEPTED' or record['state']!='COMPLETE':
            raise RuntimeError('Gold head references incomplete generation')
        ref=pointer['manifest_ref']
        manifest=verify_manifest(self.objects.read(ref['uri']),ref['sha256'],'gdelt-gold-v1')
        if manifest['generation_id']!=pointer['generation_id'] or set(manifest['outputs'])!=set(OUTPUTS):
            raise RuntimeError('Gold manifest identity/inventory mismatch')
        qualification = ('DURABLE_COVERAGE' if manifest['plan'].get('selection_id') else 'SOURCE_ONLY') if manifest['plan'].get('revision_bindings') else 'LEGACY_UNBOUND'
        manifest={**manifest, 'revision_qualification':qualification, 'pending_correction':repairs.pending(self.control,manifest['plan']) or
                  any(r['gold_head']==self.head_key and r['state']!='COMPLETE' for r in self.control.rows('repairs'))}
        frames={}
        for name,receipt in manifest['outputs'].items():
            table=receipt['table_identifier']
            if table_identity(self.spark,table)['table_uuid']!=receipt['table_uuid']:
                raise RuntimeError('Gold table identity changed')
            frame=(self.spark.read.format('iceberg').option('versionAsOf',receipt['snapshot_id']).load(table)
                   if receipt['snapshot_id'] is not None else self.spark.createDataFrame([],SCHEMAS[name]))
            frames[name]=frame.filter(frame.generation_id==pointer['generation_id'])
        return manifest,frames
