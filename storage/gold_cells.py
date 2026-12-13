"""Exact per-quarter occurrences, gaps and cells (window computation §3–§4; ADR-008 A9).

Spark functions over canonical Silver frames. Counted rows use the Gold oracle's own predicates
(storage.gold COUNTED_*, DOC, LABEL_KINDS), so filters are defined once. No endpoint assembly,
publication or streaming here (M5/M6); ``window_counts`` and ``window_evidence`` exist to verify
cells against the full count(DISTINCT) oracle.

Counting identity is (family, kind, label, item). ``source_name`` is provenance only and appears
solely in ``evidence``.
"""
from datetime import timedelta

from storage.gold import COUNTED_EVENT, COUNTED_GKG, COUNTED_MENTION, DOC, LABEL_KINDS, WIDTHS, affected_ends

LOOKBACK = 95                       # quarters searched for the previous occurrence (§4.1)
QUARTER = timedelta(minutes=15)
BASELINE_DAYS = 28
# family -> (Gold metric, dimension_kind, fixed dimension or None when the label is the dimension)
FAMILIES = {'gkg_total': ('A03', 'total', 'ALL'), 'gkg_label': ('A03', None, None),
            'mention_pair': ('A04', 'pairs', 'ALL'), 'mention_doc': ('A04', 'documents', 'ALL'),
            'mention_event': ('A04', 'event', None)}
OCC_SCHEMA = ('q', 'family', 'kind', 'label', 'item')
KEY = OCC_SCHEMA[1:]
EVENT_KINDS = (('country', 'action_country'), ('root', 'event_root_code'),
               ('base', 'event_base_code'), ('action', 'event_code'))


def quarter(alias):
    """floor15(observed_at), exact integer arithmetic on microseconds (also before 1970)."""
    micros = f'unix_micros({alias}.observed_at)'
    return f'timestamp_micros({micros} - pmod({micros}, 900000000))'


def _item(alias, event=False):
    event_id = f'cast({alias}.event_id as bigint)' if event else 'cast(null as bigint)'
    return (f'named_struct(\'event_id\',{event_id},\'collection_id\',cast({alias}.collection_id as bigint),'
            f'\'document_identifier\',{alias}.document_identifier)')


def _register(spark, frames, prefix):
    for name in ('events', 'mentions', 'gkg'):
        frames[name].createOrReplaceTempView(f'{prefix}_{name}')


def occurrences(spark, frames, prefix='cells'):
    """occ: distinct (q, family, kind, label, item) of counted canonical rows (invariant G1)."""
    _register(spark, frames, prefix)
    g, m = f'{prefix}_gkg g', f'{prefix}_mentions m'
    gkg_where = f'WHERE {COUNTED_GKG} AND g.observed_at IS NOT NULL'
    mention_where = (f"WHERE {COUNTED_MENTION.replace('{events}', prefix + '_events')} "
                     f'AND m.observed_at IS NOT NULL')
    parts = [f"SELECT {quarter('g')} q,'gkg_total' family,'total' kind,'ALL' label,{_item('g')} item FROM {g} {gkg_where}"]
    for kind, column in LABEL_KINDS:
        parts.append(f"SELECT {quarter('g')},'gkg_label','{kind}',explode(g.{column}),{_item('g')} FROM {g} {gkg_where}")
    parts += [f"SELECT {quarter('m')},'mention_pair','pairs','ALL',{_item('m', True)} FROM {m} {mention_where}",
              f"SELECT {quarter('m')},'mention_doc','documents','ALL',{_item('m')} FROM {m} {mention_where}",
              f"SELECT {quarter('m')},'mention_event','event',cast(m.event_id as string),{_item('m')} FROM {m} {mention_where}"]
    return spark.sql(' UNION ALL '.join(parts)).distinct()


def evidence(spark, frames, prefix='cells'):
    """Drill-down provenance per quarter for gkg_label and mention_event (window computation §6)."""
    _register(spark, frames, prefix)
    gkg_where = f'WHERE {COUNTED_GKG} AND g.observed_at IS NOT NULL'
    parts = [f"SELECT {quarter('g')} q,'gkg_label' family,'{kind}' kind,explode(g.{column}) label,"
             f'cast(g.collection_id as bigint) collection_id,g.document_identifier,g.source_name '
             f'FROM {prefix}_gkg g {gkg_where}' for kind, column in LABEL_KINDS]
    parts.append(f"SELECT {quarter('m')},'mention_event','event',cast(m.event_id as string),"
                 f'cast(m.collection_id as bigint),m.document_identifier,m.source_name FROM {prefix}_mentions m '
                 f"WHERE {COUNTED_MENTION.replace('{events}', prefix + '_events')} AND m.observed_at IS NOT NULL")
    return spark.sql(' UNION ALL '.join(parts)).distinct()


EVIDENCE_COLUMNS = ('q', 'family', 'kind', 'label', 'collection_id', 'document_identifier', 'source_name')
QREV_POLICY = 'gold-evidence-qrev-v1'


def qrev_value(q, count, sums):
    """Content-addressed quarter revision of one quarter's evidence rows (window computation §3 ``qrev``).

    SHA-256 over the policy, the quarter (UTC microseconds) and the multiset-sha256-sum-v2 lanes of the quarter's
    evidence rows. Deterministic and retry-safe: a rebuild with identical evidence keeps its qrev; any change of
    the quarter's rows gives a new one. An empty quarter has a defined qrev (count 0)."""
    import hashlib
    from datetime import timezone
    q = q if q.tzinfo else q.replace(tzinfo=timezone.utc)
    micros = round(q.timestamp() * 1_000_000)
    text = f'{QREV_POLICY}\n{micros}\n{int(count)}\n' + ''.join(f'{int(s)}\n' for s in sums)
    return hashlib.sha256(text.encode('ascii')).hexdigest()


def quarter_revisions(rows, quarters=()):
    """{q: qrev} for the evidence ``rows`` (columns EVIDENCE_COLUMNS), plus empty quarters listed in ``quarters``."""
    from pyspark.sql import functions as F
    from storage.gold import MULTISET_LANES, _require_utc, multiset_lane_columns
    _require_utc(rows.sparkSession)
    lanes = multiset_lane_columns(list(EVIDENCE_COLUMNS))
    per = (rows.select('q', *[lane.alias(f'l{j}') for j, lane in enumerate(lanes)])
           .groupBy('q').agg(F.count(F.lit(1)).alias('n'), *[F.sum(f'l{j}').alias(f's{j}') for j in range(MULTISET_LANES)]))
    result = {_utc(r['q']): qrev_value(_utc(r['q']), r['n'], [r[f's{j}'] for j in range(MULTISET_LANES)]) for r in per.collect()}
    for q in quarters:
        result.setdefault(_utc(q), qrev_value(_utc(q), 0, [0] * MULTISET_LANES))
    return result


def with_qrev(spark, rows, revisions):
    """Attach ``qrev`` to evidence rows from a {q: qrev} map (broadcast join on q)."""
    from pyspark.sql import functions as F
    table = spark.createDataFrame(sorted(revisions.items()), 'q TIMESTAMP, qrev STRING')
    return rows.join(F.broadcast(table), 'q').select('q', 'qrev', *EVIDENCE_COLUMNS[1:])


def coordinates(spark, frames, prefix='cells'):
    """Per-quarter A05 coordinate cells (q, dimension = event id, latitude, longitude) of counted events.

    Exactly the rows the endpoint assembler previously read from canonical events (one canonical row per event_id,
    so one row per event); stored as its own grain, separate from the additive event count cells."""
    from storage.gold import COUNTED_EVENT
    _register(spark, frames, prefix)
    return spark.sql(f'''SELECT {quarter('e')} q, cast(e.event_id as string) dimension, e.action_latitude, e.action_longitude
          FROM {prefix}_events e WHERE {COUNTED_EVENT} AND e.observed_at IS NOT NULL
          AND e.action_latitude IS NOT NULL AND e.action_longitude IS NOT NULL''')


def cells_events(spark, frames, prefix='cells'):
    """Additive event cells (q, kind, dimension, n): one canonical row per event_id (business key)."""
    _register(spark, frames, prefix)
    rows = f"(SELECT *, {quarter('e')} q FROM {prefix}_events e WHERE {COUNTED_EVENT} AND e.observed_at IS NOT NULL)"
    parts = [f"SELECT q,'total' kind,'ALL' dimension,count(DISTINCT event_id) n FROM {rows} GROUP BY q"]
    for kind, column in EVENT_KINDS:
        parts.append(f"SELECT q,'{kind}',coalesce({column},'UNKNOWN'),count(DISTINCT event_id) FROM {rows} "
                     f'GROUP BY q,coalesce({column},\'UNKNOWN\')')
    parts.append(f"SELECT q,'coordinate_coverage','ALL',count(event_id) FROM {rows} "
                 'WHERE action_latitude IS NOT NULL AND action_longitude IS NOT NULL GROUP BY q')
    return spark.sql(' UNION ALL '.join(parts))


def gaps(occ, targets=None):
    """Gap per occurrence (§4.1) for quarters in ``targets`` (a list of datetimes; None = all).

    ``occ`` must contain the LOOKBACK quarters preceding every target. For targets it is
    restricted to that range and prefiltered to the keys occurring in the target quarters, so only
    those items' histories are sorted (§4.4 step 3).
    """
    from pyspark.sql import Window, functions as F
    if targets is not None:
        targets = sorted(set(targets))
        if not targets:
            return occ.limit(0).withColumn('gap', F.lit(0).cast('int'))
        occ = occ.filter((F.col('q') >= F.lit(targets[0] - LOOKBACK * QUARTER)) & (F.col('q') <= F.lit(targets[-1])))
        keys = occ.filter(F.col('q').isin(targets)).select(*KEY).distinct()
        occ = occ.join(keys, _same(occ, keys), 'left_semi')
    previous = F.lag('q').over(Window.partitionBy('family', 'kind', 'label', 'item').orderBy('q'))
    distance = ((F.unix_seconds('q') - F.unix_seconds(previous)) / 900).cast('int')
    result = occ.withColumn('gap', F.when(previous.isNotNull() & (distance <= LOOKBACK), distance).otherwise(F.lit(0)))
    if targets is not None:
        result = result.filter(F.col('q').isin(targets))
    return result


def cells_distinct(gapped):
    """(q, family, kind, label, gap) -> n; recomputed, never incremented."""
    from pyspark.sql import functions as F
    return gapped.groupBy('q', 'family', 'kind', 'label', 'gap').agg(F.count(F.lit(1)).alias('n'))


def requests(spark, ends, widths=WIDTHS):
    return spark.createDataFrame([(e, w) for e in ends for w in widths], 'window_end TIMESTAMP, width_minutes INT')


def window_counts(cells, requested):
    """§4.2: count(E,w) = sum over q_i of cells with gap = 0 or gap > i. Positive counts only."""
    from pyspark.sql import functions as F
    start = F.col('window_end') - F.make_interval(F.lit(0), F.lit(0), F.lit(0), F.lit(0), F.lit(0), F.col('width_minutes'), F.lit(0))
    joined = requested.join(cells, (cells.q >= start) & (cells.q < requested.window_end))
    index = ((F.unix_seconds('q') - F.unix_seconds(start)) / 900).cast('int')
    return (joined.filter((F.col('gap') == 0) | (F.col('gap') > index))
            .groupBy('window_end', 'width_minutes', 'family', 'kind', 'label').agg(F.sum('n').alias('count')))


def window_event_counts(cells, requested):
    """Additive event metrics: per-window sums of per-quarter cells."""
    from pyspark.sql import functions as F
    start = F.col('window_end') - F.make_interval(F.lit(0), F.lit(0), F.lit(0), F.lit(0), F.lit(0), F.col('width_minutes'), F.lit(0))
    return (requested.join(cells, (cells.q >= start) & (cells.q < requested.window_end))
            .groupBy('window_end', 'width_minutes', 'kind', 'dimension').agg(F.sum('n').alias('count')))


def window_evidence(rows, requested):
    """Drill-down reconstruction: the oracle's sort_array(collect_set(...)) arrays over Q(E, w)."""
    from pyspark.sql import functions as F
    start = F.col('window_end') - F.make_interval(F.lit(0), F.lit(0), F.lit(0), F.lit(0), F.lit(0), F.col('width_minutes'), F.lit(0))
    return (requested.join(rows, (rows.q >= start) & (rows.q < requested.window_end))
            .groupBy('window_end', 'width_minutes', 'family', 'kind', 'label')
            .agg(F.sort_array(F.collect_set('source_name')).alias('sources'),
                 F.sort_array(F.collect_set('document_identifier')).alias('evidence'),
                 F.countDistinct(F.struct('collection_id', 'document_identifier')).alias('documents')))


def _same(left, right):
    """Null-safe equality on the counting key (labels may be null, as in the oracle)."""
    condition = None
    for k in KEY:
        term = left[k].eqNullSafe(right[k])
        condition = term if condition is None else condition & term
    return condition


def successors(occ, changed, quarters):
    """Next occurrence (within LOOKBACK) after each changed occurrence; ``changed`` is small."""
    from pyspark.sql import functions as F
    occ = occ.filter((F.col('q') > F.lit(quarters[0])) & (F.col('q') <= F.lit(quarters[-1] + LOOKBACK * QUARTER)))
    a, b = F.broadcast(changed.alias('d')), occ.alias('o')
    cond = None
    for k in KEY:
        term = F.col('d.' + k).eqNullSafe(F.col('o.' + k))
        cond = term if cond is None else cond & term
    cond = cond & (F.col('o.q') > F.col('d.q')) & (F.col('o.q') <= F.col('d.q') + F.expr(f'INTERVAL {LOOKBACK * 15} MINUTES'))
    return (a.join(b, cond).groupBy(*[F.col('d.' + k) for k in OCC_SCHEMA])
            .agg(F.min('o.q').alias('successor')).select('successor').distinct())


def maintain(cells, old_occ, new_occ, changed_quarters):
    """§4.4 steps 2–3 for changed quarters Q*: returns (new cells, S = Q* ∪ successors).

    ``old_occ``/``new_occ`` are occ before/after rebuilding Q* (identical elsewhere). D is the
    symmetric difference inside Q*. For an added or removed occurrence of an item at q*, the only
    gap that changes outside Q* is the item's first occurrence after q* in the new state (an
    occurrence removed elsewhere lies in Q* itself), so successors are searched in ``new_occ``.
    """
    from pyspark.sql import functions as F
    changed_quarters = sorted(set(changed_quarters))
    if not changed_quarters:
        return cells, []
    scope = lambda frame: frame.filter(F.col('q').isin(changed_quarters)).select(*OCC_SCHEMA)
    delta = scope(old_occ).exceptAll(scope(new_occ)).unionByName(scope(new_occ).exceptAll(scope(old_occ))).distinct()
    later = sorted({r.successor for r in successors(new_occ, delta, changed_quarters).collect()})
    affected = sorted(set(changed_quarters) | {_utc(v) for v in later})
    rebuilt = cells_distinct(gaps(new_occ, affected))
    kept = cells.filter(~F.col('q').isin(affected))
    return kept.unionByName(rebuilt.select(*cells.columns)), affected


def affected_endpoints(quarters, clock):
    """§4.4 step 4: per width, ends whose window contains a quarter in S, plus baseline dependents."""
    clock = _utc(clock)
    result = {}
    for width in WIDTHS:
        ends = set(affected_ends([_utc(q) for q in quarters], width))
        ends |= {e + timedelta(days=d) for e in ends for d in range(1, BASELINE_DAYS + 1)}
        result[width] = sorted(e for e in ends if e <= clock)
    return result


def _utc(value):
    from datetime import timezone
    # PySpark collects TIMESTAMP as naive local time.
    return value.astimezone(timezone.utc) if value.tzinfo is None else value
