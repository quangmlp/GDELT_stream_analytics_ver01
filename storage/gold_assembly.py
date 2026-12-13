"""Endpoint assembly from gap cells: Gold windows, baselines and bursts for requested ends (B′ M1).

Window computation §4–§7, ADR-008 A9 (exact distinct through gaps), A10 (sparse ``m05-v3``), A11 (quality
``m05-v1``/``m05-v2``), A12 (all three widths per end) and A14 (document arrays served by reference).

Input:
- ``frames``: canonical Silver ``events``, ``mentions``, ``gkg`` and ``quarantine`` DataFrames;
- ``ends``: current window ends (UTC datetimes); 28 training days per end are assembled for baselines;
- ``coverage``: ``(window_end, width_minutes, dataset, missing_sources, source_complete, quality_complete)`` rows
  for every current and training end, as ``storage.gold.coverage_rows`` (plus, for ``m05-v2``, rule (a) through
  ``attribute_slot_quality``) produce them;
- ``quality_policy``: ``'m05-v1'`` or ``'m05-v2'``;
- ``store(name, frame) -> frame``: materializes an intermediate and returns a re-readable frame (see
  ``parquet_store``).

Output: ``{'windows', 'baselines', 'bursts'}`` DataFrames in the ``storage.gold.SCHEMAS_V3`` layout and ``m05-v3``
semantics (ADR-008 A14). They equal ``Gold.compute(..., quality_policy, 'm05-v3')`` row for row on every column the
oracle shares; the oracle's ``sources``/``evidence`` arrays are not persisted. A03 label and A04 event drill-down is
``evidence_table`` (§6, with ``qrev``); every other oracle array is empty, except A05 coordinate evidence, which
equals the row's dimension (the event id).

Shared with the reference oracle (``storage.gold``), imported read-only: the counted-row predicates (through
``storage.gold_cells``), coverage/quality attachment (``Gold._qualify``), ``BURST_SQL``, ``SPARSE_LABELS``,
``SCHEMAS_V3`` and ``WIDTHS``. These implement ADR-007's "identical rule in every Gold path". They are verified
independently of this module: the oracle's own tests, R1 (the oracle's ``m05-v2`` against the served-row
prediction) and R3.
Independent of the oracle: counting (cells plus gap filter), window assembly, raw window rows and the
baseline SQL. The differential comparison against ``Gold.compute`` covers these parts.

No persistence, publication or streaming here. Results are returned lazily, apart from ``store`` calls.
"""
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

from storage.gold import BURST_SQL, SCHEMAS_V3, WIDTHS, Gold, quality_policy_value
from storage import gold_cells as cells

EMPTY = 'cast(array() as array<string>)'
# Rows whose arrays are served by reference (evidence table) in m05-v3.
BY_REFERENCE = "(metric='A03' AND dimension_kind<>'total') OR (metric='A04' AND dimension_kind='event')"


def parquet_store(spark, directory):
    """store(name, frame): overwrite ``directory/name`` as Parquet and read it back."""
    base = Path(directory)

    def store(name, frame):
        frame.write.mode('overwrite').parquet(str(base / name))
        return spark.read.parquet(str(base / name))
    return store


def _no_stage(name, action):
    return action()


CADENCES = ('full', 'natural')


def on_cadence(end, width, cadence='full'):
    """Whether window (end, width) is produced: `full` every quarter end for every width; `natural` (ADR-012) a width's
    windows only at multiples of the width (15m every quarter, 1h at :00, 24h at 00:00 UTC)."""
    if cadence not in CADENCES:
        raise ValueError('cadence must be full or natural')
    return cadence == 'full' or int(end.timestamp()) % (width * 60) == 0


def cadence_filter(frame, cadence='full'):
    """Rows of a (window_end, width_minutes) frame that are on the cadence (the same rule as `on_cadence`)."""
    from pyspark.sql import functions as F
    if cadence == 'full':
        return frame
    if cadence != 'natural':
        raise ValueError('cadence must be full or natural')
    return frame.filter(F.pmod(F.unix_seconds('window_end'), F.col('width_minutes') * 60) == 0)


def register_inputs(spark, frames, ends, coverage, cadence='full'):
    """Views shared with the oracle's SQL: m05_requests (current + 28 training days), m05_coverage, m05_<dataset>.

    Requests and coverage come from Python lists and carry no size statistics, so they are broadcast (a plan
    hint: same rows and joins). `natural` cadence keeps only on-cadence (end, width) requests; a training end is
    the current end minus whole days, so it is on the cadence of its current end and every natural window and
    baseline equals its full-cadence value.
    """
    from pyspark.sql import functions as F
    all_ends = sorted({end - timedelta(days=k) for end in ends for k in range(29)})
    requests = [(end, width, end in ends) for end in all_ends for width in WIDTHS if on_cadence(end, width, cadence)]
    F.broadcast(spark.createDataFrame(requests, 'window_end TIMESTAMP, width_minutes INT, current BOOLEAN')).createOrReplaceTempView('m05_requests')
    F.broadcast(spark.createDataFrame(coverage, 'window_end TIMESTAMP, width_minutes INT, dataset STRING, missing_sources LONG, '
                                      'source_complete BOOLEAN, quality_complete BOOLEAN')).createOrReplaceTempView('m05_coverage')
    for name in ('events', 'mentions', 'gkg'):
        frames[name].createOrReplaceTempView('m05_' + name)


def request_quarters(spark):
    """(window_end, width_minutes, i, q) for every requested window and each of its w/15 quarters (q ascending)."""
    return spark.sql('''SELECT window_end, width_minutes, i, q FROM (SELECT window_end, width_minutes,
        posexplode(sequence(window_end - make_interval(0,0,0,0,0,width_minutes,0), window_end - INTERVAL 15 MINUTES,
                            INTERVAL 15 MINUTES)) AS (i, q) FROM m05_requests)''')


def build_cells(spark, frames, store, stage=_no_stage):
    """(distinct cells, event cells) from canonical Silver, each stored once (window computation §4)."""
    canonical = {k: frames[k] for k in ('events', 'mentions', 'gkg')}
    occ = cells.occurrences(spark, canonical, 'ga')
    distinct = stage('cells_gaps_distinct', lambda: store('cells', cells.cells_distinct(cells.gaps(occ))))
    events = stage('cells_events', lambda: store('cev', cells.cells_events(spark, canonical, 'ga')))
    return distinct, events


def assemble_counts(spark, distinct, events):
    """Views rc_distinct (exact distinct per window: a cell at quarter index i counts iff gap = 0 or gap > i, §4.2)
    and rc_events (additive event sums per window)."""
    from pyspark.sql import functions as F
    rq = F.broadcast(request_quarters(spark))
    (distinct.join(rq, 'q').filter((F.col('gap') == 0) | (F.col('gap') > F.col('i')))
     .groupBy('window_end', 'width_minutes', 'family', 'kind', 'label').agg(F.sum('n').alias('count'))
     .createOrReplaceTempView('rc_distinct'))
    (events.join(rq, 'q').groupBy('window_end', 'width_minutes', 'kind', 'dimension').agg(F.sum('n').alias('n'))
     .createOrReplaceTempView('rc_events'))


def raw_windows(spark, frames, coords=None):
    """The oracle's unqualified window rows (m05_raw layout), from assembled counts.

    ``coords``: stored per-quarter coordinate cells (``gold_cells.coordinates``); built from canonical events when
    omitted (same rows)."""
    spark.sql('''SELECT r.window_end, r.width_minutes,
          coalesce(e.n,0) E, coalesce(g.count,0) N, coalesce(m.count,0) M, coalesce(a.count,0) A
          FROM m05_requests r
          LEFT JOIN (SELECT * FROM rc_events WHERE kind='total') e USING(window_end,width_minutes)
          LEFT JOIN (SELECT * FROM rc_distinct WHERE family='gkg_total') g USING(window_end,width_minutes)
          LEFT JOIN (SELECT * FROM rc_distinct WHERE family='mention_pair') m USING(window_end,width_minutes)
          LEFT JOIN (SELECT * FROM rc_distinct WHERE family='mention_doc') a USING(window_end,width_minutes)''').createOrReplaceTempView('m05_totals')
    spark.sql("SELECT window_end,width_minutes,dimension,n FROM rc_events WHERE kind='country'").createOrReplaceTempView('m05_countries')
    spark.sql('''SELECT t.window_end,t.width_minutes,t.E,
          coalesce(sum(CASE WHEN c.dimension<>'UNKNOWN' THEN c.n ELSE 0 END),0) K,
          sum(CASE WHEN c.dimension<>'UNKNOWN' THEN cast(c.n as double)*c.n ELSE 0 END) squares
          FROM m05_totals t LEFT JOIN m05_countries c USING(window_end,width_minutes)
          GROUP BY t.window_end,t.width_minutes,t.E''').createOrReplaceTempView('m05_geo')
    # Counted events with coordinates, by quarter: one A05 coordinate row per event per window.
    (coords if coords is not None else cells.coordinates(spark, {k: frames[k] for k in ('events', 'mentions', 'gkg')}, 'gc')
     ).createOrReplaceTempView('ga_coordinates')
    request_quarters(spark).createOrReplaceTempView('ga_rq')
    queries = [
        "SELECT window_end,width_minutes,'A01' metric,'total' dimension_kind,'ALL' dimension,E count,E denominator,cast(null as double) share,cast(null as double) hhi,cast(null as double) coverage,cast(null as double) latitude,cast(null as double) longitude,cast(array() as array<string>) sources,cast(array() as array<string>) evidence,cast(0 as bigint) missing_sources,true source_complete,true quality_complete,'events_feed_union_v1' population FROM m05_totals",
        "SELECT c.window_end,c.width_minutes,'A01','country',c.dimension,c.n,t.E,try_divide(c.n,t.E),null,null,null,null,array(),array(),0,true,true,'events_feed_union_v1' FROM m05_countries c JOIN m05_totals t USING(window_end,width_minutes)",
        "SELECT window_end,width_minutes,'A03','total','ALL',N,N,try_divide(N,N),null,null,null,null,array(),array(),0,true,true,'web_documents_v1' FROM m05_totals",
        f"SELECT d.window_end,d.width_minutes,'A03',d.kind,d.label,d.count,t.N,try_divide(d.count,t.N),null,null,null,null,{EMPTY},{EMPTY},0,true,true,'web_documents_v1' FROM rc_distinct d JOIN m05_totals t USING(window_end,width_minutes) WHERE d.family='gkg_label'",
        "SELECT window_end,width_minutes,'A04','pairs','ALL',M,A,try_divide(M,A),null,null,null,null,array(),array(),0,true,true,'web_mentions_v1' FROM m05_totals",
        "SELECT window_end,width_minutes,'A04','documents','ALL',A,A,try_divide(A,A),null,null,null,null,array(),array(),0,true,true,'web_mentions_v1' FROM m05_totals",
        f"SELECT d.window_end,d.width_minutes,'A04','event',d.label,d.count,t.M,try_divide(d.count,t.M),null,null,null,null,{EMPTY},{EMPTY},0,true,true,'web_mentions_v1' FROM rc_distinct d JOIN m05_totals t USING(window_end,width_minutes) WHERE d.family='mention_event'",
        "SELECT window_end,width_minutes,'A05','concentration','ALL',K,E,try_divide(K,E),try_divide(squares,K*K),try_divide(K,E),null,null,array(),array(),0,true,true,'events_feed_union_v1' FROM m05_geo",
        "SELECT c.window_end,c.width_minutes,'A05','country',c.dimension,c.n,g.K,try_divide(c.n,g.K),null,try_divide(g.K,g.E),null,null,array(),array(),0,true,true,'events_feed_union_v1' FROM m05_countries c JOIN m05_geo g USING(window_end,width_minutes) WHERE c.dimension<>'UNKNOWN'",
        "SELECT t.window_end,t.width_minutes,'A05','coordinate_coverage','ALL',coalesce(c.n,0),t.E,try_divide(coalesce(c.n,0),t.E),null,try_divide(coalesce(c.n,0),t.E),null,null,array(),array(),0,true,true,'events_feed_union_v1' FROM m05_totals t LEFT JOIN (SELECT * FROM rc_events WHERE kind='coordinate_coverage') c USING(window_end,width_minutes)",
        "SELECT r.window_end,r.width_minutes,'A05','coordinate',e.dimension,cast(1 as bigint),g.E,null,null,try_divide(g.K,g.E),e.action_latitude,e.action_longitude,array(),array(e.dimension),0,true,true,'events_feed_union_v1' FROM ga_rq r JOIN ga_coordinates e ON e.q=r.q JOIN m05_geo g ON g.window_end=r.window_end AND g.width_minutes=r.width_minutes",
    ]
    for kind in ('root', 'base', 'action'):
        queries.append(f"SELECT e.window_end,e.width_minutes,'A02','{kind}',e.dimension,e.n,t.E,try_divide(e.n,t.E),null,null,null,null,array(),array(),0,true,true,'events_feed_union_v1' FROM rc_events e JOIN m05_totals t USING(window_end,width_minutes) WHERE e.kind='{kind}'")
    return spark.sql(' UNION ALL '.join(queries))


# Baselines for the sparse label set (m05-v3: labels with a positive current count). Same rows as
# storage.gold.BASELINE_SQL with SPARSE_LABELS, computed once per current label instead of expanding the label set
# twice (qualified on real data, e2e assessment §16; boundary tests in tests/test_replay_baseline_sql.py).
# Equivalence: requests are unique per (window_end, width) and current rows have unique (window_end, width), so the
# reference's requests-labels join over current rows is exactly the distinct current labels. Each label's samples are
# its eligible training totals h (unique per end and width), each LEFT JOINed to its label row d on the same keys. A
# label with no h yields one row with NULL p and training_end, which count/avg/stddev_samp and collect_set ignore.
BASELINE_SQL = """WITH labels AS (
  SELECT DISTINCT w.window_end, w.width_minutes, w.dimension_kind, w.dimension
  FROM m05_all_windows w JOIN m05_requests r ON r.window_end=w.window_end AND r.width_minutes=w.width_minutes
  WHERE r.current AND w.metric='A03' AND w.dimension_kind<>'total' AND w.count>0
), samples AS (
  SELECT l.window_end, l.width_minutes, l.dimension_kind, l.dimension, h.window_end training_end,
  try_divide(coalesce(d.count,0),h.denominator) p
  FROM labels l LEFT JOIN m05_document_totals h
  ON h.width_minutes=l.width_minutes AND h.window_end>=l.window_end-INTERVAL 28 DAYS
  AND h.window_end<=l.window_end-INTERVAL 1 DAY
  AND pmod(unix_timestamp(l.window_end)-unix_timestamp(h.window_end),86400)=0
  AND h.source_complete AND h.quality_complete AND h.denominator>0
  AND h.window_end <= l.window_end - make_interval(0,0,0,0,0,l.width_minutes,0)
  LEFT JOIN m05_all_windows d ON d.window_end=h.window_end AND d.width_minutes=h.width_minutes
  AND d.metric='A03' AND d.dimension_kind=l.dimension_kind AND d.dimension=l.dimension
) SELECT window_end,width_minutes,dimension_kind,dimension,count(p) support,
  avg(p) mean_share,stddev_samp(p) stddev_share,
  window_end - make_interval(0,0,0,0,0,width_minutes,0) training_cutoff,
  sort_array(collect_set(training_end)) training_ends
  FROM samples GROUP BY window_end,width_minutes,dimension_kind,dimension"""


def qualify(spark, raw, frames, quality_policy):
    """Coverage and quality attachment: the oracle's own rule (Gold._qualify), unchanged."""
    return Gold._qualify(SimpleNamespace(spark=spark), raw, frames, quality_policy_value(quality_policy))


def compute(spark, frames, ends, coverage, generation, *, quality_policy, store, stage=_no_stage, cells_frames=None,
            coords=None, cadence='full'):
    """Gold outputs for ``ends`` (m05-v3); see the module docstring for inputs and guarantees.

    ``cells_frames``: optional (distinct, events) cells already built from the same Silver.
    ``coords``: optional stored coordinate cells (``gold_cells.coordinates``) from the same Silver.
    ``stage(name, action)``: optional timing hook around materialization steps.
    ``cadence``: `full` (every width at every end) or `natural` (ADR-012; see `on_cadence`).
    """
    from pyspark.sql import functions as F
    quality_policy = quality_policy_value(quality_policy)
    register_inputs(spark, frames, ends, coverage, cadence)
    distinct, events = cells_frames or build_cells(spark, frames, store, stage)
    assemble_counts(spark, distinct, events)
    raw = raw_windows(spark, frames, coords)
    all_windows = stage('windows_assemble_qualify', lambda: store('all_windows', qualify(spark, raw, frames, quality_policy)))
    all_windows.createOrReplaceTempView('m05_all_windows')
    spark.sql("SELECT * FROM m05_all_windows WHERE metric='A03' AND dimension_kind='total'").createOrReplaceTempView('m05_document_totals')
    baselines = stage('baselines', lambda: spark.sql(BASELINE_SQL).localCheckpoint(eager=True))
    baselines.createOrReplaceTempView('m05_baselines')
    current = all_windows.join(spark.table('m05_requests').filter('current').select('window_end', 'width_minutes'),
                               ['window_end', 'width_minutes'])
    # BURST_SQL joins baselines (current ends only) to m05_all_windows and m05_document_totals on window_end:
    # training rows can never match, so it reads current-end rows only.
    current.createOrReplaceTempView('m05_all_windows')
    current.filter("metric='A03' AND dimension_kind='total'").createOrReplaceTempView('m05_document_totals')
    result = dict(windows=current, baselines=baselines, bursts=spark.sql(BURST_SQL))
    return {name: frame.withColumn('generation_id', F.lit(generation)).select(
        *[f.name for f in spark.createDataFrame([], SCHEMAS_V3[name]).schema]) for name, frame in result.items()}


def evidence_table(spark, frames, store=None, quarters=()):
    """Per-quarter drill-down provenance (§3 ``evidence``: q, qrev, family, kind, label, collection_id,
    document_identifier, source_name) replacing the A03/A04 arrays of window rows.

    ``qrev`` is the content-addressed quarter revision (``gold_cells.qrev_value``). ``store`` materializes the rows
    once before their per-quarter lanes are taken; without it the rows are evaluated twice."""
    rows = cells.evidence(spark, {k: frames[k] for k in ('events', 'mentions', 'gkg')}, 'ge').select(*cells.EVIDENCE_COLUMNS)
    if store is not None:
        rows = store('evidence_rows', rows)
    return cells.with_qrev(spark, rows, cells.quarter_revisions(rows, quarters))
