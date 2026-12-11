"""Bounded A01–A07 over pinned Silver; no streaming scheduler or consumer."""
from datetime import datetime, timedelta, timezone
import hashlib
import json
import math
import re

from storage.control import now, canonical
from storage.manifests import artifact, identity, serialize, sha256, verify_manifest
from storage.objects import Objects
from storage.silver import Silver
from storage.spark import execute, table_identity, committed_step
from storage import repairs

POLICY = 'm05-v1'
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


def logical_digest(frame):
    """Hash sorted SHA-256 logical-row digests; never return large JSON payloads to Python."""
    from pyspark.sql import functions as F
    values = frame.select(F.sha2(F.to_json(F.struct(*[F.col(c) for c in sorted(frame.columns)]),
                                   options={'ignoreNullFields': 'false'}), 256).alias('row')).orderBy('row')
    digest, count = hashlib.sha256(), 0
    for row in values.toLocalIterator():
        digest.update(row.row.encode() + b'\n')
        count += 1
    return count, digest.hexdigest()


class Gold:
    def __init__(self, settings, bronze, spark, namespace='gold'):
        if not re.fullmatch(r'[a-z][a-z0-9_]{0,47}', namespace) or namespace == settings.namespace:
            raise ValueError('Gold requires a valid namespace distinct from Silver')
        self.settings, self.bronze, self.spark = settings, bronze, spark
        self.control, self.namespace = bronze.control, namespace
        self.prefix, self.head_key = 'lake.' + namespace, 'gold:' + namespace
        self.objects = Objects(settings, role='OWNER')

    def compute(self, frames, ends, as_of, generation, coverage):
        """Spark performs filtering, exact distinct and grouping before bounded result hashing."""
        from pyspark.sql import functions as F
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
        self.spark.sql("SELECT * FROM m05_event_rows WHERE status='VALID'").createOrReplaceTempView('m05_e')
        self.spark.sql('''SELECT r.*, m.*, struct(m.collection_id,m.document_identifier) doc
          FROM m05_requests r CROSS JOIN m05_mentions m
          WHERE m.observed_at < r.window_end AND m.observed_at >= r.window_end - make_interval(0,0,0,0,0,r.width_minutes,0)
          AND m.collection_id=1 AND m.status='VALID' AND NOT EXISTS
          (SELECT 1 FROM m05_events e WHERE e.event_id=m.event_id AND e.status='DISPUTED')''').createOrReplaceTempView('m05_m')
        self.spark.sql('''SELECT r.*, g.*, struct(g.collection_id,g.document_identifier) doc
          FROM m05_requests r CROSS JOIN m05_gkg g WHERE g.status='VALID' AND g.collection_id=1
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
        raw.createOrReplaceTempView('m05_raw')
        # Any excluded source rows are disclosed conservatively, even when their timestamp is unavailable.
        degraded = {name: frames[name].filter("status<>'VALID'").limit(1).count() > 0 for name in ('events','mentions','gkg')}
        quarantine = frames['quarantine'].limit(1).count() > 0
        all_windows = self.spark.sql('''SELECT r.* EXCEPT(missing_sources,source_complete,quality_complete),
          c.missing_sources,c.source_complete,c.quality_complete FROM m05_raw r JOIN m05_coverage c
          ON r.window_end=c.window_end AND r.width_minutes=c.width_minutes AND c.dataset=
          CASE r.population WHEN 'events_feed_union_v1' THEN 'events' WHEN 'web_documents_v1' THEN 'gkg' ELSE 'mentions' END''')
        bad_populations = [population for dataset,population in (('events','events_feed_union_v1'),('mentions','web_mentions_v1'),('gkg','web_documents_v1')) if degraded[dataset] or quarantine or dataset=='mentions' and degraded['events']]
        all_windows = all_windows.withColumn('quality_complete', F.col('quality_complete') & ~F.col('population').isin(bad_populations))
        # Truncate the repeated aggregate/self-join plan in this bounded Spark job.
        # This is local batch materialization, not a streaming checkpoint or recovery authority.
        all_windows = all_windows.localCheckpoint(eager=True)
        all_windows.createOrReplaceTempView('m05_all_windows')
        self.spark.sql("SELECT * FROM m05_all_windows WHERE metric='A03' AND dimension_kind='total'").createOrReplaceTempView('m05_document_totals')
        # Include genuine zeros for absent labels only in eligible N>0 historical windows.
        baseline = self.spark.sql('''WITH labels AS (
          SELECT DISTINCT dimension_kind,dimension FROM m05_all_windows WHERE metric='A03' AND dimension_kind<>'total'
        ), samples AS (
          SELECT r.window_end,r.width_minutes,l.dimension_kind,l.dimension,h.window_end training_end,
          try_divide(coalesce(d.count,0),h.denominator) p
          FROM m05_requests r CROSS JOIN labels l JOIN m05_document_totals h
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
          FROM m05_requests r CROSS JOIN labels l LEFT JOIN samples s
          ON s.window_end=r.window_end AND s.width_minutes=r.width_minutes
          AND s.dimension_kind=l.dimension_kind AND s.dimension=l.dimension WHERE r.current
          GROUP BY r.window_end,r.width_minutes,l.dimension_kind,l.dimension''')
        baseline = baseline.localCheckpoint(eager=True)
        baseline.createOrReplaceTempView('m05_baselines')
        bursts = self.spark.sql('''WITH values AS (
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
          OVER(PARTITION BY window_end,width_minutes,dimension_kind ORDER BY score DESC,excess DESC,dimension) as int) END rank FROM scored''')
        current = all_windows.join(self.spark.table('m05_requests').filter('current').select('window_end','width_minutes'), ['window_end','width_minutes'])
        result = dict(windows=current, baselines=baseline, bursts=bursts)
        return {name: frame.withColumn('generation_id', F.lit(generation)).select(*[field.name for field in self.spark.createDataFrame([], SCHEMAS[name]).schema]) for name,frame in result.items()}

    def run(self, ends, as_of, silver_head=None, fault=lambda stage: None, *, selection_id=None, repair=None, owner=None, claim=None):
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
            if any(r['state']!='COMPLETE' and r.get('kind')!='gold-generation' for r in self.control.rows('operations')):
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
                if any(head.get('parser_rejections',{}).values()):
                    # Match the bounded path's conservative global quarantine quality policy.
                    coverage=[(e,w,d,m,s,False) for e,w,d,m,s,q in coverage]
            plan = {'policy': POLICY, 'silver_head': silver_head, 'silver_input': head,
                    'ends': [e.isoformat() for e in ends], 'as_of': as_of.isoformat(),
                    'namespace': self.namespace, 'artifact_digest': artifact()[1],
                    'selection_id':selection_id, 'source_versions':sorted(versions),
                    'revision_bindings':revision_bindings, 'repair':repair,
                    'coverage': [[e.isoformat(),w,d,m,s,q] for e,w,d,m,s,q in coverage]}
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
            if any(r['state']!='COMPLETE' and r['id']!=generation for r in self.control.rows('operations')):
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
            outputs = self.compute(frames,ends,as_of,generation,coverage)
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
