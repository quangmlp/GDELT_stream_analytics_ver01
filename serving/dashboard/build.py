"""Reproducible Grafana dashboard; SQL only selects existing analytical values."""
import json
from pathlib import Path

DS={'type':'grafana-clickhouse-datasource','uid':'gdelt-clickhouse'}
WHERE="scope=${scope:sqlstring} AND publication_id=${publication:sqlstring} AND width_minutes=toInt32(${width:sqlstring})"
AT=WHERE+" AND toString(window_end)=${endpoint:sqlstring}"


def target(sql):
    return {'refId':'A','datasource':DS,'editorType':'sql','queryType':'sql','rawSql':sql,'format':1,'meta':{'builderOptions':{'mode':'list','queryType':'table'}}}


def build():
    panels=[]
    def add(title,sql,description,kind='table'):
        n=len(panels);panels.append({'id':n+1,'type':kind,'title':title,'description':description,
          'datasource':DS,'gridPos':{'x':0 if n==0 else ((n-1)%2)*12,'y':0 if n==0 else 5+((n-1)//2)*9,
                                   'w':24 if n==0 else 12,'h':5 if n==0 else 9},
          'targets':[target(sql)],'fieldConfig':{'defaults':{'custom':{'align':'auto'},'noValue':'Unavailable'},'overrides':[]},
          'options':{'showHeader':True,'cellHeight':'sm','footer':{'show':False}}})
    add('Generation, coverage clock and serving freshness',"""SELECT r.source_generation,r.publication_id,r.sequence,
      r.as_of AS input_availability_cutoff_utc,r.exported_at,r.accepted_at,s.accepted_generation,
      s.pending_correction,s.state,s.checked_at AS status_checked_at,
      dateDiff('second',parseDateTimeBestEffort(s.checked_at),now()) AS status_age_seconds,
      r.publication_id != a.publication_id AS viewing_previous_release,
      r.source_generation != s.accepted_generation AS serving_backlog
      FROM gdelt_serving.active_releases a
      INNER JOIN (SELECT * FROM gdelt_serving.activations_for_dashboard) r ON a.scope=r.scope
      LEFT JOIN gdelt_serving.serving_status s ON r.scope=s.scope
      WHERE r.scope=${scope:sqlstring} AND r.publication_id=${publication:sqlstring}""",
      'A release pins all panels. Status is checked by M07, not a live M06 read. If status_age_seconds grows, freshness is unknown. A pending correction labels last-good as-of values; it never silently rewrites them.')
    add('A07 — Which themes increased most strongly?',f"SELECT dimension AS theme,count,denominator,share,support,expected,excess,lift,score,eligibility,rank FROM gdelt_serving.released_bursts WHERE {AT} AND dimension_kind='theme' AND eligibility='RANKED' ORDER BY rank",
        'Distinct eligible WEB documents; coverage-share baseline at daily comparison endpoints over preceding 28 days. Lift is the smoothed relative increase, not mentions growth. Empty means no eligible ranked theme.')
    add('A07 — Unranked themes: eligibility and support',f"SELECT dimension AS theme,count,denominator,share,support,expected,excess,lift,score,eligibility FROM gdelt_serving.released_bursts WHERE {AT} AND dimension_kind='theme' AND eligibility!='RANKED' ORDER BY dimension",
        'Unsupported, incomplete and below-threshold results stay explicitly labeled; unavailable surprise is not zero.')
    add('A03 — Topic / person / organization document attention',f"SELECT dimension_kind,dimension,count,denominator,share,sources,evidence,source_complete,quality_complete,missing_sources,population FROM gdelt_serving.released_windows WHERE {AT} AND metric='A03' AND dimension_kind=${{kind:sqlstring}} AND (${{dimension:sqlstring}}='ALL' OR dimension=${{dimension:sqlstring}}) ORDER BY count DESC,dimension",
        'web_documents_v1: distinct WEB documents per label; denominator includes unlabeled documents. Label totals may exceed N. Source names and source identifiers are retained as supplied upstream.')
    add('A07 — Separate entity rankings',f"SELECT dimension_kind,dimension,count,share,support,expected,excess,lift,score,eligibility,rank FROM gdelt_serving.released_bursts WHERE {AT} AND dimension_kind IN ('person','organization') ORDER BY dimension_kind,rank NULLS LAST,dimension",
        'Person and organization ranks are independent lists; do not combine them with theme ranks.')
    add('A01 — Action-country event activity',f"SELECT dimension AS action_country,count,denominator,share,population,source_complete,quality_complete,missing_sources FROM gdelt_serving.released_windows WHERE {AT} AND metric='A01' AND dimension_kind='country' AND (${{country:sqlstring}}='ALL' OR dimension=${{country:sqlstring}}) ORDER BY count DESC,dimension",
        'events_feed_union_v1, distinct GDELT event IDs by first observation; action country, not actor affiliation or independently verified incident counts. UNKNOWN remains explicit.')
    add('A02 — Category distribution / hierarchy drill-down',f"SELECT dimension_kind,dimension AS event_category,count,denominator,share,source_complete,quality_complete FROM gdelt_serving.released_windows WHERE {AT} AND metric='A02' AND dimension_kind=${{category_level:sqlstring}} ORDER BY count DESC,dimension",
        'Root is the initial view; select base/action to drill into those separate distributions. Every level uses eligible event E as denominator; levels are never summed.')
    add('A04 — Media attention by event',f"SELECT dimension AS event_id,count AS distinct_event_document_pairs,denominator AS total_pairs,share,sources,evidence,source_complete,quality_complete,population FROM gdelt_serving.released_windows WHERE {AT} AND metric='A04' AND dimension_kind='event' ORDER BY count DESC,dimension",
        'WEB Mentions: distinct event-document pairs. This is separate from GKG topic attention. Supporting source identifiers are available in evidence.')
    add('A05 — Geographic concentration and coordinate coverage',f"SELECT dimension_kind,count,denominator,share,hhi,coverage,source_complete,quality_complete FROM gdelt_serving.released_windows WHERE {AT} AND metric='A05' AND dimension_kind IN ('concentration','coordinate_coverage') ORDER BY dimension_kind",
        'Known action-country total K / eligible events E; HHI and geographic coverage are upstream values. Missing coordinates are not zero coordinates.')
    add('A05 — Valid action coordinates',f"SELECT latitude,longitude,dimension AS event_id,count,coverage FROM gdelt_serving.released_windows WHERE {AT} AND metric='A05' AND dimension_kind='coordinate'",
        'Only valid action coordinates. This map does not infer clusters, actor origin or event severity.','geomap')
    panels[-1]['options']={'view':{'id':'zero','lat':0,'lon':0,'zoom':1},'basemap':{'type':'default'},
      'layers':[{'type':'markers','name':'Action coordinates','location':{'mode':'coords','latitude':'latitude','longitude':'longitude'},'config':{'style':{'size':{'fixed':5},'color':{'fixed':'blue'}}}}]}
    add('A06 — Rolling totals over observation time (UTC)',f"SELECT window_end,metric,dimension_kind,count,denominator,source_complete,quality_complete,population FROM gdelt_serving.released_windows WHERE {WHERE} AND ((metric IN ('A01','A03') AND dimension_kind='total') OR (metric='A04' AND dimension_kind IN ('pairs','documents'))) ORDER BY window_end,metric,dimension_kind",
        'Every endpoint is a rolling [T-W,T) interval, stepped at 15 minutes, not a tumbling or cumulative bucket. Use the width selector for 15m/1h/24h.')
    add('A04 / A06 — Rolling media-attention trends',f"SELECT window_end AS time,concat(metric,':',dimension_kind,':',population) AS series,toFloat64(count) AS value FROM gdelt_serving.released_windows WHERE {WHERE} AND ((metric='A03' AND dimension_kind='total') OR (metric='A04' AND dimension_kind IN ('pairs','documents'))) ORDER BY time,series",
        'Separate series for GKG eligible WEB documents, Mentions WEB documents and event-document pairs. Values come directly from accepted Gold; do not add these different populations.','timeseries')
    panels[-1]['targets'][0]['format']=0
    panels[-1]['options']={'legend':{'displayMode':'list','placement':'bottom'},'tooltip':{'mode':'multi'}}
    add('A07 — Baseline support and training provenance',f"SELECT dimension_kind,dimension,support,mean_share,stddev_share,training_cutoff,training_ends FROM gdelt_serving.released_baselines WHERE {AT} AND dimension_kind=${{kind:sqlstring}} AND (${{dimension:sqlstring}}='ALL' OR dimension=${{dimension:sqlstring}}) ORDER BY dimension",
        'Eligible historical N>0 windows include genuine absent-topic zeros. A minimum of seven supports ranking; source population and coverage policy must match.')
    add('A06 — Selected interval and population coverage',f"SELECT window_end-toIntervalMinute(width_minutes) AS window_start_utc,window_end AS window_end_exclusive_utc,width_minutes,metric,dimension_kind,count,denominator,population,missing_sources,source_complete,quality_complete FROM gdelt_serving.released_windows WHERE {AT} AND ((metric IN ('A01','A03') AND dimension_kind='total') OR (metric='A04' AND dimension_kind IN ('pairs','documents'))) ORDER BY metric,dimension_kind",
        'Observation time: Events first observed, Mentions observed, GKG document observation proxy. The input availability cutoff is separate from event time. Missing or degraded coverage is never a complete zero.')
    def variable(name,sql):
        return {'name':name,'label':name.replace('_',' ').title(),'type':'query','datasource':DS,'query':sql,'definition':sql,
                'refresh':2,'sort':0,'multi':False,'includeAll':False,'options':[],
                'current':{'text':'ALL','value':'ALL'} if name in ('dimension','country') else {}}
    variables=[variable('scope',"SELECT scope FROM gdelt_serving.active_releases WHERE scope NOT LIKE 'p4_contract_%' ORDER BY startsWith(scope,'p4_real_') DESC,scope"),
      variable('publication','SELECT publication_id FROM gdelt_serving.active_releases WHERE scope=${scope:sqlstring}'),
      {'name':'width','label':'Rolling width (minutes)','type':'custom','query':'15,60,1440','current':{'text':'15','value':'15'},'options':[{'text':v,'value':v,'selected':v=='15'} for v in ('15','60','1440')]},
      variable('endpoint',f'SELECT DISTINCT toString(window_end) FROM gdelt_serving.released_windows WHERE {WHERE} ORDER BY 1 DESC'),
      {'name':'kind','type':'custom','query':'theme,person,organization','current':{'text':'theme','value':'theme'}},
      variable('dimension',f"SELECT 'ALL' UNION ALL SELECT DISTINCT dimension FROM gdelt_serving.released_windows WHERE {AT} AND metric='A03' AND dimension_kind=${{kind:sqlstring}} ORDER BY 1"),
      variable('country',f"SELECT 'ALL' UNION ALL SELECT DISTINCT dimension FROM gdelt_serving.released_windows WHERE {AT} AND metric='A01' AND dimension_kind='country' ORDER BY 1"),
      {'name':'category_level','label':'Category hierarchy','type':'custom','query':'root,base,action','current':{'text':'root','value':'root'}}]
    return {'uid':'gdelt-phase4','title':'GDELT — accepted rolling analytics','schemaVersion':41,'version':1,
            'timezone':'utc','refresh':'60s','editable':False,'tags':['GDELT','M08'],
            'time':{'from':'now-90d','to':'now'},'templating':{'list':variables},'panels':panels}


if __name__=='__main__':
    Path(__file__).with_name('gdelt.json').write_text(json.dumps(build(),indent=2)+'\n')
