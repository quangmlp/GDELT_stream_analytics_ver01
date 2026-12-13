"""Exercise provisioned Grafana panels through its real ClickHouse backend."""
import base64
import json
import os
import re
import statistics
import time
from datetime import datetime,timezone
from urllib.request import Request,urlopen
from .build import build
from collections import Counter
from serving.projection import encoded


def frame_rows(frames):
    rows=[]
    for frame in frames:
        fields=frame['schema']['fields'];values=frame['data']['values']
        rows.extend({f['name']:values[j][i] for j,f in enumerate(fields)}
                    for i in range(len(values[0]) if values else 0))
    return rows


def check_series(frames,expected):
    actual=[]
    for frame in frames:
        fields=frame['schema']['fields'];values=frame['data']['values']
        times=[i for i,f in enumerate(fields) if f['type']=='time']
        assert len(times)==1,'Time series must contain one time axis'
        axis=values[times[0]]
        for i,field in enumerate(fields):
            if i==times[0]:continue
            label=field.get('labels',{}).get('series')
            assert label is not None,'Missing series label'
            assert len(values[i])==len(axis),'Misaligned time-series values'
            actual.extend(zip(axis,[label]*len(axis),values[i]))
    wanted=[]
    for row in expected:
        stamp=row['time']
        if isinstance(stamp,str):stamp=datetime.fromisoformat(stamp)
        stamp=stamp.replace(tzinfo=timezone.utc) if stamp.tzinfo is None else stamp.astimezone(timezone.utc)
        delta=stamp-datetime(1970,1,1,tzinfo=timezone.utc)
        millis=(delta.days*86400000000+delta.seconds*1000000+delta.microseconds)/1000
        wanted.append((millis,row['series'],row['value']))
    assert Counter(actual)==Counter(wanted),'Time-series timestamps, labels or values differ'


SKIPPED=('window_end','window_start_utc','window_end_exclusive_utc','training_cutoff')
CLOCKS=('exported_at','accepted_at','status_checked_at')


def row_difference(got,want):
    """None when a Grafana row matches the reader row, else (field, got, want).

    Checks every scalar analytical value, rank, dimension and status label. Source
    arrays/time formatting are presentation conversions, tested by SQL row parity
    upstream and by the browser labels separately.
    """
    for key,value in want.items():
        if isinstance(value,(list,dict)) or key in SKIPPED:continue
        if isinstance(value,str) and key in CLOCKS:continue
        if key not in got:return key,'<missing>',value
        if key=='status_age_seconds':
            if not abs(got[key]-value)<=2:return key,got[key],value  # Sequential wall-clock observations.
            continue
        if not got[key]==value:return key,got[key],value
    return None


def has_order_contract(sql):
    """True when the outermost query has ORDER BY (outside parentheses and quoted literals)."""
    depth,quote,i=0,None,0
    while i<len(sql):
        ch=sql[i]
        if quote:
            if ch=='\\':i+=1
            elif ch==quote:quote=None
        elif ch in '\'"`':quote=ch
        elif ch=='(':depth+=1
        elif ch==')':depth-=1
        elif depth==0 and re.match(r'ORDER\s+BY\b',sql[i:],re.I) and (i==0 or not (sql[i-1].isalnum() or sql[i-1]=='_')):
            return True
        i+=1
    return False


def check_rows(title,actual,expected,ordered):
    """Rows must match one-to-one. Without an ORDER BY contract the row order is undefined, so rows are
    matched as a bag: order is ignored but multiplicity is preserved, with the same per-field rules."""
    assert len(actual)==len(expected),title
    if ordered:
        for got,want in zip(actual,expected):
            difference=row_difference(got,want)
            assert difference is None,(title,*difference)
        return
    exact=[[k for k,v in want.items() if not (isinstance(v,(list,dict)) or k in SKIPPED or k=='status_age_seconds'
            or (isinstance(v,str) and k in CLOCKS))] for want in expected]
    keys=[k for k in exact[0] if all(k in e for e in exact)] if exact else []
    def signature(row):
        try:
            value=tuple(row[k] for k in keys);hash(value);return value
        except (KeyError,TypeError):return None  # cannot equal any reader row signature
    buckets={}
    for index,got in enumerate(actual):buckets.setdefault(signature(got),[]).append(index)
    for want in expected:
        candidates=buckets.get(signature(want),[])
        match=next((n for n,index in enumerate(candidates) if row_difference(actual[index],want) is None),None)
        assert match is not None,(title,'unmatched reader row',want)
        candidates.pop(match)


def check_filter(frames,baseline,key,selected):
    expected=[row for row in baseline if row[key]==selected]
    assert Counter(map(encoded,frame_rows(frames)))==Counter(map(encoded,expected)), 'Filter result differs from selected subset'


def api(path,body=None):
    user=os.environ.get('M08_GRAFANA_USER','admin');password=os.environ.get('GRAFANA_PASSWORD','')
    auth=base64.b64encode((user+':'+password).encode()).decode()
    url=os.environ.get('M08_GRAFANA_URL','http://127.0.0.1:3000')
    req=Request(url+path,None if body is None else json.dumps(body).encode(),
                {'Authorization':'Basic '+auth,'Content-Type':'application/json'})
    with urlopen(req,timeout=60) as response:return json.loads(response.read())


def substitute(sql,variables):
    def replace(match):
        value=variables[match[1]]
        return "'"+str(value).replace('\\','\\\\').replace("'","\\'")+"'"
    return re.sub(r'\$\{([a-z_]+):sqlstring\}',replace,sql)


def panel_query(panel,variables):
    target={**panel['targets'][0],'rawSql':substitute(panel['targets'][0]['rawSql'],variables)}
    begun=time.monotonic()
    data=api('/api/ds/query',{'from':'0','to':str(int(time.time()*1000)),
        'queries':[{**target,'intervalMs':60000,'maxDataPoints':10000}]})
    result=data['results']['A']
    if result.get('error') or result.get('status',200)>=400:raise AssertionError('Grafana panel failed: '+panel['title']+' '+str(result.get('error')))
    frames=result.get('frames',[])
    rows=sum(len(f.get('data',{}).get('values',[[]])[0]) if f.get('data',{}).get('values') else 0 for f in frames)
    return {'title':panel['title'],'rows':rows,'seconds':time.monotonic()-begun},frames


def run(scope,publication,endpoint,expect_ranked=True):
    health=api('/api/health');dashboard=api('/api/dashboards/uid/gdelt-phase4')
    datasource=api('/api/datasources/uid/gdelt-clickhouse/health')
    assert datasource['status']=='OK',datasource
    observed=dashboard['dashboard']['panels'];expected=build()['panels']
    assert [(p['id'],p['title'],p['targets'][0]['rawSql']) for p in observed]==[
        (p['id'],p['title'],p['targets'][0]['rawSql']) for p in expected], 'Provisioned dashboard SQL differs'
    variables={'scope':scope,'publication':publication,'width':'15','endpoint':endpoint,
               'kind':'theme','dimension':'ALL','country':'ALL','category_level':'root'}
    checks=[]
    base_rows={}
    from serving.clickhouse.client import Client
    from serving.config import Settings
    reader=Client(Settings.environment('reader'))
    for panel in dashboard['dashboard']['panels']:
        result,frames=panel_query(panel,variables);checks.append(result)
        expected_rows=reader.query(substitute(panel['targets'][0]['rawSql'],variables))
        if panel['type']=='timeseries':
            check_series(frames,expected_rows)
            continue
        actual=frame_rows(frames)
        base_rows[panel['id']]=actual
        check_rows(panel['title'],actual,expected_rows,has_order_contract(panel['targets'][0]['rawSql']))
    if expect_ranked:assert checks[1]['rows']>0,'Positive fixture must display a ranked theme'
    else:
        for index in (3,5,7,10):assert checks[index]['rows']>0,'Real three-dataset sample must populate '+checks[index]['title']
    # Drive the actual filters/drill-down, including all required widths.
    for width in ('60','1440'):
        result,_=panel_query(build()['panels'][-1],{**variables,'width':width});checks.append(result)
    for kind in ('person','organization'):
        result,_=panel_query(build()['panels'][3],{**variables,'kind':kind});checks.append(result)
    for level in ('base','action'):
        result,_=panel_query(build()['panels'][6],{**variables,'category_level':level});checks.append(result)
    for index,variable,key in ((3,'dimension','dimension'),(5,'country','action_country')):
        panel=build()['panels'][index];baseline=base_rows[panel['id']]
        if baseline:
            selected=baseline[0][key]
            result,frames=panel_query(panel,{**variables,variable:selected})
            check_filter(frames,baseline,key,selected);checks.append(result)
    empty,_=panel_query(build()['panels'][3],{**variables,'dimension':'__not_a_fixture_dimension__'})
    assert empty['rows']==0
    missing,_=panel_query(build()['panels'][0],{**variables,'scope':'p4_no_such_scope'})
    assert missing['rows']==0
    times=[r['seconds'] for r in checks]
    return {'result':'PASS','grafana_version':health['version'],'datasource_health':datasource['status'],
            'expect_ranked':expect_ranked,
            'dashboard_uid':'gdelt-phase4','panels_and_filters':checks,'empty_filter':empty,
            'unavailable_scope':missing,'median_query_seconds':statistics.median(times),
            'max_query_seconds':max(times),'verification':'HTTP dashboard and real Grafana datasource query API; no browser rendering claim'}
