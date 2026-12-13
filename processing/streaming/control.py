"""Versioned M06 payloads in existing heads/dirty; no long-lived operations."""
from datetime import timedelta
import hashlib
import json

from dataclasses import asdict
from ingestion.parsers.events import parse_event_fields
from ingestion.parsers.common import parse_fields
from ingestion.parsers import PARSER_VERSION,RejectedRow
from ingestion.downloader.sources import Source
from storage.local import dumps
from storage.manifests import identity,serialize,sha256
from storage import repairs


def source_digests(partition, manifests, bounds=None):
    """Per source version: (count, publisher-output digest, rows violating ADR-004 D1 bounds).

    bounds={version:(total, {persisted parser-reject row numbers})}: a Silver row inside the
    rejects or outside 1..total is a disposition violation and keeps the source incomplete."""
    version=None;digest=None;count=0;bad=0;bounds=bounds or {}
    for row in partition:
        if row.file_version_id!=version:
            if version is not None:yield (version,count,digest.hexdigest(),bad)
            version=row.file_version_id;digest=hashlib.sha256();count=0;bad=0
        total,rejects=bounds.get(version,(None,frozenset()))
        if row.row_number in rejects or (total is not None and not 1<=row.row_number<=total):bad+=1
        m=manifests[version];f=tuple(row.source_fields)
        parsed=(parse_event_fields(f,source_id=version,row_number=row.row_number) if m['dataset']=='events'
                else parse_fields(f,version,row.row_number,m['dataset']))
        if isinstance(parsed,RejectedRow):raise ValueError('Canonical source fields cannot reconstruct publisher output')
        source=Source(m['dataset'],m['feed'],m['source_slot_utc'],m['source_filename'],m['source_url'])
        record={'schema_version':PARSER_VERSION,'dataset':source.dataset,'feed':source.feed,
                'file_id':source.file_id,'file_version_id':version,'source_url':source.url,
                'source_sha256':m['sha256'],'record':json.loads(dumps(asdict(parsed)))}
        digest.update(serialize(record));count+=1
    if version is not None:yield (version,count,digest.hexdigest(),bad)


def archive_lines(settings):
    """Reader of selected source lines {row_number: raw} of one registered archive, from immutable Bronze."""
    def read(manifest, numbers):
        import zipfile
        from storage.objects import Objects
        from storage.bronze.remote import validate
        source=Source(manifest['dataset'],manifest['feed'],manifest['source_slot_utc'],manifest['source_filename'],manifest['source_url'])
        found={}
        with Objects(settings,role='OWNER').download(manifest['object_uri'],manifest['sha256'],manifest['compressed_size_bytes']) as path:
            validate(path,source)
            with zipfile.ZipFile(path) as archive,archive.open(manifest['zip_member']) as rows:
                for number,raw in enumerate(rows,1):
                    if number in numbers:found[number]=raw
        return found
    return read


def bronze_digests(partition, manifests, bounds=None, read=None):
    """Per source version: (count, publisher-output digest, violations), re-derived from immutable Bronze (ADR-010:
    the thin observation index holds no source fields).

    partition: rows (file_version_id, row_number, payload_hash, source_fields) sorted by version then row number;
    observations carry `payload_hash`, quarantine rows `source_fields`. The digest is the publisher's
    (`storage.publication`) over the Bronze re-parse of the landed row numbers, so it equals the marker digest only if
    exactly the published rows landed. A violation is a landed row inside the persisted parser rejects, outside
    1..total or absent from the archive, or whose Silver content differs from the Bronze re-derivation (observation
    payload_hash; quarantine source fields). read(manifest, numbers) -> {number: raw} (`archive_lines`)."""
    from ingestion.publisher.parsing import PARSERS
    from storage.normalize import normalize_parsed
    bounds=bounds or {}
    def finish(version,landed):
        m=manifests[version];total,rejects=bounds.get(version,(None,frozenset()))
        lines=read(m,{r.row_number for r in landed})
        source=Source(m['dataset'],m['feed'],m['source_slot_utc'],m['source_filename'],m['source_url'])
        digest=hashlib.sha256();bad=0
        for row in landed:
            n=row.row_number
            if n in rejects or (total is not None and not 1<=n<=total) or n not in lines:
                bad+=1;continue
            parsed=PARSERS[m['dataset']](lines[n],source_id=version,row_number=n)
            if isinstance(parsed,RejectedRow):raise ValueError('Silver holds a row that Bronze parses as a parser reject')
            if row.payload_hash is not None:
                if normalize_parsed(parsed,m,n,None)['payload_hash']!=row.payload_hash:bad+=1
            elif tuple(row.source_fields or ())!=tuple(parsed.source_fields):bad+=1
            record={'schema_version':PARSER_VERSION,'dataset':source.dataset,'feed':source.feed,
                    'file_id':source.file_id,'file_version_id':version,'source_url':source.url,
                    'source_sha256':m['sha256'],'record':json.loads(dumps(asdict(parsed)))}
            digest.update(serialize(record))
        return (version,len(landed),digest.hexdigest(),bad)
    version=None;landed=[]
    for row in partition:
        if row.file_version_id!=version:
            if version is not None:yield finish(version,landed)
            version=row.file_version_id;landed=[]
        landed.append(row)
    if version is not None:yield finish(version,landed)


def landed_rows(observations, quarantine):
    """(file_version_id, row_number, payload_hash, source_fields) of observations (thin) and quarantine (full)."""
    from pyspark.sql import functions as F
    return (observations.select('file_version_id','row_number','payload_hash',
                                F.lit(None).cast('array<string>').alias('source_fields'))
            .unionByName(quarantine.select('file_version_id','row_number',F.lit(None).cast('string').alias('payload_hash'),
                                           'source_fields')))


def completed_source(publication,manifest,digest,contract,processed):
    if (publication['destination']!=contract['destination'] or
            publication['state']!='COMPLETE' or publication.get('in_flight') or publication.get('unresolved')):
        return False
    counts=publication['bound']['counts']
    if publication['cursor']!=counts['accepted'] or counts['total']!=counts['accepted']+counts['rejected']:
        return False
    # ADR-004 D1.4: persisted parser-reject identities, well formed, and no Silver row inside them.
    rejected=publication['bound'].get('rejected')
    if rejected is None or len(rejected)!=counts['rejected']:return False
    rows=[n for n,_ in rejected]
    if len(set(rows))!=len(rows) or any(not 1<=n<=counts['total'] for n in rows):return False
    if len(digest)>2 and digest[2]!=0:return False
    digest=tuple(digest[:2])
    if bool(publication['valid_empty'])!=bool(manifest['valid_empty']) or manifest['valid_empty'] and counts['total']:
        return False
    if digest!=(counts['accepted'],publication['bound']['output_sha256']):return False
    if counts['accepted'] and not publication['barriers']:return False
    if not counts['accepted'] and publication['barriers']:return False
    for key,upper in publication['barriers'].items():
        topic,p=key.rsplit(':',1)
        first=publication.get('first_offsets',{}).get(key)
        initial=contract['initial_offsets'].get(topic,{}).get(p)
        end=processed.get(topic,{}).get(p)
        if first is None or initial is None or end is None or initial>first or end<upper:return False
    return True


class Consumer:
    def __init__(self,control,contract,manifests,publications,silver):
        self.c,self.contract,self.manifests,self.publications,self.silver=control,contract,manifests,publications,silver
        self.key='m06:query:'+contract['query_epoch']

    def publications_snapshot(self):
        rows=self.c.connection.execute('SELECT payload FROM m04.publications WHERE id=ANY(%s)',
                                       (list(self.publications.values()),)).fetchall()
        return {r['payload']['id']:r['payload'] for r in rows}

    def publication_revision(self,publications=None):
        rows=publications if publications is not None else self.publications_snapshot()
        return sha256(serialize([{k:p.get(k) for k in ('id','state','bound','destination','cursor','barriers','in_flight','unresolved')}
                                 for _,p in sorted(rows.items())]))

    def advance(self,plan,frames,fault=lambda stage:None,*,reconcile=False):
        if plan['query_epoch']!=self.contract['query_epoch']:raise ValueError('Wrong query epoch')
        c=self.c
        with c.lock(self.key):
            old=c.get('heads',self.key)
            if old and old['contract']!=self.contract:raise ValueError('Query contract changed')
            same=old and old.get('last_plan')==plan
            if same and not reconcile:return old
            previous=old['processed'] if old else self.contract['initial_offsets']
            if not same and plan['offsets']['start']!=previous:raise ValueError('Missing earlier consumer input')
            if old and not same and plan['batch_id']!=old['last_plan']['batch_id']+1:raise ValueError('Consumer batch discontinuity')
            publications=self.publications_snapshot();pub_revision=self.publication_revision(publications)
            combined=landed_rows(frames['observations'],frames['quarantine'])
            manifests=self.manifests
            bounds={v:(p['bound']['counts']['total'],frozenset(n for n,_ in p['bound'].get('rejected') or []))
                    for v,p in ((v,publications.get(self.publications[v])) for v in manifests) if p and 'bound' in p}
            from dataclasses import replace
            read=archive_lines(replace(self.silver.settings,control_dsn='',catalog_password=''))
            digests={v:(n,h,b) for v,n,h,b in combined.repartition('file_version_id').sortWithinPartitions(
                'file_version_id','row_number').rdd.mapPartitions(lambda p:bronze_digests(p,manifests,bounds,read)).collect()}
            complete=[]
            for v,m in manifests.items():
                p=publications.get(self.publications[v])
                if p and p['source_version']==v and completed_source(p,m,digests.get(v,(0,hashlib.sha256().hexdigest(),0)),
                        self.contract,plan['offsets']['end']):complete.append(v)
            head=c.get('heads',self.silver)
            value={'id':self.key,'kind':'m06-query','contract':self.contract,'last_plan':plan,
                   'processed':plan['offsets']['end'],'complete_versions':sorted(complete),
                   'publication_revision':pub_revision,
                   'parser_rejections':{v:(publications.get(p) or {}).get('bound',{}).get('counts',{}).get('rejected',0)
                                        for v,p in self.publications.items()},
                   'revision':old['revision']+1 if old else 1}
            intent={'id':identity('m06-completion',self.key,plan),'kind':'m06-completion',
                    'query':self.key,'plan':plan,'expected_query':old,'expected_head':head,'result':value}
            c.put('dirty',intent['id'],intent)
            fault('COMPLETION_PLANNED')
            with c.transaction():
                if (c.get('heads',self.key)!=old or c.get('heads',self.silver)!=head or
                        self.publication_revision()!=pub_revision):
                    raise ValueError('Stale consumer completion revision')
                c.put('heads',self.key,value)
                c.put('heads',self.silver,{**head,'input_kind':'stream','complete_source_versions':sorted(complete),
                    'parser_rejections':value['parser_rejections'],
                    'consumer_binding':{'query':self.key,'revision':value['revision'],'digest':sha256(serialize(value))}})
                repairs.invalidate(c,'completion:'+intent['id'],silver_head=self.silver)
                c.put('dirty',intent['id'],{**intent,'state':'COMPLETE'})
            fault('COMPLETION_ACCEPTED')
            return value


def claim(control,namespace,query_epoch,silver_head,ends,as_of,owner_token):
    key='m06:claim:'+namespace
    with control.lock(key),control.transaction():
        previous=control.get('heads',key)
        head=control.get('heads',silver_head)
        stamp=control.connection.execute('SELECT clock_timestamp() AS stamp').fetchone()['stamp']
        value={'id':key,'kind':'m06-claim','authority_epoch':(previous or {}).get('authority_epoch',0)+1,
               'query_epoch':query_epoch,'owner_token':owner_token,'silver_head':silver_head,
               'input_revision':sha256(serialize(head)),'ends':ends,'as_of':as_of,
               'expected_previous':control.get('heads','gold:'+namespace),
               'lease_until':(stamp+timedelta(minutes=30)).isoformat()}
        control.put('heads',key,value)
        return value


def validate_claim(control,reference,head):
    current=control.get('heads',reference['id'])
    owner=control.get('owners','canonical')
    stamp=control.connection.execute('SELECT clock_timestamp() AS stamp').fetchone()['stamp']
    from datetime import datetime
    if (current!=reference or not owner or getattr(control,'_held_canonical',None)!=owner['token'] or owner['state']!='RUNNING' or
            datetime.fromisoformat(reference['lease_until'])<=stamp or sha256(serialize(head))!=reference['input_revision']):
        raise ValueError('Stale/expired M06 claim or changed input')
    namespace=reference['id'].removeprefix('m06:claim:')
    if control.get('heads','gold:'+namespace)!=reference['expected_previous']:
        raise ValueError('M06 claim previous Gold head changed')
