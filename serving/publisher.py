"""Ordered, retryable export; PostgreSQL authorization precedes ClickHouse visibility."""
import hashlib
from pathlib import Path
from storage.local import now
from storage.manifests import verify_manifest
from storage import repairs
from .projection import encoded,digest,project


def artifact():
    root=Path(__file__).parent
    return hashlib.sha256(b''.join(p.relative_to(root).as_posix().encode()+p.read_bytes()
        for p in sorted(root.rglob('*.py')) if 'tests' not in p.parts)).hexdigest()


class Publisher:
    def __init__(self,control,client,objects,namespace):
        self.c,self.ch,self.objects,self.namespace=control,client,objects,namespace
        self.target=hashlib.sha256((client.settings.url+'|'+client.settings.database).encode()).hexdigest()[:16]
        self.key='m07:'+self.target+':'+namespace

    def refresh(self):
        """Mirror checked control status; dashboard never reads internal M06 tables."""
        head=self.c.get('heads','gold:'+self.namespace)
        pending=False
        if head:
            m=verify_manifest(self.objects.read(head['manifest_ref']['uri']),head['manifest_ref']['sha256'],'gdelt-gold-v1')
            pending=repairs.pending(self.c,m['plan']) or any(r['gold_head']==head['id'] and r['state']!='COMPLETE' for r in self.c.rows('repairs'))
        old=self.c.get('heads',self.key+':status')
        value={'scope':self.namespace,'revision':(old or {}).get('revision',0)+1,
               'accepted_generation':head['generation_id'] if head else '',
               'pending_correction':bool(pending),'checked_at':now(),
               'state':'PENDING_CORRECTION' if pending else 'ACCEPTED' if head else 'NO_ACCEPTED_GOLD'}
        self.c.put('heads',self.key+':status',value)
        self.ch.insert('status',[value])
        return value

    def publish(self,head,manifest,rows,fault=lambda stage:None):
        """One complete namespace generation is the coherent release unit."""
        manifest={k:v for k,v in manifest.items() if k not in ('pending_correction','revision_qualification')}
        accepted=verify_manifest(self.objects.read(head['manifest_ref']['uri']),
                                 head['manifest_ref']['sha256'],'gdelt-gold-v1')
        if manifest['generation_id']!=head['generation_id'] or encoded(manifest)!=encoded(accepted):
            raise ValueError('Projection manifest differs from accepted Gold binding')
        source_artifact=artifact()
        publication=hashlib.sha256(encoded([self.target,self.namespace,head['generation_id'],
                                           head['manifest_ref']['sha256'],source_artifact]).encode()).hexdigest()
        key=self.key+':publication:'+publication
        with self.c.lock('m07-writer:'+self.target):
            self.refresh()
            projected={n:project(n,data,self.namespace,publication) for n,data in rows.items()}
            if set(projected)!=set(manifest['required_outputs']) or set(projected)!= {'windows','baselines','bursts'}:
                raise ValueError('A complete Gold generation requires all three outputs')
            inventories={n:dict(zip(('count','sha256'),digest(data))) for n,data in projected.items()}
            plan={'id':key,'kind':'m07-publication','publication_id':publication,'scope':self.namespace,
                  'source_head':head,'manifest':manifest,'artifact':source_artifact,'inventory':inventories}
            previous=self.c.get('heads',key)
            if previous and previous['plan']!=plan:raise ValueError('Immutable serving retry plan changed')
            record=previous or {'plan':plan,'state':'PLANNED','created_at':now()}
            self.c.put('heads',key,record)
            for name,data in projected.items():
                existing=self.ch.query(f'SELECT * FROM {name} FINAL WHERE scope={{scope:String}} AND publication_id={{pub:String}}',
                                       {'scope':self.namespace,'pub':publication})
                allowed={r['row_key']:r for r in data}
                for row in existing:
                    if row['row_key'] not in allowed or encoded(row)!=encoded(allowed[row['row_key']]):
                        raise ValueError('Existing serving staging conflicts with immutable payload')
                for offset in range(0,len(data),500):self.ch.insert(name,data[offset:offset+500])
                fault('STAGED:'+name)
                actual=self.ch.query(f'SELECT * FROM {name} FINAL WHERE scope={{scope:String}} AND publication_id={{pub:String}}',
                                     {'scope':self.namespace,'pub':publication})
                if digest(actual)!=digest(data):raise ValueError('Serving content/count mismatch: '+name)
            if record['state']=='PLANNED':
                record={**record,'state':'VALIDATED','verified_at':now()};self.c.put('heads',key,record)
            fault('VALIDATED')
            if 'activation' not in record:
                p=manifest['plan']
                # Canonical mutations share this advisory lock; source/coverage writers
                # share the existing fences. Never treat Control.put as compare-and-set.
                with self.c.lock('canonical'),repairs.fence(self.c,p['source_versions'],p.get('selection_id')),self.c.transaction():
                    owner=self.c.get('owners','canonical')
                    if owner and owner.get('state')!='STOPPED':
                        raise ValueError('Canonical owner is unresolved; new serving authorization paused')
                    current=self.c.get('heads','gold:'+self.namespace)
                    op=self.c.get('operations',head['operation_id'])
                    if current!=head or not op or op.get('generation_state')!='ACCEPTED' or op['state']!='COMPLETE':
                        raise ValueError('Superseded/unaccepted Gold cannot authorize serving')
                    if repairs.pending(self.c,p) or any(r['gold_head']==head['id'] and r['state']!='COMPLETE' for r in self.c.rows('repairs')):
                        raise ValueError('Pending correction prevents new serving authorization')
                    seqkey=self.key+':sequence';old=self.c.get('heads',seqkey)
                    sequence=(old or {}).get('sequence',0)+1
                    activation={'scope':self.namespace,'publication_id':publication,'sequence':sequence,
                                'source_generation':head['generation_id'],'manifest_sha256':head['manifest_ref']['sha256'],
                                'as_of':p['as_of'],'ends':p['ends'],'accepted_at':op['completed_at'],
                                'exported_at':record['verified_at'],'input_json':encoded({
                                    'manifest_ref':head['manifest_ref'],'plan':p,'outputs':manifest['outputs'],
                                    'baseline_policy':manifest['baseline_policy'],'serving_artifact':source_artifact})}
                    record={**record,'state':'AUTHORIZED','activation':activation}
                    self.c.put('heads',key,record)
                    self.c.put('heads',seqkey,{'sequence':sequence,'publication_id':publication})
            fault('AUTHORIZED')
            self.ch.insert('activations',[record['activation']])
            fault('ACTIVATED')
            visible=self.ch.query('SELECT * FROM activations FINAL WHERE scope={scope:String} AND sequence={seq:UInt64}',
                                  {'scope':self.namespace,'seq':record['activation']['sequence']})
            if len(visible)!=1 or encoded(visible[0])!=encoded(record['activation']):
                raise ValueError('Activation receipt mismatch')
            record={**record,'state':'ACTIVE','finished_at':now()}
            self.c.put('heads',key,record);self.refresh()
            return record

    def resume_authorized(self):
        """Reconcile lost marker/receipt responses using previously authorized intents."""
        result=[]
        with self.c.lock('m07-writer:'+self.target):
            records=[r for r in self.c.rows('heads') if r.get('state')=='AUTHORIZED' and
                     r.get('plan',{}).get('id','').startswith(self.key+':publication:')]
            for record in sorted(records,key=lambda r:r['activation']['sequence']):
                for name,inventory in record['plan']['inventory'].items():
                    rows=self.ch.query(f'SELECT * FROM {name} FINAL WHERE scope={{scope:String}} AND publication_id={{pub:String}}',
                                       {'scope':self.namespace,'pub':record['plan']['publication_id']})
                    if digest(rows)!=(inventory['count'],inventory['sha256']):
                        raise ValueError('Authorized staging lost or changed; do not mirror marker')
                self.ch.insert('activations',[record['activation']])
                mirrored=self.ch.query('SELECT * FROM activations FINAL WHERE scope={scope:String} AND sequence={seq:UInt64}',
                    {'scope':self.namespace,'seq':record['activation']['sequence']})
                if len(mirrored)!=1 or encoded(mirrored[0])!=encoded(record['activation']):
                    raise ValueError('Recovered activation receipt mismatch')
                record={**record,'state':'ACTIVE','finished_at':now()}
                self.c.put('heads',record['plan']['id'],record);result.append(record['activation'])
        return result
