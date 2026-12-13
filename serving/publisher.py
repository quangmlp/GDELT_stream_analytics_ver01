"""Ordered, retryable export; PostgreSQL authorization precedes ClickHouse visibility."""
import hashlib
from pathlib import Path
from storage.local import now
from storage.manifests import verify_manifest
from storage import repairs
import os
from .projection import encoded,digest,project_row,row_hash,digest_sorted,Inventory,Fingerprint


def chunk_rows():
    value=int(os.environ.get('M07_INSERT_CHUNK_ROWS','2000'))
    if not 100<=value<=20000:raise ValueError('M07_INSERT_CHUNK_ROWS must be between 100 and 20000')
    return value


def inventory_count(inventory):return inventory['count']


def sorted_contains(values,value):
    import bisect
    i=bisect.bisect_left(values,value)
    return i<len(values) and values[i]==value


def artifact():
    root=Path(__file__).parent
    return hashlib.sha256(b''.join(p.relative_to(root).as_posix().encode()+p.read_bytes()
        for p in sorted(root.rglob('*.py')) if 'tests' not in p.parts)).hexdigest()


class Publisher:
    def __init__(self,control,client,objects,namespace,*,measure=None):
        self.c,self.ch,self.objects,self.namespace=control,client,objects,namespace
        self.chunk_rows=chunk_rows()
        self.measure=measure or (lambda stage,value:None)  # optional profiling hook; no effect on content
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
            previous=self.c.get('heads',key)
            if previous and previous.get('state')=='ABANDONED':
                raise ValueError('Publication '+publication+' was abandoned; it can never be staged or authorized again')
            if not (previous and 'activation' in previous):
                self.refuse_second_release(head['generation_id'],publication)  # early: no staging for a refused plan
            self.refresh()
            if set(rows)!=set(manifest['required_outputs']) or set(rows)!= {'windows','baselines','bursts'}:
                raise ValueError('A complete Gold generation requires all three outputs')
            # Pass 1 (plan): stream the pinned rows once; keep only fixed-width digests (Inventory).
            inventories,expected={},{}
            for name,data in rows.items():
                inventory=Inventory()
                for n,value in enumerate(data):
                    inventory.add(project_row(name,value,self.namespace,publication))
                    if n==0:fault('EXPORT:'+name)
                inventories[name]=dict(zip(('count','sha256'),inventory.finalize()));expected[name]=inventory
                self.measure('inventory:'+name,inventory)
            plan={'id':key,'kind':'m07-publication','publication_id':publication,'scope':self.namespace,
                  'source_head':head,'manifest':manifest,'artifact':source_artifact,'inventory':inventories}
            previous=self.c.get('heads',key)
            if previous and previous['plan']!=plan:raise ValueError('Immutable serving retry plan changed')
            record=previous or {'plan':plan,'state':'PLANNED','created_at':now()}
            self.c.put('heads',key,record)
            for name,data in rows.items():
                inventory=expected[name]
                # Retry: every already staged row must be one of the planned rows (its hash covers row_key and all
                # values); remember them so they are not inserted again.
                present=[]
                for row in self.staged(name,publication):
                    value=row_hash(row)
                    if not inventory.contains(value):
                        raise ValueError('Existing serving staging conflicts with immutable payload')
                    present.append(value)
                present.sort()
                # Pass 2 (stage): re-read the same pinned rows; prove they are the inventory's multiset.
                second=Fingerprint();chunk=[];chunks=0
                if len(present)<inventory_count(inventories[name]):
                    for value in data:
                        row=project_row(name,value,self.namespace,publication);digest_value=row_hash(row)
                        second.add(digest_value)
                        if not sorted_contains(present,digest_value):chunk.append(row)
                        if len(chunk)>=self.chunk_rows:
                            self.ch.insert(name,chunk);chunk=[];chunks+=1;fault(f'CHUNK:{name}:{chunks}')
                    if chunk:self.ch.insert(name,chunk);chunk=[];chunks+=1;fault(f'CHUNK:{name}:{chunks}')
                    if second!=inventory.fingerprint:
                        raise ValueError('Pinned Gold rows changed between inventory and staging: '+name)
                present=None
                fault('STAGED:'+name)
                # Verification: stream the staged relation back; exact digest() equality with the plan.
                actual=sorted(row_hash(row) for row in self.staged(name,publication))
                if digest_sorted(actual)!=(inventories[name]['count'],inventories[name]['sha256']):
                    raise ValueError('Serving content/count mismatch: '+name)
                actual=None;expected[name]=None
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
                    # Invariant (checked inside the canonical lock and transaction that allocate the sequence): one
                    # accepted Gold generation is released under at most one publication per target and scope.
                    if (self.c.get('heads',key) or {}).get('state')=='ABANDONED':
                        raise ValueError('Publication '+publication+' was abandoned; it can never be authorized')
                    self.refuse_second_release(head['generation_id'],publication)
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

    def releases_of(self,generation):
        """Publication records of this target/scope for one Gold generation."""
        return [r for r in self.c.rows('heads') if str(r.get('plan',{}).get('id','')).startswith(self.key+':publication:')
                and r['plan'].get('source_head',{}).get('generation_id')==generation]

    def refuse_second_release(self,generation,publication):
        for r in self.releases_of(generation):
            if r['plan']['publication_id']!=publication and r.get('state') in ('AUTHORIZED','ACTIVE'):
                raise ValueError(f"Gold generation {generation} is already {r['state']} under publication "
                                 f"{r['plan']['publication_id']}; a second publication of the same generation is refused")

    def abandon(self,publication,reason):
        """Supersede an obsolete, never-authorized plan. Its staged rows stay invisible (no activation can reference
        it); removing them is a separate administrative step. Authorized or active publications are never abandoned."""
        if not reason or not reason.strip():raise ValueError('An abandonment reason is required')
        key=self.key+':publication:'+publication
        with self.c.lock('m07-writer:'+self.target):
            record=self.c.get('heads',key)
            if not record:raise ValueError('Unknown publication '+publication+' for this target and scope')
            if record.get('state')=='ABANDONED':return record
            if record.get('state') not in ('PLANNED','VALIDATED') or 'activation' in record:
                raise ValueError('Only a PLANNED or VALIDATED publication can be abandoned; '+publication+' is '+str(record.get('state')))
            record={**record,'state':'ABANDONED','abandoned_from':record['state'],'abandoned_at':now(),'abandon_reason':reason.strip()}
            self.c.put('heads',key,record)
            return record

    def staged(self,name,publication):
        """Staged rows of one publication, streamed (never one response body for the whole relation)."""
        return self.ch.stream(f'SELECT * FROM {name} FINAL WHERE scope={{scope:String}} AND publication_id={{pub:String}}',
                              {'scope':self.namespace,'pub':publication})

    def resume_authorized(self):
        """Reconcile lost marker/receipt responses using previously authorized intents."""
        result=[]
        with self.c.lock('m07-writer:'+self.target):
            records=[r for r in self.c.rows('heads') if r.get('state')=='AUTHORIZED' and
                     r.get('plan',{}).get('id','').startswith(self.key+':publication:')]
            for record in sorted(records,key=lambda r:r['activation']['sequence']):
                for name,inventory in record['plan']['inventory'].items():
                    actual=sorted(row_hash(row) for row in self.staged(name,record['plan']['publication_id']))
                    if digest_sorted(actual)!=(inventory['count'],inventory['sha256']):
                        raise ValueError('Authorized staging lost or changed; do not mirror marker')
                self.ch.insert('activations',[record['activation']])
                mirrored=self.ch.query('SELECT * FROM activations FINAL WHERE scope={scope:String} AND sequence={seq:UInt64}',
                    {'scope':self.namespace,'seq':record['activation']['sequence']})
                if len(mirrored)!=1 or encoded(mirrored[0])!=encoded(record['activation']):
                    raise ValueError('Recovered activation receipt mismatch')
                record={**record,'state':'ACTIVE','finished_at':now()}
                self.c.put('heads',record['plan']['id'],record);result.append(record['activation'])
        return result
