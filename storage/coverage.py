"""SQL-authoritative expected inputs and producer evidence; never consumer completion."""
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
import re

from ingestion.downloader.sources import DATASETS, FEEDS, Source, expected_source
from storage.control import now
from storage.manifests import serialize, sha256

ACQUISITIONS = ('EXPECTED', 'MISSING', 'UNAVAILABLE', 'REJECTED', 'REGISTERED', 'EMPTY')


def quarter(value):
    value = value if isinstance(value, datetime) else datetime.fromisoformat(value.replace('Z', '+00:00'))
    if value.tzinfo is None:
        raise ValueError('Selection bounds require an explicit UTC offset')
    value = value.astimezone(timezone.utc)
    if value.minute % 15 or value.second or value.microsecond:
        raise ValueError('Selection bounds must be UTC quarter hours')
    return value


def digest(value):
    return sha256(serialize(value))


class Coverage:
    def __init__(self, control):
        self.control = control

    def create(self, key, start, end, datasets=DATASETS, feeds=FEEDS, discovery=None):
        if not re.fullmatch(r'[a-zA-Z0-9_-]{1,100}', key):
            raise ValueError('Invalid selection ID')
        start, end = quarter(start), quarter(end)
        datasets, feeds = sorted(set(datasets)), sorted(set(feeds))
        if start >= end or not datasets or not feeds or set(datasets)-set(DATASETS) or set(feeds)-set(FEEDS):
            raise ValueError('Select an increasing range and known nonempty datasets/feeds')
        discovered = {}
        for item in discovery or []:
            source = Source(**item['source'])
            if source.key in discovered:
                raise ValueError('Duplicate discovery slot')
            if source.dataset not in datasets or source.feed not in feeds or not start <= quarter(datetime.strptime(source.slot, '%Y%m%d%H%M%S').replace(tzinfo=timezone.utc)) < end:
                raise ValueError('Discovery contains a slot outside the selection')
            discovered[source.key] = item
        expected = []
        slot = start
        while slot < end:
            for dataset in datasets:
                for feed in feeds:
                    source = expected_source(dataset, feed, slot.strftime('%Y%m%d%H%M%S'))
                    item = discovered.get(source.key)
                    expected.append({'source': item['source'] if item else asdict(source),
                                     'initial': {'missing':'MISSING','unavailable':'UNAVAILABLE','invalid':'REJECTED','conflict':'REJECTED'}.get(item['status'],'EXPECTED') if item else 'EXPECTED',
                                     'discovery_evidence':item if item else None})
            slot += timedelta(minutes=15)
        bound = {'schema_version':'gdelt-selection-v1', 'start':start.isoformat(), 'end':end.isoformat(),
                 'datasets':datasets, 'feeds':feeds, 'expected':expected,
                 'discovery_sha256':digest(discovery) if discovery is not None else None}
        c = self.control
        with c.lock('coverage:'+key), c.transaction():
            old = c.get('selections', key)
            if old:
                if old.get('bound') != bound:
                    raise ValueError('Selection identity reused with different expected inputs/discovery')
                return old
            row = {'id':key, 'state':'FROZEN', 'bound':bound, 'created_at':now()}
            c.put('selections', key, row)
            for item in expected:
                source = Source(**item['source'])
                slot_id = key+':'+source.key
                c.put('coverage', slot_id, {'id':slot_id, 'selection_id':key, 'source':item['source'],
                      'revision':0, 'acquisition':item['initial'], 'binding':None, 'publication':None,
                      'history':[], 'quality_complete':item['initial']!='REJECTED', 'evidence':item['discovery_evidence']})
        return row

    def snapshot(self, key):
        """Read only. Missing SQL rows are corruption, not invented empty/missing input."""
        c = self.control
        # All writers share this lock; read an internally coherent revision vector.
        with c.lock('coverage:'+key):
            selection = c.get('selections', key)
            if not selection:
                raise ValueError('Unknown durable selection')
            if selection.get('bound', {}).get('schema_version')!='gdelt-selection-v1':
                raise ValueError('Legacy selection has no supported expected-slot contract; preserve it and freeze a new selection ID')
            rows = sorted((r for r in c.rows('coverage') if r['selection_id']==key), key=lambda r:r['id'])
            ids = {key+':'+Source(**e['source']).key for e in selection['bound']['expected']}
            if {r['id'] for r in rows} != ids:
                raise RuntimeError('Incomplete durable coverage ledger; do not infer slot outcomes')
            return {'selection':selection, 'slots':rows, 'revision':digest(rows), 'barrier_scope':'producer-only'}

    def record(self, key, dataset, feed, slot, acquisition, evidence):
        if acquisition not in ACQUISITIONS[:4] or not evidence.get('reason', '').strip():
            raise ValueError('Negative/expected dispositions require explicit reason evidence; bind verified sources separately')
        return self._update(key, dataset+'/'+feed+'/'+slot, {'acquisition':acquisition,
                            'quality_complete':acquisition!='REJECTED', 'evidence':evidence})

    def _update(self, key, slot_key, updates):
        c = self.control
        with c.lock('coverage:'+key), c.transaction():
            row = c.get('coverage', key+':'+slot_key)
            if not row:
                raise ValueError('Slot is not in the frozen expected selection')
            before = {k:v for k,v in row.items() if k not in ('revision','history')}
            after = {**before, **updates}
            if after == before:
                return row
            updated = {**after, 'revision':row['revision']+1,
                       'history':row['history']+[{'revision':row['revision']+1,'at':now(),
                                                'previous':{k:row.get(k) for k in updates},'change':updates}]}
            c.put('coverage', row['id'], updated)
            # Added in Task 2: invalidate accepted consumers in this same transaction.
            from storage.repairs import invalidate
            invalidate(c, 'coverage:'+key+':'+str(updated['id'])+':'+str(updated['revision']), selection_id=key)
            return updated

    def includes(self, key, source_row):
        if not source_row:
            return False
        source = Source(**source_row['source'])
        row = self.control.get('coverage', key+':'+source.key)
        return bool(row and Source(**row['source']).file_id==source.file_id)

    def reconcile(self, key, bronze, publication_ids=()):
        """Verify existing durable evidence; no local directory, PUT or Kafka send."""
        selected_publications = {}
        for pub_id in publication_ids:
            p = self.control.get('publications', pub_id)
            if not p or p['source_version'] in selected_publications:
                raise ValueError('Select one existing publication per source version')
            selected_publications[p['source_version']] = p
        snapshot = self.snapshot(key)
        used = set()
        sources = self.control.rows('sources')
        for slot in snapshot['slots']:
            expected = Source(**slot['source'])
            candidates = [r for r in sources if r['file_id']==expected.file_id and r['state']=='REGISTERED']
            if len(candidates)>1:
                candidates = [r for r in candidates if r.get('selected_by_resolution')]
                if len(candidates)!=1:
                    raise ValueError('Ambiguous source versions; explicit source resolution required')
            if not candidates:
                continue  # Preserve explicitly observed missing/unavailable/rejected state.
            if len(candidates)!=1:
                raise ValueError('Ambiguous source versions; explicit source resolution required')
            row = candidates[0]
            manifest = bronze.registered(row['id'])
            bronze.objects.verify(manifest['object_uri'], manifest['sha256'], manifest['compressed_size_bytes'])
            binding = {'source_version':row['id'], 'file_id':row['file_id'], 'manifest_ref':row['manifest_ref'],
                       'object_uri':manifest['object_uri'], 'sha256':manifest['sha256'],
                       'size':manifest['compressed_size_bytes'], 'valid_empty':manifest['valid_empty'],
                       'registered_at':row['registered_at']}
            updates = {'binding':binding, 'acquisition':'EMPTY' if manifest['valid_empty'] else 'REGISTERED',
                       'quality_complete':row.get('quality')!='DEGRADED' and
                         (not isinstance(row.get('quality'),dict) or not row['quality'].get('rejected'))}
            p = selected_publications.get(row['id'])
            if p is None and slot.get('publication') and slot['publication']['source_version']==row['id']:
                p = self.control.get('publications', slot['publication']['id'])
            if p:
                if p['source_version']!=row['id']:
                    raise ValueError('Publication/source binding mismatch')
                used.add(p['id'])
                proof = {name:p[name] for name in ('id','source_version','state','destination','cursor','bound','barriers') if name in p}
                proof.update(first_offsets=p.get('first_offsets',{}), in_flight=p.get('in_flight',False),
                             unresolved=p.get('unresolved',False),valid_empty=p.get('valid_empty',False))
                if p['state']=='COMPLETE':
                    counts = p['bound']['counts']
                    if p.get('in_flight') or p.get('unresolved') or p['cursor']!=counts['accepted'] or counts['total']!=counts['accepted']+counts['rejected']:
                        raise ValueError('Publication does not prove complete producer delivery')
                    if counts['accepted'] and (not p['barriers'] or any(p.get('first_offsets',{}).get(k,upper)>=upper for k,upper in p['barriers'].items())):
                        raise ValueError('Missing/inconsistent exclusive producer barriers')
                    if (not counts['accepted'] and p['barriers']) or (binding['valid_empty'] and counts['total']):
                        raise ValueError('Zero/empty publication has contradictory counts/barriers')
                    if proof['valid_empty']!=binding['valid_empty']:
                        raise ValueError('Empty-file publication binding mismatch')
                    updates['quality_complete'] &= counts['rejected']==0
                updates['publication'] = proof
            elif slot.get('binding') and slot['binding']['source_version']!=row['id']:
                updates['publication'] = None
            self._update(key, expected.key, updates)
        if {p['id'] for p in selected_publications.values()}-used:
            raise ValueError('Publication not bound to a selected registered source')
        return self.reconstruct(key)

    def reconstruct(self, key):
        result = self.snapshot(key)
        for row in result['slots']:
            p = row.get('publication')
            row['disposition'] = ('PUBLISHED' if row['acquisition'] in ('REGISTERED','EMPTY') and p and
                                  p['state']=='COMPLETE' and not p['in_flight'] and not p['unresolved'] else row['acquisition'])
        return result
