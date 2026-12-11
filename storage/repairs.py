"""Durable bounded invalidation. Continuous scheduling and consumer offsets are M06."""
from storage.control import now
from storage.manifests import serialize, sha256


def invalidate(control, event, *, silver_head=None, selection_id=None, gold_head=None):
    """Called inside the input-change transaction; retrying an event does not advance it twice."""
    result = []
    for head in control.rows('heads'):
        if head.get('kind')!='gold-generation':
            continue
        operation = control.get('operations', head['operation_id'])
        plan = operation['plan']
        scope = plan['silver_input'].get('namespace', plan['silver_head'])
        if not ((silver_head is not None and silver_head in (scope,plan['silver_head'])) or
                (selection_id is not None and selection_id==plan.get('selection_id')) or
                (gold_head is not None and gold_head==head['id'])):
            continue
        key = 'repair:'+head['id']
        with control.lock(key):
            old = control.get('repairs', key)
            if old and event in old['events']:
                result.append(old)
                continue
            inventory = dependency_inventory(control, plan['namespace'])
            work = {**(old or {}), 'id':key, 'gold_head':head['id'], 'namespace':plan['namespace'],
                    'silver_head':plan['silver_head'], 'selection_id':plan.get('selection_id'),
                    'ends':inventory['ends'] or plan['ends'], 'revision':old['revision']+1 if old else 1,
                    'state':'PENDING', 'events':(old['events'] if old else [])+[event],
                    'attempts':old['attempts'] if old else [], 'updated_at':now(),
                    'dependencies':inventory}
            control.put('repairs', key, work)
            result.append(work)
    return result


def source_revision(control, versions):
    """Independent registry/quality revision, including conflicting versions of selected files."""
    rows = control.rows('sources')
    files = {r['file_id'] for r in rows if r['id'] in versions}
    selected = [{k:r.get(k) for k in ('id','file_id','state','manifest_ref','quality','selected_by_resolution','registered_at')}
                for r in rows if r['file_id'] in files]
    return sha256(serialize(sorted(selected, key=lambda r:r['id'])))


def bindings(control, head_key, versions, selection_id=None):
    from storage.coverage import Coverage
    return {'silver':sha256(serialize(control.get('heads', head_key))),
            'source_quality':source_revision(control, versions),
            'coverage':Coverage(control).snapshot(selection_id)['revision'] if selection_id else None}


def dependency_inventory(control, namespace):
    """Conservative finite range: every previously accepted endpoint in this namespace."""
    operations = [r for r in control.rows('operations') if r.get('generation_state')=='ACCEPTED' and
                  r['plan']['namespace']==namespace]
    return {'generations':sorted(r['id'] for r in operations),
            'ends':sorted({end for r in operations for end in r['plan']['ends']}),
            'training_days':28,
            'scope':'all published endpoints, their 28-day training windows and dependent scores'}


def complete(control, reference, generation):
    if reference is None:
        return
    row = control.get('repairs', reference['id'])
    if not row or row['revision']!=reference['revision']:
        raise RuntimeError('Repair invalidated; do not clear newer pending work')
    row.update(state='COMPLETE', completed_revision=reference['revision'], generation_id=generation,
               updated_at=now())
    row['attempts'][-1].update(state='COMPLETE', generation_id=generation)
    control.put('repairs', row['id'], row)


class Repairs:
    def __init__(self, control):
        self.control = control

    def plan(self, namespace, event, reason):
        if not event.strip() or not reason.strip():
            raise ValueError('Stable correction event ID and reason required')
        head_key = 'gold:'+namespace
        head = self.control.get('heads', head_key)
        if not head or head.get('kind')!='gold-generation':
            raise ValueError('Plan repairs only for an existing accepted Gold scope')
        operation = self.control.get('operations', head['operation_id'])
        if operation.get('generation_state')!='ACCEPTED':
            raise ValueError('Repair target is not accepted')
        with self.control.transaction():
            rows = invalidate(self.control, event, silver_head=operation['plan']['silver_head'])
            result = next(r for r in rows if r['gold_head']==head_key)
            # Reason is part of durable evidence, not the idempotency key.
            reasons = result.setdefault('event_reasons', {})
            if event in reasons and reasons[event]!=reason:
                raise ValueError('Correction identity reused with a different reason')
            if event not in reasons:
                reasons[event] = reason
                self.control.put('repairs', result['id'], result)
            return result

    def run(self, key, gold, as_of, fault=lambda stage: None):
        from storage.gold import utc
        as_of = utc(as_of).isoformat()
        c = self.control
        with c.lock(key), c.transaction():
            work = c.get('repairs', key)
            if not work or work['namespace']!=gold.namespace:
                raise ValueError('Unknown repair or wrong Gold namespace')
            if work['state']=='COMPLETE' and work.get('completed_revision')==work['revision']:
                return c.get('operations', work['generation_id'])
            existing = next((a for a in work['attempts'] if a['revision']==work['revision']), None)
            if existing and existing['as_of']!=as_of:
                raise ValueError('Retry must use the frozen repair as-of clock')
            if not existing:
                work['attempts'].append({'revision':work['revision'],'as_of':as_of,'state':'RUNNING','started_at':now()})
            work.update(state='RUNNING', updated_at=now())
            c.put('repairs', key, work)
            reference = {'id':key,'revision':work['revision']}
        fault('PLANNED')
        # Gold owns canonical serialization and atomically accepts/completes this revision.
        return gold.run(work['ends'], as_of, work['silver_head'], selection_id=work.get('selection_id'),
                        repair=reference, fault=fault)


def fence(control, versions, selection_id=None, repair=None):
    """Short acceptance fence; source writers, coverage writers and invalidators share these locks."""
    from contextlib import ExitStack
    stack = ExitStack()
    try:
        rows = control.rows('sources')
        files = sorted({r['file_id'] for r in rows if r['id'] in versions})
        for file_id in files:
            stack.enter_context(control.lock('acquire:'+file_id))
        if selection_id:
            stack.enter_context(control.lock('coverage:'+selection_id))
        if repair:
            stack.enter_context(control.lock(repair['id']))
        return stack
    except BaseException:
        stack.close()
        raise


def pending(control, plan, reference=None):
    if control.get('heads',plan['silver_head'])!=plan['silver_input']:
        return True
    expected = plan.get('revision_bindings')
    if expected and bindings(control, plan['silver_head'], plan['source_versions'], plan.get('selection_id'))!=expected:
        return True
    if reference:
        row = control.get('repairs', reference['id'])
        if not row or row['revision']!=reference['revision']:
            return True
    return False
