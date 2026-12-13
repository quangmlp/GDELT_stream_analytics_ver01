"""C4 serialized completion and publication for one domain (composes existing M06 and M07 gates).

Serving for a domain epoch is authorized only when its complete final scope agrees across
the query head, Silver head, scope, Gold head and the accepted Gold operation, with no
running owner, pending dirty work or unfinished repair (`gate`). Only the domain's latest
epoch may serve, so an older epoch can never cut the scope back. Domain epoch states:
PREPARED → AUTHORIZING (gate passed) → ACTIVE (M07 publish succeeded) → COMPLETE
(verification passed). A retried step re-checks the same gate; M07 itself reconciles
authorized/active releases and keeps one sequence per Gold namespace.
"""
import json
from pathlib import Path

from storage.local import atomic_json, locked, now

ORDER = ('PREPARED', 'AUTHORIZING', 'ACTIVE', 'COMPLETE')


def gate(control, contract):
    """Return the agreed final-scope facts or raise ValueError listing every disagreement."""
    key, versions = contract['query_epoch'], sorted(contract['publications'])
    ends, silver, gold_ns = sorted(contract['ends']), contract['silver_namespace'], contract['gold_namespace']
    head = lambda i: control.get('heads', i)
    query, silver_head = head('m06:query:' + key), head(silver)
    scope, gold = head('m06:scope:' + gold_ns), head('gold:' + gold_ns)
    problems = []
    if not query or sorted(query.get('complete_versions', [])) != versions:
        problems.append('not every frozen source version is complete')
    if not silver_head or sorted(silver_head.get('source_versions', [])) != versions or \
            sorted(silver_head.get('complete_source_versions', [])) != versions:
        problems.append('Silver head does not hold exactly the frozen population')
    if not scope or sorted(scope.get('ends', [])) != ends:
        problems.append('scope endpoints differ from the contract endpoints')
    if not gold or not scope or gold.get('generation_id') != scope.get('generation_id'):
        problems.append('Gold head is not the final scope generation')
    op = control.get('operations', gold['operation_id']) if gold else None
    plan = (op or {}).get('plan', {})
    if not op or op.get('state') != 'COMPLETE' or op.get('generation_state') != 'ACCEPTED':
        problems.append('final Gold generation is not accepted')
    elif plan.get('silver_head') != silver or sorted(plan.get('ends', [])) != ends or sorted(plan.get('source_versions', [])) != versions:
        problems.append('accepted Gold does not pin this epoch\'s Silver head, endpoints and versions')
    owner = control.get('owners', 'canonical')
    if owner and owner.get('state') == 'RUNNING':
        problems.append('canonical owner is RUNNING')
    if any(d.get('query_epoch') == key and d.get('state', 'COMPLETE') != 'COMPLETE' for d in control.rows('dirty')):
        problems.append('pending dirty work for this epoch')
    if gold and any(r.get('gold_head') == gold['id'] and r.get('state') != 'COMPLETE' for r in control.rows('repairs')):
        problems.append('unfinished repair on the Gold head')
    if problems:
        raise ValueError('Incomplete final scope: ' + '; '.join(problems))
    return {'query_epoch': key, 'generation_id': gold['generation_id'], 'operation_id': gold['operation_id'],
            'silver_namespace': silver, 'gold_namespace': gold_ns, 'ends': ends, 'source_versions': len(versions)}


def domain_of(work):
    """(domain record path, epoch key) for a domain epoch root, or None for the legacy layout."""
    work = Path(work)
    if work.parent.name != 'epochs' or not (work / 'epoch.json').is_file():
        return None
    epoch = json.loads((work / 'epoch.json').read_text())
    return work.parent.parent / 'domains' / (epoch['domain'] + '.json'), epoch['key']


def advance(work, state, evidence=None, *, allowed_from):
    """Move the domain epoch to `state`; it must be the domain's latest epoch and in `allowed_from` (or already there)."""
    found = domain_of(work)
    if found is None:
        return None
    path, key = found
    with locked(path.parent):
        domain = json.loads(path.read_text())
        latest = domain['epochs'][-1]
        if latest['key'] != key:
            raise ValueError('Implicit scope cutover refused: epoch ' + key + ' is not the domain\'s latest epoch')
        if latest['state'] != state and latest['state'] not in allowed_from:
            raise ValueError(f"Epoch {key} is {latest['state']}; expected one of {allowed_from}")
        if latest['state'] != state:
            latest.setdefault('history', []).append({'from': latest['state'], 'to': state, 'at': now()})
        latest.update(state=state, updated_at=now())
        if evidence:
            latest.setdefault('evidence', {}).update(evidence)
        atomic_json(path, domain)
        return latest


def authorize(work, control):
    """Before M07 publish: the final-scope gate must pass and the epoch must be the latest PREPARED/AUTHORIZING/ACTIVE."""
    contract = json.loads((Path(work) / 'contract.json').read_text())
    facts = gate(control, contract)
    found = domain_of(work)
    current = json.loads(found[0].read_text())['epochs'][-1]['state'] if found else None
    if current in ('AUTHORIZING', 'ACTIVE', 'COMPLETE'):
        advance(work, current, {'gate_rechecked_at': now()}, allowed_from=())  # retry: re-check, never regress
    else:
        advance(work, 'AUTHORIZING', {'gate': facts}, allowed_from=('PREPARED',))
    return facts


def published(work):
    """After a successful M07 publish: record the active publication for the domain epoch."""
    records = [json.loads(p.read_text()) for p in sorted((Path(work) / 'serving').glob('*.json')) if not p.name.startswith('failure-')]
    passed = [r for r in records if r.get('result') == 'PASS']
    if not passed:
        raise ValueError('No successful serving record for this epoch')
    latest = max(passed, key=lambda r: r['finished_at'])
    found = domain_of(work)
    if found is not None:
        path, key = found
        with locked(path.parent):
            current = json.loads(path.read_text())['epochs'][-1]
        if current['key'] == key and current['state'] == 'COMPLETE':
            # Idempotent retry of a COMPLETE epoch: a no-op only when the re-publish reproduced exactly the recorded
            # publication and activation sequence of a verified epoch. Anything else is inconsistent and refused;
            # the state never regresses to ACTIVE.
            evidence = current.get('evidence', {})
            recorded = (evidence.get('publication_id'), evidence.get('activation_sequence'))
            observed = (latest['publication_id'], latest['activation']['sequence'])
            if not evidence.get('verification_result_sha256'):
                raise ValueError(f'Epoch {key} is COMPLETE without a verification record; refusing retry')
            if recorded != observed:
                raise ValueError(f'Retry of COMPLETE epoch {key} does not match its recorded publication '
                                 f'{recorded}; observed {observed}')
            return current
    return advance(work, 'ACTIVE', {'publication_id': latest['publication_id'], 'activation_sequence': latest['activation']['sequence']},
                   allowed_from=('AUTHORIZING',))


def verified(work):
    """After a passing first verification: the domain epoch is COMPLETE (a successor may now be admitted)."""
    import hashlib
    result = Path(work) / 'verification' / 'verification-result.json'
    if json.loads(result.read_text()).get('result') != 'PASS':
        raise ValueError('Verification did not pass')
    return advance(work, 'COMPLETE', {'verification_result_sha256': hashlib.sha256(result.read_bytes()).hexdigest()},
                   allowed_from=('ACTIVE',))


def verify_epoch(work, identities, output, *, control=None, reader=None, dashboard=None, clock=None):
    """B3/B4 reader verification for a cumulative domain epoch.

    The same checks as the single-slot harness (`serving.real.run(verify_only=True)`),
    generalized to the contract's publications and its latest endpoint. It lives here so
    `serving/` (whose digest is part of every publication ID) stays unchanged.
    """
    import sys
    import time
    from datetime import datetime
    from storage.local import atomic_json as write
    from serving.projection import digest_sorted, row_hash
    work, output = Path(work), Path(output)
    contract = json.loads((work / 'contract.json').read_text())
    started, begun = now(), time.monotonic()
    if control is None:
        from storage.config import Settings as StorageSettings
        from storage.control import Control
        control = Control(StorageSettings.environment('CANONICAL').control_dsn)
    if reader is None:
        from serving.config import Settings
        from serving.clickhouse.client import Client
        reader = Client(Settings.environment('reader'))
    if dashboard is None:
        from serving.dashboard.verify import run as dashboard
    gold, versions = contract['gold_namespace'], sorted(contract['publications'])
    try:
        scope = {'scope': gold}
        releases = reader.query('SELECT * FROM active_releases WHERE scope={scope:String}', scope)
        if len(releases) != 1:
            raise ValueError('Exactly one active release is required for the domain scope')
        release, head = releases[0], control.get('heads', 'gold:' + gold)
        if not head or release['source_generation'] != head['generation_id']:
            raise ValueError('Active release is not the accepted Gold head')
        silver = control.get('heads', contract['silver_namespace'])
        if not silver or sorted(silver['complete_source_versions']) != versions:
            raise ValueError('Silver head does not complete exactly the frozen population')
        receipt = next((r for r in control.rows('heads') if r.get('plan', {}).get('publication_id') == release['publication_id']), None)
        if receipt is None:
            raise ValueError('No publication receipt for the active release')
        counts = {}
        for name, inventory in receipt['plan']['inventory'].items():
            # Streamed row by row: the active relation is never held in memory (same digest() definition).
            hashes = sorted(row_hash(r) for r in reader.stream('SELECT * FROM active_' + name + ' WHERE scope={scope:String}', scope))
            if digest_sorted(hashes) != (inventory['count'], inventory['sha256']):
                raise ValueError('Active ' + name + ' rows differ from the publication inventory')
            counts[name] = len(hashes)
        bursts = reader.query("SELECT eligibility,count() AS rows,max(support) AS max_support FROM active_bursts "
                              "WHERE scope={scope:String} GROUP BY eligibility ORDER BY eligibility", scope)
        if any(row['eligibility'] == 'RANKED' for row in bursts):
            raise ValueError('Hours of data must not qualify a historical burst')
        endpoint = datetime.fromisoformat(max(contract['ends'])).strftime('%Y-%m-%d %H:%M:%S.000000')
        panels = dashboard(gold, release['publication_id'], endpoint, expect_ranked=False)
        write(output / 'dashboard-result.json', panels)
        result = {'result': 'PASS', 'started_at': started, 'finished_at': now(), 'command': sys.argv, 'commands': None,
                  'execution_identities': identities, 'duration_seconds': time.monotonic() - begun, 'verification_only': True,
                  'scope': gold, 'publication_id': release['publication_id'], 'source_generation': release['source_generation'],
                  'topic_inventory': contract['destination'], 'checkpoint': str(work / 'execution' / 'checkpoint'),
                  'micro_batches': len(list((work / 'execution' / 'checkpoint.batches').glob('*.complete.json'))),
                  'counts': counts, 'canonical_counts': silver['canonical_counts'], 'baseline_eligibility': bursts,
                  'dashboard': panels, 'endpoint': endpoint, 'source_versions': len(versions), 'ends': sorted(contract['ends']),
                  'historical_qualification': 'Cumulative domain epoch of hours of real data; no eligible 28-day training or burst claim'}
        write(output / 'verification-result.json', result)
        print('Domain epoch M06/M07/M08 PASS', output, flush=True)
        return result
    finally:
        control.close()
