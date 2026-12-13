"""C5 deployment-aware recovery for an unresolved driver attempt (H1 markers; H2 node fencing).

Stop is never inferred from a remote PID, a Job status alone or an expired lease. Recovery
needs two independent proofs, both recorded:
- **Kubernetes proof** (control machine, `kube_proof`): every driver pod of the deployment is
  terminated, and the node it ran on is Ready. If that node is unreachable, the attempt stays
  blocked unless the node has been fenced: its Node object is gone from the API after the
  operator stopped or deleted the VM (H2).
- **Spark proof** (in-cluster, `spark_proof`): the master has no active `gdelt-m04`
  application and no worker runs an executor.
In-cluster `recover` then refuses stale identity (config, artifact or contract changed since the
attempt), an owner older than the attempt, an expired claim bound to pending work, and
truncated/expired checkpoint offsets. Only then does it record the resolution and release
the canonical owner that the attempt itself claimed, with the existing release API. The
same binding (contract, epoch root, checkpoint) can then be retried.
"""
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path

PROOF_SCHEMA = 'gdelt-c5-stop-proof-v1'


def kube_proof(pods, nodes, *, fenced=(), stopped=(), at=None):
    """Pods/Nodes as returned by the API. Raises when stop is not proven at the Kubernetes level."""
    drivers = [p for p in pods if p['metadata'].get('labels', {}).get('app.kubernetes.io/component') == 'driver'
               and p['metadata'].get('labels', {}).get('job-name')]
    ready = {n['metadata']['name']: any(c['type'] == 'Ready' and c['status'] == 'True' for c in n['status'].get('conditions', []))
             for n in nodes}
    records, problems = [], []
    for p in drivers:
        status = (p['status'].get('containerStatuses') or [{}])[0]
        terminated = status.get('state', {}).get('terminated')
        node = p['spec'].get('nodeName')
        record = {'pod': p['metadata']['name'], 'uid': p['metadata']['uid'], 'node': node, 'phase': p['status'].get('phase'),
                  'job': p['metadata']['labels']['job-name'], 'terminated': terminated and {k: terminated.get(k) for k in
                  ('exitCode', 'reason', 'startedAt', 'finishedAt', 'containerID')}}
        if p['metadata'].get('deletionTimestamp') or p['status'].get('phase') not in ('Failed', 'Succeeded') or not terminated:
            problems.append(f"driver pod {record['pod']} is not terminated ({record['phase']})")
        if node in ready and not ready[node]:
            problems.append(f'node {node} of driver pod {record["pod"]} is not Ready; fence it (stop the VM and remove the Node) first')
        if node not in ready:
            if node in fenced:
                record['node_fenced'] = True
            else:
                problems.append(f'node {node} of driver pod {record["pod"]} is absent; pass it as fenced only after stopping the VM')
        records.append(record)
    # A hung driver is stopped by graceful deletion: the API server removes the pod object only after
    # the kubelet confirms its containers terminated. Force deletion skips that and never counts.
    present = {p['metadata']['uid'] for p in pods}
    for r in stopped:
        if r.get('schema') != 'gdelt-c5-stop-record-v1' or r.get('method') != 'graceful-delete':
            problems.append(f"stop record for {r.get('pod')} is not a graceful deletion");continue
        if not (r.get('node_ready_before') and r.get('node_ready_after')):
            problems.append(f"stop record for {r.get('pod')}: node was not Ready during deletion");continue
        if not r.get('removed_confirmed'):
            problems.append(f"stop record for {r.get('pod')}: removal not confirmed");continue
        if r['uid'] in present:
            problems.append(f"stopped pod {r['pod']} is still present");continue
        if not ready.get(r['node']):
            problems.append(f"node {r['node']} of stopped pod {r['pod']} is not Ready now");continue
        records.append({'pod': r['pod'], 'uid': r['uid'], 'node': r['node'], 'stopped_by': 'graceful-delete',
                        'removed_at': r.get('removed_at'), 'record_sha256': r.get('record_sha256')})
    for name in fenced:
        if name in ready:
            problems.append(f'node {name} is claimed fenced but still registered')
    if problems:
        raise ValueError('Stop not proven: ' + '; '.join(problems))
    return {'schema': PROOF_SCHEMA, 'collected_at': at or datetime.now(timezone.utc).isoformat(), 'driver_pods': records,
            'nodes': ready, 'fenced_nodes': sorted(fenced),
            'note': 'Kubernetes object state only; remote PIDs are never evidence'}


def spark_proof(fetch, master_url, application='gdelt-m04'):
    master = fetch(master_url)
    active = [a['id'] for a in master.get('activeapps', []) if a.get('name') == application]
    workers, problems = [], []
    if active:
        problems.append('active Spark applications ' + ','.join(active))
    for w in master.get('workers', []):
        state = fetch(w['webuiaddress'].rstrip('/') + '/json/')
        running = [e.get('appid') for e in state.get('executors', [])]
        workers.append({'id': w['id'], 'state': w.get('state'), 'running_executors': running})
        if running:
            problems.append(f"worker {w['id']} still runs executors for {','.join(sorted(set(running)))}")
    if not workers:
        problems.append('no workers reported by the master')
    if problems:
        raise ValueError('Stop not proven: ' + '; '.join(problems))
    return {'active_applications': active, 'workers': workers}


def recover(work, proof, *, control, config_sha256, artifact, fetch, master_url, validate_offsets, now):
    """In-cluster: resolve every unresolved attempt of this epoch root, or raise without writing anything."""
    from storage.local import atomic_json
    from .node import unresolved_attempts
    work = Path(work)
    if proof.get('schema') != PROOF_SCHEMA:
        raise ValueError('Unknown stop proof')
    pending = unresolved_attempts(work)
    if not pending:
        raise ValueError('No unresolved driver attempt on this epoch root')
    contract_raw = (work / 'contract.json').read_bytes();contract = json.loads(contract_raw)
    contract_sha = hashlib.sha256(contract_raw).hexdigest()
    pod_uids = {p['uid'] for p in proof['driver_pods']}
    for a in pending:
        if a.get('pod_uid') not in pod_uids:
            raise ValueError(f"Ambiguous driver loss: attempt {a['attempt_id']} pod is not in the Kubernetes proof")
        if (a.get('config_sha256'), a.get('artifact'), a.get('contract_sha256')) != (config_sha256, artifact, contract_sha):
            raise ValueError(f"Stale identity: attempt {a['attempt_id']} ran with a different config, artifact or contract")
    spark = spark_proof(fetch, master_url)
    owner = control.get('owners', 'canonical')
    first = min(a['started_at'] for a in pending)
    release = None
    if owner and owner.get('state') == 'RUNNING':
        if owner['started_at'] < first:
            raise ValueError('Owner predates the unresolved attempt; it belongs to another writer')
        release = owner['token']
    gold = contract['gold_namespace']
    claim = control.get('heads', 'm06:claim:' + gold)
    pending_plans = [d for d in control.rows('dirty') if d.get('query_epoch') == contract['query_epoch']
                     and d.get('state', 'COMPLETE') != 'COMPLETE' and d.get('claim')]
    if claim and pending_plans and datetime.fromisoformat(claim['lease_until']) <= now:
        raise ValueError('Expired claim bound to pending work: a reviewed fresh-claim protocol is required, not a retry')
    validate_offsets(contract, work / 'execution' / 'checkpoint')  # raises when offsets are missing/truncated
    resolution = {'resolved_at': now.isoformat(), 'kubernetes_proof': proof, 'spark_proof': spark,
                  'owner_released': bool(release), 'owner_token': release, 'contract_sha256': contract_sha,
                  'checks': ['pod terminated + node Ready or fenced', 'no Spark application or executor',
                             'identity unchanged', 'no expired pending claim', 'checkpoint offsets retained']}
    if release:
        control.release_owner('canonical', release, previous_owner_stopped=True)
    for a in pending:
        atomic_json(work / 'execution' / 'attempts' / (a['attempt_id'] + '.resolved.json'), {**resolution, 'attempt_id': a['attempt_id']})
    return {'resolved': [a['attempt_id'] for a in pending], 'owner_released': bool(release), 'spark': spark}
