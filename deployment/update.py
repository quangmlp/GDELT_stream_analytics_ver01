"""Guarded in-place application-image update for a live deployment (ADR-003 amendment, 2026-12-09).

Only `images.application` (and the rendered `scratch` sizes) may change. The processing artifact must stay equal, so every
frozen epoch's contract remains valid under the new image. The live configuration record
(ConfigMap `gdelt-config`) must match the namespace fingerprint, the rendered change must
touch only the namespace annotation, `gdelt-config`, `spark-master` and `spark-workers`,
and no epoch Job may be unresolved or running. Workers are OnDelete: they are replaced one
at a time; required anti-affinity returns each to its own node.
"""
import json
import time

from .settings import canonical, fingerprint, validate
from .kubernetes import render

ALLOWED_KINDS = {('ConfigMap', 'gdelt-config'), ('Deployment', 'spark-master'), ('StatefulSet', 'spark-workers')}
SPARK = ('spark-master', 'spark-worker')


def _items(c):
    return {(i['kind'], i['metadata']['name']): i for i in render(c)['foundation']['items']}


def rendered_changes(old, new):
    a, b = _items(old), _items(new)
    if set(a) != set(b):
        raise ValueError('Rendered resource set differs; an image update cannot add or remove resources')
    return sorted(k for k in a if canonical(a[k]) != canonical(b[k]))


def live_configuration(c, kube):
    ns = kube(c, ['get', 'namespace', c['namespace'], '--ignore-not-found', '-o', 'json'])
    if not ns:
        raise ValueError('Namespace does not exist')
    if ns['metadata'].get('labels', {}).get('gdelt.io/deployment') != c['deployment_id']:
        raise ValueError('Namespace belongs to another deployment; refusing update')
    record = kube(c, ['get', 'configmap', 'gdelt-config', '--ignore-not-found', '-o', 'json'])
    if not record or 'deployment.json' not in record.get('data', {}):
        raise ValueError('Live configuration record is missing')
    live = json.loads(record['data']['deployment.json'])
    validate(live)
    if ns['metadata'].get('annotations', {}).get('gdelt.io/config-sha256') != fingerprint(live):
        raise ValueError('Live configuration record differs from the namespace fingerprint')
    return live


def check_scope(live, new, *, artifact_transition=False):
    for key in sorted(set(live) | set(new)):
        if key == 'images':
            images = set(live['images']) | set(new['images'])
            other = [k for k in sorted(images) if k != 'application' and live['images'].get(k) != new['images'].get(k)]
            if other:
                raise ValueError('Only the application image may change: ' + ','.join(other))
        elif live.get(key) != new.get(key):
            if key == 'scratch':
                continue  # /work emptyDir sizes; the rendered change is still limited to ALLOWED_KINDS
            if key == 'application_artifact':
                if not artifact_transition:
                    raise ValueError('Processing artifact change requires a new frozen deployment')
                continue  # explicit, owner-invoked transition; per-epoch and per-domain gates keep old epochs read-only
            raise ValueError('Only the application image may change: ' + key)
    if live['images']['application'] == new['images']['application']:
        raise ValueError('Application image is unchanged')
    if artifact_transition and live.get('application_artifact') == new.get('application_artifact'):
        raise ValueError('Artifact transition requested but the processing artifact is unchanged')


def quiescent(c, kube):
    jobs = kube(c, ['get', 'jobs', '-o', 'json'])['items']
    unresolved = sorted(j['metadata']['name'] for j in jobs if not j.get('status', {}).get('completionTime'))
    if unresolved:
        raise ValueError('Unresolved Jobs prevent an image update: ' + ','.join(unresolved))
    pods = kube(c, ['get', 'pods', '-o', 'json'])['items']
    active = sorted(p['metadata']['name'] for p in pods
                    if p['metadata'].get('labels', {}).get('job-name') and p['status'].get('phase') in ('Pending', 'Running'))
    if active:
        raise ValueError('Active Job pods prevent an image update: ' + ','.join(active))
    return pods


def spark_pods(pods):
    return [p for p in pods if p['metadata'].get('labels', {}).get('app.kubernetes.io/component') in SPARK]


def identity(p):
    c = p['status'].get('containerStatuses') or [{}]
    return {'name': p['metadata']['name'], 'uid': p['metadata']['uid'], 'node': p['spec'].get('nodeName'),
            'image': p['spec']['containers'][0]['image'], 'ready': bool(c[0].get('ready')),
            'restarts': c[0].get('restartCount')}


def wait_ready(c, kube, select, image, sleep, timeout):
    deadline = time.monotonic() + timeout
    while True:
        pods = [p for p in kube(c, ['get', 'pods', '-o', 'json'])['items'] if select(p)]
        if pods and all(identity(p)['ready'] and p['spec']['containers'][0]['image'] == image
                        and not p['metadata'].get('deletionTimestamp') for p in pods):
            return pods
        if time.monotonic() >= deadline:
            raise TimeoutError('Pods did not become Ready on the new image')
        sleep(5)


def update_image(c, execute, kube, *, sleep=time.sleep, timeout=600, artifact_transition=False):
    validate(c)
    live = live_configuration(c, kube)
    image = c['images']['application']
    if fingerprint(live) == fingerprint(c):
        # Configuration applied: finish an interrupted roll (master recreate or OnDelete workers).
        pods = spark_pods(kube(c, ['get', 'pods', '-o', 'json'])['items'])
        pending = sorted(identity(p)['name'] for p in pods if p['spec']['containers'][0]['image'] != image)
        if not pending:
            return {'action': 'NO_CHANGE', 'config_sha256': fingerprint(c)}
        quiescent(c, kube)
        if not execute:
            return {'action': 'RESUME_PLAN', 'config_sha256': fingerprint(c), 'pending_pods': pending,
                    'spark_pods_before': [identity(p) for p in pods]}
        return {'action': 'RESUMED', 'config_sha256': fingerprint(c), 'pending_pods': pending,
                **roll(c, kube, pods, image, sleep, timeout)}
    check_scope(live, c, artifact_transition=artifact_transition)
    changes = rendered_changes(live, c)
    allowed = ALLOWED_KINDS | {('Namespace', c['namespace'])}
    if not set(changes) <= allowed:
        raise ValueError('Rendered change exceeds an image update: ' + ','.join(k + '/' + n for k, n in changes if (k, n) not in allowed))
    before = quiescent(c, kube)
    plan = {'from_config_sha256': fingerprint(live), 'to_config_sha256': fingerprint(c),
            'from_image': live['images']['application'], 'to_image': c['images']['application'],
            'application_artifact': c['application_artifact'], 'resources': [k + '/' + n for k, n in changes],
            'spark_pods_before': [identity(p) for p in spark_pods(before)]}
    if live.get('application_artifact') != c['application_artifact']:
        plan['artifact_transition'] = {'from': live['application_artifact'], 'to': c['application_artifact']}
    if not execute:
        return {'action': 'PLAN_ONLY', **plan}
    items = [i for k, i in _items(c).items() if k in set(changes)]
    kube(c, ['apply', '-f', '-', '-o', 'json'], body={'apiVersion': 'v1', 'kind': 'List', 'items': items})
    return {'action': 'UPDATED', **plan, **roll(c, kube, spark_pods(before), image, sleep, timeout)}


def roll(c, kube, pods, image, sleep, timeout):
    """Master (Recreate) first, then each worker not yet on the image, one at a time."""
    component = lambda name: (lambda p: p['metadata'].get('labels', {}).get('app.kubernetes.io/component') == name)
    wait_ready(c, kube, component('spark-master'), image, sleep, timeout)
    workers = sorted(identity(p)['name'] for p in pods
                     if p['metadata']['labels']['app.kubernetes.io/component'] == 'spark-worker')
    current = {identity(p)['name']: p['spec']['containers'][0]['image']
               for p in spark_pods(kube(c, ['get', 'pods', '-o', 'json'])['items'])}
    for name in workers:
        if current.get(name) == image:
            wait_ready(c, kube, lambda p, n=name: p['metadata']['name'] == n, image, sleep, timeout)
            continue
        kube(c, ['delete', 'pod', name, '--wait=true'], parse=False)
        wait_ready(c, kube, lambda p, n=name: p['metadata']['name'] == n, image, sleep, timeout)
    after = spark_pods(kube(c, ['get', 'pods', '-o', 'json'])['items'])
    if not after or any(p['spec']['containers'][0]['image'] != image for p in after):
        raise ValueError('Spark pods are not all on the new image')
    nodes = [identity(p)['node'] for p in after if p['metadata']['labels']['app.kubernetes.io/component'] == 'spark-worker']
    if len(set(nodes)) != len(nodes):
        raise ValueError('Workers share a node after the update')
    return {'spark_pods_after': [identity(p) for p in after],
            'note': 'Confirm worker registration with the probe Job after the update'}
