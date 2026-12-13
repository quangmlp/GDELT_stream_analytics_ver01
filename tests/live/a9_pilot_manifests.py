"""Render the attempt-9 Workload Identity / GCS pilot manifests from the deployment render.

The pilot reuses the deployment's own objects rather than hand-written copies:
- the Namespace;
- the bound KSAs `gdelt-ingestion` (writer) and `gdelt-driver` (reader);
- the NetworkPolicies `gdelt-deny-default`, `gdelt-dns` and `gdelt-google-apis`;
- the pod- and container-level security settings of the rendered Jobs
  (`automountServiceAccountToken: false` included).

It adds only:
- a ConfigMap carrying a9_gcs_pilot.py;
- a temporary unannotated KSA `gdelt-pilot-unbound`;
- one small pod per role.

The pilot omits `gdelt-public-downloads`, so the writer can reach Google APIs only through
`gdelt-google-apis`.

Usage (prints a kubectl List as JSON; applies nothing):
  python tests/live/a9_pilot_manifests.py --config A9.json --image IMAGE base
  python tests/live/a9_pilot_manifests.py --config A9.json --image IMAGE pod writer
  python tests/live/a9_pilot_manifests.py --config A9.json --image IMAGE pod reader --object O --sha256 S
"""
import argparse
import copy
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from deployment.kubernetes import PRIVATE_GOOGLE_APIS, render  # noqa: E402
from deployment.settings import validate  # noqa: E402

SCRIPT = Path(__file__).with_name('a9_gcs_pilot.py')
BASE_POLICIES = ('gdelt-deny-default', 'gdelt-dns', 'gdelt-google-apis')
# role -> (component label, service account, template Job whose security settings are copied)
ROLES = {'writer': ('gdelt-ingestion', 'gdelt-ingestion', 'ingestion'),
         'reader': ('driver', 'gdelt-driver', 'probe'),
         'unbound': ('driver', 'gdelt-pilot-unbound', 'probe'),
         'isolated': ('gdelt-verify', 'gdelt-driver', 'verify')}


def _items(r):
    return r['foundation']['items']


def base(c):
    if not c.get('bronze_store'):
        raise ValueError('The pilot needs an attempt-9 configuration with bronze_store')
    r, ns = render(c), c['namespace']
    keep = []
    for i in _items(r):
        k, n = i['kind'], i['metadata']['name']
        if k == 'Namespace' or (k == 'ServiceAccount' and n in ('gdelt-ingestion', 'gdelt-driver')) or (
                k == 'NetworkPolicy' and n in BASE_POLICIES):
            keep.append(copy.deepcopy(i))
    if len(keep) != 6:
        raise ValueError(f'Unexpected render: {[(i["kind"], i["metadata"]["name"]) for i in keep]}')
    labels = _labels(r)
    keep.append({'apiVersion': 'v1', 'kind': 'ServiceAccount', 'automountServiceAccountToken': False,
                 'metadata': {'name': 'gdelt-pilot-unbound', 'namespace': ns, 'labels': {**labels, 'gdelt.io/pilot': 'a9-gcs'}}})
    keep.append({'apiVersion': 'v1', 'kind': 'ConfigMap',
                 'metadata': {'name': 'gdelt-pilot-script', 'namespace': ns, 'labels': {**labels, 'gdelt.io/pilot': 'a9-gcs'}},
                 'data': {'a9_gcs_pilot.py': SCRIPT.read_text()}})
    return keep


def _labels(r):
    l = r['jobs']['probe']['spec']['template']['metadata']['labels']
    return {k: l[k] for k in ('app.kubernetes.io/part-of', 'gdelt.io/deployment')}


def pod(c, role, image, *, run=None, object_name=None, sha256=None):
    b = c['bronze_store']
    component, account, template = ROLES[role]
    r = render(c)
    spec = r['jobs'][template]['spec']['template']['spec']
    container = spec['containers'][0]
    args = ['python3', '/run/pilot/a9_gcs_pilot.py', role, '--bucket', b['bucket'], '--prefix', 'pilot']
    if role != 'isolated':
        email = {'writer': b['writer_gsa'], 'reader': b['reader_gsa'], 'unbound': f'{b["project"]}.svc.id.goog'}[role]
        args += ['--email', email]
        if b['google_apis'] == 'private':
            for cidr in PRIVATE_GOOGLE_APIS:
                args += ['--api-cidr', cidr]
    if run:
        args += ['--run', run]
    if role in ('reader', 'unbound'):
        if not object_name:
            raise ValueError('reader and unbound need --object from the writer output')
        args += ['--object', object_name]
    if role == 'reader':
        args += ['--sha256', sha256]
    return {'apiVersion': 'v1', 'kind': 'Pod', 'metadata': {
        'name': f'gdelt-pilot-{role}', 'namespace': c['namespace'],
        'labels': {**_labels(r), 'app.kubernetes.io/component': component, 'gdelt.io/pilot': 'a9-gcs'}},
        'spec': {
            'serviceAccountName': account,
            'automountServiceAccountToken': spec['automountServiceAccountToken'],
            'enableServiceLinks': spec.get('enableServiceLinks', False),
            'securityContext': copy.deepcopy(spec.get('securityContext', {})),
            'nodeSelector': copy.deepcopy(spec.get('nodeSelector', {})),
            'imagePullSecrets': copy.deepcopy(spec.get('imagePullSecrets', [])),
            'restartPolicy': 'Never',
            'containers': [{
                'name': 'pilot', 'image': image, 'imagePullPolicy': 'IfNotPresent', 'command': args,
                'securityContext': copy.deepcopy(container['securityContext']),
                'resources': {'requests': {'cpu': '100m', 'memory': '128Mi'}, 'limits': {'cpu': '500m', 'memory': '256Mi'}},
                'volumeMounts': [{'name': 'pilot', 'mountPath': '/run/pilot', 'readOnly': True}]}],
            'volumes': [{'name': 'pilot', 'configMap': {'name': 'gdelt-pilot-script'}}]}}


def main(argv=None):
    p = argparse.ArgumentParser()
    p.add_argument('--config', required=True)
    p.add_argument('--image', required=True, help='digest-pinned image with python3 (the attempt-8 application image works)')
    sub = p.add_subparsers(dest='what', required=True)
    sub.add_parser('base')
    q = sub.add_parser('pod')
    q.add_argument('role', choices=tuple(ROLES))
    q.add_argument('--run')
    q.add_argument('--object')
    q.add_argument('--sha256')
    a = p.parse_args(argv)
    if '@sha256:' not in a.image:
        p.error('--image must be digest-pinned')
    c = json.loads(Path(a.config).read_text())
    validate(c)
    items = base(c) if a.what == 'base' else [pod(c, a.role, a.image, run=a.run, object_name=a.object, sha256=a.sha256)]
    print(json.dumps({'apiVersion': 'v1', 'kind': 'List', 'items': items}, indent=1, sort_keys=True))
    return 0


if __name__ == '__main__':
    sys.exit(main())
