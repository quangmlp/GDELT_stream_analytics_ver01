"""Stage A control-machine toolkit. Plans by default; mutations require --execute."""
import argparse
import base64
import copy
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

from .settings import SECRET_KEYS, ROOT, canonical, example, fingerprint, load, cpu, memory
from .kubernetes import render


def kube(c,args,*,body=None,missing=False,parse=True):
    command=['kubectl','--context',c['context'],'--namespace',c['namespace'],*args]
    result=subprocess.run(command,input=None if body is None else canonical(body),capture_output=True)
    if result.returncode:
        # Kubernetes error output can include Secret request bodies. Never echo it.
        raise RuntimeError('kubectl '+args[0]+' failed; inspect access/resource prerequisites directly')
    # Some verbs (delete) print text, not JSON; callers opt out of parsing explicitly.
    if not parse:return None
    return json.loads(result.stdout) if result.stdout.strip() else None


def owned(c,*,required=True):
    ns=kube(c,['get','namespace',c['namespace'],'--ignore-not-found','-o','json'])
    if not ns:
        if required:raise ValueError('Namespace does not exist; apply foundation first')
        return
    if ns['metadata'].get('labels',{}).get('gdelt.io/deployment')!=c['deployment_id']:
        raise ValueError('Namespace belongs to another deployment; refusing adoption')
    sha=ns['metadata'].get('annotations',{}).get('gdelt.io/config-sha256')
    if sha!=fingerprint(c):raise ValueError('Namespace configuration differs; explicit reviewed update required')


def preflight(c,cluster=False):
    result={'configuration':'VALID','config_sha256':fingerprint(c),'kubectl':bool(shutil.which('kubectl')),
        'scope':'repository checks only; no deployment qualification'}
    if not cluster:return result
    if not result['kubectl']:raise ValueError('Install a kubectl matching the selected cluster minor')
    version=kube(c,['version','-o','json'])['serverVersion']['gitVersion'].removeprefix('v')
    if version!=c['kubernetes_version']:raise ValueError('Actual Kubernetes version differs from frozen target')
    storage=kube(c,['get','storageclass',c['storage_class'],'-o','json'])
    if storage.get('reclaimPolicy')!='Retain':raise ValueError('Use a Retain StorageClass for authoritative PVCs')
    nodes=kube(c,['get','nodes','-o','json'])['items']
    pods=kube(c,['get','pods','--all-namespaces','-o','json'])['items']
    available={}
    desired={'spark-worker':2,**{name:1 for name in ('driver','spark-master','postgres','seaweedfs','kafka','clickhouse','grafana')}}
    existing={}
    for p in pods:
        if p.get('metadata',{}).get('namespace')!=c['namespace'] or p.get('metadata',{}).get('labels',{}).get('gdelt.io/deployment')!=c['deployment_id'] or p['status'].get('phase') in ('Succeeded','Failed'):continue
        role=p['metadata'].get('labels',{}).get('app.kubernetes.io/component')
        if role in EPOCH_COMPONENTS:role='driver'
        if role in desired:
            existing[role]=existing.get(role,0)+1
            if existing[role]>desired[role]:raise ValueError('Unexpected overlapping owned pods: '+role)
            # Re-accounting owned pods at the desired footprint is safe only if
            # their actual requests do not exceed that footprint (e.g. sidecars).
            containers=p['spec'].get('containers',[])+p['spec'].get('initContainers',[])
            actual_cpu=sum(cpu(x.get('resources',{}).get('requests',{}).get('cpu','0')) for x in containers)
            actual_memory=sum(memory(x.get('resources',{}).get('requests',{}).get('memory','0Mi')) for x in containers)
            overhead=p['spec'].get('overhead',{})
            actual_cpu+=cpu(overhead.get('cpu','0'));actual_memory+=memory(overhead.get('memory','0Mi'))
            expected=c['resources'][role]['requests']
            if actual_cpu>cpu(expected['cpu']) or actual_memory>memory(expected['memory']):
                raise ValueError('Owned pod requests exceed frozen resource profile: '+role)
    for n in nodes:
        if n['spec'].get('unschedulable') or not any(x['type']=='Ready' and x['status']=='True' for x in n['status']['conditions']):continue
        alloc=n['status']['allocatable'];name=n['metadata']['name']
        # Kubernetes reports node memory in Ki, unlike configured pod quantities.
        def mem(value):
            if value.endswith('Ki'):return int(value[:-2])*1024
            return memory(value)
        free=[cpu(alloc['cpu']),mem(alloc['memory'])]
        for p in pods:
            if p['spec'].get('nodeName')!=name or p['status'].get('phase') in ('Succeeded','Failed'):continue
            if p.get('metadata',{}).get('namespace')==c['namespace'] and p.get('metadata',{}).get('labels',{}).get('gdelt.io/deployment')==c['deployment_id']:
                role=p['metadata']['labels'].get('app.kubernetes.io/component')
                if role in desired or role in EPOCH_COMPONENTS:continue
            regular=[x.get('resources',{}).get('requests',{}) for x in p['spec'].get('containers',[])]
            init=[x.get('resources',{}).get('requests',{}) for x in p['spec'].get('initContainers',[])]
            # Conservative reserve: sum init and regular requests, including sidecars.
            for r in regular+init:
                free[0]-=cpu(r.get('cpu','0'));free[1]-=mem(r.get('memory','0Mi'))
            overhead=p['spec'].get('overhead',{})
            free[0]-=cpu(overhead.get('cpu','0'));free[1]-=mem(overhead.get('memory','0Mi'))
        available[name]={'free':free,'labels':n['metadata']['labels'],'taints':n['spec'].get('taints',[])}
    def matching(pool):return [(name,n) for name,n in available.items() if all(n['labels'].get(k)==v for k,v in c['node_selectors'][pool].items()) and not any(t.get('effect') in ('NoSchedule','NoExecute') for t in n['taints'])]
    compute=matching('compute');services=matching('services')
    if len(compute)<2:raise ValueError('Two distinct Ready untainted compute nodes required')
    selected=[]
    tasks=[('compute','spark-worker'),('compute','spark-worker')]+[('services',x) for x in ('driver','spark-master','postgres','seaweedfs','kafka','clickhouse','grafana')]
    for pool,role in tasks:
        r=c['resources'][role]['requests'];need=[cpu(r['cpu']),memory(r['memory'])]
        candidates=matching(pool)
        if role=='spark-worker':candidates=[x for x in candidates if x[0] not in selected]
        fits=[x for x in candidates if all(a>=b for a,b in zip(x[1]['free'],need))]
        if not fits:raise ValueError('Insufficient unallocated node requests for '+role)
        name,node=max(fits,key=lambda x:x[1]['free'][1]);node['free']=[a-b for a,b in zip(node['free'],need)]
        if role=='spark-worker':selected.append(name)
    owned(c,required=False)
    result.update(cluster_version=version,worker_nodes=selected,capacity='requests fit conservative placement; CSI/topology/CNI require live qualification')
    return result


def secrets(c,directory,execute):
    values={}
    root=Path(directory).resolve()
    for name,keys in SECRET_KEYS.items():
        data={}
        for key in keys:
            path=root/name/key
            if path.is_symlink() or not path.is_file() or not path.resolve().is_relative_to(root):raise ValueError('Missing/unsafe Secret input: '+name+'/'+key)
            raw=path.read_bytes()
            if not raw or b'REQUIRED' in raw or raw.lower().startswith(b'replace'):raise ValueError('Empty/placeholder Secret: '+name+'/'+key)
            if key not in ('ca.crt','tls.crt','ca-bundle.crt','cacerts') and path.stat().st_mode&0o077:
                raise ValueError('Private input requires owner-only permissions: '+name+'/'+key)
            data[key]=base64.b64encode(raw).decode()
        values[name]=data
    from .certificates import validate as validate_certificates
    validate_certificates(root,c)
    verifier=base64.b64decode(values['gdelt-grafana-verifier']['username']).decode().strip()
    if verifier.lower()=='admin' or not verifier:
        raise ValueError('gdelt-grafana-verifier must be a dedicated least-privilege Grafana account, not admin')
    # Reuse the existing object-service role policy exactly; no new authorization scheme.
    from .settings import s3_identities
    keys={role:tuple(base64.b64decode(values['gdelt-object-'+role.lower()][k]).decode().removesuffix('\n')
                     for k in ('access-key','secret-key')) for role in ('ADMIN','BRONZE','OWNER','WORKER','READER')}
    values['gdelt-s3-server']={'s3.json':base64.b64encode(canonical(s3_identities(keys))).decode()}
    if execute:
        owned(c)
        for name,data in values.items():
            current=kube(c,['get','secret',name,'--ignore-not-found','-o','json'])
            if current:
                if current['metadata'].get('labels',{}).get('gdelt.io/deployment')!=c['deployment_id'] or current.get('data')!=data:
                    raise ValueError('Existing Secret differs; rotation/adoption refused: '+name)
                continue
            kube(c,['create','-f','-','-o','json'],body={'apiVersion':'v1','kind':'Secret',
                'metadata':{'name':name,'namespace':c['namespace'],'labels':{'gdelt.io/deployment':c['deployment_id']}},
                'type':'Opaque','immutable':True,'data':data})
    return {'action':'CREATED_OR_MATCHED' if execute else 'VALIDATED_ONLY','secrets':{k:list(v) for k,v in values.items()}}


EPOCH_JOBS=('driver','ingestion','prepare','serving','probe','reference','verify')
PREREQUISITES={'serving':('gdelt-driver',),'reference':('gdelt-driver',),
               'verify':('gdelt-driver','gdelt-reference','gdelt-serving')}
EPOCH_COMPONENTS=('gdelt-initialize','gdelt-health','gdelt-ingestion','gdelt-prepare','gdelt-stage-contract','gdelt-reference','gdelt-verify')


EPOCH_SCOPED=('driver','reference','serving','verify')


def epoch_of(value):
    """Epoch a Job or ConfigMap belongs to; objects created before epoch roots are 'legacy'."""
    return ((value or {}).get('metadata',{}).get('annotations') or {}).get('gdelt.io/epoch','legacy')


def check_epoch(epoch):
    import re
    if epoch is not None and not re.fullmatch('[0-9a-f]{12}',epoch):raise ValueError('Epoch key must be 12 lowercase hex characters')
    return epoch


def succeeded(c,name,epoch=None):
    """A Job finished successfully for the same epoch: completionTime set (success only) and a succeeded pod."""
    value=kube(c,['get','job',name,'--ignore-not-found','-o','json'])
    status=(value or {}).get('status',{})
    return (bool(status.get('completionTime')) and status.get('succeeded',0)>=1 and not status.get('failed')
            and epoch_of(value)==(epoch or 'legacy'))


def job(c,mode,args):
    spec=render(c)['jobs'][mode]
    epoch=check_epoch(getattr(args,'epoch',None))
    if epoch is not None and mode not in EPOCH_SCOPED:raise ValueError('--epoch applies only to driver, reference, serving and verify')
    spec['metadata'].setdefault('annotations',{})['gdelt.io/epoch']=epoch or 'legacy'
    if mode=='verify':
        extra=[x for x in (getattr(args,'arguments',None) or []) if x!='--']
        if extra not in ([],['retry']):raise ValueError('verify accepts only an optional retry argument')
        spec['spec']['template']['spec']['containers'][0]['args']=extra
    if mode in ('ingestion','prepare','serving'):
        extra=args.arguments or []
        if extra and extra[0]=='--':extra=extra[1:]
        if not extra:raise ValueError('Pass existing ingestion CLI arguments after --')
        # Destination and paths are fixed by the deployment; disallow host/private overrides.
        if any(x.split('=')[0] in ('--root','--log-dir','--bronze-dir','--manifest-dir','--intermediate-dir','--fixture-dir','--bootstrap-servers','--topic-prefix') for x in extra):
            raise ValueError('Deployment ingestion paths and Kafka binding cannot be overridden')
        if mode=='ingestion' and extra[0] not in ('historical','incremental','replay','reprocess','resume','summary','supervise'):raise ValueError('Ingestion subcommand must be first; use deployment-managed global paths')
        if mode=='ingestion' and extra[0] in ('incremental','replay'):
            extra+=['--bootstrap-servers',f'kafka.{c["namespace"]}.svc.{c["cluster_dns"]}:9093','--topic-prefix',c['topic_prefix']]
        spec['spec']['template']['spec']['containers'][0]['args']=extra
    if epoch is not None:
        container=spec['spec']['template']['spec']['containers'][0]
        container['args']=['--epoch',epoch]+list(container.get('args') or [])
    if not args.execute:return {'action':'PLAN_ONLY','job':spec}
    owned(c)
    # CREATE, never apply/delete/retry: a retained old Job blocks a second launch.
    if mode in EPOCH_JOBS:
        # One RWO epoch-volume operation at a time: no other epoch Job may be unresolved.
        for other in [*('gdelt-'+m for m in EPOCH_JOBS),'gdelt-stage-contract']:
            if other=='gdelt-'+mode:continue
            old=kube(c,['get','job',other,'--ignore-not-found','-o','json'])
            if old and not old.get('status',{}).get('completionTime'):raise ValueError('Another epoch-volume operation is unresolved')
        for prerequisite in PREREQUISITES.get(mode,()):
            if not succeeded(c,prerequisite,epoch):
                raise ValueError(f'M06 must complete successfully ({prerequisite}) before the {mode} Job')
    return kube(c,['create','-f','-','-o','json'],body=spec)


def job_telemetry_records(items,source):
    """Compact Job identities for gdelt_ops (no specs, environments or Secret data)."""
    out=[]
    for j in items:
        meta=j.get('metadata',j);status=j.get('status',j)
        out.append({'uid':meta['uid'],'name':meta['name'],'epoch':(meta.get('annotations') or {}).get('gdelt.io/epoch') if 'metadata' in j else None,
            'startTime':status.get('startTime'),'completionTime':status.get('completionTime'),
            'failedAt':next((x.get('lastTransitionTime') for x in status.get('conditions') or [] if x.get('type')=='Failed'),None),
            'succeeded':status.get('succeeded',0),'failed':status.get('failed',0),
            'conditions':[x.get('type') for x in status.get('conditions') or [] if x.get('status')=='True'],'source':source})
    return out


def telemetry_jobs(c,sources):
    """Merge live Jobs with preserved Job records (raw Job JSON and collect outputs); raw records carry the epoch."""
    found={}
    def merge(rows):
        for r in rows:
            old=found.get(r['uid'])
            found[r['uid']]={**(old or {}),**{k:v for k,v in r.items() if v not in (None,[],'') or not old}}
    for root in sources:
        files={*Path(root).rglob('*job*.json'),*Path(root).rglob('*retired*.json'),*Path(root).rglob('cluster-identities.json')}
        for f in sorted(files):
            try:value=json.loads(f.read_text())
            except (ValueError,OSError):continue
            meta=value.get('metadata',{}) if isinstance(value,dict) else {}
            if (value.get('kind')=='Job' and meta.get('uid') and meta.get('namespace')==c['namespace']
                    and meta.get('labels',{}).get('gdelt.io/deployment')==c['deployment_id']):  # never another deployment's Jobs
                merge(job_telemetry_records([value],'preserved-job-record'))
            elif isinstance(value,dict) and isinstance(value.get('jobs'),list) and value.get('deployment_id')==c['deployment_id']:
                merge(job_telemetry_records([x for x in value['jobs'] if x.get('uid')],'collect'))
    merge(job_telemetry_records(kube(c,['get','jobs','-o','json'])['items'],'live'))
    return sorted(found.values(),key=lambda r:r.get('startTime') or '')


def telemetry_command(c,args):
    """M09 operator entry point: Jobs are created (never applied); the sampler stops on SIGTERM between ticks."""
    import time as _time
    spec=render(c)['jobs']['telemetry-setup' if args.action=='setup' else 'telemetry']
    stamp=_time.strftime('%Y%m%d%H%M%S',_time.gmtime())
    container=spec['spec']['template']['spec']['containers'][0]
    if args.action=='stop-sampler':
        if not args.execute:return {'action':'PLAN_ONLY','delete':'job/gdelt-telemetry-sampler (graceful)'}
        owned(c);kube(c,['delete','job','gdelt-telemetry-sampler','--wait=true'],parse=False)
        return {'action':'STOPPED','job':'gdelt-telemetry-sampler'}
    if args.action=='sample':
        if not 30<=args.interval<=300 or not 0<args.duration<=12*3600:raise ValueError('Sampler interval 30-300 s and duration up to 12 h')
        spec['metadata']['name']='gdelt-telemetry-sampler'
        container['args']=['sample','--interval',str(args.interval),'--duration',str(args.duration),'--collect-every',str(args.collect_every)]
        spec['spec']['activeDeadlineSeconds']=args.duration+900
    else:
        spec['metadata']['name']=f'gdelt-telemetry-{args.action}-{stamp}'
        container['args']={'setup':['setup'],'collect':['collect'],'backfill':['collect','--backfill']}[args.action]
        spec['spec']['ttlSecondsAfterFinished']=6*3600
    jobs=None if args.action=='setup' else telemetry_jobs(c,args.jobs_from)
    body='\n'.join(json.dumps(j,sort_keys=True) for j in jobs or [])+'\n'
    if len(body)>900_000:raise ValueError('Job records exceed the ConfigMap budget')
    if not args.execute:return {'action':'PLAN_ONLY','job':spec,'job_records':len(jobs or [])}
    owned(c)
    if jobs is not None:
        cm={'apiVersion':'v1','kind':'ConfigMap','metadata':{'name':'gdelt-telemetry-jobs','namespace':c['namespace'],
            'labels':{'gdelt.io/deployment':c['deployment_id']}},'data':{'jobs.ndjson':body}}
        kube(c,['apply','-f','-','-o','json'],body=cm)
    return kube(c,['create','-f','-','-o','json'],body=spec)


def pod_record(x):
    """Pod and per-container identity, status and timing; never environments or Secret data."""
    owners=[o['name'] for o in x['metadata'].get('ownerReferences',[]) if o.get('kind')=='Job']
    containers=[]
    for v in x['status'].get('containerStatuses',[])+x['status'].get('initContainerStatuses',[]):
        state=v.get('state',{});terminated=state.get('terminated') or v.get('lastState',{}).get('terminated') or {}
        containers.append({'name':v.get('name'),'image':v.get('image'),'imageID':v.get('imageID'),'restartCount':v.get('restartCount'),
            'state':next(iter(state),None),'startedAt':terminated.get('startedAt') or (state.get('running') or {}).get('startedAt'),
            'finishedAt':terminated.get('finishedAt'),'exitCode':terminated.get('exitCode'),'reason':terminated.get('reason')})
    return {'name':x['metadata']['name'],'uid':x['metadata']['uid'],'job':owners[0] if owners else None,'podIP':x['status'].get('podIP'),
            'component':x['metadata'].get('labels',{}).get('app.kubernetes.io/component'),'node':x['spec'].get('nodeName'),
            'phase':x['status'].get('phase'),'startTime':x['status'].get('startTime'),'images':containers}


def job_record(x):
    status=x.get('status',{})
    return {'name':x['metadata']['name'],'uid':x['metadata']['uid'],'startTime':status.get('startTime'),
            'completionTime':status.get('completionTime'),'succeeded':status.get('succeeded',0),'failed':status.get('failed',0),
            'conditions':[{k:v.get(k) for k in ('type','status','reason','lastTransitionTime')} for v in status.get('conditions',[])]}


def contract_from_logs(c,text,output):
    """Recover the exact prepared contract bytes from a B1 prepare Job log; verify before writing."""
    import hashlib
    found=None
    for line in text.splitlines():
        try:value=json.loads(line)
        except ValueError:continue
        if isinstance(value,dict) and {'prepared_epoch','contract_sha256','contract_json'}<=set(value):found=value
    if found is None:raise ValueError('No prepared contract line in the log')
    raw=found['contract_json'].encode()
    if hashlib.sha256(raw).hexdigest()!=found['contract_sha256']:raise ValueError('Contract digest mismatch in log')
    contract=json.loads(raw)
    if contract.get('query_epoch')!=found['prepared_epoch']:raise ValueError('Contract epoch differs from prepared epoch')
    from .contract import validate as validate_contract
    validate_contract(c,contract)
    with Path(output).open('xb') as f:f.write(raw)
    return {'output':str(output),'prepared_epoch':found['prepared_epoch'],'contract_sha256':found['contract_sha256']}


def stop_driver(c,execute,record,*,sleep=None,timeout=300):
    """C5: gracefully delete the running driver pod (never --force) and record kubelet-confirmed removal."""
    import hashlib,time
    sleep=sleep or time.sleep
    owned(c)
    pods=[p for p in kube(c,['get','pods','-o','json'])['items'] if p['metadata'].get('labels',{}).get('job-name')=='gdelt-driver'
          and p['status'].get('phase') in ('Pending','Running')]
    if len(pods)!=1:raise ValueError('Expected exactly one running driver pod; found '+str(len(pods)))
    p=pods[0];name,uid,node=p['metadata']['name'],p['metadata']['uid'],p['spec'].get('nodeName')
    ready=lambda:any(n['metadata']['name']==node and any(x['type']=='Ready' and x['status']=='True' for x in n['status'].get('conditions',[]))
                     for n in kube(c,['get','nodes','-o','json'])['items'])
    plan={'pod':name,'uid':uid,'node':node,'method':'graceful-delete'}
    if not execute:return {'action':'PLAN_ONLY',**plan}
    if Path(record).exists():raise ValueError('Stop record exists; preserve it')
    before=ready()
    if not before:raise ValueError('Node is not Ready: graceful deletion cannot be confirmed; fence the node instead')
    requested=__import__('datetime').datetime.now(__import__('datetime').timezone.utc).isoformat()
    kube(c,['delete','pod',name,'--wait=true'],parse=False)
    deadline=time.monotonic()+timeout
    while any(x['metadata']['uid']==uid for x in kube(c,['get','pods','-o','json'])['items']):
        if time.monotonic()>deadline:raise TimeoutError('Pod object not removed; termination unconfirmed')
        sleep(5)
    value={'schema':'gdelt-c5-stop-record-v1',**plan,'deletion_requested_at':requested,
           'removed_at':__import__('datetime').datetime.now(__import__('datetime').timezone.utc).isoformat(),
           'removed_confirmed':True,'node_ready_before':before,'node_ready_after':ready(),
           'basis':'API server removes a gracefully deleted pod only after the kubelet reports its containers terminated'}
    value['record_sha256']=hashlib.sha256(canonical(value)).hexdigest()
    Path(record).parent.mkdir(parents=True,exist_ok=True)
    with Path(record).open('xb') as f:f.write(canonical(value)+b'\n')
    return {'action':'STOPPED',**value}


def recover_attempt(c,args):
    """C5 control-machine half: Kubernetes stop proof -> immutable ConfigMap -> in-cluster recover Job."""
    import hashlib
    from .recovery import kube_proof
    epoch=check_epoch(args.epoch)
    owned(c)
    pods=kube(c,['get','pods','-o','json'])['items'];nodes=kube(c,['get','nodes','-o','json'])['items']
    active=[p['metadata']['name'] for p in pods if p['metadata'].get('labels',{}).get('job-name')
            and p['metadata']['labels'].get('app.kubernetes.io/component')!='driver' and p['status'].get('phase') in ('Pending','Running')]
    if active:raise ValueError('Running Job pods prevent recovery: '+','.join(sorted(active)))
    stopped=[json.loads(Path(p).read_text()) for p in getattr(args,'stop_record',[])]
    proof=kube_proof(pods,nodes,fenced=tuple(args.fenced_node),stopped=stopped)
    raw=canonical(proof).decode();digest=hashlib.sha256(raw.encode()).hexdigest()
    cm={'apiVersion':'v1','kind':'ConfigMap','metadata':{'name':'gdelt-recovery-proof-'+digest[:12],'namespace':c['namespace'],
        'labels':{'gdelt.io/deployment':c['deployment_id']},'annotations':{'gdelt.io/epoch':epoch or 'legacy'}},
        'immutable':True,'data':{'proof.json':raw}}
    j=copy.deepcopy(render(c)['jobs']['driver']);j['metadata']['name']='gdelt-recover'
    j['metadata'].setdefault('annotations',{})['gdelt.io/epoch']=epoch or 'legacy'
    t=j['spec']['template'];t['spec']['containers'][0]['command'][-1]='recover'
    if epoch:t['spec']['containers'][0]['args']=['--epoch',epoch]
    t['spec']['volumes'].append({'name':'recovery','configMap':{'name':cm['metadata']['name']}})
    t['spec']['containers'][0]['volumeMounts'].append({'name':'recovery','mountPath':'/run/recovery','readOnly':True})
    if not args.execute:return {'action':'PLAN_ONLY','proof_sha256':digest,'proof':proof,'job':j}
    if kube(c,['get','job','gdelt-recover','--ignore-not-found','-o','json']):raise ValueError('A recover Job exists; preserve and retire it first')
    if not kube(c,['get','configmap',cm['metadata']['name'],'--ignore-not-found','-o','json']):kube(c,['create','-f','-','-o','json'],body=cm)
    kube(c,['create','-f','-','-o','json'],body=j)
    return {'action':'CREATED','proof_sha256':digest,'configmap':cm['metadata']['name'],'job':'gdelt-recover'}


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--config',type=Path)
    sub=p.add_subparsers(dest='command',required=True)
    sub.add_parser('example');sub.add_parser('secret-contract');sub.add_parser('validate-config')
    pf=sub.add_parser('preflight');pf.add_argument('--cluster',action='store_true')
    r=sub.add_parser('render');r.add_argument('--output',type=Path,required=True)
    sub.add_parser('apply').add_argument('--execute',action='store_true')
    up=sub.add_parser('update-image',help='Guarded in-place application-image update (ADR-003 amendment)');up.add_argument('--execute',action='store_true')
    up.add_argument('--artifact-transition',action='store_true',help='Explicit owner-approved processing-artifact transition (new domains only)')
    s=sub.add_parser('install-secrets');s.add_argument('--directory',required=True);s.add_argument('--execute',action='store_true')
    for mode in ('initialize','health','driver','ingestion','prepare','serving','probe','reference','verify'):
        j=sub.add_parser(mode);j.add_argument('--execute',action='store_true')
        if mode in EPOCH_SCOPED:j.add_argument('--epoch',help='C2 domain epoch key; omit for the legacy single-epoch layout')
        if mode in ('ingestion','prepare','serving','verify'):j.add_argument('arguments',nargs=argparse.REMAINDER)
    st=sub.add_parser('stage-contract');st.add_argument('--contract',type=Path,required=True);st.add_argument('--execute',action='store_true');st.add_argument('--epoch')
    for name in ('status','recovery-assessment'):sub.add_parser(name)
    ra=sub.add_parser('recover-attempt',help='C5: prove stop of an unresolved driver attempt and resolve it in-cluster')
    ra.add_argument('--epoch');ra.add_argument('--fenced-node',action='append',default=[]);ra.add_argument('--execute',action='store_true')
    ra.add_argument('--stop-record',action='append',default=[],type=Path)
    sd=sub.add_parser('stop-driver',help='C5: gracefully stop a hung driver pod and record kubelet-confirmed removal')
    sd.add_argument('--record',type=Path,required=True);sd.add_argument('--execute',action='store_true')
    logs=sub.add_parser('logs');logs.add_argument('pod');logs.add_argument('--tail',type=int,default=200)
    extract=sub.add_parser('contract-from-logs');extract.add_argument('pod');extract.add_argument('--output',type=Path,required=True)
    collect=sub.add_parser('collect');collect.add_argument('--output',type=Path,required=True)
    tm=sub.add_parser('telemetry',help='M09: gdelt_ops setup, collection, backfill and the periodic sampler (read-only over pipeline state)')
    tm.add_argument('action',choices=['setup','collect','backfill','sample','stop-sampler'])
    tm.add_argument('--execute',action='store_true');tm.add_argument('--jobs-from',action='append',type=Path,default=[])
    tm.add_argument('--interval',type=int,default=60);tm.add_argument('--duration',type=int,default=3600)
    tm.add_argument('--collect-every',type=int,default=2)
    args=p.parse_args(argv)
    try:
        if args.command=='example':result=example()
        elif args.command=='secret-contract':result=SECRET_KEYS
        else:
            if args.config is None:raise ValueError('--config is required')
            c=load(args.config)
            if args.command=='validate-config':result={'state':'VALID','config_sha256':fingerprint(c)}
            elif args.command=='preflight':result=preflight(c,args.cluster)
            elif args.command=='render':
                resources=render(c);args.output.mkdir(parents=True,exist_ok=False)
                for name,data in {'foundation':resources['foundation'],**{'job-'+k:v for k,v in resources['jobs'].items()}}.items():
                    (args.output/(name+'.json')).write_bytes(canonical(data)+b'\n')
                (args.output/'configuration.json').write_bytes(canonical(c)+b'\n')
                result={'output':str(args.output),'config_sha256':fingerprint(c)}
            elif args.command=='install-secrets':result=secrets(c,args.directory,args.execute)
            elif args.command=='update-image':
                from .update import update_image
                result=update_image(c,args.execute,kube,artifact_transition=args.artifact_transition)
            elif args.command=='apply':
                if not args.execute:result={'action':'PLAN_ONLY','resources':[x['kind']+'/'+x['metadata']['name'] for x in render(c)['foundation']['items']]}
                else:
                    preflight(c,True)
                    resources=render(c)['foundation']['items']
                    # Refuse adoption of foreign resources even inside an owned namespace.
                    for item in resources:
                        if item['kind']=='Namespace':continue
                        old=kube(c,['get',item['kind'],item['metadata']['name'],'--ignore-not-found','-o','json'])
                        if old and old['metadata'].get('labels',{}).get('gdelt.io/deployment')!=c['deployment_id']:
                            raise ValueError('Existing foreign resource: '+item['metadata']['name'])
                    result=kube(c,['apply','-f','-','-o','json'],body={'apiVersion':'v1','kind':'List','items':resources})
            elif args.command in ('initialize','health','driver','ingestion','prepare','serving','probe','reference','verify'):result=job(c,args.command,args)
            elif args.command=='stage-contract':
                raw=args.contract.read_text();value=json.loads(raw)
                from .contract import validate as validate_contract
                validate_contract(c,value)
                epoch=check_epoch(args.epoch)
                if epoch is not None and value['query_epoch']!=epoch:raise ValueError('Contract epoch differs from --epoch')
                cm_name='gdelt-epoch-contract'+('-'+epoch if epoch else '')
                cm={'apiVersion':'v1','kind':'ConfigMap','metadata':{'name':cm_name,'namespace':c['namespace'],
                    'labels':{'gdelt.io/deployment':c['deployment_id']},'annotations':{'gdelt.io/epoch':epoch or 'legacy'}},
                    'immutable':True,'data':{'contract.json':raw}}
                j=copy.deepcopy(render(c)['jobs']['driver']);j['metadata']['name']='gdelt-stage-contract'
                j['metadata'].setdefault('annotations',{})['gdelt.io/epoch']=epoch or 'legacy'
                template=j['spec']['template'];template['metadata']['labels']['app.kubernetes.io/component']='gdelt-stage-contract'
                template['spec']['containers'][0]['command'][-1]='stage-contract'
                if epoch:template['spec']['containers'][0]['args']=['--epoch',epoch]
                template['spec']['volumes'].append({'name':'contract','configMap':{'name':cm_name}})
                template['spec']['containers'][0]['volumeMounts'].append({'name':'contract','mountPath':'/run/contract','readOnly':True})
                if args.execute:
                    owned(c)
                    for name in ('gdelt-'+m for m in EPOCH_JOBS):
                        existing=kube(c,['get','job',name,'--ignore-not-found','-o','json'])
                        if existing and (name=='gdelt-driver' or not existing.get('status',{}).get('completionTime')):raise ValueError('Driver or unresolved epoch-volume operation prevents staging')
                    existing=kube(c,['get','configmap',cm_name,'--ignore-not-found','-o','json'])
                    if existing:
                        if existing.get('data')!=cm['data'] or existing.get('metadata',{}).get('labels',{}).get('gdelt.io/deployment')!=c['deployment_id'] or existing.get('immutable') is not True:
                            raise ValueError('Frozen contract differs or belongs to an unowned/mutable ConfigMap')
                    else:kube(c,['create','-f','-','-o','json'],body=cm)
                    result=kube(c,['create','-f','-','-o','json'],body=j)
                else:result={'action':'PLAN_ONLY','contract_sha256':__import__('hashlib').sha256(raw.encode()).hexdigest(),'job':j}
            elif args.command=='telemetry':result=telemetry_command(c,args)
            elif args.command=='recover-attempt':result=recover_attempt(c,args)
            elif args.command=='stop-driver':result=stop_driver(c,args.execute,args.record)
            elif args.command=='contract-from-logs':
                owned(c)
                r=subprocess.run(['kubectl','--context',c['context'],'-n',c['namespace'],'logs',args.pod],capture_output=True)
                if r.returncode:raise RuntimeError('Log request failed')
                result=contract_from_logs(c,r.stdout.decode(errors='replace'),args.output)
            else:
                owned(c)
                if args.command=='logs':
                    if args.tail<1:raise ValueError('Positive log tail required')
                    r=subprocess.run(['kubectl','--context',c['context'],'-n',c['namespace'],'logs',args.pod,'--tail='+str(args.tail)],capture_output=True)
                    if r.returncode:raise RuntimeError('Log request failed')
                    sys.stdout.buffer.write(r.stdout);return 0
                pods=kube(c,['get','pods','-o','json'])['items']
                result={'deployment_id':c['deployment_id'],'config_sha256':fingerprint(c),'pods':[pod_record(x) for x in pods]}
                if args.command=='recovery-assessment':result.update(state='MANUAL_FENCING_REVIEW_REQUIRED',owner_release='NEVER_AUTOMATIC',warning='Pod phase and expired claims do not prove remote executors stopped')
                if args.command=='collect':
                    args.output.mkdir(parents=True,exist_ok=False)
                    result['jobs']=[job_record(x) for x in kube(c,['get','jobs','-o','json'])['items']]
                    (args.output/'cluster-identities.json').write_bytes(canonical(result)+b'\n')
                    (args.output/'configuration.json').write_bytes(canonical(c)+b'\n')
                    # Job pod logs carry the prepare/probe/reference/verify result lines and
                    # evidence digests; keep them before any Job is retired.
                    logs=args.output/'logs';logs.mkdir()
                    saved={}
                    for pod in result['pods']:
                        if not pod['job']:continue
                        r=subprocess.run(['kubectl','--context',c['context'],'-n',c['namespace'],'logs',pod['name'],'--all-containers'],capture_output=True)
                        if r.returncode:saved[pod['name']]='UNAVAILABLE';continue
                        (logs/(pod['name']+'.log')).write_bytes(r.stdout)
                        saved[pod['name']]=__import__('hashlib').sha256(r.stdout).hexdigest()
                    (args.output/'logs.json').write_bytes(canonical(saved)+b'\n')
                    result={'output':str(args.output),'pods':len(result['pods']),'jobs':len(result['jobs']),'job_logs':saved,
                            'scope':'pod/container/job identities, status, timing and Job logs; epoch-volume evidence stays on the retained PVC'}
        print(json.dumps(result,sort_keys=True,indent=2));return 0
    except (ValueError,OSError,RuntimeError) as exc:
        p.exit(2,str(exc)+'\n')


if __name__=='__main__':raise SystemExit(main())
