"""Native A1 storage qualification kit. Preparation never invokes Docker.

Qualifies the actual application image against isolated, deployment-equivalent
PostgreSQL (verify-full TLS) and SeaweedFS (HTTPS S3): canonical Bronze -> Silver ->
Gold writes, a service restart, then reads from a NEW container and Spark session.
Only the generated owner-run script starts disposable containers. No Kafka,
ClickHouse, Grafana, Compose stack, cloud resource or existing project data is used.
"""
import argparse
from datetime import datetime,timezone
import hashlib
import json
import os
from pathlib import Path
import secrets
import shlex
import shutil
import string
import sys
import time
import traceback
import uuid

from .kubernetes import render
from .package import ROOT,digest,head_revision,require_clean_source,write_json
from .qualify_kafka import PARENT_IMAGE,openssl,verify_lineage
from .settings import example,s3_identities,validate
from .stage_image import FRONTEND,prepare_local as prepare_image

# Pinned upstream service tags from deployment.settings.SERVICE_TAGS. The owner must
# have them cached locally; the script never pulls. Their local IDs are recorded.
POSTGRES_IMAGE='postgres:16.10-bookworm'
SEAWEEDFS_IMAGE='chrislusf/seaweedfs:4.53'
SCHEMA='gdelt-a1-storage-v1'
SLOT='20261101000000'
WINDOW_END='2026-11-01T00:15:00+00:00'
DATASETS=('events','mentions','gkg')
COUNTS={'events':3,'mentions':4,'gkg':5}
# Kubernetes Secret volumes: files root:<fsGroup> 0440. Reproduced by the setup step.
FS_GROUPS={'postgres':999,'seaweedfs':10001,'app':10001}
# Role mounts mirror deployment.kubernetes.role_secrets, limited to storage needs.
ROLE_CREDENTIALS={
    'initializer':('postgres-admin','control-owner','ingestion','canonical','catalog','object-admin'),
    'ingestion':('ingestion','object-bronze'),
    'canonical':('canonical','catalog','object-owner','spark'),
}
STEP_ROLES={'bootstrap':'initializer','register':'ingestion','write':'canonical','verify':'canonical'}
# Resource-only deviations from the rendered deployment, isolated to this kit.
DEVIATIONS={
    'spark.master':'local[2] inside one container instead of the Standalone master (storage gate, not distribution)',
    'spark.driver.memory':'1g instead of rendered 3g to fit a ~6.6 GiB host',
    'role_containers':'ingestion and canonical steps run as separate containers with only their role credentials; '
                      'all steps share one image and the isolated services',
}


def expected():
    """Hand-calculated values for the synthetic fixture, independent of Spark output.

    One quarter-hour slot S=2026-11-01T00:00Z, window end T=S+15m. Main feed:
    3 Events (IDs 900000000..2, action country US, root 14, DATEADDED=S),
    4 Mentions of event 900000000 in 4 distinct WEB documents, 5 GKG WEB documents
    each with theme X. Translingual feeds are valid empty archives, so only the
    15-minute width has complete two-feed coverage. There is no prior history.
    """
    return {
        'silver_counts':{'observations':12,'quarantine':0,'events':3,'mentions':4,'gkg':5},
        'windows':{  # (metric, dimension_kind, dimension) -> (count, denominator) at T, every width
            'A01/total/ALL':(3,3),'A01/country/US':(3,3),'A02/root/14':(3,3),
            'A03/total/ALL':(5,5),'A03/theme/X':(5,5),'A04/pairs/ALL':(4,4),
            'A04/documents/ALL':(4,4),'A05/concentration/ALL':(3,3)},
        'hhi':1.0,
        'bursts':{15:'INSUFFICIENT_HISTORY',60:'INCOMPLETE_OR_DEGRADED',1440:'INCOMPLETE_OR_DEGRADED'},
        'burst_support':0,
    }


def token(length=32):
    alphabet=string.ascii_letters+string.digits
    return ''.join(secrets.choice(alphabet) for _ in range(length))


def owner_only(directory):
    """Create every missing component 0700 (mkdir(parents=True) would use default modes)."""
    missing=[]
    while not directory.exists():missing.append(directory);directory=directory.parent
    for path in reversed(missing):path.mkdir(mode=0o700)


def private(path,value):
    owner_only(path.parent)
    fd=os.open(path,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600)
    with os.fdopen(fd,'w') as f:f.write(value)


def certificate(issuers,folder,name,sans,issuer='trusted'):
    if folder.exists():raise FileExistsError(folder)
    owner_only(folder)
    request=issuers/(name+'.csr')
    openssl('req','-new','-newkey','ec','-pkeyopt','ec_paramgen_curve:P-256','-nodes',
            '-keyout',folder/'tls.key','-out',request,'-subj','/CN='+sans[0],
            '-addext','subjectAltName='+','.join('DNS:'+s for s in sans))
    openssl('x509','-req','-in',request,'-CA',issuers/(issuer+'.crt'),'-CAkey',issuers/(issuer+'.key'),
            '-CAcreateserial','-days','3','-copy_extensions','copy','-out',folder/'tls.crt')
    openssl('verify','-CAfile',issuers/(issuer+'.crt'),folder/'tls.crt')
    (folder/'tls.key').chmod(0o600)
    (folder/'ca.crt').write_bytes((issuers/(issuer+'.crt')).read_bytes())


def service_spec(resources,name):
    """Exact rendered container/pod settings for one stateful service."""
    item=next(x for x in resources if x['kind']=='StatefulSet' and x['metadata']['name']==name)
    pod=item['spec']['template']['spec'];container=pod['containers'][0]
    return {'command':container.get('command'),'args':container.get('args',[]),
            'env':{e['name']:e['value'] for e in container.get('env',[]) if 'value' in e},
            'user':container['securityContext']['runAsUser'],'fs_group':pod['securityContext']['fsGroup'],
            'working_dir':container.get('workingDir'),
            'mounts':{m['mountPath']:m['name'] for m in container['volumeMounts']}}


def configmap(resources,name):
    return next(x for x in resources if x['kind']=='ConfigMap' and x['metadata']['name']==name)['data']


def configuration(run,artifact):
    """Synthetic but schema-valid deployment configuration; image fields are not used by Docker."""
    c=example()
    fake=lambda name:hashlib.sha256(('qualification-only:'+name).encode()).hexdigest()
    c.update(deployment_id=run,namespace=run,context='qualification-only',kubernetes_version='1.34.1',
             storage_class='qualification-only',application_artifact=artifact,topic_prefix=run,
             kafka_cluster_id=token(22))
    c['images']={name:'qualification.invalid/'+name+(':'+tag if tag else '')+'@sha256:'+fake(name)
                 for name,tag in {'application':'','kafka':'3.9.1','postgres':'16.10-bookworm','seaweedfs':'4.53',
                                  'clickhouse':'25.8.4.13','grafana':'12.2.0'}.items()}
    validate(c)
    return c


def prepare(output,*,root=ROOT):
    """Create isolated test-only inputs and a reviewable owner-run script."""
    output=Path(output).resolve()
    if any(x in str(output) for x in (',','\n','\r',' ')):raise ValueError('Use a path without commas, spaces or newlines for Docker mounts')
    root=Path(root).resolve()
    require_clean_source(root,head_revision(root))  # Refuse before creating any output.
    output.mkdir(parents=True,mode=0o700,exist_ok=False)
    key=uuid.uuid4().hex[:12];run='gdelt-a1s-'+key
    # Refuses dirty/untracked/ignored source; records the exact committed revision.
    context=prepare_image(output/'image-context',root=root)
    source=json.loads((output/'image-context/stage-source.json').read_text())['source']
    c=configuration(run,context['artifact'])
    rendered=render(c);resources=rendered['foundation']['items']
    domain=f'{run}.svc.{c["cluster_dns"]}'
    aliases={'postgres':'postgres.'+domain,'seaweedfs':'seaweedfs.'+domain,'spark':'spark-driver.'+domain,
             'postgres_mismatch':'postgres-mismatch.'+domain}
    fixture=output/'fixture';public=fixture/'public';public.mkdir(parents=True,mode=0o750)
    issuers=output/'issuers';issuers.mkdir(mode=0o700)
    for issuer in ('trusted','untrusted'):
        openssl('req','-x509','-newkey','ec','-pkeyopt','ec_paramgen_curve:P-256','-nodes',
            '-keyout',issuers/(issuer+'.key'),'-out',issuers/(issuer+'.crt'),'-days','3',
            '-subj','/CN=TEST-ONLY-A1-STORAGE-'+issuer,'-addext','basicConstraints=critical,CA:TRUE')
        (issuers/(issuer+'.key')).chmod(0o600)
    secret=fixture/'secrets';secret.mkdir(mode=0o700)
    certificate(issuers,secret/'postgres/tls','postgres',[aliases['postgres']])
    certificate(issuers,secret/'seaweedfs/tls','seaweedfs',[aliases['seaweedfs']])
    (public/'untrusted-ca.crt').write_bytes((issuers/'untrusted.crt').read_bytes())
    passwords={role:token() for role in ('postgres-admin','control-owner','ingestion','canonical','catalog')}
    private(secret/'postgres/admin/password',passwords['postgres-admin'])
    keys={role:(token(20),token(40)) for role in ('ADMIN','BRONZE','OWNER','WORKER','READER')}
    private(secret/'seaweedfs/s3/s3.json',json.dumps(s3_identities(keys),sort_keys=True))
    app=secret/'app'
    private(app/'trust/ca-bundle.crt',(issuers/'trusted.crt').read_text())
    private(app/'trust/storepass',token())
    for role,value in passwords.items():private(app/'credentials'/role/'password',value)
    for role,(access,secret_key) in keys.items():
        private(app/'credentials'/('object-'+role.lower())/'access-key',access)
        private(app/'credentials'/('object-'+role.lower())/'secret-key',secret_key)
    private(app/'credentials/spark/auth-secret',token(48))
    # Public configuration: rendered ConfigMaps, with the documented memory deviation only.
    config=public/'config';(config/'app').mkdir(parents=True);(config/'postgres').mkdir();(config/'seaweedfs').mkdir()
    spark=json.loads(configmap(resources,'gdelt-config')['spark.json']);spark['spark.driver.memory']='1g'
    (config/'app/spark.json').write_text(json.dumps(spark,sort_keys=True))
    (config/'app/deployment.json').write_text(configmap(resources,'gdelt-config')['deployment.json'])
    (config/'postgres/pg_hba.conf').write_text(configmap(resources,'gdelt-postgres')['pg_hba.conf'])
    (config/'seaweedfs/filer.toml').write_text(configmap(resources,'gdelt-seaweed')['filer.toml'])
    services={'postgres':service_spec(resources,'postgres'),'seaweedfs':service_spec(resources,'seaweedfs')}
    plan={'schema':SCHEMA,'run_id':run,'key':key,'configuration_sha256':rendered['config_sha256'],
          'expected_revision':source['revision'],'application_artifact':context['artifact'],
          'source_manifest_sha256':context['source_sha256'],'parent_image':PARENT_IMAGE,'frontend':FRONTEND,
          'service_images':{'postgres':POSTGRES_IMAGE,'seaweedfs':SEAWEEDFS_IMAGE},
          'aliases':aliases,'services':services,'silver_namespace':'a1_silver_'+key,'gold_namespace':'a1_gold_'+key,
          'slot':SLOT,'window_end':WINDOW_END,'counts':COUNTS,'expected':expected(),'deviations':DEVIATIONS,
          'scope':'Image Bronze->Silver->Gold over verified TLS PostgreSQL JDBC catalog and HTTPS SeaweedFS S3FileIO; '
                  'no Kafka/serving/distributed claim'}
    write_json(public/'fixture.json',plan)
    results=output/'results';results.mkdir(mode=0o770)
    (output/'run-native.sh').write_text(script(output,root,run,plan,context))
    return {'state':'PREPARED_NOT_EXECUTED','run_id':run,'directory':str(output),
            'owner_command':'bash '+shlex.quote(str(output/'run-native.sh')),
            'expected_revision':source['revision'],'application_artifact':context['artifact']}


def script(output,root,run,plan,context):
    q=shlex.quote;gid=os.getgid();services=plan['services'];aliases=plan['aliases']
    locator=context['local_parent_locator'];inspect='{"id":{{json .Id}},"layers":{{json .RootFS.Layers}}}'
    volumes=('postgres-data','seaweedfs-data','postgres-secrets','seaweedfs-secrets','app-secrets','work')
    def env(spec):return ' '.join('-e '+q(k+'='+v) for k,v in sorted(spec['env'].items()))
    def args(spec):return ' '.join(q(a) for a in spec['args'])
    pg,sw=services['postgres'],services['seaweedfs']
    def subpath(volume,path,target):
        return f'--mount "type=volume,src=$run-{volume},dst={target},volume-subpath={path},readonly"'
    def app(step):
        role=STEP_ROLES[step]
        return f'''docker run --rm --pull never --name "$run-{step}" --label gdelt.io/qualification="$run" \\
  --network "$run" --network-alias {q(aliases['spark'])} --group-add {gid} \\
  --cap-drop ALL --security-opt no-new-privileges --memory 2560m --cpus 2 \\
  -e GDELT_CONFIG=/run/config/deployment.json \\
  --mount "type=bind,src=$root/fixture/public/config/app,dst=/run/config,readonly" \\
  --mount "type=bind,src=$root/fixture/public,dst=/qualification,readonly" \\
  {subpath('app-secrets','trust','/run/trust')} \\
  {subpath('app-secrets','credentials-'+role,'/run/credentials')} \\
  --tmpfs /run/gdelt:uid=10001,gid=10001,mode=0700,size=16m \\
  --mount "type=volume,src=$run-work,dst=/work,volume-nocopy=true" \\
  --mount "type=bind,src=$root/results,dst=/evidence" \\
  "$application_id" python -m deployment.qualify_storage native --step {step} \\
  --fixture /qualification --output /evidence > "$root/results/{step}.log" 2>&1'''
    names=' '.join(f'"$run-{n}"' for n in ('setup','postgres','seaweedfs',*STEP_ROLES))
    volume_names=' '.join(f'"$run-{v}"' for v in volumes)
    return f'''#!/usr/bin/env bash
# Owner-run A1 native storage qualification. Review before executing.
# Creates only: one source-overlay image, one internal network, uniquely named labelled
# containers and volumes for run {run}. No host ports, no pulls, no push, no Compose,
# no existing project data. Containers/network are removed on exit; volumes and
# evidence are RETAINED for inspection (removal commands are printed at the end).
set -euo pipefail
mode="${{1:---all}}"
case "$mode" in --all|--build-only|--native-only) ;; *) echo 'Use --all, --build-only or --native-only' >&2; exit 1;; esac
# Conservative local prerequisite, not production sizing: application JVM 1 GiB heap plus
# Python/off-heap (~2 GiB), PostgreSQL and SeaweedFS (~0.5-0.8 GiB), and page-cache headroom.
required_kib=3670016
if test "$mode" = --build-only; then required_kib=2097152; fi
if test -r /proc/meminfo; then
  available_kib=$(awk '$1 == "MemAvailable:" {{print $2}}' /proc/meminfo)
  if test "$available_kib" -lt "$required_kib"; then
    echo "Need $required_kib KiB MemAvailable for $mode; have $available_kib KiB. No Docker action was run." >&2
    exit 1
  fi
fi
root={q(str(output))}
run={q(run)}
image={q(run+':source-overlay')}
cd {q(str(root))}
server_major=$(docker version --format '{{{{.Server.Version}}}}' | cut -d. -f1)
if test "$server_major" -lt 26; then echo 'Docker Engine >= 26 is required for volume-subpath mounts' >&2; exit 1; fi
for name in {names}; do
  if docker container inspect "$name" >/dev/null 2>&1; then echo "Refusing to reuse existing container $name" >&2; exit 1; fi
done
if docker network inspect "$run" >/dev/null 2>&1; then echo 'Refusing to reuse an existing fixture network' >&2; exit 1; fi
for volume in {volume_names}; do
  if docker volume inspect "$volume" >/dev/null 2>&1; then echo "Refusing to reuse existing volume $volume" >&2; exit 1; fi
done
# Every input must already be cached locally. Nothing is pulled implicitly.
for required in {q(PARENT_IMAGE)} {q(POSTGRES_IMAGE)} {q(SEAWEEDFS_IMAGE)} {q(FRONTEND)}; do
  if ! docker image inspect "$required" >/dev/null 2>&1; then
    echo "Required image $required is not cached. The owner must pull it explicitly, e.g.: docker pull $required" >&2; exit 1
  fi
done
docker image inspect {q(PARENT_IMAGE)} {q(POSTGRES_IMAGE)} {q(SEAWEEDFS_IMAGE)} {q(FRONTEND)} --format '{{{{json .RepoTags}}}} {{{{.Id}}}} {{{{json .RepoDigests}}}}' > "$root/results/input-images.txt"
docker image inspect {q(locator)} --format {q(inspect)} > "$root/results/parent-before.json"
if test "$mode" != --native-only; then
  test ! -e "$root/results/build.log" || {{ echo 'Build evidence exists; preserve it and use --native-only or a fresh kit' >&2; exit 1; }}
  docker build --pull=false --network=none --platform linux/amd64 -t "$image" "$root/image-context" > "$root/results/build.log" 2>&1
  docker image inspect "$image" --format '{{{{.Id}}}}' > "$root/results/application-image-id.txt"
fi
application_id=$(cat "$root/results/application-image-id.txt")
docker image inspect {q(locator)} --format {q(inspect)} > "$root/results/parent-after.json"
docker image inspect "$application_id" --format {q(inspect)} > "$root/results/child-identity.json"
{q(sys.executable)} -m deployment.qualify_storage verify-lineage --before "$root/results/parent-before.json" --after "$root/results/parent-after.json" --child "$root/results/child-identity.json" > "$root/results/lineage.json"
if test "$mode" = --build-only; then echo 'Source-overlay build/lineage checks passed; storage qualification not run'; exit 0; fi
cleanup() {{
  docker logs "$run-postgres" > "$root/results/postgres.log" 2>&1 || true
  docker logs "$run-seaweedfs" > "$root/results/seaweedfs.log" 2>&1 || true
  for name in {names}; do docker rm -f "$name" >/dev/null 2>&1 || true; done
  docker network rm "$run" >/dev/null 2>&1 || true
  {q(sys.executable)} -m deployment.qualify_storage summarize --results "$root/results" --fixture "$root/fixture/public" || true
  echo 'Retained labelled volumes for inspection. Remove them only after review with:'
  echo "  docker volume rm {' '.join(f'$run-{v}' for v in volumes)}"
}}
trap cleanup EXIT
for volume in {volume_names}; do docker volume create --label gdelt.io/qualification="$run" "$volume" >/dev/null; done
# Reproduce Kubernetes Secret ownership (root:fsGroup, 0440) and fsGroup data volumes.
# Data volumes are later mounted with volume-nocopy: Docker's copy-up would otherwise
# replace the volume root's ownership with the image directory's (PVCs have no copy-up).
docker run --rm --pull never --name "$run-setup" --label gdelt.io/qualification="$run" --network none --user 0 \\
  --mount "type=bind,src=$root/fixture,dst=/qualification,readonly" \\
  --mount "type=volume,src=$run-postgres-secrets,dst=/target/postgres" \\
  --mount "type=volume,src=$run-seaweedfs-secrets,dst=/target/seaweedfs" \\
  --mount "type=volume,src=$run-app-secrets,dst=/target/app" \\
  --mount "type=volume,src=$run-postgres-data,dst=/target/postgres-data" \\
  --mount "type=volume,src=$run-seaweedfs-data,dst=/target/seaweedfs-data" \\
  --mount "type=volume,src=$run-work,dst=/target/work" \\
  "$application_id" python -m deployment.qualify_storage setup --fixture /qualification --target /target > "$root/results/setup.log" 2>&1
docker network create --internal --label gdelt.io/qualification="$run" "$run" > "$root/results/network-id.txt"
docker run -d --pull never --name "$run-postgres" --label gdelt.io/qualification="$run" \\
  --network "$run" --network-alias {q(aliases['postgres'])} --network-alias {q(aliases['postgres_mismatch'])} \\
  --user {pg['user']}:{pg['fs_group']} --cap-drop ALL --security-opt no-new-privileges --memory 512m --cpus 1 \\
  --mount "type=volume,src=$run-postgres-data,dst=/var/lib/postgresql/data,volume-nocopy=true" \\
  {subpath('postgres-secrets','admin','/run/admin')} \\
  {subpath('postgres-secrets','tls','/run/tls')} \\
  --mount "type=bind,src=$root/fixture/public/config/postgres,dst=/run/pg-config,readonly" \\
  {env(pg)} \\
  {q(POSTGRES_IMAGE)} {args(pg)} > "$root/results/postgres-container-id.txt"
docker run -d --pull never --name "$run-seaweedfs" --label gdelt.io/qualification="$run" \\
  --network "$run" --network-alias {q(aliases['seaweedfs'])} \\
  --user {sw['user']}:{sw['fs_group']} --cap-drop ALL --security-opt no-new-privileges --memory 768m --cpus 1 \\
  --workdir {q(sw['working_dir'])} --entrypoint {q(sw['command'][0])} \\
  --mount "type=volume,src=$run-seaweedfs-data,dst=/data,volume-nocopy=true" \\
  {subpath('seaweedfs-secrets','s3','/run/s3')} \\
  {subpath('seaweedfs-secrets','tls','/run/tls')} \\
  --mount "type=bind,src=$root/fixture/public/config/seaweedfs,dst=/etc/seaweedfs,readonly" \\
  {q(SEAWEEDFS_IMAGE)} {args(sw)} > "$root/results/seaweedfs-container-id.txt"
{app('bootstrap')}
{app('register')}
{app('write')}
# Restart both services on their retained volumes; state is NOT recreated.
docker inspect "$run-postgres" "$run-seaweedfs" --format '{{{{.Name}}}} {{{{.State.StartedAt}}}}' > "$root/results/restart-before.txt"
docker restart "$run-postgres" "$run-seaweedfs" >/dev/null
docker inspect "$run-postgres" "$run-seaweedfs" --format '{{{{.Name}}}} {{{{.State.StartedAt}}}}' > "$root/results/restart-after.txt"
{app('verify')}
cat "$root/results/verify.json"
'''


# ---------------------------------------------------------------- in-image steps

def setup(fixture,target):
    """Root, network-less, inside the image: emulate Secret/fsGroup volume semantics."""
    import subprocess
    secret=fixture/'secrets'
    def install(source,destination,group):
        shutil.copytree(source,destination,dirs_exist_ok=False)
        for path in [destination,*destination.rglob('*')]:
            os.chown(path,0,group)
            os.chmod(path,0o550 if path.is_dir() else 0o440)
    for name in ('admin','tls'):install(secret/'postgres'/name,target/'postgres'/name,FS_GROUPS['postgres'])
    for name in ('s3','tls'):install(secret/'seaweedfs'/name,target/'seaweedfs'/name,FS_GROUPS['seaweedfs'])
    trust=target/'app/trust';trust.mkdir(parents=True)
    shutil.copyfile(secret/'app/trust/ca-bundle.crt',trust/'ca-bundle.crt')
    storepass=(secret/'app/trust/storepass').read_text()
    keytool=Path(os.environ['JAVA_HOME'])/'bin/keytool'
    # Public-CA-only JKS truststore, as the deployment runbook prescribes.
    result=subprocess.run([str(keytool),'-importcert','-noprompt','-alias','gdelt-a1-storage-test-ca',
        '-file',str(trust/'ca-bundle.crt'),'-keystore',str(trust/'cacerts'),'-storetype','JKS',
        '-storepass:env','A1_STOREPASS'],env={**os.environ,'A1_STOREPASS':storepass},capture_output=True)
    if result.returncode:raise RuntimeError('Truststore creation failed')
    for path in [trust,*trust.iterdir()]:
        os.chown(path,0,FS_GROUPS['app']);os.chmod(path,0o550 if path.is_dir() else 0o440)
    for role,names in ROLE_CREDENTIALS.items():
        destination=target/'app'/('credentials-'+role);destination.mkdir()
        os.chown(destination,0,FS_GROUPS['app']);os.chmod(destination,0o550)
        for name in names:install(secret/'app/credentials'/name,destination/name,FS_GROUPS['app'])
    for name,uid in (('postgres-data',999),('seaweedfs-data',10001),('work',10001)):
        os.chown(target/name,uid,uid);os.chmod(target/name,0o700 if name=='postgres-data' else 0o750)
    print(json.dumps({'setup':'PASS'}))


def wait(check,label,timeout=180):
    deadline=time.monotonic()+timeout
    while True:
        try:return check()
        except Exception:
            if time.monotonic()>deadline:raise TimeoutError(label+' did not become ready')
            time.sleep(2)


def environment(plan):
    """Exact deployment wiring (deployment.node.configure), plus the documented local master."""
    from .node import configure
    from .runtime import verify
    from .settings import load
    identity=verify()
    stage=hashlib.sha256(Path('/opt/a1/stage-source.json').read_bytes()).hexdigest()
    if plan['schema']!=SCHEMA:raise ValueError('Unexpected fixture schema')
    if identity['processing_artifact']!=plan['application_artifact']:raise AssertionError('Image artifact differs from expected')
    if identity['revision']!=plan['expected_revision']:raise AssertionError('Image source revision differs from expected committed HEAD')
    if stage!=plan['source_manifest_sha256']:raise AssertionError('Image source manifest differs from prepared kit')
    c=load(os.environ['GDELT_CONFIG'])
    if c['namespace']!=plan['run_id']:raise ValueError('Only this isolated qualification namespace is allowed')
    configure(c)
    os.environ['M04_SPARK_MASTER']='local[2]'  # Documented deviation: storage gate, not distribution.
    return c,identity


def tls_checks(c,plan,fixture):
    """Positive verified-TLS logins plus negative CA/hostname/plaintext rejections."""
    import psycopg
    from psycopg.conninfo import make_conninfo
    from .node import dsn
    checks={}
    with psycopg.connect(dsn(c,'postgres-admin','postgres')) as pg:
        row=pg.execute('SELECT ssl,version FROM pg_stat_ssl WHERE pid=pg_backend_pid()').fetchone()
        checks['postgres_verify_full']={'ssl':row[0],'protocol':row[1]}
        if row[0] is not True:raise AssertionError('PostgreSQL session is not TLS')
    password=Path('/run/credentials/postgres-admin/password').read_text()
    def refused(**options):
        try:
            psycopg.connect(make_conninfo(dbname='postgres',user='postgres',password=password,connect_timeout=10,**options)).close()
        except psycopg.OperationalError:return 'REFUSED'
        raise AssertionError('PostgreSQL accepted an untrusted, mismatched or plaintext connection')
    checks['postgres_plaintext']=refused(host=plan['aliases']['postgres'],sslmode='disable')
    checks['postgres_untrusted_ca']=refused(host=plan['aliases']['postgres'],sslmode='verify-full',sslrootcert=str(fixture/'untrusted-ca.crt'))
    checks['postgres_hostname_mismatch']=refused(host=plan['aliases']['postgres_mismatch'],sslmode='verify-full',sslrootcert='/run/trust/ca-bundle.crt')
    import boto3
    from botocore.config import Config
    from storage.config import Settings
    settings=Settings.environment()
    if not settings.endpoint.startswith('https://'):raise AssertionError('S3 endpoint is not HTTPS')
    def s3(verify):
        return boto3.client('s3',endpoint_url=settings.endpoint,region_name=settings.region,verify=verify,
                            aws_access_key_id='anonymous-tls-probe',aws_secret_access_key='anonymous-tls-probe',
                            config=Config(s3={'addressing_style':'path'},retries={'max_attempts':1}))
    import botocore.exceptions
    try:s3(str(fixture/'untrusted-ca.crt')).list_buckets()
    except botocore.exceptions.SSLError:checks['s3_untrusted_ca']='REFUSED'
    else:raise AssertionError('S3 HTTPS accepted an untrusted CA')
    try:s3('/run/trust/ca-bundle.crt').list_buckets()
    except botocore.exceptions.ClientError:checks['s3_https_handshake']='PASS (TLS verified; probe identity rejected as expected)'
    else:raise AssertionError('Anonymous probe identity unexpectedly accepted')
    checks['s3_endpoint']=settings.endpoint
    # Observation only: the rendered server also opens plaintext S3 on 8333 inside the pod.
    # Kubernetes exposes/permits only 8334 (Service + NetworkPolicy); report, do not use it.
    import socket
    from urllib.parse import urlsplit
    try:
        with socket.create_connection((urlsplit(settings.endpoint).hostname,8333),timeout=5):
            checks['s3_plaintext_port_8333']='LISTENING (blocked in Kubernetes only by Service/NetworkPolicy scope)'
    except OSError:checks['s3_plaintext_port_8333']='NOT_LISTENING'
    return checks


def bootstrap(plan,fixture,output):
    import psycopg
    from storage.config import Settings
    from storage.objects import Objects
    from .initialize import check_fresh_storage,initialize_storage,storage_health
    from .node import dsn
    c,identity=environment(plan)
    wait(lambda:psycopg.connect(dsn(c,'postgres-admin','postgres')).close(),'PostgreSQL')
    wait(lambda:Objects(Settings.environment(),role='ADMIN').client.list_buckets(),'SeaweedFS S3')
    tls=tls_checks(c,plan,fixture)
    pg=psycopg.connect(dsn(c,'postgres-admin','postgres'),autocommit=True)
    try:
        if not pg.execute('SELECT pg_try_advisory_lock(734264013)').fetchone()[0]:raise ValueError('Initializer already active')
        obj=check_fresh_storage(pg,lambda:Objects(Settings.environment(),role='ADMIN'))
        initialize_storage(c,pg,obj)
    finally:pg.close()
    health=storage_health(c,{},admin=True)
    return {'identity':{k:identity[k] for k in ('revision','processing_artifact','python','java_runtime')},
            'tls':tls,'storage_health':health}


def fixtures(bronze,work,key):
    """Synthetic archives via the canonical fixture-promotion path; never labelled as news."""
    from processing.fixtures import promote_fixture,rows
    registered={}
    for dataset in DATASETS:
        for feed in ('main','translingual'):
            raw=b''.join(rows(dataset,SLOT,count=COUNTS[dataset],theme='X',prefix='a1q'+key)) if feed=='main' else b''
            row=promote_fixture(bronze,work/'archives',key,dataset,SLOT,raw,feed)
            registered[dataset+'/'+feed]={'version':row['id'],'sha256':row['sha256'],'state':row['state']}
    return registered


def register(plan,fixture,output):
    from storage.bronze.remote import Bronze
    from storage.config import Settings
    from storage.control import Control
    from storage.manifests import artifact
    from storage.objects import Objects
    c,identity=environment(plan)
    settings=Settings.environment('INGESTION');control=Control(settings.control_dsn)
    try:
        bronze=Bronze(settings,Objects(settings,role='BRONZE'),control)
        registered=fixtures(bronze,Path('/work'),plan['key'])
        revision,value=artifact()
        if value!=plan['application_artifact'] or revision!=plan['expected_revision']:raise AssertionError('Freeze artifact differs')
        batch=bronze.freeze('a1q_'+plan['key'],sorted(v['version'] for v in registered.values()),revision,value)
        return {'registered':registered,'batch_id':batch['id'],'batch_artifact':batch['bound']['artifact_digest'],
                'batch_revision':batch['bound'].get('revision'),'manifest_ref':batch.get('manifest_ref')}
    finally:control.close()


def class_locations(spark,record):
    """Where each required class is actually loaded from, plus packaged-fingerprint matches."""
    from storage.config import ROOT as SOURCE
    jvm=spark._jvm;loader=jvm.java.lang.Thread.currentThread().getContextClassLoader()
    allowed=('/opt/ivy/jars/',os.environ['SPARK_HOME'].rstrip('/')+'/jars/',str(SOURCE)+'/')
    required={'org.apache.iceberg.jdbc.JdbcCatalog':'iceberg-spark-runtime-4.1_2.13-1.12.0.jar',
              'org.apache.iceberg.aws.s3.S3FileIO':None,
              'software.amazon.awssdk.services.s3.S3Client':'iceberg-aws-bundle-1.12.0.jar',
              'org.postgresql.Driver':'postgresql-42.7.8.jar','gdelt.storage.Commit':'m04-commit.jar'}
    result={}
    for name,jar in required.items():
        location=jvm.java.lang.Class.forName(name,False,loader).getProtectionDomain().getCodeSource().getLocation()
        path=str(jvm.java.io.File(location.toURI()).getCanonicalPath())
        if not path.startswith(allowed):raise AssertionError('Class loaded outside image locations: '+name)
        # Ivy prefixes cached JARs with the organisation, e.g. org.postgresql_postgresql-42.7.8.jar.
        if jar and not Path(path).name.endswith(jar):raise AssertionError('Class loaded from unexpected JAR: '+name)
        fingerprint=record['files'].get(path)
        if fingerprint is None or fingerprint!=digest(path):raise AssertionError('Loaded JAR is not a fingerprinted packaged input: '+name)
        result[name]={'location':path,'sha256':fingerprint}
    return result


def catalog_identity(spark,table):
    """The live Spark 'lake' catalog and the loaded table's FileIO implementation."""
    jvm=spark._jvm
    catalog=spark._jsparkSession.sessionState().catalogManager().catalog('lake').icebergCatalog()
    if catalog.getClass().getName()=='org.apache.iceberg.CachingCatalog':
        field=catalog.getClass().getDeclaredField('catalog');field.setAccessible(True);catalog=field.get(catalog)
    io=catalog.loadTable(jvm.org.apache.iceberg.catalog.TableIdentifier.parse(table)).io()
    result={'catalog_class':catalog.getClass().getName(),'file_io_class':io.getClass().getName()}
    if result!={'catalog_class':'org.apache.iceberg.jdbc.JdbcCatalog','file_io_class':'org.apache.iceberg.aws.s3.S3FileIO'}:
        raise AssertionError('Live catalog is not JDBC with S3FileIO')
    return result


def python_locations():
    import importlib
    names=('pyspark','py4j','boto3','botocore','psycopg','confluent_kafka','storage','processing','ingestion','deployment')
    result={name:str(Path(importlib.import_module(name).__file__).resolve()) for name in names}
    if any(not p.startswith(('/opt/python/','/opt/gdelt/')) for p in result.values()):raise AssertionError('Python module outside image locations')
    if any(p.startswith('/home') or '.venv' in p for p in sys.path if p):raise AssertionError('Host path in sys.path')
    mounts=sorted({line.split()[4] for line in Path('/proc/self/mountinfo').read_text().splitlines()})
    if any(m=='/opt' or m.startswith('/opt/') for m in mounts):raise AssertionError('Host mount over packaged /opt paths')
    return {'modules':result,'mount_points':mounts}


def session():
    from storage.config import Settings
    from storage.spark import session as canonical_session
    settings=Settings.environment('CANONICAL')
    return settings,canonical_session(settings,options={'spark.jars.ivy':'/opt/ivy','spark.ui.enabled':'false'})


def measure(silver,gold,plan):
    """Counts, logical digests and hand-calculated analytics from pinned heads only."""
    from pyspark.sql import functions as F
    from storage.gold import logical_digest
    head,frames=silver.read_head()
    silver_result={name:{'count':frame.count(),'digest':logical_digest(frame)[1]} for name,frame in frames.items()}
    manifest,outputs=gold.read()
    gold_result={name:{'count':frame.count(),'digest':logical_digest(frame)[1]} for name,frame in outputs.items()}
    want=plan['expected'];checks={}
    counts={k:v['count'] for k,v in silver_result.items()}
    if counts!=want['silver_counts']:raise AssertionError('Silver counts differ from hand-calculated values')
    checks['silver_counts']=counts
    # Session time zone is UTC (storage.spark.session); compare against the UTC literal.
    end=F.lit(datetime.fromisoformat(plan['window_end']).strftime('%Y-%m-%d %H:%M:%S')).cast('timestamp')
    windows=outputs['windows'].filter(F.col('window_end')==end)
    for width in (15,60,1440):
        rows={f"{r['metric']}/{r['dimension_kind']}/{r['dimension']}":r for r in
              windows.filter(F.col('width_minutes')==width).collect()}
        for label,(count,denominator) in want['windows'].items():
            row=rows.get(label)
            if row is None or (row['count'],row['denominator'])!=(count,denominator):
                raise AssertionError(f'Gold {label} width {width} differs from hand-calculated value')
        if rows['A05/concentration/ALL']['hhi']!=want['hhi']:raise AssertionError('HHI differs')
        checks[f'windows_{width}']='MATCH'
    bursts={(r['width_minutes']):r for r in outputs['bursts'].filter((F.col('window_end')==end)&
            (F.col('dimension_kind')=='theme')&(F.col('dimension')=='X')).collect()}
    for width,status in want['bursts'].items():
        row=bursts.get(int(width))
        if row is None or row['eligibility']!=status or row['support']!=want['burst_support']:
            raise AssertionError(f'Burst eligibility for theme X width {width} differs')
    checks['bursts']={str(w):bursts[int(w)]['eligibility'] for w in want['bursts']}
    return {'silver_head':{'operation_id':head['operation_id']},'silver':silver_result,
            'gold_generation':manifest['generation_id'],'gold':gold_result,'analytics':checks}, head, manifest


def write(plan,fixture,output):
    from dataclasses import replace
    from storage.bronze.remote import Bronze
    from storage.control import Control
    from storage.gold import Gold
    from storage.objects import Objects
    from storage.silver import Silver
    c,identity=environment(plan)
    registration=json.loads((output/'register.json').read_text())
    base,spark=session()
    settings=replace(base,namespace=plan['silver_namespace'])
    control=Control(settings.control_dsn)
    try:
        bronze=Bronze(settings,Objects(settings,role='OWNER'),control)
        silver=Silver(settings,bronze,spark)
        ingest=silver.ingest(registration['batch_id'])
        if ingest['state']!='COMPLETE':raise AssertionError('Silver ingest did not complete')
        as_of=datetime.now(timezone.utc)  # registration precedes this clock, as in real runs
        gold=Gold(settings,bronze,spark,plan['gold_namespace'])
        record=gold.run([datetime.fromisoformat(plan['window_end'])],as_of)
        if record.get('generation_state')!='ACCEPTED':raise AssertionError('Gold generation was not accepted')
        measured,_,_=measure(silver,gold,plan)
        tables=[f"{plan['silver_namespace']}.{t}" for t in ('observations','events')]+[f"{plan['gold_namespace']}.windows"]
        return {**measured,'silver_operation':ingest.get('id'),'gold_operation':record.get('id'),'as_of':as_of.isoformat(),
                'catalog':catalog_identity(spark,tables[0]),
                'catalog_uri_tls':'sslmode=verify-full' in settings.catalog_uri and 'sslrootcert=' in settings.catalog_uri}
    finally:
        spark.stop();control.close()


def verify(plan,fixture,output):
    import psycopg
    from dataclasses import replace
    from storage.bronze.remote import Bronze
    from storage.control import Control
    from storage.gold import Gold
    from storage.objects import Objects
    from storage.silver import Silver
    from .node import dsn
    c,identity=environment(plan)
    before=(output/'restart-before.txt').read_text().split('\n');after=(output/'restart-after.txt').read_text().split('\n')
    if before==after:raise AssertionError('Services were not restarted')
    written=json.loads((output/'write.json').read_text())
    wait(lambda:psycopg.connect(dsn(c,'canonical')).close(),'PostgreSQL after restart')
    base,spark=session()
    settings=replace(base,namespace=plan['silver_namespace'])
    wait(lambda:Objects(settings,role='OWNER').client.head_bucket(Bucket='gdelt-curated'),'SeaweedFS after restart')
    control=Control(settings.control_dsn)
    try:
        bronze=Bronze(settings,Objects(settings,role='OWNER'),control)
        silver=Silver(settings,bronze,spark);gold=Gold(settings,bronze,spark,plan['gold_namespace'])
        measured,head,manifest=measure(silver,gold,plan)
        for key in ('silver','gold','gold_generation'):
            if measured[key]!=written[key]:raise AssertionError('Re-read '+key+' differs from the write step')
        objects=Objects(settings,role='OWNER')
        namespaces=(plan['silver_namespace'],plan['gold_namespace'])
        with psycopg.connect(dsn(c,'catalog','iceberg')) as catalog:
            rows=catalog.execute('SELECT table_namespace,table_name,metadata_location FROM iceberg_tables '
                                 'WHERE catalog_name=%s AND table_namespace = ANY(%s) ORDER BY 1,2',('lake',list(namespaces))).fetchall()
        expected_tables={(head.get('namespace',namespaces[0]),t) for t in head['snapshot_vector']}|{
            tuple(r['table_identifier'].split('.')[-2:]) for r in manifest['outputs'].values()}
        if not expected_tables<={(r[0],r[1]) for r in rows}:raise AssertionError('JDBC catalog lacks a pinned Silver/Gold table')
        objects_checked={'metadata':0,'manifest_lists':0,'data_files':0}
        for namespace,table,metadata in rows:
            objects.head(metadata);objects_checked['metadata']+=1
            name=f'lake.{namespace}.{table}'
            for r in spark.sql(f'SELECT manifest_list FROM {name}.snapshots').collect():
                objects.head(r['manifest_list']);objects_checked['manifest_lists']+=1
            for r in spark.sql(f'SELECT file_path FROM {name}.all_data_files').collect():
                objects.head(r['file_path']);objects_checked['data_files']+=1
        if not objects_checked['data_files']:raise AssertionError('No Iceberg data files were verified')
        record=json.loads(Path('/opt/a1/runtime.json').read_text())
        return {**measured,'catalog':catalog_identity(spark,f"{namespaces[0]}.observations"),
                'catalog_tables':[{'namespace':r[0],'table':r[1]} for r in rows],'objects_verified':objects_checked,
                'classes':class_locations(spark,record),'python':python_locations(),
                'identity':{k:identity[k] for k in ('revision','processing_artifact','python','java_runtime','java_binary_sha256')},
                'restart':{'before':before,'after':after}}
    finally:
        spark.stop();control.close()


STEPS={'bootstrap':bootstrap,'register':register,'write':write,'verify':verify}


def native(step,fixture,output):
    plan=json.loads((fixture/'fixture.json').read_text())
    begun=datetime.now(timezone.utc).isoformat()
    result=STEPS[step](plan,fixture,output)
    write_json(output/(step+'.json'),{'step':step,'result':'PASS','started_at':begun,
                                      'finished_at':datetime.now(timezone.utc).isoformat(),**result})
    print(json.dumps({'step':step,'result':'PASS'}))


def summarize(results,fixture):
    """Host-side aggregation of retained step evidence; never reads secrets."""
    plan=json.loads((fixture/'fixture.json').read_text())
    steps={};failures={}
    for step in ('setup',*STEPS):
        if (results/(step+'.json')).exists():steps[step]=json.loads((results/(step+'.json')).read_text())['result']
        elif (results/('failure-'+step+'.json')).exists():
            steps[step]='FAIL';failures[step]=json.loads((results/('failure-'+step+'.json')).read_text())
        else:steps[step]='NOT_RUN'
    if (results/'setup.log').exists() and steps['setup']=='NOT_RUN':
        steps['setup']='PASS' if '"setup": "PASS"' in (results/'setup.log').read_text() else 'FAIL'
    read=lambda name:(results/name).read_text().strip() if (results/name).exists() else None
    verified=json.loads((results/'verify.json').read_text()) if steps.get('verify')=='PASS' else {}
    result={'schema':SCHEMA,'result':'PASS' if all(v=='PASS' for v in steps.values()) else 'FAIL',
            'run_id':plan['run_id'],'steps':steps,'failures':failures,
            'application_image_id':read('application-image-id.txt'),'input_images':read('input-images.txt'),
            'lineage':json.loads(read('lineage.json')) if read('lineage.json') else None,
            'expected_revision':plan['expected_revision'],'processing_artifact':plan['application_artifact'],
            'namespaces':{'silver':plan['silver_namespace'],'gold':plan['gold_namespace']},
            'deviations':plan['deviations'],'scope':plan['scope']}
    for step in ('bootstrap','register','write','verify'):
        if steps.get(step)=='PASS':result[step]=json.loads((results/(step+'.json')).read_text())
    if verified:result['runtime_fingerprint']=verified.get('identity')
    write_json(results/'result.json',result)
    print(json.dumps({'result':result['result'],'steps':steps}))
    return result


def main():
    p=argparse.ArgumentParser(description=__doc__);s=p.add_subparsers(dest='mode',required=True)
    a=s.add_parser('prepare');a.add_argument('--output',type=Path,required=True)
    a=s.add_parser('setup');a.add_argument('--fixture',type=Path,required=True);a.add_argument('--target',type=Path,required=True)
    a=s.add_parser('native');a.add_argument('--step',choices=sorted(STEPS),required=True)
    a.add_argument('--fixture',type=Path,required=True);a.add_argument('--output',type=Path,required=True)
    a=s.add_parser('summarize');a.add_argument('--results',type=Path,required=True);a.add_argument('--fixture',type=Path,required=True)
    a=s.add_parser('verify-lineage');a.add_argument('--before',type=Path,required=True);a.add_argument('--after',type=Path,required=True);a.add_argument('--child',type=Path,required=True)
    args=p.parse_args()
    try:
        if args.mode=='prepare':print(json.dumps(prepare(args.output),sort_keys=True))
        elif args.mode=='setup':setup(args.fixture,args.target)
        elif args.mode=='native':native(args.step,args.fixture,args.output)
        elif args.mode=='summarize':summarize(args.results,args.fixture)
        else:print(json.dumps(verify_lineage(args.before,args.after,args.child),sort_keys=True))
    except Exception as exc:
        if args.mode=='native':
            # Error type and frames only: driver/library messages can contain DSNs.
            failure={'step':args.step,'result':'FAIL','error_type':type(exc).__name__,
                     'trace':[{'file':Path(f.filename).name,'line':f.lineno,'function':f.name} for f in traceback.extract_tb(exc.__traceback__)]}
            if isinstance(exc,AssertionError):failure['check']=str(exc)[:200]
            write_json(args.output/('failure-'+args.step+'.json'),failure)
        p.exit(1,'Qualification '+args.mode+' failed: '+type(exc).__name__+'; retain logs; no pass claimed\n')


if __name__=='__main__':main()
