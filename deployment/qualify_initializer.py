"""Native qualification of the FULL deployment initializer. Preparation never invokes Docker.

Runs the real `python -m deployment.node initialize` (deployment.initialize.initialize) from an
already-built application image against isolated, deployment-equivalent PostgreSQL, SeaweedFS,
Kafka (mTLS + ACLs) and ClickHouse (HTTPS), with the rendered arguments and test-only material
from `deployment.material` (profile `test`). Then:
- an independent read-only check of every initialized boundary;
- a READY rerun of the real initializer;
- a changed-configuration run that must be refused;
- a second check proving the rerun reset nothing.
"""
import argparse
from datetime import datetime,timezone
import hashlib
import json
import os
from pathlib import Path
import shlex
import shutil
import sys
import time
import traceback
import uuid

from .kubernetes import kafka_files,render
from .package import ROOT,head_revision,require_clean_source,write_json
from .qualify_storage import POSTGRES_IMAGE,SEAWEEDFS_IMAGE,configmap,configuration,service_spec

KAFKA_IMAGE='apache/kafka@sha256:4ceccc577f03f51f6af8dbfda55194d0d892f4fa7913ffbded567ce3895622ed'
CLICKHOUSE_IMAGE='clickhouse/clickhouse-server:25.8.4.13'
SCHEMA='gdelt-a1-initializer-v1'
GROUPS={'postgres':999,'seaweedfs':10001,'kafka':1000,'clickhouse':101,'app':10001}
INITIALIZER=('postgres-admin','control-owner','ingestion','canonical','catalog','clickhouse-admin',
             'clickhouse-publisher','clickhouse-reader','object-admin')
CHECKER=(*INITIALIZER,'object-bronze','object-owner','object-reader')
DEVIATIONS={'kafka.heap':'-Xms512m -Xmx512m instead of rendered 1g','services':'one container each on one host; '
            'no Kubernetes scheduling, NetworkPolicy or CSI','material':'deployment.material profile "test" (short-lived, '
            'internal CA only); Stage A uses profile "stage-a"'}


def prepare(output,*,root=ROOT,expected_revision=None,artifact=None):
    from .material import generate
    output=Path(output).resolve()
    if any(x in str(output) for x in (',','\n','\r',' ')):raise ValueError('Use a path without commas, spaces or newlines')
    root=Path(root).resolve();revision=head_revision(root);require_clean_source(root,revision)
    if expected_revision and expected_revision!=revision:raise ValueError('Expected revision is not the clean committed HEAD')
    if not artifact:raise ValueError('Pass the processing artifact recorded for the image')
    output.mkdir(parents=True,mode=0o700,exist_ok=False)
    key=uuid.uuid4().hex[:12];run='gdelt-a1i-'+key
    c=configuration(run,artifact);resources=render(c)['foundation']['items']
    generate(output/'material',c,profile='test')  # shared generator, isolated test-only material
    public=output/'fixture/public';public.mkdir(parents=True,mode=0o750)
    for name in ('app','changed','postgres','seaweedfs','kafka','clickhouse'):(public/name).mkdir()
    (public/'app/deployment.json').write_text(configmap(resources,'gdelt-config')['deployment.json'])
    (public/'app/spark.json').write_text(configmap(resources,'gdelt-config')['spark.json'])
    changed={**c,'retention_hours':c['retention_hours']+1}  # valid but a different configuration fingerprint
    (public/'changed/deployment.json').write_text(json.dumps(changed,sort_keys=True))
    (public/'changed/spark.json').write_text(configmap(resources,'gdelt-config')['spark.json'])
    (public/'postgres/pg_hba.conf').write_text(configmap(resources,'gdelt-postgres')['pg_hba.conf'])
    (public/'seaweedfs/filer.toml').write_text(configmap(resources,'gdelt-seaweed')['filer.toml'])
    for name,content in kafka_files(c).items():(public/'kafka'/name).write_text(content)
    (public/'clickhouse/cloud.xml').write_text(configmap(resources,'gdelt-clickhouse')['cloud.xml'])
    domain=f'{run}.svc.{c["cluster_dns"]}'
    plan={'schema':SCHEMA,'run_id':run,'expected_revision':revision,'application_artifact':artifact,
          'domain':domain,'services':{n:service_spec(resources,n) for n in ('postgres','seaweedfs','kafka','clickhouse')},
          'images':{'postgres':POSTGRES_IMAGE,'seaweedfs':SEAWEEDFS_IMAGE,'kafka':KAFKA_IMAGE,'clickhouse':CLICKHOUSE_IMAGE},
          'deviations':DEVIATIONS}
    write_json(public/'fixture.json',plan)
    (output/'results').mkdir(mode=0o770)
    (output/'run-native.sh').write_text(script(output,root,run,plan))
    return {'state':'PREPARED_NOT_EXECUTED','run_id':run,'directory':str(output),'expected_revision':revision,
            'owner_command':'bash '+shlex.quote(str(output/'run-native.sh'))+' APPLICATION_IMAGE_ID'}


def script(output,root,run,plan):
    q=shlex.quote;gid=os.getgid();d=plan['domain'];s=plan['services'];images=plan['images']
    volumes=('postgres-data','seaweedfs-data','kafka-data','clickhouse-data','postgres-secrets','seaweedfs-secrets',
             'kafka-secrets','clickhouse-secrets','app-secrets')
    names=('setup','postgres','seaweedfs','kafka','clickhouse','wait','initialize','check-initial','initialize-ready',
           'initialize-changed','check-after')
    def sub(volume,path,target):return f'--mount "type=volume,src=$run-{volume},dst={target},volume-subpath={path},readonly"'
    def env(spec,override=()):
        values={**spec['env'],**dict(override)};return ' '.join('-e '+q(k+'='+v) for k,v in sorted(values.items()))
    def args(spec):return ' '.join(q(a) for a in spec['args'])
    def app(name,command,credentials,config='app',capture=True):
        return f'''docker run --rm --pull never --name "$run-{name}" --label gdelt.io/qualification="$run" --network "$run" \\
  --group-add {gid} --cap-drop ALL --security-opt no-new-privileges --memory 1g --cpus 1 \\
  -e GDELT_CONFIG=/run/config/deployment.json -e POD_NAME="$run-{name}" \\
  --mount "type=bind,src=$root/fixture/public/{config},dst=/run/config,readonly" \\
  --mount "type=bind,src=$root/fixture/public,dst=/qualification,readonly" \\
  {sub('app-secrets','trust','/run/trust')} {sub('app-secrets','credentials-'+credentials,'/run/credentials')} \\
  {sub('app-secrets','kafka-initializer','/run/kafka')} {sub('app-secrets','kafka-clients','/run/kafka-clients')} \\
  --tmpfs /run/gdelt:uid=10001,gid=10001,mode=0700,size=16m --tmpfs /work:uid=10001,gid=10001,mode=0750,size=64m \\
  --mount "type=bind,src=$root/results,dst=/evidence" "$image" {command}'''+(f' > "$root/results/{name}.log" 2>&1' if capture else '')
    joined=' '.join(f'"$run-{n}"' for n in names);vols=' '.join(f'"$run-{v}"' for v in volumes)
    pg,sw,kf,ch=s['postgres'],s['seaweedfs'],s['kafka'],s['clickhouse']
    return f'''#!/usr/bin/env bash
# Native FULL initializer qualification of an EXISTING application image (argument 1: its local ID).
# Internal network, no published ports, no pulls/pushes/Compose; volumes retained, removal printed.
set -euo pipefail
image="${{1:?Pass the application image ID built from the committed HEAD}}"
# PostgreSQL 512m + SeaweedFS 768m + Kafka 1g + ClickHouse 1.5g + one 1g app container (caps);
# observed use is lower, the guard keeps host headroom.
required_kib=3670016
available_kib=$(awk '$1 == "MemAvailable:" {{print $2}}' /proc/meminfo)
if test "$available_kib" -lt "$required_kib"; then
  echo "Need $required_kib KiB MemAvailable; have $available_kib KiB. No Docker action was run." >&2; exit 1
fi
root={q(str(output))}
run={q(run)}
cd {q(str(root))}
for name in {joined}; do
  if docker container inspect "$name" >/dev/null 2>&1; then echo "Refusing to reuse container $name" >&2; exit 1; fi
done
if docker network inspect "$run" >/dev/null 2>&1; then echo 'Refusing to reuse network' >&2; exit 1; fi
for required in "$image" {' '.join(q(v) for v in images.values())}; do
  docker image inspect "$required" >/dev/null 2>&1 || {{ echo "Required image $required is not cached; pull it explicitly" >&2; exit 1; }}
done
docker image inspect "$image" {' '.join(q(v) for v in images.values())} --format '{{{{json .RepoTags}}}} {{{{.Id}}}} {{{{json .RepoDigests}}}}' > "$root/results/input-images.txt"
docker run --rm --pull never --network none "$image" python -m deployment.runtime verify > "$root/results/runtime.json"
{q(sys.executable)} -c 'import json,sys; r=json.load(open(sys.argv[1])); p=json.load(open(sys.argv[2])); assert (r["revision"],r["processing_artifact"])==(p["expected_revision"],p["application_artifact"]),"Image is not the expected committed source"' "$root/results/runtime.json" "$root/fixture/public/fixture.json"
cleanup() {{
  for name in postgres seaweedfs kafka clickhouse; do docker logs "$run-$name" > "$root/results/$name.log" 2>&1 || true; done
  for name in {joined}; do docker rm -f "$name" >/dev/null 2>&1 || true; done
  docker network rm "$run" >/dev/null 2>&1 || true
  {q(sys.executable)} -m deployment.qualify_initializer summarize --results "$root/results" --fixture "$root/fixture/public" || true
  echo "Retained volumes; remove after review with: docker volume rm {' '.join(f'$run-{v}' for v in volumes)}"
}}
trap cleanup EXIT
for volume in {vols}; do docker volume create --label gdelt.io/qualification="$run" "$volume" >/dev/null; done
docker run --rm --pull never --name "$run-setup" --label gdelt.io/qualification="$run" --network none --user 0 \\
  --mount "type=bind,src=$root/material,dst=/material,readonly" \\
  {' '.join(f'--mount "type=volume,src=$run-{v},dst=/target/{v}"' for v in volumes)} \\
  "$image" python -m deployment.qualify_initializer setup --material /material --target /target > "$root/results/setup.log" 2>&1
docker network create --internal --label gdelt.io/qualification="$run" "$run" > "$root/results/network-id.txt"
docker run -d --pull never --name "$run-postgres" --label gdelt.io/qualification="$run" --network "$run" \\
  --network-alias {q('postgres.'+d)} --user {pg['user']}:{pg['fs_group']} --cap-drop ALL --security-opt no-new-privileges --memory 512m --cpus 1 \\
  --mount "type=volume,src=$run-postgres-data,dst=/var/lib/postgresql/data,volume-nocopy=true" \\
  {sub('postgres-secrets','admin','/run/admin')} {sub('postgres-secrets','tls','/run/tls')} \\
  --mount "type=bind,src=$root/fixture/public/postgres,dst=/run/pg-config,readonly" {env(pg)} \\
  {q(images['postgres'])} {args(pg)} > /dev/null
docker run -d --pull never --name "$run-seaweedfs" --label gdelt.io/qualification="$run" --network "$run" \\
  --network-alias {q('seaweedfs.'+d)} --user {sw['user']}:{sw['fs_group']} --cap-drop ALL --security-opt no-new-privileges --memory 768m --cpus 1 \\
  --workdir {q(sw['working_dir'])} --entrypoint {q(sw['command'][0])} \\
  --mount "type=volume,src=$run-seaweedfs-data,dst=/data,volume-nocopy=true" \\
  {sub('seaweedfs-secrets','s3','/run/s3')} {sub('seaweedfs-secrets','tls','/run/tls')} \\
  --mount "type=bind,src=$root/fixture/public/seaweedfs,dst=/etc/seaweedfs,readonly" \\
  {q(images['seaweedfs'])} {args(sw)} > /dev/null
docker run -d --pull never --name "$run-kafka" --label gdelt.io/qualification="$run" --network "$run" \\
  --network-alias {q('kafka.'+d)} --network-alias {q('kafka-0.kafka-headless.'+d)} \\
  --user {kf['user']}:{kf['fs_group']} --cap-drop ALL --security-opt no-new-privileges --memory 1g --cpus 1 \\
  --mount "type=volume,src=$run-kafka-data,dst=/data,volume-nocopy=true" {sub('kafka-secrets','tls','/run/tls')} \\
  --mount "type=bind,src=$root/fixture/public/kafka,dst=/run/config,readonly" \\
  --tmpfs /run/private:uid={kf['user']},gid={kf['fs_group']},mode=0700,size=16m \\
  --tmpfs /etc/kafka/secrets:size=1m --tmpfs /mnt/shared/config:size=1m --tmpfs /var/lib/kafka/data:size=1m \\
  {env(kf,{'KAFKA_HEAP_OPTS':'-Xms512m -Xmx512m'})} {q(images['kafka'])} {' '.join(q(x) for x in kf['command'])} > /dev/null
docker run -d --pull never --name "$run-clickhouse" --label gdelt.io/qualification="$run" --network "$run" \\
  --network-alias {q('clickhouse.'+d)} --user {ch['user']}:{ch['fs_group']} --cap-drop ALL --security-opt no-new-privileges --memory 1536m --cpus 1 \\
  --mount "type=volume,src=$run-clickhouse-data,dst=/var/lib/clickhouse,volume-nocopy=true" \\
  {sub('clickhouse-secrets','tls','/run/tls')} {sub('clickhouse-secrets','admin','/run/admin')} \\
  --mount "type=bind,src=$root/fixture/public/clickhouse,dst=/etc/clickhouse-server/config.d,readonly" {env(ch)} \\
  {q(images['clickhouse'])} > /dev/null
{app('wait','python -m deployment.qualify_initializer native --step wait --fixture /qualification --output /evidence','checker')}
# The REAL deployment entry point, exactly as the Kubernetes initialize Job runs it.
{app('initialize','python -m deployment.node initialize','initializer')}
{app('check-initial','python -m deployment.qualify_initializer native --step check-initial --fixture /qualification --output /evidence','checker')}
{app('initialize-ready','python -m deployment.node initialize','initializer')}
set +e
{app('initialize-changed','python -m deployment.node initialize','initializer',config='changed')}
echo $? > "$root/results/initialize-changed-exit.txt"
set -e
{app('check-after','python -m deployment.qualify_initializer native --step check-after --fixture /qualification --output /evidence','checker')}
cat "$root/results/check-after.json"
'''


# ---------------------------------------------------------------- in-image steps

def setup(material,target):
    """Root, network-less: emulate Kubernetes Secret volumes (root:fsGroup 0440) and fsGroup data volumes."""
    from .settings import s3_identities
    secret=material/'secrets'
    def put(source,destination,group,name=None):
        destination.mkdir(parents=True,exist_ok=True);os.chown(destination,0,group);os.chmod(destination,0o550)
        for path in sorted(Path(source).iterdir()) if Path(source).is_dir() else [Path(source)]:
            out=destination/(name or path.name);shutil.copyfile(path,out);os.chown(out,0,group);os.chmod(out,0o440)
    put(secret/'gdelt-postgres-admin',target/'postgres-secrets/admin',GROUPS['postgres'])
    put(secret/'gdelt-postgres-tls',target/'postgres-secrets/tls',GROUPS['postgres'])
    put(secret/'gdelt-s3-tls',target/'seaweedfs-secrets/tls',GROUPS['seaweedfs'])
    keys={r:tuple((secret/f'gdelt-object-{r.lower()}'/k).read_text() for k in ('access-key','secret-key'))
          for r in ('ADMIN','BRONZE','OWNER','WORKER','READER')}
    s3=target/'seaweedfs-secrets/s3';s3.mkdir(parents=True);(s3/'s3.json').write_text(json.dumps(s3_identities(keys)))
    for path in (s3,s3/'s3.json'):os.chown(path,0,GROUPS['seaweedfs']);os.chmod(path,0o550 if path.is_dir() else 0o440)
    put(secret/'gdelt-kafka-server-tls',target/'kafka-secrets/tls',GROUPS['kafka'])
    put(secret/'gdelt-clickhouse-tls',target/'clickhouse-secrets/tls',GROUPS['clickhouse'])
    put(secret/'gdelt-clickhouse-admin',target/'clickhouse-secrets/admin',GROUPS['clickhouse'])
    app=target/'app-secrets';group=GROUPS['app']
    put(secret/'gdelt-trust',app/'trust',group)
    put(secret/'gdelt-kafka-initializer-tls',app/'kafka-initializer',group)
    for role in ('producer','consumer'):put(secret/f'gdelt-kafka-{role}-tls',app/'kafka-clients'/role,group)
    os.chown(app/'kafka-clients',0,group);os.chmod(app/'kafka-clients',0o550)
    for name,roles in (('initializer',INITIALIZER),('checker',CHECKER)):
        for role in roles:put(secret/('gdelt-'+role),app/('credentials-'+name)/role,group)
        os.chown(app/('credentials-'+name),0,group);os.chmod(app/('credentials-'+name),0o550)
    for name,owner in (('postgres-data',999),('seaweedfs-data',10001),('kafka-data',1000),('clickhouse-data',101)):
        os.chown(target/name,owner,owner);os.chmod(target/name,0o700 if name=='postgres-data' else 0o750)
    print(json.dumps({'setup':'PASS'}))


def environment():
    from .node import configure
    from .runtime import verify
    from .settings import load
    identity=verify();c=load(os.environ['GDELT_CONFIG']);configure(c)
    return c,identity


def wait(plan,fixture,output,timeout=240):
    import psycopg
    from storage.config import Settings
    from storage.objects import Objects
    from serving.config import Settings as Serving
    from serving.clickhouse.client import Client
    from dataclasses import replace
    from .initialize import kafka
    from .node import dsn
    c,_=environment();deadline=time.monotonic()+timeout;ready={}
    checks={'postgres':lambda:psycopg.connect(dsn(c,'postgres-admin','postgres')).close(),
            'seaweedfs':lambda:Objects(Settings.environment(),role='ADMIN').client.list_buckets(),
            'kafka':lambda:kafka(c).list_topics(timeout=5),
            'clickhouse':lambda:Client(replace(Serving.environment('admin'),database='default')).query('SELECT 1 AS ok')}
    for name,check in checks.items():
        while True:
            try:check();ready[name]=datetime.now(timezone.utc).isoformat();break
            except Exception:
                if time.monotonic()>deadline:raise TimeoutError(name+' did not become ready')
                time.sleep(3)
    return {'ready':ready}


def kafka_clients(c):
    """Producer and consumer principals from their own certificates (Security dataclass, no env swapping)."""
    from dataclasses import replace
    from ingestion.publisher.security import Security
    base=Security.environment();bootstrap=f'kafka.{c["namespace"]}.svc.{c["cluster_dns"]}:9093'
    def config(role):
        folder=f'/run/kafka-clients/{role}'
        return {'bootstrap.servers':bootstrap,**replace(base,ca=folder+'/ca.crt',certificate=folder+'/tls.crt',key=folder+'/tls.key').client()}
    return config('producer'),config('consumer')


DENIED=('TOPIC_AUTHORIZATION_FAILED','CLUSTER_AUTHORIZATION_FAILED')


def authorization_error(call,expected=DENIED):
    """Only a broker authorization denial counts; local client errors such as _DESTROY do not."""
    from confluent_kafka import KafkaException
    try:call()
    except KafkaException as exc:
        error=exc.args[0]
        if error.name() not in expected:raise AssertionError('Expected an authorization denial, got '+error.name())
        return {'code':error.code(),'name':error.name()}
    raise AssertionError('Operation unexpectedly succeeded')


def inspect(c,phase,output):
    """Read-only state of every initialized boundary plus value-free fingerprints."""
    import psycopg
    from dataclasses import replace
    from confluent_kafka import Consumer,Producer,TopicPartition
    from confluent_kafka.admin import AclBindingFilter,AclOperation,AclPermissionType,ConfigResource,NewTopic,ResourcePatternType,ResourceType
    from storage.config import Settings
    from storage.objects import Objects
    from serving.config import Settings as Serving
    from serving.clickhouse.client import Client
    from ingestion.publisher.kafka import topic_ids
    from .initialize import BUCKETS,kafka,kafka_acls,topics
    from .node import dsn
    from .settings import fingerprint
    result={};digest=lambda value:hashlib.sha256(json.dumps(value,sort_keys=True,default=str).encode()).hexdigest()
    # ------------------------------------------------------------------ PostgreSQL
    with psycopg.connect(dsn(c,'postgres-admin','postgres')) as pg:
        ssl=pg.execute('SELECT ssl,version FROM pg_stat_ssl WHERE pid=pg_backend_pid()').fetchone()
        roles=pg.execute("SELECT rolname,rolcanlogin,rolpassword FROM pg_authid WHERE rolname LIKE 'm04_%' ORDER BY 1").fetchall()
        databases=pg.execute("SELECT datname,oid,pg_get_userbyid(datdba) FROM pg_database WHERE datname IN ('control','iceberg') ORDER BY 1").fetchall()
        marker=pg.execute('SELECT identity,config_sha,state FROM gdelt_deployment.installation WHERE singleton=1').fetchone()
    with psycopg.connect(dsn(c,'postgres-admin','control')) as control:
        tables=control.execute("SELECT c.relname,c.oid FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
                               "WHERE n.nspname='m04' AND c.relkind='r' ORDER BY 1").fetchall()
        privileges={f'{r}:{t}:{p}':control.execute('SELECT has_table_privilege(%s,%s,%s)',(r,'m04.'+t,p)).fetchone()[0]
                    for r,t,p in (('m04_ingestion','sources','INSERT'),('m04_ingestion','operations','INSERT'),
                                  ('m04_canonical','operations','INSERT'),('m04_canonical','sources','UPDATE'),
                                  ('m04_worker','sources','INSERT'),('m04_readonly','heads','SELECT'),('m04_readonly','heads','INSERT'))}
    logins={}
    for role in ('control-owner','ingestion','canonical'):
        with psycopg.connect(dsn(c,role)) as connection:logins[role]=connection.execute('SELECT current_user').fetchone()[0]
    with psycopg.connect(dsn(c,'catalog','iceberg')) as catalog:logins['catalog']=catalog.execute('SELECT current_user').fetchone()[0]
    expected_privileges={'m04_ingestion:sources:INSERT':True,'m04_ingestion:operations:INSERT':False,
                         'm04_canonical:operations:INSERT':True,'m04_canonical:sources:UPDATE':True,
                         'm04_worker:sources:INSERT':False,'m04_readonly:heads:SELECT':True,'m04_readonly:heads:INSERT':False}
    if privileges!=expected_privileges:raise AssertionError('PostgreSQL grants differ from storage/sql/grants.sql')
    if {r[0]:r[1] for r in roles}!={'m04_control':True,'m04_catalog':True,'m04_ingestion':True,'m04_canonical':True,
                                    'm04_worker':False,'m04_readonly':False}:raise AssertionError('PostgreSQL roles differ')
    if [(d[0],d[2]) for d in databases]!=[('control','m04_control'),('iceberg','m04_catalog')]:raise AssertionError('Databases/owners differ')
    if not {'sources','publications','batches','operations','heads','owners','selections','coverage','repairs'}<={t[0] for t in tables}:
        raise AssertionError('Control schema incomplete')
    if marker!=(c['deployment_id'],fingerprint(c),'READY'):raise AssertionError('Installation marker is not READY for this configuration')
    result['postgres']={'tls':{'ssl':ssl[0],'protocol':ssl[1]},'roles':[r[0] for r in roles],'databases':[d[0] for d in databases],
                        'control_tables':len(tables),'privileges':privileges,'logins':logins,'marker':marker[2]}
    fingerprints={'postgres_role_verifiers':digest([(r[0],r[2]) for r in roles]),'postgres_database_oids':digest(databases),
                  'postgres_table_oids':digest(tables)}
    # ------------------------------------------------------------------ SeaweedFS
    def objects(role):
        if role=='READER':  # configure() maps only ADMIN/BRONZE/OWNER; read the mounted reader identity directly
            import boto3
            from botocore.config import Config
            folder=Path('/run/credentials/object-reader');settings=Settings.environment()
            return boto3.client('s3',endpoint_url=settings.endpoint,region_name=settings.region,
                                aws_access_key_id=(folder/'access-key').read_text(),aws_secret_access_key=(folder/'secret-key').read_text(),
                                config=Config(s3={'addressing_style':'path'},retries={'max_attempts':1}))
        return Objects(Settings.environment(),role=role).client
    buckets=objects('ADMIN').list_buckets()['Buckets']
    if sorted(b['Name'] for b in buckets)!=sorted(BUCKETS):raise AssertionError('Buckets differ')
    probe='qualification/initializer-probe'
    if phase=='initial':objects('BRONZE').put_object(Bucket='gdelt-bronze',Key=probe,Body=b'initializer probe')
    denied={}
    for role,bucket in (('BRONZE','gdelt-curated'),('READER','gdelt-bronze')):
        try:objects(role).put_object(Bucket=bucket,Key=probe+'-denied',Body=b'x')
        except Exception as exc:denied[f'{role}->{bucket}']=getattr(exc,'response',{}).get('Error',{}).get('Code',type(exc).__name__)
        else:raise AssertionError(f'{role} unexpectedly wrote {bucket}')
        if denied[f'{role}->{bucket}']!='AccessDenied':raise AssertionError(f'{role}->{bucket} failed without an S3 AccessDenied')
    head=objects('OWNER').head_object(Bucket='gdelt-bronze',Key=probe)
    result['seaweedfs']={'endpoint':Settings.environment().endpoint,'buckets':sorted(b['Name'] for b in buckets),'denied_writes':denied}
    fingerprints['s3_buckets']=digest(sorted((b['Name'],b['CreationDate']) for b in buckets));fingerprints['s3_probe_etag']=head['ETag']
    # ------------------------------------------------------------------ Kafka
    admin=kafka(c);names=topics(c);meta=admin.list_topics(timeout=15)
    if meta.cluster_id!=c['kafka_cluster_id']:raise AssertionError('Kafka cluster identity differs')
    partitions={t:sorted(meta.topics[t].partitions) for t in names}
    if any(p!=list(range(c['topic_partitions'])) for p in partitions.values()):raise AssertionError('Topic partitions differ')
    configs={}
    for resource,future in admin.describe_configs([ConfigResource(ResourceType.TOPIC,t) for t in names]).items():
        configs[resource.name]=future.result(30)['retention.ms'].value
    if set(configs.values())!={str(c['retention_hours']*3600000)}:raise AssertionError('Topic retention differs')
    query=AclBindingFilter(ResourceType.ANY,None,ResourcePatternType.ANY,None,None,AclOperation.ANY,AclPermissionType.ANY)
    acl=lambda b:(b.restype_int,b.name,b.resource_pattern_type_int,b.principal,b.host,b.operation_int,b.permission_type_int)
    actual=sorted(map(acl,admin.describe_acls(query,request_timeout=10).result(30)))
    if actual!=sorted(map(acl,kafka_acls(c))):raise AssertionError('Broker ACLs differ from the initializer bindings')
    ids=topic_ids(admin,names)
    producer_config,consumer_config=kafka_clients(c)
    if phase=='initial':
        producer=Producer({**producer_config,'acks':'all','enable.idempotence':True});errors=[]
        producer.produce(names[0],key=b'initializer-probe',value=b'probe',callback=lambda e,m:errors.append(e));producer.flush(30)
        if errors!=[None]:raise AssertionError('Producer principal could not write the provisioned topic')
    end={}
    from confluent_kafka.admin import OffsetSpec
    for tp,future in admin.list_offsets({TopicPartition(t,p):OffsetSpec.latest() for t in names for p in partitions[t]}).items():
        end[f'{tp.topic}:{tp.partition}']=future.result(30).offset
    if sum(end.values())!=1:raise AssertionError('Topics must contain exactly the one probe record')
    consumer=Consumer({**consumer_config,'group.id':'spark-kafka-source-a1i-'+phase,'enable.auto.commit':False,'auto.offset.reset':'earliest'})
    try:
        consumer.assign([TopicPartition(names[0],p,0) for p in partitions[names[0]]]);message=None;deadline=time.monotonic()+30
        while time.monotonic()<deadline and message is None:
            candidate=consumer.poll(1)
            if candidate is not None and not candidate.error():message=candidate
        if message is None or message.value()!=b'probe':raise AssertionError('Consumer principal could not read the probe record')
    finally:consumer.close()
    from confluent_kafka.admin import AdminClient
    producer_admin=AdminClient(producer_config)  # kept alive until its future resolves
    unauthorized=c['topic_prefix']+'.unauthorized'
    denials={'producer_create_topic':authorization_error(
        lambda:producer_admin.create_topics([NewTopic(unauthorized,1,1)])[unauthorized].result(30))}
    if unauthorized in admin.list_topics(timeout=15).topics:raise AssertionError('Producer created a topic')
    blocked=Producer({**consumer_config,'acks':'all'});failures=[]
    blocked.produce(names[0],value=b'denied',callback=lambda e,m:failures.append(e));blocked.flush(30)
    if not failures or failures[0] is None:raise AssertionError('Consumer principal unexpectedly wrote a topic')
    if failures[0].name()!='TOPIC_AUTHORIZATION_FAILED':raise AssertionError('Consumer write failed without an authorization denial')
    denials['consumer_produce']={'code':failures[0].code(),'name':failures[0].name()}
    result['kafka']={'cluster_id':meta.cluster_id,'topics':partitions,'retention_ms':configs,'acls':len(actual),
                     'topic_ids':ids,'end_offsets':end,'denials':denials,'tls':'mTLS principals'}
    fingerprints.update(kafka_topic_ids=digest(ids),kafka_acls=digest(actual),kafka_configs=digest(configs),kafka_end_offsets=digest(end))
    # ------------------------------------------------------------------ ClickHouse
    admin_ch=Client(Serving.environment('admin'))
    tables=admin_ch.query("SELECT name,uuid,engine,metadata_modification_time FROM system.tables WHERE database={d:String} ORDER BY name",{'d':admin_ch.settings.database})
    users=admin_ch.query("SELECT name,auth_type FROM system.users WHERE name IN ('m07_publisher','m08_reader') ORDER BY name")
    grants=[admin_ch.query('SHOW GRANTS FOR '+u) for u in ('m07_publisher','m08_reader')]
    if not {'windows','baselines','bursts','activations','status','active_releases','active_windows'}<={t['name'] for t in tables}:
        raise AssertionError('ClickHouse serving schema incomplete')
    if [u['name'] for u in users]!=['m07_publisher','m08_reader']:raise AssertionError('ClickHouse serving users missing')
    reader=Client(Serving.environment('reader'));reader.query('SELECT count() AS n FROM active_releases')
    try:reader.execute("INSERT INTO status VALUES ('x',1,'g',false,'t','s')")
    except Exception as exc:reader_insert=str(exc)
    else:raise AssertionError('Read-only reader unexpectedly inserted')
    if not any(x in reader_insert for x in ('READONLY','ACCESS_DENIED',' 164 ',' 497 ')):
        raise AssertionError('Reader insert failed without a ClickHouse permission denial')
    Client(Serving.environment('publisher')).query('SELECT count() AS n FROM status')
    import socket
    plaintext={}
    # The rendered cloud.xml removes every plaintext listener: HTTP, native, MySQL, PostgreSQL, interserver.
    for port in (8123,9000,9004,9005,9009):
        try:socket.create_connection((f'clickhouse.{c["namespace"]}.svc.{c["cluster_dns"]}',port),timeout=5).close();plaintext[port]='OPEN'
        except OSError:plaintext[port]='CLOSED'
    if 'OPEN' in plaintext.values():raise AssertionError('A ClickHouse plaintext listener is open')
    result['clickhouse']={'url':admin_ch.settings.url,'database':admin_ch.settings.database,'tables':[t['name'] for t in tables],
                          'users':users,'reader_insert_refused':reader_insert,'plaintext_ports':plaintext}
    fingerprints.update(clickhouse_tables=digest([(t['name'],t['uuid'],t['metadata_modification_time']) for t in tables]),
                        clickhouse_grants=digest(grants))
    result['fingerprints']=fingerprints
    return result


def check(plan,fixture,output,phase):
    c,identity=environment()
    if identity['revision']!=plan['expected_revision']:raise AssertionError('Image revision differs from the prepared kit')
    result=inspect(c,phase,output)
    if phase=='after':
        before=json.loads((output/'check-initial.json').read_text())
        changed=[k for k,v in result['fingerprints'].items() if before['fingerprints'].get(k)!=v]
        if changed:raise AssertionError('READY rerun or refused run changed state: '+','.join(changed))
        ready=(output/'initialize-ready.log').read_text()
        if '"state": "HEALTHY_DEPENDENCIES_ONLY"' not in ready and '"state":"HEALTHY_DEPENDENCIES_ONLY"' not in ready:
            raise AssertionError('READY rerun did not report its read-only health result')
        refused=(output/'initialize-changed.log').read_text();code=(output/'initialize-changed-exit.txt').read_text().strip()
        if code=='0' or '"error_type": "ValueError"' not in refused:raise AssertionError('Changed configuration was not refused')
        result['ready_rerun']={'state':'READ_ONLY_HEALTH','fingerprints':'UNCHANGED'}
        result['changed_configuration']={'exit_code':int(code),'error_type':'ValueError','state':'UNCHANGED'}
    result['identity']={k:identity[k] for k in ('revision','processing_artifact','python','java_runtime')}
    return result


STEPS={'wait':wait,'check-initial':lambda p,f,o:check(p,f,o,'initial'),'check-after':lambda p,f,o:check(p,f,o,'after')}


def native(step,fixture,output):
    plan=json.loads((fixture/'fixture.json').read_text());begun=datetime.now(timezone.utc).isoformat()
    result=STEPS[step](plan,fixture,output)
    write_json(output/(step+'.json'),{'step':step,'result':'PASS','started_at':begun,'finished_at':datetime.now(timezone.utc).isoformat(),**result})
    print(json.dumps({'step':step,'result':'PASS'}))


def summarize(results,fixture):
    plan=json.loads((fixture/'fixture.json').read_text());read=lambda n:(results/n).read_text() if (results/n).exists() else ''
    steps={'setup':'PASS' if '"setup": "PASS"' in read('setup.log') else 'FAIL' if read('setup.log') else 'NOT_RUN'}
    for step in STEPS:
        steps[step]='PASS' if (results/(step+'.json')).exists() else 'FAIL' if (results/('failure-'+step+'.json')).exists() else 'NOT_RUN'
    initialize=read('initialize.log')
    steps['initialize']='PASS' if '"state": "READY"' in initialize else 'FAIL' if initialize else 'NOT_RUN'
    steps['initialize-ready']='PASS' if 'HEALTHY_DEPENDENCIES_ONLY' in read('initialize-ready.log') else 'FAIL' if read('initialize-ready.log') else 'NOT_RUN'
    code=read('initialize-changed-exit.txt').strip()
    steps['initialize-changed-refused']='PASS' if code not in ('','0') and 'ValueError' in read('initialize-changed.log') else 'FAIL' if code else 'NOT_RUN'
    failures={s:json.loads(read('failure-'+s+'.json')) for s in STEPS if (results/('failure-'+s+'.json')).exists()}
    result={'schema':SCHEMA,'result':'PASS' if all(v=='PASS' for v in steps.values()) else 'FAIL','run_id':plan['run_id'],
            'steps':steps,'failures':failures,'expected_revision':plan['expected_revision'],'processing_artifact':plan['application_artifact'],
            'input_images':read('input-images.txt'),'deviations':plan['deviations'],
            'initial':json.loads(read('check-initial.json') or '{}'),'after':json.loads(read('check-after.json') or '{}'),
            'scope':'Real deployment initializer, READY rerun and changed-configuration refusal on isolated local services; '
                    'not Kubernetes scheduling, NetworkPolicy, CSI or multi-node evidence'}
    write_json(results/'result.json',result);print(json.dumps({'result':result['result'],'steps':steps}))
    return result


def main():
    p=argparse.ArgumentParser(description=__doc__);s=p.add_subparsers(dest='mode',required=True)
    a=s.add_parser('prepare');a.add_argument('--output',type=Path,required=True)
    a.add_argument('--expected-revision',required=True);a.add_argument('--artifact',required=True)
    a=s.add_parser('setup');a.add_argument('--material',type=Path,required=True);a.add_argument('--target',type=Path,required=True)
    a=s.add_parser('native');a.add_argument('--step',choices=sorted(STEPS),required=True)
    a.add_argument('--fixture',type=Path,required=True);a.add_argument('--output',type=Path,required=True)
    a=s.add_parser('summarize');a.add_argument('--results',type=Path,required=True);a.add_argument('--fixture',type=Path,required=True)
    args=p.parse_args()
    try:
        if args.mode=='prepare':print(json.dumps(prepare(args.output,expected_revision=args.expected_revision,artifact=args.artifact),sort_keys=True))
        elif args.mode=='setup':setup(args.material,args.target)
        elif args.mode=='native':native(args.step,args.fixture,args.output)
        else:summarize(args.results,args.fixture)
    except Exception as exc:
        if args.mode=='native':
            failure={'step':args.step,'result':'FAIL','error_type':type(exc).__name__,
                     'trace':[{'file':Path(f.filename).name,'line':f.lineno,'function':f.name} for f in traceback.extract_tb(exc.__traceback__)]}
            if isinstance(exc,AssertionError):failure['check']=str(exc)[:200]
            write_json(args.output/('failure-'+args.step+'.json'),failure)
        p.exit(1,'Initializer qualification '+args.mode+' failed: '+type(exc).__name__+'\n')


if __name__=='__main__':main()
