"""Isolated A4 native transport fixture. Preparation never invokes Docker.

This tests native Kafka security boundaries, not the Silver/Gold/E2E pipeline.
Only the explicitly generated owner-run script starts disposable containers.
"""
import argparse
import base64
from contextlib import contextmanager
from dataclasses import asdict,replace
from datetime import datetime,timezone
import hashlib
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import time
import uuid

from .kubernetes import kafka_files
from .package import ROOT,head_revision,require_clean_source,write_json
from .stage_image import prepare_local as prepare_image

KAFKA_IMAGE='apache/kafka@sha256:4ceccc577f03f51f6af8dbfda55194d0d892f4fa7913ffbded567ce3895622ed'
def qualified_parent(root=ROOT):
    """The qualified A1 parent comes from the A1 record (single source of truth for overlays and reseal)."""
    record=json.loads((Path(root)/'deployment/images/a1-qualified-inputs.json').read_text())
    return 'gdelt-driver@'+record['image']['id']


PARENT_IMAGE=qualified_parent()


def openssl(*args):
    result=subprocess.run(['openssl',*map(str,args)],capture_output=True)
    if result.returncode:raise ValueError('Test-certificate preparation failed; no container started')


def prepare(output,*,root=ROOT):
    """Create identifiable fixture inputs and a reviewable owner-run script."""
    output=output.resolve()
    if any(x in str(output) for x in (',','\n','\r')):raise ValueError('Use a path without commas or newlines for Docker bind mounts')
    require_clean_source(Path(root).resolve(),head_revision(root))  # Refuse before creating output.
    output.mkdir(parents=True,mode=0o700,exist_ok=False)
    run='gdelt-a4-'+uuid.uuid4().hex[:12]
    c={'namespace':run,'cluster_dns':'cluster.local','topic_prefix':run,'topic_partitions':3,
       'retention_hours':1,'kafka_cluster_id':base64.urlsafe_b64encode(uuid.uuid4().bytes).decode().rstrip('=')}
    broker=f'kafka-0.kafka-headless.{run}.svc.cluster.local'
    fixture=output/'fixture';fixture.mkdir(mode=0o750)
    config=fixture/'config';config.mkdir(mode=0o750)
    for name,content in kafka_files(c).items():(config/name).write_text(content)
    certs=fixture/'certs';certs.mkdir(mode=0o750)
    issuers=output/'issuers';issuers.mkdir(mode=0o700)
    for issuer in ('trusted','untrusted'):
        openssl('req','-x509','-newkey','ec','-pkeyopt','ec_paramgen_curve:P-256','-nodes',
            '-keyout',issuers/(issuer+'.key'),'-out',issuers/(issuer+'.crt'),'-days','3',
            '-subj','/CN=TEST-ONLY-'+issuer,'-addext','basicConstraints=critical,CA:TRUE')
        (issuers/(issuer+'.key')).chmod(0o600)
    for role,cn,issuer in [('broker','gdelt-kafka','trusted'),('initializer','gdelt-initializer','trusted'),
        ('producer','gdelt-producer','trusted'),('consumer','gdelt-consumer','trusted'),
        ('denied','gdelt-denied','trusted'),('untrusted','gdelt-consumer','untrusted')]:
        folder=certs/role;folder.mkdir(mode=0o750)
        req=issuers/(role+'.csr')
        openssl('req','-new','-newkey','ec','-pkeyopt','ec_paramgen_curve:P-256','-nodes',
            '-keyout',folder/'tls.key','-out',req,'-subj','/CN='+cn,
            '-addext','subjectAltName=DNS:'+broker)
        openssl('x509','-req','-in',req,'-CA',issuers/(issuer+'.crt'),'-CAkey',issuers/(issuer+'.key'),
            '-CAcreateserial','-days','3','-copy_extensions','copy','-out',folder/'tls.crt')
        (folder/'tls.key').chmod(0o640)
        (folder/'ca.crt').write_bytes((issuers/'trusted.crt').read_bytes())
        (folder/'client.pem').write_bytes((folder/'tls.key').read_bytes()+(folder/'tls.crt').read_bytes())
        (folder/'client.pem').chmod(0o640)
    (certs/'untrusted-ca.crt').write_bytes((issuers/'untrusted.crt').read_bytes())
    context=prepare_image(output/'image-context',root=root)
    plan={'schema':'gdelt-a4-native-v1','run_id':run,'broker':broker,'bootstrap':broker+':9093',
          'configuration':c,'parent_image':PARENT_IMAGE,'kafka_image':KAFKA_IMAGE,
          'application_artifact':context['artifact'],'source_manifest_sha256':context['source_sha256'],
          'scope':'Kafka TLS/ACL, producer, metadata/offset and Spark source only; no SQL/S3/Gold/serving'}
    write_json(fixture/'fixture.json',plan)
    results=output/'results';results.mkdir(mode=0o770)
    q=shlex.quote;gid=os.getgid();tag=run+':source-overlay'
    locator=context['local_parent_locator']
    inspect_format='{"id":{{json .Id}},"layers":{{json .RootFS.Layers}}}'
    # Exact digests are available locally per the owner inspection. No push/pull of
    # project data; --pull=false preserves the existing qualified parent.
    script=f'''#!/usr/bin/env bash
set -euo pipefail
mode="${{1:---all}}"
case "$mode" in --all|--build-only|--native-only) ;; *) echo 'Use --all, --build-only or --native-only' >&2; exit 1;; esac
required_kib=3145728
if test "$mode" = --build-only; then required_kib=2097152; fi
# Conservative local-test prerequisite, not measured production sizing.
if test -r /proc/meminfo; then
  available_kib=$(awk '$1 == "MemAvailable:" {{print $2}}' /proc/meminfo)
  if test "$available_kib" -lt "$required_kib"; then
    echo "Need $required_kib KiB MemAvailable for $mode; no Docker action was run." >&2
    exit 1
  fi
fi
# Owner-run only. Creates a NEW source-overlay image, never rebuilds A1.
# Test-only network/containers have no host ports and no existing project data.
root={q(str(output))}
run={q(run)}
image={q(tag)}
cd {q(str(root))}
for name in "$run-broker" "$run-client"; do
  if docker container inspect "$name" >/dev/null 2>&1; then
    echo 'Refusing to reuse an existing fixture container' >&2; exit 1
  fi
done
if docker network inspect "$run" >/dev/null 2>&1; then
  echo 'Refusing to reuse an existing fixture network' >&2; exit 1
fi
docker image inspect {q(PARENT_IMAGE)} {q(KAFKA_IMAGE)} --format '{{{{json .RepoTags}}}} {{{{.Id}}}} {{{{json .RepoDigests}}}}' > "$root/results/input-images.txt"
docker image inspect {q(locator)} --format {q(inspect_format)} > "$root/results/parent-before.json"
{q(sys.executable)} -c 'import json,sys; p=json.load(open(sys.argv[1])); assert p["id"]==sys.argv[2],"Qualified A1 locator changed"' "$root/results/parent-before.json" {q(PARENT_IMAGE.split('@')[1])}
if test "$mode" != --native-only; then
  test ! -e "$root/results/build.log" || {{ echo 'Build evidence exists; preserve it and use --native-only or a fresh kit' >&2; exit 1; }}
docker build --pull=false --network=none --platform linux/amd64 -t "$image" "$root/image-context" > "$root/results/build.log" 2>&1
docker image inspect "$image" --format '{{{{.Id}}}}' > "$root/results/application-image-id.txt"
# Use the resulting immutable LOCAL image ID for execution; this is not a registry digest.
fi
application_id=$(cat "$root/results/application-image-id.txt")
docker image inspect {q(locator)} --format {q(inspect_format)} > "$root/results/parent-after.json"
docker image inspect "$application_id" --format {q(inspect_format)} > "$root/results/child-identity.json"
{q(sys.executable)} -m deployment.qualify_kafka verify-lineage --before "$root/results/parent-before.json" --after "$root/results/parent-after.json" --child "$root/results/child-identity.json" > "$root/results/lineage.json"
if test "$mode" = --build-only; then echo 'Source-overlay build/lineage checks passed; native broker test not run'; exit 0; fi
docker network create --internal --label gdelt.io/qualification="$run" "$run" > "$root/results/network-id.txt"
cleanup() {{
  docker logs "$run-broker" > "$root/results/broker.log" 2>&1 || true
  docker rm -f "$run-client" >/dev/null 2>&1 || true
  docker rm -f "$run-broker" >/dev/null 2>&1 || true
  docker network rm "$run" >/dev/null 2>&1 || true
}}
trap cleanup EXIT
docker run -d --name "$run-broker" --label gdelt.io/qualification="$run" \\
  --network "$run" --network-alias {q(broker)} \\
  --user 1000:1000 --group-add {gid} --cap-drop ALL --security-opt no-new-privileges \\
  --memory 1g --cpus 1 --tmpfs /data:uid=1000,gid=1000,mode=0700,size=512m \\
  --tmpfs /run/private:uid=1000,gid=1000,mode=0700,size=16m \\
  --mount "type=bind,src=$root/fixture/config,dst=/run/config,readonly" \\
  --mount "type=bind,src=$root/fixture/certs/broker,dst=/run/tls,readonly" \\
  -e CLUSTER_ID={q(c['kafka_cluster_id'])} -e KAFKA_HEAP_OPTS='-Xms512m -Xmx512m' \\
  {q(KAFKA_IMAGE)} bash /run/config/start.sh > "$root/results/broker-container-id.txt"
docker run --rm --name "$run-client" --label gdelt.io/qualification="$run" \\
  --network "$run" --group-add {gid} --cap-drop ALL --security-opt no-new-privileges \\
  --memory 2g --cpus 2 \\
  --mount "type=bind,src=$root/fixture,dst=/qualification,readonly" \\
  --mount "type=bind,src=$root/results,dst=/evidence" \\
  "$application_id" python -m deployment.qualify_kafka native \\
  --fixture /qualification --output /evidence > "$root/results/client.log" 2>&1
cat "$root/results/result.json"
'''
    (output/'run-native.sh').write_text(script)
    return {'state':'PREPARED_NOT_EXECUTED','run_id':run,'directory':str(output),
            'owner_command':'bash '+q(str(output/'run-native.sh')),'application_artifact':context['artifact']}


@contextmanager
def principal(fixture,role):
    root=fixture/'certs'/role
    updates={'GDELT_DEPLOYMENT':'1','KAFKA_SECURITY_PROTOCOL':'SSL','KAFKA_SSL_CA_LOCATION':str(root/'ca.crt'),
        'KAFKA_SSL_CERTIFICATE_LOCATION':str(root/'tls.crt'),'KAFKA_SSL_KEY_LOCATION':str(root/'tls.key'),
        'KAFKA_SSL_KEYSTORE_LOCATION':str(root/'client.pem'),'KAFKA_SSL_KEYSTORE_TYPE':'PEM'}
    previous={k:os.environ.get(k) for k in updates};os.environ.update(updates)
    try:yield
    finally:
        for key,value in previous.items():
            if value is None:os.environ.pop(key,None)
            else:os.environ[key]=value


def negative_metadata(security,bootstrap,topic,expected=None):
    from confluent_kafka import KafkaException,TopicCollection
    from confluent_kafka.admin import AdminClient
    admin=AdminClient({'bootstrap.servers':bootstrap,**security.client()})
    try:
        admin.describe_topics(
            TopicCollection([topic]),request_timeout=5)[topic].result(10)
    except KafkaException as exc:
        code=exc.args[0].code()
        if expected is not None and code!=expected:raise AssertionError('Wrong rejection category; observed='+str(code)+' expected='+str(expected)) from None
        return {'error_code':code,'error_type':'KafkaException'}
    raise AssertionError('Denied native client unexpectedly succeeded')


def transport_record(run_id):
    """A deterministic synthetic row through the actual parser and envelope."""
    from ingestion.publisher import message
    from ingestion.parsers import PARSER_VERSION,parse_event_row,RejectedRow
    from ingestion.downloader.sources import expected_source
    from storage.manifests import file_version
    fields=['']*61;fields[0]='123456789';fields[1]='20260101';fields[26:29]=['0251','025','02'];fields[59]='20260101000000'
    raw='\t'.join(fields).encode();digest=hashlib.sha256(raw).hexdigest()
    source=expected_source('events','main','20260101000000')
    version=file_version({'source':asdict(source),'sha256':digest})
    parsed=parse_event_row(raw,source_id=version,row_number=1)
    if isinstance(parsed,RejectedRow):raise AssertionError('Invalid transport fixture')
    record={'schema_version':PARSER_VERSION,'dataset':source.dataset,'feed':source.feed,'file_id':source.file_id,
        'file_version_id':version,'source_url':source.url,'source_sha256':digest,'record':asdict(parsed)}
    return message(record,source,run_id)


def native(fixture,output):
    """Run ONLY against this freshly generated fixture inside the source image."""
    from confluent_kafka import KafkaError,Consumer,TopicPartition
    from confluent_kafka.admin import AdminClient,NewTopic
    from ingestion.publisher import KafkaPublisher,KafkaSettings,message
    from ingestion.publisher.security import Security,client_config
    from ingestion.parsers import PARSER_VERSION,parse_event_row,RejectedRow
    from ingestion.downloader.sources import expected_source
    from storage.publication import destination
    from processing.streaming.runtime import validate_source
    from processing.streaming.job import start,KAFKA_PACKAGE
    from .initialize import kafka_acls,topics,wait_acls
    from .runtime import verify
    identity=verify();plan=json.loads((fixture/'fixture.json').read_text())
    source_digest=hashlib.sha256(Path('/opt/a1/stage-source.json').read_bytes()).hexdigest()
    if plan['schema']!='gdelt-a4-native-v1' or identity['processing_artifact']!=plan['application_artifact'] or source_digest!=plan['source_manifest_sha256']:
        raise ValueError('Native fixture source identity differs')
    c=plan['configuration'];bootstrap=plan['bootstrap'];names=topics(c)
    if not c['topic_prefix'].startswith('gdelt-a4-') or c['topic_prefix']!=plan['run_id']:
        raise ValueError('Only isolated qualification resources are allowed')
    checks={};output.mkdir(exist_ok=True)
    def progress(stage):write_json(output/'progress.json',{'stage':stage,'completed_checks':checks})
    progress('BOOTSTRAP')
    with principal(fixture,'initializer'):
        admin=AdminClient(client_config(bootstrap));deadline=time.monotonic()+120
        while True:
            try:meta=admin.list_topics(timeout=5);break
            except Exception:
                if time.monotonic()>deadline:raise
                time.sleep(1)
        if meta.cluster_id!=c['kafka_cluster_id'] or any(not t.startswith('_') for t in meta.topics):
            raise ValueError('Broker is not the expected fresh fixture')
        for f in admin.create_topics([NewTopic(t,c['topic_partitions'],1) for t in names]).values():f.result(30)
        bindings=kafka_acls(c)
        for f in admin.create_acls(bindings).values():f.result(30)
        wait_acls(admin,bindings)
        checks['broker_acl_visibility']='PASS'
    progress('PRODUCER_PUBLICATION')
    # Real normalization and the actual production envelope/acknowledged publisher.
    key,value=transport_record(plan['run_id'])
    with principal(fixture,'producer'):
        publisher=KafkaPublisher(KafkaSettings(bootstrap_servers=bootstrap,topic_prefix=c['topic_prefix']))
        try:
            frozen=destination(publisher,plan['run_id'])
            if any(v['id']=='unavailable' for v in frozen['topics'].values()):raise AssertionError('Native topic IDs unavailable')
            receipts=publisher.publish_batch([(names[0],key,value,1)])
            if len(receipts)!=1 or receipts[0]['error']:raise AssertionError('Native publication was not acknowledged')
        finally:publisher.close()
    checks['producer_ack']=receipts;checks['topic_identity']=frozen
    progress('NATIVE_PREFLIGHT')
    contract={'query_epoch':plan['run_id'],'bootstrap':bootstrap,'cluster_id':frozen['cluster_id'],
        'destination':frozen,'initial_offsets':{t:{str(p):0 for p in range(c['topic_partitions'])} for t in names}}
    work=Path('/work')/plan['run_id'];work.mkdir(exist_ok=False)
    write_json(output/'transport-contract.json',contract)
    with principal(fixture,'consumer'):
        validate_source(contract,work/'checkpoint');checks['native_preflight']='PASS'
        os.environ['PYSPARK_SUBMIT_ARGS']='--driver-memory 768m pyspark-shell'
        progress('SPARK_READER')
        from pyspark.sql import SparkSession
        os.environ['SPARK_LOCAL_IP']='127.0.0.1'
        spark=(SparkSession.builder.master('local[2]').appName(plan['run_id'])
            .config('spark.driver.host','127.0.0.1').config('spark.driver.bindAddress','127.0.0.1')
            .config('spark.ui.enabled','false').config('spark.jars.ivy','/opt/ivy')
            .config('spark.jars.packages',KAFKA_PACKAGE).getOrCreate())
        observed=[];query=None
        try:
            def collect(frame,batch):
                observed.extend([(r.topic,r.key,r.value) for r in frame.select('topic','key','value').collect()])
            query=start(spark,bootstrap,work/'checkpoint',contract,collect,available_now=True)
            if not query.awaitTermination(120):raise TimeoutError('Native Spark Kafka reader did not finish')
            if query.exception() is not None:raise RuntimeError('Native Spark Kafka reader failed')
            if observed!=[(names[0],key,value)]:raise AssertionError('Native payload mismatch, missing or duplicate effects')
            checks['spark_reader']={'result':'PASS','rows':len(observed),'payload_sha256':hashlib.sha256(value).hexdigest()}
            progress('SPARK_CHECKPOINT_RETRY')
            # Same frozen checkpoint, same input: no record should be replayed.
            observed.clear();query=start(spark,bootstrap,work/'checkpoint',contract,collect,available_now=True)
            if not query.awaitTermination(120) or query.exception() is not None:raise RuntimeError('Native checkpoint retry failed')
            if observed:raise AssertionError('Committed checkpoint replayed data')
            validate_source(contract,work/'checkpoint');checks['checkpoint_retry']='PASS'
        finally:
            if query is not None and query.isActive:query.stop()
            spark.stop()
    progress('UNAUTHORIZED_PRINCIPAL')
    with principal(fixture,'denied'):
        checks['unauthorized_principal']=negative_metadata(Security.environment(),bootstrap,names[0],KafkaError.TOPIC_AUTHORIZATION_FAILED)
    progress('WRONG_CA')
    with principal(fixture,'initializer'):
        trusted=Security.environment()
        checks['wrong_ca']=negative_metadata(replace(trusted,ca=str(fixture/'certs/untrusted-ca.crt')),bootstrap,names[0])
    progress('UNTRUSTED_CLIENT')
    with principal(fixture,'untrusted'):
        checks['untrusted_client']=negative_metadata(Security.environment(),bootstrap,names[0])
    progress('PRODUCER_READ_DENIED')
    with principal(fixture,'producer'):
        consumer=Consumer({**client_config(bootstrap),'group.id':plan['run_id'],'enable.auto.commit':False})
        try:
            consumer.assign([TopicPartition(names[0],receipts[0]['partition'],receipts[0]['offset'])])
            denied=consumer.poll(15)
            if denied is None or not denied.error() or denied.error().code()!=KafkaError.TOPIC_AUTHORIZATION_FAILED:
                raise AssertionError('Producer principal unexpectedly read, or wrong denial category')
            checks['producer_read_denied']={'error_code':denied.error().code()}
        finally:consumer.close()
    progress('FINAL_PREFLIGHT')
    with principal(fixture,'consumer'):validate_source(contract,work/'checkpoint')
    result={'result':'PASS','scope':plan['scope'],'run_id':plan['run_id'],'checks':checks,
        'parent_image':plan['parent_image'],'kafka_image':plan['kafka_image'],
        'application_artifact':identity['processing_artifact'],'python':identity['python'],'java_runtime':identity['java_runtime'],
        'limitations':['One isolated broker and local Spark executor threads; not distributed or cloud qualification',
                      'No Silver/Gold/serving/recovery acceptance claim']}
    write_json(output/'result.json',result)
    print(json.dumps({'result':'PASS','evidence':str(output/'result.json')}))


def verify_lineage(before,after,child):
    before=json.loads(Path(before).read_text());after=json.loads(Path(after).read_text())
    child=json.loads(Path(child).read_text());expected=PARENT_IMAGE.split('@')[1]
    if before['id']!=expected or after!=before:raise ValueError('Qualified A1 locator changed during build')
    layers=before['layers']
    if not layers or child['layers'][:len(layers)]!=layers or len(child['layers'])<=len(layers):
        raise ValueError('Source-overlay image does not retain the exact qualified parent layers')
    return {'result':'PASS','parent_id':expected,'child_id':child['id'],'parent_layers':len(layers)}


def main():
    p=argparse.ArgumentParser(description=__doc__);s=p.add_subparsers(dest='mode',required=True)
    a=s.add_parser('prepare');a.add_argument('--output',type=Path,required=True)
    a=s.add_parser('native');a.add_argument('--fixture',type=Path,required=True);a.add_argument('--output',type=Path,required=True)
    a=s.add_parser('verify-lineage');a.add_argument('--before',type=Path,required=True);a.add_argument('--after',type=Path,required=True);a.add_argument('--child',type=Path,required=True)
    args=p.parse_args()
    try:
        if args.mode=='prepare':print(json.dumps(prepare(args.output),sort_keys=True))
        elif args.mode=='verify-lineage':print(json.dumps(verify_lineage(args.before,args.after,args.child),sort_keys=True))
        else:native(args.fixture,args.output)
    except Exception as exc:
        if args.mode=='native':
            import traceback
            failure={'result':'FAIL','error_type':type(exc).__name__,'trace':[{'file':Path(f.filename).name,'line':f.lineno,'function':f.name} for f in traceback.extract_tb(exc.__traceback__)]}
            if isinstance(exc,AssertionError):failure['check']=str(exc)[:200]
            write_json(args.output/'failure.json',failure)
        p.exit(1,'Qualification failed: '+type(exc).__name__+'; retain logs; no native pass claimed\n')


if __name__=='__main__':main()
