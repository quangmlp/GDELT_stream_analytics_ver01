"""Container entry points; credentials are read only inside the intended pod."""
import argparse
import json
import os
from pathlib import Path
import sys
from .settings import load, fingerprint


def read(path):
    value=Path(path).read_text().removesuffix('\n')
    if not value or any(x in value for x in ('\x00','\n','\r')):raise ValueError('Invalid credential file')
    return value


def dsn(c,role,database='control'):
    from psycopg.conninfo import make_conninfo
    names={'postgres-admin':'postgres','control-owner':'m04_control','canonical':'m04_canonical',
           'ingestion':'m04_ingestion','catalog':'m04_catalog'}
    return make_conninfo(host=f'postgres.{c["namespace"]}.svc.{c["cluster_dns"]}',dbname=database,
        user=names[role],password=read('/run/credentials/'+role+'/password'),sslmode='verify-full',
        sslrootcert='/run/trust/ca-bundle.crt',connect_timeout=10)


def configure(c):
    domain=f'{c["namespace"]}.svc.{c["cluster_dns"]}'
    os.environ.update(GDELT_DEPLOYMENT='1',AWS_EC2_METADATA_DISABLED='true',
        SSL_CERT_FILE='/run/trust/ca-bundle.crt',AWS_CA_BUNDLE='/run/trust/ca-bundle.crt',
        JAVA_TOOL_OPTIONS='-Djavax.net.ssl.trustStore=/run/trust/cacerts -Djavax.net.ssl.trustStoreType=JKS',
        M04_S3_ENDPOINT=f'https://seaweedfs.{domain}:8334',M04_S3_REGION=c['region'],
        M04_SPARK_MASTER=f'spark://spark-master.{domain}:7077',M04_SCRATCH='/work/scratch',
        M07_CLICKHOUSE_URL=f'https://clickhouse.{domain}:8443',SPARK_DAEMON_MEMORY='512m',
        SPARK_LOCAL_IP=os.environ.get('POD_IP','127.0.0.1'))
    private=Path('/run/gdelt');private.mkdir(exist_ok=True)
    for role in ('admin','bronze','owner'):
        root=Path('/run/credentials/object-'+role)
        if root.is_dir():
            for key,file in [('ACCESS_KEY','access-key'),('SECRET_KEY','secret-key')]:
                os.environ[f'M04_{role.upper()}_{key}']=read(root/file)
    for role in ('canonical','ingestion'):
        if Path('/run/credentials/'+role).is_dir():os.environ['M04_'+role.upper()+'_DSN']=dsn(c,role)
    default_control=os.environ.get('M04_CANONICAL_DSN') or os.environ.get('M04_INGESTION_DSN')
    if default_control:os.environ['M04_CONTROL_DSN']=default_control
    if Path('/run/credentials/catalog').is_dir():
        os.environ.update(M04_CATALOG_URI=f'jdbc:postgresql://postgres.{domain}:5432/iceberg?sslmode=verify-full&sslrootcert=/run/trust/ca-bundle.crt',
            M04_CATALOG_PASSWORD=read('/run/credentials/catalog/password'))
    for role,var in [('clickhouse-admin','CLICKHOUSE_PASSWORD'),('clickhouse-publisher','M07_PUBLISHER_PASSWORD'),('clickhouse-reader','M07_READER_PASSWORD')]:
        if Path('/run/credentials/'+role).is_dir():os.environ[var]=read('/run/credentials/'+role+'/password')
    if Path('/run/credentials/grafana-verifier').is_dir():
        # Only the verification Job mounts this; the internal HTTPS service name, CA-verified.
        os.environ.update(M08_GRAFANA_URL=f'https://grafana.{domain}:3000',
            M08_GRAFANA_USER=read('/run/credentials/grafana-verifier/username'),
            GRAFANA_PASSWORD=read('/run/credentials/grafana-verifier/password'))
    if Path('/run/kafka').is_dir():
        pem=private/'kafka.pem'
        fd=os.open(pem,os.O_CREAT|os.O_TRUNC|os.O_WRONLY,0o600)
        with os.fdopen(fd,'wb') as f:
            f.write(Path('/run/kafka/tls.key').read_bytes()+b'\n'+Path('/run/kafka/tls.crt').read_bytes())
        os.environ.update(KAFKA_SECURITY_PROTOCOL='SSL',KAFKA_SSL_CA_LOCATION='/run/kafka/ca.crt',
            KAFKA_SSL_CERTIFICATE_LOCATION='/run/kafka/tls.crt',KAFKA_SSL_KEY_LOCATION='/run/kafka/tls.key',
            KAFKA_SSL_KEYSTORE_LOCATION=str(pem),KAFKA_SSL_KEYSTORE_TYPE='PEM')
    if Path('/run/credentials/spark').is_dir():
        os.environ.update(GDELT_SPARK_CONF_FILE='/run/config/spark.json',
            GDELT_SPARK_AUTH_SECRET_FILE='/run/credentials/spark/auth-secret')
        from storage.spark_config import options
        conf=private/'spark-conf';conf.mkdir(exist_ok=True)
        fd=os.open(conf/'spark-defaults.conf',os.O_CREAT|os.O_TRUNC|os.O_WRONLY,0o600)
        with os.fdopen(fd,'w') as f:
            for key,value in options().items():f.write(key+' '+value+'\n')
        os.environ['SPARK_CONF_DIR']=str(conf)
    return domain


PREPARED=Path('/work/prepared')


def prepared_contract(raw,value,root=None):
    """Only a COMPLETE B1 epoch's exact contract bytes may be staged on this volume."""
    root=PREPARED if root is None else Path(root)
    directory=root/str(value.get('query_epoch',''))
    state=json.loads((directory/'state.json').read_text()) if (directory/'state.json').is_file() else {}
    if state.get('state')!='COMPLETE' or not (directory/'contract.json').is_file():
        raise ValueError('Contract does not belong to a COMPLETE prepared epoch on this volume')
    if (directory/'contract.json').read_bytes()!=raw:
        raise ValueError('Staged contract bytes differ from the prepared epoch contract')
    return directory


def stage_contract(c,source=Path('/run/contract/contract.json'),work=Path('/work')):
    """Stage a COMPLETE prepared epoch's exact contract bytes once (create-only), under the staging lock."""
    from storage.local import locked
    from .contract import validate as validate_contract
    with locked(work/'staging-lock'):  # a Path: locked() calls root.mkdir (a str failed on GKE, 2026-12-08)
        raw=source.read_bytes();value=json.loads(raw)
        validate_contract(c,value)
        prepared_contract(raw,value,work/'prepared')
        target=work/'contract.json'
        if target.exists():
            if target.read_bytes()!=raw:raise ValueError('Frozen contract already exists; cannot rebind')
        else:
            with target.open('xb') as f:f.write(raw);f.flush();os.fsync(f.fileno())
        return {'staged_sha256':__import__('hashlib').sha256(raw).hexdigest()}


def completed_execution(work=Path('/work')):
    """The staged epoch's M06 driver finished: exit 0, Spark stopped, contract bound to a COMPLETE epoch."""
    contract=work/'contract.json'
    if not contract.is_file():raise ValueError('No staged epoch contract')
    raw=contract.read_bytes();value=json.loads(raw)
    prepared_contract(raw,value,work/'prepared')
    runs=[r for r in (work/'execution'/'runs').glob('*.json') if not r.name.endswith(('.stopped-proof.json','.recovered.json'))]
    if not runs:raise ValueError('No M06 driver execution record on this volume')
    last=max((json.loads(r.read_text()) for r in runs),key=lambda r:r['started_at'])
    if last.get('exit_status')!=0 or not last.get('spark_stopped') or last.get('query_epoch')!=value['query_epoch']:
        raise ValueError('The latest M06 execution for this epoch did not complete successfully')
    return value,last


def reference(c,work=Path('/work')):
    """B3: the canonical independent reference rebuild for the staged epoch.

    Re-ingests the epoch's frozen Bronze batch into isolated p3_ref_/p3_refgold_
    namespaces with the SAME Silver/Gold implementation and compares against M06
    output: an independent execution path, not an independent analytics engine.
    processing.batch.reference.run itself requires every batch version complete,
    repairs COMPLETE, and uses the M06-recorded scope endpoints.
    """
    from storage.control import Control
    from storage.manifests import artifact
    from processing.batch.reference import run
    value,last=completed_execution(work)
    if value['artifact']!=c['application_artifact'] or artifact()[1]!=c['application_artifact']:
        raise ValueError('Execution/image artifact differs')
    control=Control(os.environ['M04_CANONICAL_DSN'])
    try:
        owner=control.get('owners','canonical')
        if owner and owner['state']=='RUNNING':raise ValueError('Canonical owner unresolved; reference must not compete with M06')
    finally:control.close()
    output=work/'reference'
    if (output/'reference-result.json').exists():raise ValueError('Reference evidence exists; preserve it and use a new epoch volume')
    run(work/'contract.json',output,'/opt/ivy')
    result=json.loads((output/'reference-result.json').read_text())
    print(json.dumps({'reference':result['result'],'query_epoch':value['query_epoch'],
                      'evidence':str(output/'reference-result.json'),'m06_run':last['run_id']},sort_keys=True),flush=True)


EVIDENCE=('prepared','evidence','execution','reference','serving','verification','verification-retry','worker-probe.json')
EXCLUDED=('acquisition','scratch','worker','spark','logs','run')


def evidence_manifest(work=Path('/work'),*,exclude=()):
    """SHA-256 of retained epoch evidence. Acquisition archives, scratch/worker/spill and
    lock/pending files are excluded; the volume holds no credentials (they live in /run)."""
    files={}
    for name in EVIDENCE:
        base=work/name
        for path in sorted([base] if base.is_file() else base.rglob('*') if base.is_dir() else []):
            relative=str(path.relative_to(work))
            if (not path.is_file() or path.is_symlink() or path.name=='.lock' or path.name.startswith('.pending-')
                    or relative in exclude or set(Path(relative).parts)&set(EXCLUDED)):continue
            files[relative]=__import__('hashlib').sha256(path.read_bytes()).hexdigest()
    return files


def verify(c,work=Path('/work'),retry=False):
    """Roadmap B3/B4 verification (fresh-process reader digests, Grafana panels) with A6 evidence.

    Runs after the driver, reference and serving Jobs. `retry` verifies again after an
    identical completed serving retry and requires unchanged logical facts and release.
    """
    from storage.local import atomic_json
    from serving.real import run
    value,last=completed_execution(work)
    placement=work/'evidence'/('executors-'+last['run_id']+'.json')
    hosts=json.loads(placement.read_text()).get('distinct_hosts') or [] if placement.is_file() else []
    if len(hosts)<2:raise ValueError('Roadmap B2 requires M06 executors observed on two distinct worker hosts')
    reference=work/'reference'/'reference-result.json'
    if not reference.is_file() or json.loads(reference.read_text()).get('result')!='PASS':
        raise ValueError('A PASSING reference result is required before verification')
    if not (work/'serving').is_dir() or not any((work/'serving').iterdir()):
        raise ValueError('No M07 serving evidence on this volume')
    output=work/('verification-retry' if retry else 'verification')
    first=work/'verification'/'verification-result.json'
    if retry and not first.is_file():raise ValueError('Retry verification needs the first verification result')
    if (output/'verification-result.json').exists():raise ValueError('Verification evidence exists; preserve it')
    identities={'driver':[json.loads(p.read_text()) for p in sorted((work/'evidence').glob('*.json'))
                          if not p.name.startswith('executors-')],
                'm06_run':{k:last.get(k) for k in ('run_id','started_at','finished_at','duration_seconds','exit_status','pid')},
                'reference':{k:json.loads(reference.read_text()).get(k) for k in ('result','reference_namespace','stream_generation','reference_generation','started_at','finished_at')},
                'verification_pod':{k:os.environ.get(k) for k in ('POD_NAME','POD_UID','NODE_NAME')},
                'executor_placement':json.loads(placement.read_text()),
                'note':'Kubernetes Job/pod status, exit codes and timing are captured by deployment collect'}
    result=run(work,verify_only=True,identities=identities,paths={'contract':work/'contract.json',
        'input':work/'prepared'/value['query_epoch']/'input.json','runtime':work/'execution',
        'publication':work/'serving','output':output})
    if retry:
        original=json.loads(first.read_text())
        keys=('publication_id','source_generation','counts','canonical_counts','scope')
        changed=[k for k in keys if original.get(k)!=result.get(k)]
        atomic_json(output/'retry-comparison.json',{'compared':list(keys),'changed':changed,
                    'result':'UNCHANGED' if not changed else 'CHANGED'})
        if changed:raise ValueError('Completed retry changed logical facts or the active release: '+','.join(changed))
    own=str((output/'evidence-manifest.json').relative_to(work))
    manifest=evidence_manifest(work,exclude=(own,))
    atomic_json(output/'evidence-manifest.json',{'files':manifest,'excluded':list(EXCLUDED)})
    digest=__import__('hashlib').sha256((output/'evidence-manifest.json').read_bytes()).hexdigest()
    print(json.dumps({'verification':result['result'],'query_epoch':value['query_epoch'],'publication_id':result['publication_id'],
                      'evidence_manifest_sha256':digest,'evidence_files':len(manifest)},sort_keys=True),flush=True)


def driver(c):
    from storage.manifests import artifact
    from storage.local import atomic_json
    from storage.control import Control
    from processing.streaming.runtime import run
    contract=Path('/work/contract.json');value=json.loads(contract.read_text())
    from .contract import validate as validate_contract
    validate_contract(c,value)
    expected=f'kafka.{c["namespace"]}.svc.{c["cluster_dns"]}:9093'
    if value['artifact']!=c['application_artifact'] or artifact()[1]!=c['application_artifact']:
        raise ValueError('Execution/image artifact differs')
    if value['bootstrap']!=expected or not all(t.startswith(c['topic_prefix']+'.') for t in value['initial_offsets']):
        raise ValueError('Execution Kafka binding differs')
    control=Control(os.environ['M04_CANONICAL_DSN'])
    try:
        owner=control.get('owners','canonical')
        if owner and owner['state']=='RUNNING':raise ValueError('Canonical owner unresolved; lease expiry is not proof of stop')
    finally:control.close()
    # Evidence contains identities, never environment variables or DSNs.
    from datetime import datetime, timezone
    from uuid import uuid4
    identity={'config_sha256':fingerprint(c),'artifact':artifact()[1],
        'pod':os.environ.get('POD_NAME'),'pod_uid':os.environ.get('POD_UID'),'node':os.environ.get('NODE_NAME'),
        'at':datetime.now(timezone.utc).isoformat(),'contract_sha256':__import__('hashlib').sha256(contract.read_bytes()).hexdigest()}
    atomic_json(Path('/work/evidence')/(uuid4().hex+'.json'),identity)
    run(contract,'/work/execution','/opt/ivy',available_now=True)
    record_placement(c)


def executor_placement(c,started,finished,fetch=None,application='gdelt-m04'):
    """Roadmap B2 evidence: worker hosts that ran executors for the M06 application.

    Reads the in-cluster Spark Standalone master and worker JSON status pages (no
    credentials) and keeps executors of `gdelt-m04` applications that started within
    the M06 run window. Executor allocation per worker host, not per-task placement.
    """
    from datetime import datetime
    from urllib.request import urlopen
    fetch=fetch or (lambda url:json.load(urlopen(url,timeout=10)))
    master=fetch(f'http://spark-master.{c["namespace"]}.svc.{c["cluster_dns"]}:8080/json/')
    low=datetime.fromisoformat(started).timestamp()*1000-60000;high=datetime.fromisoformat(finished).timestamp()*1000+60000
    apps={a['id'] for a in master.get('completedapps',[])+master.get('activeapps',[])
          if a.get('name')==application and low<=a.get('starttime',0)<=high}
    executors=[]
    for worker in master.get('workers',[]):
        state=fetch(worker['webuiaddress'].rstrip('/')+'/json/')
        for e in state.get('executors',[])+state.get('finishedexecutors',[]):
            if e.get('appid') in apps:
                executors.append({'worker_id':worker['id'],'host':worker['host'],'executor_id':e.get('id'),'appid':e['appid']})
    return {'applications':sorted(apps),'executors':executors,'distinct_hosts':sorted({e['host'] for e in executors})}


def record_placement(c,work=Path('/work')):
    """Persist and print placement after a successful M06 run; never fail the run itself."""
    from storage.local import atomic_json
    value,last=completed_execution(work)
    try:placement={'state':'RECORDED',**executor_placement(c,last['started_at'],last['finished_at'])}
    except Exception as exc:placement={'state':'UNAVAILABLE','error_type':type(exc).__name__}
    placement.update(run_id=last['run_id'],query_epoch=value['query_epoch'])
    atomic_json(work/'evidence'/('executors-'+last['run_id']+'.json'),placement)
    print(json.dumps({'executor_placement':placement['state'],'distinct_hosts':placement.get('distinct_hosts'),
                      'run_id':last['run_id']},sort_keys=True),flush=True)
    return placement


def main(argv=None):
    p=argparse.ArgumentParser();p.add_argument('mode',choices=['spark-master','spark-worker','initialize','health','driver','ingestion','stage-contract','probe','prepare','serving','reference','verify'])
    p.add_argument('arguments',nargs=argparse.REMAINDER);args=p.parse_args(argv)
    try:
        c=load(os.environ['GDELT_CONFIG'])
        # Aliased: a bare local `verify` would shadow node.verify for the whole function.
        from deployment.runtime import verify as runtime_identity
        identity=runtime_identity()
        if identity['processing_artifact']!=c['application_artifact']:raise ValueError('Packaged artifact differs from deployment configuration')
        domain=configure(c)
        if args.mode.startswith('spark-'):
            cls='Master' if args.mode=='spark-master' else 'Worker'
            command=[os.environ['SPARK_HOME']+'/bin/spark-class','org.apache.spark.deploy.'+cls.lower()+'.'+cls,
                     '--host',os.environ['POD_IP'],'--port','7077' if cls=='Master' else '7078']
            if cls=='Worker':command+=['--cores','2','--memory','4g',f'spark://spark-master.{domain}:7077']
            os.execv(command[0],command)
        elif args.mode=='driver':driver(c)
        elif args.mode=='stage-contract':
            print(json.dumps(stage_contract(c)))
        elif args.mode=='probe':
            from deployment.runtime import probe
            # Machine-readable result in the Job log as well as on the epoch volume.
            print(json.dumps(probe(argparse.Namespace(master=os.environ['M04_SPARK_MASTER'],ivy=Path('/opt/ivy'),min_hosts=2,
                partitions=16,output=Path('/work/worker-probe.json'))),sort_keys=True),flush=True)
        elif args.mode=='reference':reference(c)
        elif args.mode=='verify':
            if args.arguments not in ([],['retry']):raise ValueError('verify accepts only an optional retry argument')
            verify(c,retry=args.arguments==['retry'])
        elif args.mode=='initialize':
            from .initialize import initialize
            initialize(c)
        elif args.mode=='health':
            from .initialize import health
            print(json.dumps(health(c),sort_keys=True))
        elif args.mode=='prepare' and args.arguments[:1]==['real-slot']:
            # B1: freeze/publish to the provisioned topics and emit a validated contract.
            options=argparse.ArgumentParser(prog='real-slot')
            options.add_argument('--slot',required=True);options.add_argument('--supersede')
            selected=options.parse_args(args.arguments[1:])
            import re
            if not re.fullmatch(r'[0-9]{14}',selected.slot) or (selected.supersede and not re.fullmatch('[0-9a-f]{12}',selected.supersede)):
                raise ValueError('Expected --slot YYYYMMDDhhmmss and an optional 12-hex --supersede epoch')
            from serving.real import prepare_deployment
            from .contract import validate as validate_contract
            prepare_deployment(c,selected.slot,PREPARED,supersede=selected.supersede,validate=lambda v:validate_contract(c,v))
        elif args.mode=='prepare':
            from storage.cli import main as storage
            if not args.arguments or args.arguments[0] not in ('promote','freeze','publish','coverage-plan','coverage-show','coverage-record','coverage-reconcile'):raise ValueError('Expected an existing source-registration/publication command')
            extra=list(args.arguments)
            if extra[0]=='promote':extra+=['--root','/work/acquisition']
            if extra[0]=='publish':extra+=['--bootstrap-servers',f'kafka.{domain}:9093','--topic-prefix',c['topic_prefix']]
            storage(extra)
        elif args.mode=='serving':
            if len(args.arguments)!=1 or args.arguments[0] not in ('publish','resume','refresh'):raise ValueError('Expected publish, resume or refresh')
            value=json.loads(Path('/work/contract.json').read_text())
            from serving.__main__ import main as serving
            sys.argv=['serving',args.arguments[0],'--gold-namespace',value['gold_namespace'],'--directory','/work/serving','--ivy','/opt/ivy']
            serving()
        elif args.mode=='ingestion':
            # Existing CLI, durable landing/report paths; no supervisor/epoch planner.
            from ingestion.cli import main as ingestion
            if not args.arguments:raise ValueError('Explicit ingestion arguments required')
            raise SystemExit(ingestion(['--root','/work/acquisition','--log-dir','/work/acquisition/logs',*args.arguments]))
        return 0
    except Exception as exc:
        # Connection errors can contain DSNs; preserve type, not credential-bearing text.
        print(json.dumps({'state':'FAILED','error_type':type(exc).__name__,
                          'action':'Inspect guarded prerequisites; no automatic retry or owner release'}),file=sys.stderr)
        return 1


if __name__=='__main__':raise SystemExit(main())
