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
    if c.get('bronze_store'):
        # ADR-005: Bronze objects and manifests on GCS through Workload Identity (no key material).
        os.environ.update(M04_BRONZE_SCHEME='gs',M04_BRONZE_BUCKET=c['bronze_store']['bucket'],
                          M04_GCS_PROJECT=c['bronze_store']['project'])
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


def epoch_root(epoch=None,base=Path('/work')):
    """Legacy single-epoch layout is `/work`; C2 domain epochs live in `/work/epochs/<key>`."""
    if epoch is None:return base
    import re
    if not re.fullmatch('[0-9a-f]{12}',str(epoch)):raise ValueError('Epoch key must be 12 lowercase hex characters')
    return base/'epochs'/epoch


def prepared_root(work):
    """Prepared epochs stay in the shared `<base>/prepared` for both layouts."""
    work=Path(work)
    return work.parent.parent/'prepared' if work.parent.name=='epochs' else work/'prepared'


def take_epoch(arguments):
    """Split an optional leading `--epoch KEY` from Job arguments."""
    arguments=list(arguments or [])
    if arguments[:1]==['--epoch']:
        if len(arguments)<2:raise ValueError('--epoch requires a key')
        return arguments[1],arguments[2:]
    return None,arguments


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
        prepared_contract(raw,value,prepared_root(work))
        if work.parent.name=='epochs' and value['query_epoch']!=work.name:raise ValueError('Contract epoch differs from the epoch root')
        work.mkdir(parents=True,exist_ok=True)
        target=work/'contract.json'
        if target.exists():
            if target.read_bytes()!=raw:raise ValueError('Frozen contract already exists; cannot rebind')
        else:
            with target.open('xb') as f:f.write(raw);f.flush();os.fsync(f.fileno())
        return {'staged_sha256':__import__('hashlib').sha256(raw).hexdigest()}


def attempts(work):
    """H1: driver attempt markers (STARTED/FINISHED/FAILED) and their recovery resolutions."""
    root=Path(work)/'execution'/'attempts';found=[]
    for p in sorted(root.glob('*.json')) if root.is_dir() else []:
        if p.name.endswith('.resolved.json'):continue
        value=json.loads(p.read_text());value['resolved']=(root/(p.stem+'.resolved.json')).is_file();found.append(value)
    return sorted(found,key=lambda a:a['started_at'])


def unresolved_attempts(work):
    return [a for a in attempts(work) if a['state'] in ('STARTED','FAILED') and not a['resolved']]


def completed_execution(work=Path('/work')):
    """The staged epoch's M06 driver finished: exit 0, Spark stopped, contract bound to a COMPLETE epoch."""
    contract=work/'contract.json'
    if not contract.is_file():raise ValueError('No staged epoch contract')
    raw=contract.read_bytes();value=json.loads(raw)
    prepared_contract(raw,value,prepared_root(work))
    runs=[r for r in (work/'execution'/'runs').glob('*.json') if not r.name.endswith(('.stopped-proof.json','.recovered.json'))]
    if not runs:raise ValueError('No M06 driver execution record on this volume')
    last=max((json.loads(r.read_text()) for r in runs),key=lambda r:r['started_at'])
    if last.get('exit_status')!=0 or not last.get('spark_stopped') or last.get('query_epoch')!=value['query_epoch']:
        raise ValueError('The latest M06 execution for this epoch did not complete successfully')
    recorded=attempts(work)
    if unresolved_attempts(work):raise ValueError('An unresolved driver attempt exists; prove stop with recover-attempt')
    if recorded and (recorded[-1]['state']!='FINISHED' or recorded[-1].get('run_id')!=last['run_id']):
        raise ValueError('The latest driver attempt did not finish this execution')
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


def require_epoch_artifact(c,value):
    """Strict artifact identity for an epoch-scoped operation: contract = configuration = packaged image.

    driver/reference/stage-contract already enforce this; serving and verify use it too, so an epoch is only
    ever executed, published or verified by the processing artifact it was frozen with.
    """
    from storage.manifests import artifact
    if value.get('artifact')!=c['application_artifact'] or artifact()[1]!=c['application_artifact']:
        raise ValueError('Execution/image artifact differs')


def verify(c,work=Path('/work'),retry=False):
    """Roadmap B3/B4 verification (fresh-process reader digests, Grafana panels) with A6 evidence.

    Runs after the driver, reference and serving Jobs. `retry` verifies again after an
    identical completed serving retry and requires unchanged logical facts and release.
    """
    from storage.local import atomic_json
    from serving.real import run
    value,last=completed_execution(work)
    require_epoch_artifact(c,value)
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
    from .completion import domain_of,verify_epoch
    if domain_of(work):result=verify_epoch(work,identities,output)  # C2 cumulative epoch: generalized checks
    else:result=run(work,verify_only=True,identities=identities,paths={'contract':work/'contract.json',
        'input':prepared_root(work)/value['query_epoch']/'input.json','runtime':work/'execution',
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


def driver(c,work=Path('/work')):
    from storage.manifests import artifact
    from storage.local import atomic_json
    from storage.control import Control
    from processing.streaming.runtime import run
    contract=work/'contract.json';value=json.loads(contract.read_text())
    from .contract import validate as validate_contract
    validate_contract(c,value)
    prepared_contract(contract.read_bytes(),value,prepared_root(work))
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
    atomic_json(work/'evidence'/(uuid4().hex+'.json'),identity)
    # H1: a durable attempt marker before native work; an abrupt crash leaves it STARTED.
    blocked=unresolved_attempts(work)
    if blocked:raise ValueError('Unresolved driver attempt '+blocked[0]['attempt_id']+'; prove stop with recover-attempt before retrying')
    attempt={'attempt_id':uuid4().hex,'state':'STARTED','started_at':datetime.now(timezone.utc).isoformat(),**identity,
             'query_epoch':value['query_epoch']}
    marker=work/'execution'/'attempts'/(attempt['attempt_id']+'.json');atomic_json(marker,attempt)
    try:
        # Frozen epoch: Silver per micro-batch, then Gold once over the final Silver (Option A, ADR-006).
        run(contract,str(work/'execution'),'/opt/ivy',available_now=True,gold_mode='epoch')
    except BaseException as exc:
        atomic_json(marker,{**attempt,'state':'FAILED','failed_at':datetime.now(timezone.utc).isoformat(),'error_type':type(exc).__name__})
        raise
    runs=[json.loads(r.read_text()) for r in (work/'execution'/'runs').glob('*.json') if not r.name.endswith(('.stopped-proof.json','.recovered.json'))]
    last=max(runs,key=lambda r:r['started_at'])
    atomic_json(marker,{**attempt,'state':'FINISHED','finished_at':datetime.now(timezone.utc).isoformat(),'run_id':last['run_id']})
    record_placement(c,work)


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


def supervise(arguments,root='/work/acquisition',factory=None):
    """C1 entry point: one bounded supervisor run; SIGTERM/SIGINT or <root>/supervisor/STOP stop it between cycles."""
    import signal,threading
    from datetime import datetime,timedelta
    o=argparse.ArgumentParser(prog='supervise')
    o.add_argument('--start');o.add_argument('--max-cycles',type=int);o.add_argument('--until')
    o.add_argument('--interval',type=int,default=900);o.add_argument('--lookback-minutes',type=int,default=120)
    o.add_argument('--delay-minutes',type=int,default=30);o.add_argument('--base-backoff',type=int,default=60)
    o.add_argument('--max-backoff',type=int,default=3600)
    s=o.parse_args(arguments)
    if s.max_cycles is None and s.until is None:raise ValueError('A supervised run must be bounded by --max-cycles or --until')
    if s.max_cycles is not None and s.max_cycles<1:raise ValueError('--max-cycles must be positive')
    until=datetime.fromisoformat(s.until.replace('Z','+00:00')) if s.until else None
    if until is not None and until.tzinfo is None:raise ValueError('--until must include a timezone')
    if factory is None:
        from .supervisor import deployment_supervisor as factory
    sup,control=factory(root,lookback=timedelta(minutes=s.lookback_minutes),delay=timedelta(minutes=s.delay_minutes),
                        interval=s.interval,base_backoff=s.base_backoff,max_backoff=s.max_backoff)
    flag=threading.Event()
    for sig in (signal.SIGTERM,signal.SIGINT):signal.signal(sig,lambda *_:flag.set())
    try:state=sup.run(start=s.start,max_cycles=s.max_cycles,until=until,stop=flag.is_set)
    finally:control.close()
    return {'supervisor':state['state'],'stop_reason':state.get('stop_reason'),'cycles':state['cycles'],'cursor':state['cursor'],
            'eligible':len(state['eligible']),'backlog':len(state['backlog']),'blocked':len(state['blocked']),
            'missing':len(state['missing']),'consecutive_failures':state['consecutive_failures']}


def main(argv=None):
    p=argparse.ArgumentParser();p.add_argument('mode',choices=['spark-master','spark-worker','initialize','health','driver','recover','ingestion','stage-contract','probe','prepare','serving','reference','verify','telemetry','lake'])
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
        elif args.mode=='lake':
            # B′ X1: Iceberg-on-GCS qualification in an approved scratch catalog/bucket only.
            from .qualify_lake import main as lake
            lake([a for a in args.arguments if a!='--'])
        elif args.mode=='telemetry':
            # M09: read-only evidence collection into gdelt_ops (setup needs the admin role).
            from .telemetry import main as telemetry
            telemetry(c,[a for a in args.arguments if a!='--'])
        elif args.mode=='recover':
            # C5: resolve an unresolved driver attempt from recorded Kubernetes + live Spark stop proof.
            epoch,rest=take_epoch(args.arguments);work=epoch_root(epoch)
            if rest:raise ValueError('recover accepts only --epoch')
            from datetime import datetime,timezone
            from urllib.request import urlopen
            from storage.control import Control
            from storage.manifests import artifact
            from processing.streaming.runtime import validate_source
            from .recovery import recover
            proof=json.loads(Path('/run/recovery/proof.json').read_text())
            control=Control(os.environ['M04_CANONICAL_DSN'])
            try:
                result=recover(work,proof,control=control,config_sha256=fingerprint(c),artifact=artifact()[1],
                               fetch=lambda url:json.load(urlopen(url,timeout=10)),
                               master_url=f'http://spark-master.{domain}:8080/json/',validate_offsets=validate_source,
                               now=datetime.now(timezone.utc))
            finally:control.close()
            print(json.dumps(result,sort_keys=True),flush=True)
        elif args.mode in ('driver','stage-contract','reference','serving','verify'):
            epoch,rest=take_epoch(args.arguments);work=epoch_root(epoch)
            if args.mode=='driver':
                if rest:raise ValueError('driver accepts only --epoch')
                driver(c,work)
            elif args.mode=='stage-contract':
                if rest:raise ValueError('stage-contract accepts only --epoch')
                print(json.dumps(stage_contract(c,work=work)))
            elif args.mode=='reference':
                if rest:raise ValueError('reference accepts only --epoch')
                reference(c,work)
            elif args.mode=='verify':
                if rest not in ([],['retry']):raise ValueError('verify accepts only an optional retry argument')
                verify(c,work,retry=rest==['retry'])
                from .completion import domain_of,verified
                if domain_of(work) and rest!=['retry']:print(json.dumps({'domain_epoch':verified(work)['state']}),flush=True)
            elif rest[:1]==['abandon']:
                # Supersede a never-authorized publication of this epoch's own Gold scope. No authorization, no epoch
                # transition; staged rows stay invisible. The publisher refuses AUTHORIZED/ACTIVE publications.
                import re
                if len(rest)!=2 or not re.fullmatch('[0-9a-f]{64}',rest[1]):raise ValueError('Expected abandon <64-hex publication id>')
                value=json.loads((work/'contract.json').read_text())
                require_epoch_artifact(c,value)
                from serving.__main__ import main as serving
                sys.argv=['serving','abandon','--gold-namespace',value['gold_namespace'],'--publication',rest[1],
                          '--reason','superseded: epoch '+value['query_epoch']+' is served under a newer serving-code digest']
                serving()
            else:
                if len(rest)!=1 or rest[0] not in ('publish','resume','refresh'):raise ValueError('Expected publish, resume or refresh')
                value=json.loads((work/'contract.json').read_text())
                require_epoch_artifact(c,value)  # before authorize(): a refused epoch is left untouched
                from .completion import authorize,domain_of,published
                if domain_of(work):
                    # C4: only a complete final scope of the domain's latest epoch may authorize serving.
                    completed_execution(work)
                    from storage.control import Control
                    control=Control(os.environ['M04_CANONICAL_DSN'])
                    try:authorize(work,control)
                    finally:control.close()
                from serving.__main__ import main as serving
                sys.argv=['serving',rest[0],'--gold-namespace',value['gold_namespace'],'--directory',str(work/'serving'),'--ivy','/opt/ivy']
                serving()
                if domain_of(work) and rest[0]=='publish':print(json.dumps({'domain_epoch':published(work)['state']}),flush=True)
        elif args.mode=='probe':
            from deployment.runtime import probe
            # Machine-readable result in the Job log as well as on the epoch volume.
            print(json.dumps(probe(argparse.Namespace(master=os.environ['M04_SPARK_MASTER'],ivy=Path('/opt/ivy'),min_hosts=2,
                partitions=16,output=Path('/work/worker-probe.json'))),sort_keys=True),flush=True)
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
        elif args.mode=='prepare' and args.arguments[:1]==['epoch']:
            # C2: admit and freeze the next cumulative epoch of one domain, then publish and emit its contract.
            options=argparse.ArgumentParser(prog='epoch')
            options.add_argument('--domain',required=True);options.add_argument('--cutoff',required=True)
            options.add_argument('--create-start')
            options.add_argument('--max-offsets',type=int)
            selected=options.parse_args(args.arguments[1:])
            from .planner import prepare_epoch
            prepare_epoch(c,selected.domain,selected.cutoff,create_start=selected.create_start,max_offsets=selected.max_offsets)
        elif args.mode=='prepare':
            from storage.cli import main as storage
            if not args.arguments or args.arguments[0] not in ('promote','freeze','publish','coverage-plan','coverage-show','coverage-record','coverage-reconcile'):raise ValueError('Expected an existing source-registration/publication command')
            extra=list(args.arguments)
            if extra[0]=='promote':extra+=['--root','/work/acquisition']
            if extra[0]=='publish':extra+=['--bootstrap-servers',f'kafka.{domain}:9093','--topic-prefix',c['topic_prefix']]
            storage(extra)
        elif args.mode=='ingestion' and args.arguments[:1]==['supervise']:
            # C1: bounded supervised acquisition (download, validate, Bronze promotion; never Kafka).
            print(json.dumps(supervise(args.arguments[1:]),sort_keys=True),flush=True)
        elif args.mode=='ingestion':
            # Existing CLI, durable landing/report paths; no epoch planner.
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
