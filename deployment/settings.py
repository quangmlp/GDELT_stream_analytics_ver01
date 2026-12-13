"""Provider-independent Stage A inputs. Credentials are Kubernetes Secret references."""
import hashlib
import json
from pathlib import Path
import re

ROOT=Path(__file__).resolve().parents[1]
SERVICE_TAGS={'kafka':'3.9.1','postgres':'16.10-bookworm','seaweedfs':'4.53',
              'clickhouse':'25.8.4.13','grafana':'12.2.0'}
SECRET_KEYS={
 'gdelt-trust':['ca-bundle.crt','cacerts'],
 'gdelt-postgres-admin':['password'], 'gdelt-control-owner':['password'],
 'gdelt-ingestion':['password'],'gdelt-canonical':['password'],'gdelt-catalog':['password'],
 'gdelt-clickhouse-admin':['password'],'gdelt-clickhouse-publisher':['password'],
 'gdelt-clickhouse-reader':['password'],'gdelt-grafana':['password'],'gdelt-spark':['auth-secret'],
 # Dedicated least-privilege Grafana account used only by the verification Job.
 'gdelt-grafana-verifier':['username','password'],
 # M09 telemetry: read-only PostgreSQL role, ClickHouse gdelt_ops writer, Grafana's gdelt_ops reader and the
 # dedicated Grafana Viewer used only by the visibility probe (the verifier account stays verify-only).
 'gdelt-telemetry':['postgres-password','clickhouse-writer-password','clickhouse-reader-password','grafana-probe-password'],
 **{f'gdelt-object-{r}':['access-key','secret-key'] for r in ('admin','bronze','owner','worker','reader')},
 **{f'gdelt-{r}-tls':['ca.crt','tls.crt','tls.key'] for r in
    ('postgres','s3','clickhouse','grafana','kafka-server','kafka-producer','kafka-consumer','kafka-initializer')},
}


def canonical(value):return json.dumps(value,sort_keys=True,separators=(',',':')).encode()
def fingerprint(value):return hashlib.sha256(canonical(value)).hexdigest()


def load(path):
    config=json.loads(Path(path).read_text())
    validate(config)
    return config


def validate(c):
    required={'deployment_id','namespace','context','kubernetes_version','cluster_dns','storage_class',
              'images','image_pull_secrets','node_selectors','storage','resources','kafka_cluster_id',
              'topic_prefix','topic_partitions','retention_hours','application_artifact','region'}
    optional={'bronze_store','scratch'}
    if set(c)-optional!=required:raise ValueError('Configuration keys differ: '+','.join(sorted((set(c)-optional)^required)))
    if 'bronze_store' in c:bronze_store(c['bronze_store'])
    if 'scratch' in c:scratch(c['scratch'])
    for field in ('deployment_id','namespace'):
        if not re.fullmatch('[a-z][a-z0-9-]{0,39}',c[field]):raise ValueError('Invalid '+field)
    if not c['context'] or c['context']=='REQUIRED':raise ValueError('Explicit kube context required')
    if not re.fullmatch(r'1\.(3[4-9]|[4-9][0-9])\.[0-9]+(?:[-+][A-Za-z0-9][A-Za-z0-9.+-]*)?',c['kubernetes_version']):
        raise ValueError('Choose an explicit qualified Kubernetes version >=1.34')
    if not re.fullmatch('[A-Za-z0-9][A-Za-z0-9._:@/-]*',c['context']):raise ValueError('Invalid kube context')
    if not re.fullmatch(r'[a-z0-9]+(?:[.-][a-z0-9]+)*',c['cluster_dns']):raise ValueError('Invalid cluster DNS suffix')
    for field in ('cluster_dns','storage_class','region'):
        if not re.fullmatch('[A-Za-z0-9][A-Za-z0-9._/-]*',c[field]) or c[field]=='REQUIRED':raise ValueError('Invalid '+field)
    if not re.fullmatch('[A-Za-z0-9_-]{22}',c['kafka_cluster_id']):raise ValueError('Fresh Kafka cluster ID required')
    if not re.fullmatch('[a-z][a-z0-9-]{0,79}',c['topic_prefix']):raise ValueError('Invalid topic prefix')
    for field in ('topic_partitions','retention_hours'):
        if not isinstance(c[field],int) or isinstance(c[field],bool) or c[field]<1:raise ValueError('Positive '+field+' required')
    if not re.fullmatch('[a-f0-9]{64}',c['application_artifact']) or set(c['application_artifact'])=={'0'}:
        raise ValueError('Stage A application artifact must be recorded after packaging')
    if set(c['images'])!={'application',*SERVICE_TAGS}:raise ValueError('Explicit application and service images required')
    for component,reference in c['images'].items():
        if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._:/-]*@sha256:[a-f0-9]{64}',reference) or reference.endswith('0'*64):
            raise ValueError('Immutable image digest required: '+component)
        if component in SERVICE_TAGS and ':'+SERVICE_TAGS[component]+'@' not in reference:
            raise ValueError('Keep pinned service tag: '+component)
    for name in c['image_pull_secrets']:
        if not re.fullmatch('[a-z][a-z0-9-]{0,62}',name):raise ValueError('Invalid image pull Secret name')
    if set(c['node_selectors'])!={'services','compute'} or not all(c['node_selectors'].values()):
        raise ValueError('Explicit service and compute node selectors required')
    for selector in c['node_selectors'].values():
        if not isinstance(selector,dict) or any(not isinstance(k,str) or not isinstance(v,str) or not k or not v for k,v in selector.items()):raise ValueError('Node selector string labels required')
    expected={'postgres','seaweedfs','kafka','clickhouse','grafana','epoch'}
    if set(c['storage'])!=expected:raise ValueError('Storage sizes required for every durable component')
    for value in c['storage'].values():
        if not re.fullmatch('[1-9][0-9]*(Gi|Ti)',value):raise ValueError('Positive Gi/Ti storage quantities required')
    if set(c['resources'])!={'postgres','seaweedfs','kafka','clickhouse','grafana','spark-master','spark-worker','driver'}:
        raise ValueError('Resource requests/limits required for all components')
    for name,r in c['resources'].items():
        if set(r)!={'requests','limits'} or any(set(v)!={'cpu','memory'} for v in r.values()):raise ValueError('CPU/memory requests and limits required')
        for v in r.values():
            if not re.fullmatch(r'[1-9][0-9]*(m)?',v['cpu']) or not re.fullmatch(r'[1-9][0-9]*(Mi|Gi)',v['memory']):raise ValueError('Invalid resource quantity')
        if cpu(r['requests']['cpu'])>cpu(r['limits']['cpu']) or memory(r['requests']['memory'])>memory(r['limits']['memory']):
            raise ValueError('Requests exceed limits: '+name)
    if cpu(c['resources']['spark-worker']['requests']['cpu'])<2 or memory(c['resources']['spark-worker']['requests']['memory'])<6*1024**3:
        raise ValueError('Initial worker envelope requires >=2 cores and 6Gi requested memory')
    if memory(c['resources']['driver']['requests']['memory'])<4*1024**3:
        raise ValueError('Initial driver envelope requires >=4Gi requested memory')


SCRATCH_DEFAULT='8Gi'


def scratch(s):
    """Optional /work emptyDir sizeLimit per application component (default 8Gi). Rendered into the manifests, so an
    image update keeps it (an out-of-band patch is reverted by the next apply)."""
    if not isinstance(s,dict) or not s or set(s)-{'spark-master','spark-worker','driver'}:
        raise ValueError('scratch maps spark-master, spark-worker or driver to a size')
    for value in s.values():
        if not isinstance(value,str) or not re.fullmatch('[1-9][0-9]*Gi',value) or int(value[:-2])>64:
            raise ValueError('scratch sizes are whole Gi quantities from 1Gi to 64Gi')


# ADR-005 (proposed): Bronze on GCS for a new deployment only. Absent means SeaweedFS Bronze (ADR-002).
GSA_PATTERN=r'[a-z][a-z0-9-]{4,28}[a-z0-9]@[a-z][a-z0-9-]{4,28}[a-z0-9]\.iam\.gserviceaccount\.com'


def bronze_store(b):
    if not isinstance(b,dict) or set(b)!={'scheme','bucket','project','writer_gsa','reader_gsa','google_apis'}:
        raise ValueError('bronze_store requires scheme, bucket, project, writer_gsa, reader_gsa and google_apis')
    if b['scheme']!='gs':raise ValueError('bronze_store scheme must be gs')
    if not re.fullmatch(r'[a-z0-9][a-z0-9_-]{1,61}[a-z0-9]',b['bucket']) or b['bucket'].startswith('goog'):
        raise ValueError('Invalid GCS bucket name')
    if not re.fullmatch(r'[a-z][a-z0-9-]{4,28}[a-z0-9]',b['project']):raise ValueError('Invalid GCP project ID')
    for key in ('writer_gsa','reader_gsa'):
        if not re.fullmatch(GSA_PATTERN,b[key]):raise ValueError('Invalid Google service account: '+key)
    if b['writer_gsa']==b['reader_gsa']:raise ValueError('Bronze writer and reader identities must differ')
    if b['google_apis'] not in ('private','public'):raise ValueError('google_apis must be private or public')


def cpu(value):
    from decimal import Decimal
    units={'n':Decimal('0.000000001'),'u':Decimal('0.000001'),'m':Decimal('0.001')}
    value=str(value)
    return float(Decimal(value[:-1])*units[value[-1]] if value[-1:] in units else Decimal(value))


def memory(value):
    from decimal import Decimal
    match=re.fullmatch(r'([0-9]+(?:\.[0-9]+)?)([KMGTPE]i|[kKMGTPE]|m)?',str(value))
    if not match:raise ValueError('Unsupported Kubernetes memory quantity')
    unit=match[2] or '';units={'':1,'m':Decimal('0.001'),'k':1000,**{u:1000**(i+1) for i,u in enumerate('KMGTPE')},
                            **{u+'i':1024**(i+1) for i,u in enumerate('KMGTPE')}}
    return int(Decimal(match[1])*units[unit])


def example():
    c={'deployment_id':'gdelt-cloud-01','namespace':'gdelt-cloud','context':'REQUIRED',
       'kubernetes_version':'REQUIRED','cluster_dns':'cluster.local','storage_class':'REQUIRED',
       'images':{'application':'REQUIRED',**{k:'REQUIRED' for k in SERVICE_TAGS}},
       'image_pull_secrets':[], 'node_selectors':{'services':{'gdelt.io/pool':'services'},'compute':{'gdelt.io/pool':'compute'}},
       'storage':dict(postgres='20Gi',seaweedfs='100Gi',kafka='50Gi',clickhouse='40Gi',grafana='5Gi',epoch='20Gi'),
       'kafka_cluster_id':'REQUIRED','topic_prefix':'gdelt-cloud-01','topic_partitions':3,'retention_hours':168,
       'application_artifact':'REQUIRED','region':'us-east-1','resources':{}}
    sizes={'postgres':('500m','2Gi','2','4Gi'),'seaweedfs':('1','2Gi','2','4Gi'),
       'kafka':('1','2Gi','2','4Gi'),'clickhouse':('2','4Gi','4','8Gi'),
       'grafana':('250m','512Mi','1','1Gi'),'spark-master':('250m','512Mi','1','1Gi'),
       'spark-worker':('2','6Gi','2','8Gi'),'driver':('2','4Gi','4','8Gi')}
    for k,(rc,rm,lc,lm) in sizes.items():c['resources'][k]={'requests':{'cpu':rc,'memory':rm},'limits':{'cpu':lc,'memory':lm}}
    return c


def s3_identities(keys):
    """SeaweedFS identity file from {ROLE: (access, secret)}, reusing the storage role policy exactly."""
    from storage.prepare import SCOPES
    if set(keys)!=set(SCOPES):raise ValueError('Credentials required for every object-storage role')
    return {'identities':[{'name':role.lower(),'credentials':[{'accessKey':keys[role][0],'secretKey':keys[role][1]}],
                           'actions':actions} for role,actions in SCOPES.items()]}
