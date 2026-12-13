"""Render standard Kubernetes JSON resources. No credentials and no cluster calls."""
import copy
import json
from pathlib import Path

from .settings import ROOT, SCRATCH_DEFAULT, fingerprint, validate


SPARK_DRIVER='gdelt.io/spark-driver'


def kafka_files(c):
    """The same pinned broker settings for Kubernetes and isolated qualification."""
    domain=f'{c["namespace"]}.svc.{c["cluster_dns"]}'
    broker=f'kafka-0.kafka-headless.{domain}'
    properties={'process.roles':'broker,controller','node.id':'1','controller.quorum.voters':f'1@{broker}:9094',
        'listeners':'CLIENT://:9093,CONTROLLER://:9094','advertised.listeners':f'CLIENT://{broker}:9093',
        'listener.security.protocol.map':'CLIENT:SSL,CONTROLLER:SSL','controller.listener.names':'CONTROLLER',
        'inter.broker.listener.name':'CLIENT','log.dirs':'/data/kafka','ssl.keystore.type':'PEM',
        'ssl.keystore.location':'/run/private/kafka.pem','ssl.truststore.type':'PEM','ssl.truststore.location':'/run/tls/ca.crt',
        'ssl.client.auth':'required','ssl.endpoint.identification.algorithm':'https',
        'ssl.principal.mapping.rules':'RULE:^CN=([^,]+)$/$1/L,DEFAULT',
        'authorizer.class.name':'org.apache.kafka.metadata.authorizer.StandardAuthorizer',
        'super.users':'User:gdelt-kafka;User:gdelt-initializer','allow.everyone.if.no.acl.found':'false',
        'num.partitions':str(c['topic_partitions']),'auto.create.topics.enable':'false',
        'offsets.topic.replication.factor':'1','transaction.state.log.replication.factor':'1',
        'transaction.state.log.min.isr':'1','log.retention.hours':str(c['retention_hours'])}
    broker_start='''set -eu
umask 077
cat /run/tls/tls.key /run/tls/tls.crt > /run/private/kafka.pem
mkdir -p /data/kafka
if test -e /data/kafka/meta.properties; then
  grep -Fx "cluster.id=$CLUSTER_ID" /data/kafka/meta.properties >/dev/null || exit 1
else
  test -z "$(ls -A /data/kafka)" || exit 1
  /opt/kafka/bin/kafka-storage.sh format -t "$CLUSTER_ID" -c /run/config/server.properties
fi
exec /opt/kafka/bin/kafka-server-start.sh /run/config/server.properties
'''
    return {'server.properties':'\n'.join(k+'='+v for k,v in properties.items())+'\n','start.sh':broker_start}


def render(c):
    validate(c)
    ns=c['namespace'];identity=c['deployment_id'];domain=f'{ns}.svc.{c["cluster_dns"]}'
    labels={'app.kubernetes.io/part-of':'gdelt','gdelt.io/deployment':identity}
    objects=[]
    def resource(kind,name,spec=None,**fields):
        api={'StatefulSet':'apps/v1','Deployment':'apps/v1','Job':'batch/v1','NetworkPolicy':'networking.k8s.io/v1',
             'Role':'rbac.authorization.k8s.io/v1'}.get(kind,'v1')
        value={'apiVersion':api,'kind':kind,'metadata':{'name':name,'namespace':ns,'labels':dict(labels)},**fields}
        if spec is not None:value['spec']=spec
        return value
    def cm(name,data):objects.append(resource('ConfigMap',name,data=data))
    def secret(name,path):return {'name':name,'secret':{'secretName':name,'defaultMode':0o440}}, {'name':name,'mountPath':path,'readOnly':True}
    def mount_secret(pod,container,name,path):
        volume,mount=secret(name,path);pod['volumes'].append(volume);container['volumeMounts'].append(mount)
    def mount_config(pod,container,name,path):
        pod['volumes'].append({'name':name,'configMap':{'name':name}})
        container['volumeMounts'].append({'name':name,'mountPath':path,'readOnly':True})
    def env_secret(name,secret,key):return {'name':name,'valueFrom':{'secretKeyRef':{'name':secret,'key':key}}}
    def container(name,image,uid):
        return {'name':name,'image':c['images'][image],'imagePullPolicy':'IfNotPresent',
            'resources':copy.deepcopy(c['resources'][name]),'securityContext':{'runAsNonRoot':True,'runAsUser':uid,
               'allowPrivilegeEscalation':False,'capabilities':{'drop':['ALL']},'seccompProfile':{'type':'RuntimeDefault'}},
            'env':[],'volumeMounts':[]}
    def pod(name,cont,uid,compute=False):
        return {'metadata':{'labels':{**labels,'app.kubernetes.io/component':name}},'spec':{
            'serviceAccountName':'gdelt-'+('worker' if compute else name), 'automountServiceAccountToken':False,
            # No Service-link variables: Kubernetes would inject e.g. SPARK_MASTER_PORT=tcp://IP:7077, which
            # Spark parses as its port. All clients use the private Service DNS names instead.
            'enableServiceLinks':False,
            'securityContext':{'fsGroup':uid,'fsGroupChangePolicy':'OnRootMismatch'},
            'nodeSelector':c['node_selectors']['compute' if compute else 'services'],
            'imagePullSecrets':[{'name':s} for s in c['image_pull_secrets']],
            'terminationGracePeriodSeconds':120,'containers':[cont],'volumes':[]}}
    def svc(name,component,ports,headless=False):
        spec={'type':'ClusterIP','selector':{**labels,'app.kubernetes.io/component':component},
              'ports':[{'name':n,'port':p,'targetPort':p} for n,p in ports]}
        if headless:spec['clusterIP']='None';spec['publishNotReadyAddresses']=True
        objects.append(resource('Service',name,spec))
    def pvc(name):
        objects.append(resource('PersistentVolumeClaim',name,{'accessModes':['ReadWriteOnce'],
            'storageClassName':c['storage_class'],'resources':{'requests':{'storage':c['storage'][name]}}}))
    def persistent(template,cont,name,path):
        template['spec']['volumes'].append({'name':'data','persistentVolumeClaim':{'claimName':name}})
        cont['volumeMounts'].append({'name':'data','mountPath':path})
    def stateful(name,template):
        # PVCs are separate resources: deleting/replacing a workload does not own/delete them.
        objects.append(resource('StatefulSet',name,{'serviceName':name+'-headless','replicas':1,
           'selector':{'matchLabels':template['metadata']['labels']},'updateStrategy':{'type':'OnDelete'},'template':template}))
    def readiness(cont,port):
        cont['readinessProbe']={'tcpSocket':{'port':port},'initialDelaySeconds':10,'periodSeconds':10}
        cont['startupProbe']={'tcpSocket':{'port':port},'periodSeconds':10,'failureThreshold':60}
    def application(name,mode,role,extra=()):
        cont=container(name,'application',10001);template=pod(name,cont,10001,compute=name=='spark-worker')
        cont['command']=['python','-m','deployment.node',mode]
        cont['args']=list(extra)
        cont['env']=[{'name':'GDELT_DEPLOYMENT','value':'1'},{'name':'GDELT_CONFIG','value':'/run/config/deployment.json'},
            {'name':'GDELT_ROLE','value':role},{'name':'POD_NAME','valueFrom':{'fieldRef':{'fieldPath':'metadata.name'}}},
            {'name':'POD_UID','valueFrom':{'fieldRef':{'fieldPath':'metadata.uid'}}},
            {'name':'NODE_NAME','valueFrom':{'fieldRef':{'fieldPath':'spec.nodeName'}}},
            {'name':'POD_IP','valueFrom':{'fieldRef':{'fieldPath':'status.podIP'}}}]
        mount_config(template['spec'],cont,'gdelt-config','/run/config')
        mount_secret(template['spec'],cont,'gdelt-trust','/run/trust')
        template['spec']['volumes'] += [{'name':'private','emptyDir':{'medium':'Memory','sizeLimit':'32Mi'}},
                                      {'name':'scratch','emptyDir':{'sizeLimit':c.get('scratch',{}).get(name,SCRATCH_DEFAULT)}}]
        cont['volumeMounts'] += [{'name':'private','mountPath':'/run/gdelt'},{'name':'scratch','mountPath':'/work'}]
        for secret_name,path in role_secrets(role).items():mount_secret(template['spec'],cont,secret_name,path)
        return template,cont
    def job(name,template):
        template['spec']['restartPolicy']='Never'
        template['metadata']['labels']['app.kubernetes.io/component']=name
        return resource('Job',name,{'backoffLimit':0,'completions':1,'parallelism':1,
            'podReplacementPolicy':'Failed','podFailurePolicy':{'rules':[
                {'action':'FailJob','onExitCodes':{'containerName':template['spec']['containers'][0]['name'],
                    'operator':'NotIn','values':[0]}},
                {'action':'FailJob','onPodConditions':[{'type':'DisruptionTarget','status':'True'}]}]},'template':template})

    namespace=resource('Namespace',ns);namespace['metadata'].pop('namespace')
    namespace['metadata']['annotations']={'gdelt.io/config-sha256':fingerprint(c)}
    namespace['metadata']['labels'].update({'pod-security.kubernetes.io/enforce':'baseline'})
    objects.append(namespace)
    for name in ('postgres','seaweedfs','kafka','clickhouse','grafana','spark-master','worker','driver','initialize','health','ingestion','telemetry'):
        objects.append(resource('ServiceAccount','gdelt-'+name,automountServiceAccountToken=False))
    objects.append(resource('Role','gdelt-operator',rules=[{'apiGroups':['','apps','batch','networking.k8s.io'],
        'resources':['configmaps','services','persistentvolumeclaims','serviceaccounts','secrets','pods','pods/log',
                     'statefulsets','deployments','jobs','networkpolicies'],
        'verbs':['get','list','watch','create','patch','update']}]))
    for name in c['storage']:pvc(name)
    spark={'spark.authenticate':True,'spark.network.crypto.enabled':True,'spark.network.crypto.saslFallback':False,
        'spark.network.crypto.authEngineVersion':'2','spark.network.crypto.cipher':'AES/GCM/NoPadding',
        'spark.driver.memory':'3g','spark.executor.memory':'3g','spark.executor.cores':2,'spark.cores.max':4,
        'spark.sql.shuffle.partitions':8,'spark.ui.enabled':False,'spark.driver.host':f'spark-driver.{domain}',
        'spark.driver.bindAddress':'0.0.0.0','spark.driver.port':7090,'spark.blockManager.port':7091,
        'spark.executor.port':7092,'spark.executorEnv.PYTHONPATH':'/opt/gdelt'}
    cm('gdelt-config',{'deployment.json':json.dumps(c,sort_keys=True),'spark.json':json.dumps(spark,sort_keys=True)})

    # PostgreSQL: standard pinned image, verified TLS, existing SQL interfaces.
    pg=container('postgres','postgres',999);p=pod('postgres',pg,999)
    persistent(p,pg,'postgres','/var/lib/postgresql/data')
    mount_secret(p['spec'],pg,'gdelt-postgres-admin','/run/admin');mount_secret(p['spec'],pg,'gdelt-postgres-tls','/run/tls')
    cm('gdelt-postgres',{'pg_hba.conf':'local all all peer\nhostnossl all all 0.0.0.0/0 reject\nhostnossl all all ::/0 reject\nhostssl all all 0.0.0.0/0 scram-sha-256\nhostssl all all ::/0 scram-sha-256\n'})
    mount_config(p['spec'],pg,'gdelt-postgres','/run/pg-config')
    pg['env']=[{'name':'POSTGRES_PASSWORD_FILE','value':'/run/admin/password'},
               {'name':'PGDATA','value':'/var/lib/postgresql/data/pgdata'},
               {'name':'POSTGRES_INITDB_ARGS','value':'--auth-host=scram-sha-256 --auth-local=peer'}]
    pg['args']=['postgres','-c','ssl=on','-c','ssl_cert_file=/run/tls/tls.crt','-c','ssl_key_file=/run/tls/tls.key',
        '-c','hba_file=/run/pg-config/pg_hba.conf','-c','ssl_min_protocol_version=TLSv1.2',
        '-c','password_encryption=scram-sha-256','-c','log_statement=none','-c','log_min_error_statement=panic']
    readiness(pg,5432);stateful('postgres',p);svc('postgres','postgres',[('tls',5432)]);svc('postgres-headless','postgres',[('tls',5432)],True)

    sea=container('seaweedfs','seaweedfs',10001);p=pod('seaweedfs',sea,10001);persistent(p,sea,'seaweedfs','/data')
    sea['workingDir']='/data';mount_secret(p['spec'],sea,'gdelt-s3-server','/run/s3')
    mount_secret(p['spec'],sea,'gdelt-s3-tls','/run/tls')
    cm('gdelt-seaweed',{'filer.toml':'[leveldb2]\nenabled = true\ndir = "/data/filer"\n'})
    mount_config(p['spec'],sea,'gdelt-seaweed','/etc/seaweedfs')
    sea['command']=['/usr/bin/weed'];sea['args']=['server','-dir=/data','-ip=127.0.0.1','-ip.bind=127.0.0.1',
        '-s3','-s3.ip.bind=0.0.0.0','-s3.port=8333','-s3.port.https=8334','-s3.cert.file=/run/tls/tls.crt',
        '-s3.key.file=/run/tls/tls.key','-s3.config=/run/s3/s3.json','-s3.port.iceberg=0','-s3.port.lance=0',
        '-master.telemetry=false','-master.volumeSizeLimitMB=1024','-volume.max=32']
    readiness(sea,8334);stateful('seaweedfs',p);svc('seaweedfs','seaweedfs',[('https',8334)]);svc('seaweedfs-headless','seaweedfs',[('https',8334)],True)

    cm('gdelt-kafka',kafka_files(c))
    kafka=container('kafka','kafka',1000);p=pod('kafka',kafka,1000);persistent(p,kafka,'kafka','/data')
    mount_secret(p['spec'],kafka,'gdelt-kafka-server-tls','/run/tls');mount_config(p['spec'],kafka,'gdelt-kafka','/run/config')
    p['spec']['volumes'].append({'name':'private','emptyDir':{'medium':'Memory','sizeLimit':'16Mi'}})
    kafka['volumeMounts'].append({'name':'private','mountPath':'/run/private'})
    kafka['env']=[{'name':'CLUSTER_ID','value':c['kafka_cluster_id']},{'name':'KAFKA_HEAP_OPTS','value':'-Xms1g -Xmx1g'}]
    kafka['command']=['bash','/run/config/start.sh'];readiness(kafka,9093);stateful('kafka',p)
    svc('kafka','kafka',[('tls',9093)]);svc('kafka-headless','kafka',[('tls',9093),('controller',9094)],True)

    ch=container('clickhouse','clickhouse',101);p=pod('clickhouse',ch,101);persistent(p,ch,'clickhouse','/var/lib/clickhouse')
    mount_secret(p['spec'],ch,'gdelt-clickhouse-tls','/run/tls')
    mount_secret(p['spec'],ch,'gdelt-clickhouse-admin','/run/admin')
    # Only HTTPS 8443: the default MySQL/PostgreSQL wire and interserver HTTP listeners are
    # plaintext (observed open in native qualification) and unused by this single node.
    xml='''<clickhouse><http_port remove="1"/><tcp_port remove="1"/><mysql_port remove="1"/>
<postgresql_port remove="1"/><interserver_http_port remove="1"/><https_port>8443</https_port>
<listen_host>0.0.0.0</listen_host><openSSL><server><certificateFile>/run/tls/tls.crt</certificateFile>
<privateKeyFile>/run/tls/tls.key</privateKeyFile><disableProtocols>sslv2,sslv3,tlsv1,tlsv1_1</disableProtocols></server></openSSL>
<logger><level>warning</level><console>true</console></logger>
<metric_log><settings>vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1</settings></metric_log></clickhouse>'''
    # system.metric_log has ~1,412 columns. Below the default vertical-merge row threshold (131,072),
    # a merge into a Wide part opens a writer per column at once; ClickHouse 25.8 tracked ~2.3 GB for a
    # 20k-row merge (resident ~1.3 GB) and refused it under the 3 GiB limit (C4, 2026-12-09). Vertical
    # merges write one column at a time; metric_log stays enabled and Wide.
    cm('gdelt-clickhouse',{'cloud.xml':xml});mount_config(p['spec'],ch,'gdelt-clickhouse','/etc/clickhouse-server/config.d')
    ch['env']=[{'name':'CLICKHOUSE_USER','value':'m07_admin'},{'name':'CLICKHOUSE_PASSWORD_FILE','value':'/run/admin/password'},
               {'name':'CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT','value':'1'}]
    readiness(ch,8443);stateful('clickhouse',p);svc('clickhouse','clickhouse',[('https',8443)]);svc('clickhouse-headless','clickhouse',[('https',8443)],True)

    datasource={'apiVersion':1,'datasources':[{'name':'GDELT accepted analytics','uid':'gdelt-clickhouse',
        'type':'grafana-clickhouse-datasource','access':'proxy','isDefault':True,'editable':False,
        'jsonData':{'host':f'clickhouse.{domain}','port':8443,'protocol':'http','secure':True,'username':'m08_reader',
                    'defaultDatabase':'gdelt_serving','tlsSkipVerify':False,'tlsAuthWithCACert':True},
        'secureJsonData':{'password':'$M07_READER_PASSWORD','tlsCACert':'$GDELT_CA_CERT'}}]}
    # M09: read-only gdelt_ops reader and (GCS deployments) Cloud Monitoring through Workload Identity; no keys.
    ops={'apiVersion':1,'datasources':[{'name':'GDELT operations telemetry','uid':'gdelt-ops','type':'grafana-clickhouse-datasource',
        'access':'proxy','isDefault':False,'editable':False,
        'jsonData':{'host':f'clickhouse.{domain}','port':8443,'protocol':'http','secure':True,'username':'ops_reader',
                    'defaultDatabase':'gdelt_ops','tlsSkipVerify':False,'tlsAuthWithCACert':True},
        'secureJsonData':{'password':'$OPS_READER_PASSWORD','tlsCACert':'$GDELT_CA_CERT'}}]}
    if c.get('bronze_store'):
        ops['datasources'].append({'name':'GKE Cloud Monitoring','uid':'gdelt-gcm','type':'stackdriver','access':'proxy',
            'isDefault':False,'editable':False,'jsonData':{'authenticationType':'gce','defaultProject':c['bronze_store']['project']}})
    cm('gdelt-grafana-datasource',{'clickhouse.yaml':json.dumps(datasource),'operations.yaml':json.dumps(ops)})
    from .ops_dashboards import PROVIDER,build as ops_dashboards
    cm('gdelt-grafana-provisioning',{'gdelt.yaml':(ROOT/'serving/dashboard/provisioning/dashboards/gdelt.yaml').read_text(),'operations.yaml':PROVIDER})
    cm('gdelt-dashboard',{'gdelt.json':(ROOT/'serving/dashboard/gdelt.json').read_text()})
    cm('gdelt-ops-dashboards',{k:json.dumps(v,sort_keys=True) for k,v in ops_dashboards((c.get('bronze_store') or {}).get('project',''),ns).items()})
    gf=container('grafana','grafana',472);p=pod('grafana',gf,472);persistent(p,gf,'grafana','/var/lib/grafana')
    mount_secret(p['spec'],gf,'gdelt-grafana-tls','/run/tls')
    mount_config(p['spec'],gf,'gdelt-grafana-datasource','/etc/grafana/provisioning/datasources')
    mount_config(p['spec'],gf,'gdelt-grafana-provisioning','/etc/grafana/provisioning/dashboards')
    mount_config(p['spec'],gf,'gdelt-dashboard','/var/lib/grafana/dashboards')
    mount_config(p['spec'],gf,'gdelt-ops-dashboards','/var/lib/grafana/ops-dashboards')
    # GDELT_CA_CERT: internal CA only. The Stage A gdelt-trust bundle (public roots) exceeds the 128 KiB
    # per-string exec limit and would also over-trust ClickHouse.
    gf['env']=[env_secret('GF_SECURITY_ADMIN_PASSWORD','gdelt-grafana','password'),
        env_secret('M07_READER_PASSWORD','gdelt-clickhouse-reader','password'),env_secret('GDELT_CA_CERT','gdelt-grafana-tls','ca.crt'),
        env_secret('OPS_READER_PASSWORD','gdelt-telemetry','clickhouse-reader-password'),
        *({'name':k,'value':v} for k,v in {'GF_AUTH_ANONYMOUS_ENABLED':'false','GF_USERS_ALLOW_SIGN_UP':'false',
         'GF_PLUGINS_PREINSTALL_SYNC':'grafana-clickhouse-datasource@4.10.0','GF_SERVER_PROTOCOL':'https',
         'GF_SERVER_CERT_FILE':'/run/tls/tls.crt','GF_SERVER_CERT_KEY':'/run/tls/tls.key'}.items())]
    readiness(gf,3000);stateful('grafana',p);svc('grafana','grafana',[('https',3000)]);svc('grafana-headless','grafana',[('https',3000)],True)

    master,cont=application('spark-master','spark-master','spark')
    cont['ports']=[{'containerPort':7077},{'containerPort':8080}];readiness(cont,7077)
    objects.append(resource('Deployment','spark-master',{'replicas':1,'strategy':{'type':'Recreate'},
        'selector':{'matchLabels':master['metadata']['labels']},'template':master}))
    svc('spark-master','spark-master',[('rpc',7077),('ui',8080)])
    workers,cont=application('spark-worker','spark-worker','worker')
    readiness(cont,7078)
    # Reconnect to the configured Service name, not the advertised pod IP: after a master pod replacement the
    # workers otherwise retried the old IP for ~14 min on GKE (2026-12-08). Worker JVM only; artifact unchanged.
    cont['env'].append({'name':'SPARK_WORKER_OPTS','value':'-Dspark.worker.preferConfiguredMasterAddress=true'})
    workers['spec']['affinity']={'podAntiAffinity':{'requiredDuringSchedulingIgnoredDuringExecution':[
        {'labelSelector':{'matchLabels':workers['metadata']['labels']},'topologyKey':'kubernetes.io/hostname'}]}}
    objects.append(resource('StatefulSet','spark-workers',{'serviceName':'spark-workers-headless','replicas':2,
        'selector':{'matchLabels':workers['metadata']['labels']},'updateStrategy':{'type':'OnDelete'},'template':workers}))
    svc('spark-workers-headless','spark-worker',[('worker',7078)],True)
    # Executors call back to whichever single Spark-driving Job runs (Jobs are serialized);
    # a dedicated label keeps that reachability separate from each Job's own access policy.
    objects.append(resource('Service','spark-driver',{'type':'ClusterIP','selector':{**labels,SPARK_DRIVER:'true'},
        'ports':[{'name':n,'port':port,'targetPort':port} for n,port in (('rpc',7090),('blocks',7091))]}))
    driver,cont=application('driver','driver','canonical')
    # Replace disposable /work with authoritative RWO epoch state, never hostPath.
    driver['spec']['volumes']=[v for v in driver['spec']['volumes'] if v['name']!='scratch']
    cont['volumeMounts']=[v for v in cont['volumeMounts'] if v['name']!='scratch']
    persistent(driver,cont,'epoch','/work')
    driver_job=job('gdelt-driver',driver)
    # Service selector must match the actual Job pod component.
    driver_job['spec']['template']['metadata']['labels']['app.kubernetes.io/component']='driver'
    driver_job['spec']['template']['metadata']['labels'][SPARK_DRIVER]='true'
    jobs={'driver':driver_job}
    for mode,role in [('initialize','initializer'),('health','health'),('ingestion','ingestion'),('prepare','ingestion'),('serving','canonical'),('probe','canonical'),('reference','reference'),('verify','verifier')]:
        template,cont=application('driver',mode,role)
        if mode in ('ingestion','prepare','serving','probe','reference','verify'):
            template['spec']['volumes']=[v for v in template['spec']['volumes'] if v['name']!='scratch']
            cont['volumeMounts']=[v for v in cont['volumeMounts'] if v['name']!='scratch']
            persistent(template,cont,'epoch','/work')
        jobs[mode]=job('gdelt-'+mode,template)
        template['spec']['serviceAccountName']='gdelt-'+(mode if mode in ('initialize','health','ingestion') else 'driver')
        # ADR-005: prepare promotes landings into Bronze, so with GCS it runs as the only writer identity.
        if mode=='prepare' and c.get('bronze_store'):template['spec']['serviceAccountName']='gdelt-ingestion'
        if mode in ('serving','probe'):template['metadata']['labels']['app.kubernetes.io/component']='driver'
        if mode in ('serving','probe','reference'):template['metadata']['labels'][SPARK_DRIVER]='true'
    for mode,role in (('telemetry','telemetry'),('telemetry-setup','telemetry-setup')):
        template,cont=application('driver','telemetry',role)
        cont['resources']={'requests':{'cpu':'100m','memory':'256Mi'},'limits':{'cpu':'500m','memory':'768Mi'}}
        template['spec']['serviceAccountName']='gdelt-telemetry'
        template['spec']['volumes']=[v for v in template['spec']['volumes'] if v['name']!='scratch']
        cont['volumeMounts']=[v for v in cont['volumeMounts'] if v['name']!='scratch']
        if mode=='telemetry':
            # Read-only evidence: the epoch volume is never written by telemetry.
            template['spec']['volumes'].append({'name':'data','persistentVolumeClaim':{'claimName':'epoch','readOnly':True}})
            cont['volumeMounts'].append({'name':'data','mountPath':'/work','readOnly':True})
            template['spec']['volumes'].append({'name':'telemetry-jobs','configMap':{'name':'gdelt-telemetry-jobs','optional':True}})
            cont['volumeMounts'].append({'name':'telemetry-jobs','mountPath':'/run/telemetry-jobs','readOnly':True})
        jobs[mode]=job('gdelt-'+mode,template)
    objects.extend(network_policies(resource,labels))
    if c.get('bronze_store'):bronze_on_gcs(c,objects,resource,labels);monitoring_on_gcp(c,objects,resource,labels)
    return {'foundation':{'apiVersion':'v1','kind':'List','items':objects},'jobs':jobs,
            'config_sha256':fingerprint(c)}


# ADR-005 (proposed). Workload Identity: the GKE metadata server answers on these addresses; the
# Dataplane V2 and >=1.21 variants are all allowed so node upgrades do not break token fetches
# (GKE network-policy documentation; confirm against current docs before the first apply).
# O8 (2026-12-10): the only metadata-server egress Workload Identity needed on this cluster (Dataplane V2,
# GKE 1.35): the P6 pilot passed with 169.254.169.254:80 alone; 8080 and 169.254.169.252:987/988 stayed blocked.
GKE_METADATA=(('169.254.169.254/32',(80,)),)
# private.googleapis.com VIPs; requires a Cloud DNS private zone mapping *.googleapis.com to them.
PRIVATE_GOOGLE_APIS=('199.36.153.8/30',)
BRONZE_WRITERS=('gdelt-ingestion','gdelt-prepare')
BRONZE_READERS=('driver','spark-worker','gdelt-reference')


def bronze_on_gcs(c,objects,resource,labels):
    """Bind KSAs to the writer/reader Google service accounts and allow only the egress GCS needs."""
    b=c['bronze_store']
    accounts={'gdelt-ingestion':b['writer_gsa'],'gdelt-driver':b['reader_gsa'],'gdelt-worker':b['reader_gsa']}
    for item in objects:
        if item['kind']=='ServiceAccount' and item['metadata']['name'] in accounts:
            item['metadata'].setdefault('annotations',{})['iam.gke.io/gcp-service-account']=accounts[item['metadata']['name']]
    if b['google_apis']=='private':apis=[{'ipBlock':{'cidr':cidr}} for cidr in PRIVATE_GOOGLE_APIS]
    else:apis=[{'ipBlock':{'cidr':'0.0.0.0/0','except':['10.0.0.0/8','172.16.0.0/12','192.168.0.0/16','169.254.0.0/16','127.0.0.0/8']}}]
    egress=[{'to':[{'ipBlock':{'cidr':cidr}}],'ports':[{'port':port,'protocol':'TCP'} for port in ports]} for cidr,ports in GKE_METADATA]
    egress.append({'to':apis,'ports':[{'port':443,'protocol':'TCP'}]})
    objects.append(resource('NetworkPolicy','gdelt-google-apis',{'podSelector':{'matchLabels':labels,'matchExpressions':[
        {'key':'app.kubernetes.io/component','operator':'In','values':list(BRONZE_WRITERS+BRONZE_READERS)}]},
        'policyTypes':['Egress'],'egress':egress}))


def monitoring_on_gcp(c,objects,resource,labels):
    """M09: Grafana reads Cloud Monitoring as a dedicated monitoring.viewer GSA (Workload Identity, no keys).
    Grafana already has public HTTPS egress (plugin install); it additionally needs the metadata server."""
    gsa=MONITORING_GSA.format(project=c['bronze_store']['project'])
    for item in objects:
        if item['kind']=='ServiceAccount' and item['metadata']['name']=='gdelt-grafana':
            item['metadata'].setdefault('annotations',{})['iam.gke.io/gcp-service-account']=gsa
    objects.append(resource('NetworkPolicy','gdelt-grafana-metadata',{'podSelector':{'matchLabels':labels,'matchExpressions':[
        {'key':'app.kubernetes.io/component','operator':'In','values':['grafana']}]},'policyTypes':['Egress'],
        'egress':[{'to':[{'ipBlock':{'cidr':cidr}}],'ports':[{'port':port,'protocol':'TCP'} for port in ports]} for cidr,ports in GKE_METADATA]}))


MONITORING_GSA='gdelt-grafana-monitor@{project}.iam.gserviceaccount.com'


def role_secrets(role):
    base={}
    if role=='telemetry':
        # M09 collector: read-only SQL role, gdelt_ops writer, Iceberg metadata reader, Kafka offsets and the
        # dedicated Grafana probe Viewer (in gdelt-telemetry). Never the verifier or admin Grafana accounts.
        return {'gdelt-telemetry':'/run/credentials/telemetry','gdelt-object-reader':'/run/credentials/object-reader',
                'gdelt-kafka-consumer-tls':'/run/kafka'}
    if role=='telemetry-setup':
        return {'gdelt-telemetry':'/run/credentials/telemetry','gdelt-postgres-admin':'/run/credentials/postgres-admin',
                'gdelt-clickhouse-admin':'/run/credentials/clickhouse-admin'}
    if role=='verifier':
        # Roadmap B3/B4 verification: control-state reads, serving reader and the dedicated Grafana
        # verifier only; no admin, object, Kafka or Spark credentials.
        return {'gdelt-canonical':'/run/credentials/canonical','gdelt-clickhouse-reader':'/run/credentials/clickhouse-reader',
                'gdelt-grafana-verifier':'/run/credentials/grafana-verifier'}
    if role=='reference':
        # Independent reference rebuild: SQL/catalog/object OWNER and Spark only;
        # no Kafka, ClickHouse or Grafana credentials.
        return {'gdelt-spark':'/run/credentials/spark','gdelt-object-owner':'/run/credentials/object-owner',
                'gdelt-canonical':'/run/credentials/canonical','gdelt-catalog':'/run/credentials/catalog'}
    if role in ('spark','worker','canonical'):base['gdelt-spark']='/run/credentials/spark'
    if role in ('worker','canonical','health'):
        base['gdelt-object-owner']='/run/credentials/object-owner'
        base['gdelt-kafka-consumer-tls']='/run/kafka'
    if role in ('canonical','health'):
        base.update({'gdelt-canonical':'/run/credentials/canonical','gdelt-catalog':'/run/credentials/catalog',
                     'gdelt-clickhouse-publisher':'/run/credentials/clickhouse-publisher',
                     'gdelt-clickhouse-reader':'/run/credentials/clickhouse-reader'})
    if role=='ingestion':base.update({'gdelt-ingestion':'/run/credentials/ingestion',
        'gdelt-object-bronze':'/run/credentials/object-bronze','gdelt-kafka-producer-tls':'/run/kafka'})
    if role=='initializer':
        base.update({f'gdelt-{r}':f'/run/credentials/{r}' for r in
            ('postgres-admin','control-owner','ingestion','canonical','catalog','clickhouse-admin','clickhouse-publisher','clickhouse-reader')})
        base.update({'gdelt-object-admin':'/run/credentials/object-admin','gdelt-kafka-initializer-tls':'/run/kafka'})
    return base


def network_policies(resource,labels):
    policies=[resource('NetworkPolicy','gdelt-deny-default',{'podSelector':{},'policyTypes':['Ingress','Egress']})]
    # GKE NodeLocal DNSCache answers the kube-dns address from node-local-dns pods. Allowing only
    # k8s-app=kube-dns dropped every lookup on live GKE (Dataplane V2), 2026-12-08.
    dns={'namespaceSelector':{'matchLabels':{'kubernetes.io/metadata.name':'kube-system'}},
         'podSelector':{'matchExpressions':[{'key':'k8s-app','operator':'In','values':['kube-dns','node-local-dns']}]}}
    policies.append(resource('NetworkPolicy','gdelt-dns',{'podSelector':{'matchLabels':labels},'policyTypes':['Egress'],
        'egress':[{'to':[dns],'ports':[{'port':53,'protocol':p} for p in ('UDP','TCP')]}]}))
    clients=['driver','spark-worker','gdelt-initialize','gdelt-health','gdelt-ingestion','gdelt-prepare']
    def select(names):return {'podSelector':{'matchLabels':labels,'matchExpressions':[
        {'key':'app.kubernetes.io/component','operator':'In','values':names}]}}
    telemetry=['gdelt-telemetry','gdelt-telemetry-setup']
    for name,port,allowed in [('postgres',5432,[n for n in clients if n!='spark-worker']+['gdelt-reference','gdelt-verify',*telemetry]),
        ('seaweedfs',8334,clients+['gdelt-reference','gdelt-telemetry']),
        ('kafka',9093,[*clients,'kafka','gdelt-telemetry']),('clickhouse',8443,['driver','gdelt-initialize','gdelt-health','grafana','gdelt-verify',*telemetry]),
        ('grafana',3000,['gdelt-health','gdelt-verify','gdelt-telemetry'])]:
        policies.append(resource('NetworkPolicy','gdelt-'+name,{'podSelector':select([name])['podSelector'],'policyTypes':['Ingress'],
            'ingress':[{'from':[select(allowed)],'ports':[{'port':port,'protocol':'TCP'}]}]}))
        policies.append(resource('NetworkPolicy','gdelt-to-'+name,{'podSelector':select(allowed)['podSelector'],'policyTypes':['Egress'],
            'egress':[{'to':[select([name])],'ports':[{'port':port,'protocol':'TCP'}]}]}))
    spark=['spark-master','spark-worker','driver','gdelt-reference']
    ports=[{'port':p,'protocol':'TCP'} for p in (7077,7078,7090,7091,7092,8080,8081)]
    policies.append(resource('NetworkPolicy','gdelt-spark-private',{'podSelector':select(spark)['podSelector'],
        'policyTypes':['Ingress','Egress'],'ingress':[{'from':[select(spark)],'ports':ports}],
        'egress':[{'to':[select(spark)],'ports':ports}]}))
    policies.append(resource('NetworkPolicy','gdelt-controller',{'podSelector':select(['kafka'])['podSelector'],
        'policyTypes':['Ingress','Egress'],'ingress':[{'from':[select(['kafka'])],'ports':[{'port':9094}]}],
        'egress':[{'to':[select(['kafka'])],'ports':[{'port':9094}]}]}))
    # Source acquisition and the pinned Grafana plugin need public HTTP(S), not metadata/private ranges.
    policies.append(resource('NetworkPolicy','gdelt-public-downloads',{'podSelector':select(['gdelt-ingestion','grafana'])['podSelector'],
        'policyTypes':['Egress'],'egress':[{'to':[{'ipBlock':{'cidr':'0.0.0.0/0','except':[
            '10.0.0.0/8','172.16.0.0/12','192.168.0.0/16','169.254.0.0/16','127.0.0.0/8']}}],
            'ports':[{'port':80,'protocol':'TCP'},{'port':443,'protocol':'TCP'}]}]}))
    return policies
