"""Fresh-install initializer with an SQL installation marker and read-only reruns."""
import json
from dataclasses import replace
from pathlib import Path
from .node import dsn, read
from .settings import fingerprint

BUCKETS=('gdelt-bronze','gdelt-curated','gdelt-staging')


def buckets(c):
    """SeaweedFS buckets; with ADR-005 GCS Bronze, SeaweedFS holds no Bronze bucket."""
    return tuple(b for b in BUCKETS if not (c.get('bronze_store') and b=='gdelt-bronze'))


def kafka(c):
    from confluent_kafka.admin import AdminClient
    from ingestion.publisher.security import client_config
    address=f'kafka.{c["namespace"]}.svc.{c["cluster_dns"]}:9093'
    return AdminClient(client_config(address))


def topics(c):return [c['topic_prefix']+'.'+x for x in ('events','mentions','gkg')]


def kafka_acls(c):
    """Exact bootstrap ACLs, shared with the isolated native transport check."""
    from confluent_kafka.admin import AclBinding, ResourceType, ResourcePatternType, AclOperation, AclPermissionType
    bindings=[]
    def acl(kind,name,principal,operations,pattern=ResourcePatternType.LITERAL):
        for operation in operations:
            bindings.append(AclBinding(kind,name,pattern,'User:'+principal,'*',operation,AclPermissionType.ALLOW))
    for t in topics(c):
        acl(ResourceType.TOPIC,t,'gdelt-producer',[AclOperation.WRITE,AclOperation.DESCRIBE])
        acl(ResourceType.TOPIC,t,'gdelt-consumer',[AclOperation.READ,AclOperation.DESCRIBE])
    # confluent-kafka names wire resource value 4 BROKER; Kafka's ACL protocol
    # uses that value for CLUSTER. There is no ResourceType.CLUSTER in 2.16.1.
    acl(ResourceType.BROKER,'kafka-cluster','gdelt-producer',[AclOperation.IDEMPOTENT_WRITE])
    acl(ResourceType.GROUP,'spark-kafka-source','gdelt-consumer',[AclOperation.READ],ResourcePatternType.PREFIXED)
    return bindings


def wait_acls(admin,bindings,*,timeout=30):
    """Wait for the broker authorizer's read API, not only controller write ACKs."""
    import time
    from confluent_kafka.admin import AclBindingFilter,ResourceType,ResourcePatternType,AclOperation,AclPermissionType
    query=AclBindingFilter(ResourceType.ANY,None,ResourcePatternType.ANY,None,None,AclOperation.ANY,AclPermissionType.ANY)
    required=set(bindings);deadline=time.monotonic()+timeout
    while True:
        visible=set(admin.describe_acls(query,request_timeout=10).result(15))
        if required<=visible:return
        if time.monotonic()>=deadline:raise TimeoutError('Broker authorizer has not applied the required ACLs')
        time.sleep(.25)


def storage_health(c,result,*,admin=False):
    """Verified-TLS SQL/catalog logins, role identities and bucket access; shared by health()."""
    import psycopg
    from storage.config import Settings
    from storage.objects import Objects
    with psycopg.connect(dsn(c,'postgres-admin' if admin else 'canonical','postgres' if admin else 'control')) as pg:
        result['postgres']=pg.execute('SELECT current_user').fetchone()[0]
        if not admin:
            row=pg.execute("SELECT payload->>'state' FROM m04.owners WHERE id='canonical'").fetchone()
            result['canonical_owner']=row[0] if row else 'UNCLAIMED'
            result['unfinished_operations']=pg.execute("SELECT count(*) FROM m04.operations WHERE payload->>'state'!='COMPLETE'").fetchone()[0]
    with psycopg.connect(dsn(c,'catalog','iceberg')) as catalog:
        result['catalog_role']=catalog.execute('SELECT current_user').fetchone()[0]
    if admin:
        for role in ('control-owner','ingestion','canonical'):
            with psycopg.connect(dsn(c,role)) as connection:
                if connection.execute('SELECT current_user').fetchone()[0]!='m04_'+{'control-owner':'control','ingestion':'ingestion','canonical':'canonical'}[role]:raise ValueError('SQL role mismatch')
    objects=Objects(Settings.environment(),role='ADMIN' if admin else 'OWNER')
    for bucket in buckets(c):objects.client.head_bucket(Bucket=bucket)
    result['buckets']=list(buckets(c))
    return result


def plaintext_s3_blocked(c,timeout=5):
    """Stage A gate: an application workload must NOT reach SeaweedFS's in-pod plaintext S3.

    The rendered server also listens on 8333; the Service omits it, but only an
    enforcing NetworkPolicy blocks direct pod-IP access. Resolve the headless name
    to pod IPs and require every connection attempt to fail.
    """
    import socket
    name=f'seaweedfs-headless.{c["namespace"]}.svc.{c["cluster_dns"]}'
    addresses=sorted({x[4][0] for x in socket.getaddrinfo(name,8333,type=socket.SOCK_STREAM)})
    if not addresses:raise ValueError('Cannot resolve SeaweedFS pod addresses; plaintext isolation unproven')
    for address in addresses:
        try:
            with socket.create_connection((address,8333),timeout=timeout):
                raise ValueError('Plaintext S3 port 8333 is reachable from an application workload')
        except OSError:continue
    return 'BLOCKED'


def health(c,*,admin=False):
    from serving.config import Settings as Serving
    from serving.clickhouse.client import Client
    from ingestion.publisher.kafka import topic_ids
    result={}
    storage_health(c,result,admin=admin)
    a=kafka(c);meta=a.list_topics(timeout=15)
    if meta.cluster_id!=c['kafka_cluster_id']:raise ValueError('Kafka cluster identity mismatch')
    if any(t not in meta.topics or meta.topics[t].error for t in topics(c)):raise ValueError('Missing Kafka topics')
    result['topic_ids']=topic_ids(a,topics(c))
    result['clickhouse']=Client(Serving.environment('admin' if admin else 'reader')).query('SELECT 1 AS ok')
    for role in ('publisher','reader'):
        Client(Serving.environment(role)).query('SELECT 1 AS ok')
    if not admin:
        result['seaweedfs_plaintext_8333']=plaintext_s3_blocked(c)
        from urllib.request import urlopen
        with urlopen(f'https://grafana.{c["namespace"]}.svc.{c["cluster_dns"]}:3000/api/health',timeout=10) as response:
            result['grafana']=json.load(response)['database']
    result['state']='HEALTHY_DEPENDENCIES_ONLY'
    return result


def check_fresh_storage(pg,objects):
    """Refuse foreign SQL/object state before any installation claim; returns the ADMIN client.

    `objects` is a factory so the object client is created only after the SQL check,
    preserving the original initializer order.
    """
    if pg.execute("SELECT 1 FROM pg_database WHERE datname IN ('control','iceberg') UNION ALL SELECT 1 FROM pg_roles WHERE rolname LIKE 'm04_%'").fetchone():
        raise ValueError('Existing SQL state is not a fresh installation')
    obj=objects()
    if obj.client.list_buckets()['Buckets']:raise ValueError('Object service is not empty')
    return obj


def initialize_storage(c,pg,obj):
    """The canonical PostgreSQL/S3 bootstrap: roles, databases, control schema, grants, buckets.

    Shared by the deployment initializer and native storage qualification; the caller
    holds the advisory lock and has already run check_fresh_storage().
    """
    import psycopg
    from psycopg import sql
    from storage.control import Control
    roles={'m04_control':'control-owner','m04_catalog':'catalog','m04_ingestion':'ingestion','m04_canonical':'canonical'}
    for role,secret in roles.items():
        pg.execute(sql.SQL('CREATE ROLE {} LOGIN PASSWORD {}').format(sql.Identifier(role),sql.Literal(read('/run/credentials/'+secret+'/password'))))
    for role in ('m04_worker','m04_readonly'):pg.execute(sql.SQL('CREATE ROLE {} NOLOGIN').format(sql.Identifier(role)))
    for database,owner in [('control','m04_control'),('iceberg','m04_catalog')]:
        pg.execute(sql.SQL('CREATE DATABASE {} OWNER {}').format(sql.Identifier(database),sql.Identifier(owner)))
        with psycopg.connect(dsn(c,'postgres-admin',database),autocommit=True) as db:
            db.execute('REVOKE CREATE ON SCHEMA public FROM PUBLIC')
            if database=='iceberg':
                db.execute('GRANT USAGE, CREATE ON SCHEMA public TO m04_catalog')
                db.execute('GRANT USAGE ON SCHEMA public TO m04_worker,m04_readonly')
                db.execute('ALTER DEFAULT PRIVILEGES FOR ROLE m04_catalog IN SCHEMA public GRANT SELECT ON TABLES TO m04_worker,m04_readonly')
    control=Control(dsn(c,'control-owner'))
    try:control.initialize()
    finally:control.close()
    grants=(Path(__file__).resolve().parents[1]/'storage/sql/grants.sql').read_text()
    for database in ('control','iceberg'):
        chunk=grants.split('\\connect '+database+'\n')[1].split('\\connect ')[0]
        with psycopg.connect(dsn(c,'postgres-admin',database),autocommit=True) as db:db.execute(chunk)
    for bucket in buckets(c):
        obj.client.create_bucket(**({'Bucket':bucket} if c['region']=='us-east-1' else
            {'Bucket':bucket,'CreateBucketConfiguration':{'LocationConstraint':c['region']}}))


def initialize(c):
    import psycopg
    from storage.config import Settings
    from storage.objects import Objects
    from serving.config import Settings as Serving
    from serving.clickhouse.client import Client
    from serving.clickhouse.schema import initialize as serving_init
    from confluent_kafka.admin import NewTopic, AclBinding, ResourceType, ResourcePatternType, AclOperation, AclPermissionType
    bindings=kafka_acls(c)  # Reject local client/API errors before any bootstrap writes.
    pg=psycopg.connect(dsn(c,'postgres-admin','postgres'),autocommit=True)
    try:
        if not pg.execute('SELECT pg_try_advisory_lock(734264013)').fetchone()[0]:raise ValueError('Initializer already active')
        marker=pg.execute("SELECT to_regclass('gdelt_deployment.installation')").fetchone()[0]
        if marker:
            row=pg.execute('SELECT identity,config_sha,state FROM gdelt_deployment.installation WHERE singleton=1').fetchone()
            if not row or row[:2]!=(c['deployment_id'],fingerprint(c)):raise ValueError('Foreign installation or changed configuration')
            if row[2]=='READY':
                print(json.dumps(health(c,admin=True),sort_keys=True));return
            # Partial bootstrap may have committed DDL/data. Never guess how to adopt it.
            raise ValueError('Interrupted initialization requires operator reconciliation; no automatic adoption')
        # Refuse foreign SQL/object/topic/serving state before claiming an installation.
        obj=check_fresh_storage(pg,lambda:Objects(Settings.environment(),role='ADMIN'))
        a=kafka(c);meta=a.list_topics(timeout=15)
        if meta.cluster_id!=c['kafka_cluster_id'] or any(not t.startswith('_') for t in meta.topics):
            raise ValueError('Kafka is not the expected fresh cluster')
        ch=Client(replace(Serving.environment('admin'),database='default'))
        if ch.query("SELECT name FROM system.databases WHERE name NOT IN ('default','system','information_schema','INFORMATION_SCHEMA')"):
            raise ValueError('ClickHouse contains foreign state')
        with pg.transaction():
            pg.execute('CREATE SCHEMA gdelt_deployment');pg.execute('REVOKE ALL ON SCHEMA gdelt_deployment FROM PUBLIC')
            pg.execute('CREATE TABLE gdelt_deployment.installation(singleton int PRIMARY KEY CHECK(singleton=1),identity text,config_sha text,state text)')
            pg.execute('INSERT INTO gdelt_deployment.installation VALUES (1,%s,%s,%s)',(c['deployment_id'],fingerprint(c),'INITIALIZING'))
        initialize_storage(c,pg,obj)
        for future in a.create_topics([NewTopic(t,c['topic_partitions'],1,config={'retention.ms':str(c['retention_hours']*3600000)}) for t in topics(c)]).values():future.result(30)
        for future in a.create_acls(bindings).values():future.result(30)
        wait_acls(a,bindings)
        serving_init(Serving.environment('admin'))
        health(c,admin=True)
        pg.execute("UPDATE gdelt_deployment.installation SET state='READY' WHERE singleton=1")
        print(json.dumps({'state':'READY','deployment':c['deployment_id'],'config_sha256':fingerprint(c)}))
    finally:pg.close()
