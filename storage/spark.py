"""Pinned Spark/Iceberg session and real per-write snapshot metadata bridge."""
import hashlib
import os
import sys
from pathlib import Path
from storage.config import GCP_BUNDLE_SHA256, PACKAGES, check_python, check_java_home, check_jvm


def gcs_options(settings):
    """B′ (X1): Iceberg GCSFileIO with Application Default Credentials (Workload Identity); no key material."""
    if not settings.gcs_project:
        raise ValueError('M04_GCS_PROJECT is required for a gs:// warehouse')
    return {'spark.sql.catalog.lake.io-impl': 'org.apache.iceberg.gcp.gcs.GCSFileIO',
            'spark.sql.catalog.lake.gcs.project-id': settings.gcs_project}


def gcp_bundle():
    """The pinned iceberg-gcp-bundle file, for spark.jars (F5: never spark.jars.packages, which reaches sys.path)."""
    path = Path(os.environ.get('M04_GCP_BUNDLE_JAR', ''))
    if not path.name or not path.is_file():
        raise ValueError('M04_GCP_BUNDLE_JAR must name the pinned iceberg-gcp-bundle JAR for a gs:// warehouse')
    sha = hashlib.sha256()
    with path.open('rb') as handle:
        for block in iter(lambda: handle.read(1 << 20), b''):
            sha.update(block)
    if sha.hexdigest() != GCP_BUNDLE_SHA256:
        raise ValueError('M04_GCP_BUNDLE_JAR does not match the pinned iceberg-gcp-bundle checksum')
    return str(path.resolve())


def session(settings, *, extra_packages=(), options=None):
    check_python()
    check_java_home()
    if settings.warehouse.startswith('gs://'):
        return _session(settings, None, None, extra_packages, {**gcs_options(settings), **(options or {})},
                        jars=(gcp_bundle(),))
    access = os.environ.get('M04_OWNER_ACCESS_KEY')
    secret = os.environ.get('M04_OWNER_SECRET_KEY')
    if not access or not secret:
        raise ValueError('M04_OWNER_ACCESS_KEY and M04_OWNER_SECRET_KEY are required for canonical Iceberg FileIO')
    return _session(settings, access, secret, extra_packages, options)


def _session(settings, access, secret, extra_packages, options, jars=()):
    from pyspark.sql import SparkSession
    bridge = os.environ.get('M04_COMMIT_JAR')
    if not bridge or not Path(bridge).is_file():
        raise ValueError('Build/set M04_COMMIT_JAR as documented; SQL metadata bridge is mandatory')
    builder = (SparkSession.builder.appName('gdelt-m04').master(settings.master)
               .config('spark.jars.packages', ','.join((*PACKAGES, *extra_packages)))
               .config('spark.jars', ','.join((str(Path(bridge).resolve()), *jars)))
               .config('spark.pyspark.driver.python', sys.executable)
               # Python RDDs take their launcher from the environment, not SparkConf.
               .config('spark.pyspark.python', os.environ.setdefault('PYSPARK_PYTHON', sys.executable))
               .config('spark.redaction.regex', '(?i)secret|password|token|access[._-]?key|credential|jaas|keystore.key')
               .config('spark.sql.redaction.options.regex', '(?i)secret|password|token|access[._-]?key|credential|jaas|keystore.key')
               .config('spark.sql.extensions', 'org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions')
               .config('spark.sql.session.timeZone', 'UTC')
               .config('spark.sql.shuffle.partitions', '2')
               # Spark 4.1's runtime group filter can leave TableReference nodes in MERGE sources.
               .config('spark.sql.optimizer.runtime.rowLevelOperationGroupFilter.enabled', 'false')
               .config('spark.local.dir', str(settings.scratch_path()))
               .config('spark.sql.catalog.lake', 'org.apache.iceberg.spark.SparkCatalog')
               .config('spark.sql.catalog.lake.type', 'jdbc')
               .config('spark.sql.catalog.lake.uri', settings.catalog_uri)
               .config('spark.sql.catalog.lake.jdbc.user', settings.catalog_user)
               .config('spark.sql.catalog.lake.jdbc.password', settings.catalog_password)
               .config('spark.sql.catalog.lake.warehouse', settings.warehouse))
    if access is not None:
        builder = (builder.config('spark.sql.catalog.lake.io-impl', 'org.apache.iceberg.aws.s3.S3FileIO')
               .config('spark.sql.catalog.lake.s3.access-key-id', access)
               .config('spark.sql.catalog.lake.s3.secret-access-key', secret)
               .config('spark.executorEnv.M04_OWNER_ACCESS_KEY', access)
               .config('spark.executorEnv.M04_OWNER_SECRET_KEY', secret)
               .config('spark.sql.catalog.lake.s3.endpoint', settings.endpoint)
               .config('spark.sql.catalog.lake.s3.path-style-access', 'true')
               .config('spark.sql.catalog.lake.client.region', settings.region))
    token = os.environ.get('M04_OWNER_SESSION_TOKEN')
    if token and access is not None:
        builder = (builder.config('spark.sql.catalog.lake.s3.session-token', token)
                   .config('spark.executorEnv.M04_OWNER_SESSION_TOKEN', token))
    for key, value in (options or {}).items():
        builder = builder.config(key, value)
    from storage.spark_config import options as deployment_options
    for key,value in deployment_options().items():
        builder=builder.config(key,value)
    spark = builder.getOrCreate()
    register_package_jars(spark.sparkContext)
    java = spark._jvm.java.lang.System.getProperty('java.runtime.version')
    scala = spark._jvm.scala.util.Properties.versionNumberString()
    try:
        check_jvm(spark.version, scala, java)
    except ValueError:
        spark.stop()
        raise
    return spark


def register_package_jars(context):
    """Put resolved spark.jars.packages JARs on remote executors' class loaders.

    PySpark re-applies builder settings over spark-submit's merged spark.jars, so the explicit commit
    bridge entry drops the resolved package JARs; they then remain only in spark.submit.pyFiles and
    reach executors as plain files (GKE B2, 2026-12-08: ClassNotFound/ClassCast for Kafka partitions).
    """
    conf = context.getConf()
    listed = {x for x in conf.get('spark.jars', '').split(',') if x}
    added = []
    for jar in (x for x in conf.get('spark.submit.pyFiles', '').split(',') if x.endswith('.jar')):
        if jar not in listed:
            context._jsc.sc().addJar(jar)  # PySpark's SparkContext has no addJar; use the JVM context
            added.append(jar)
    return added


def execute(spark, sql, operation, step, input_digest):
    props = spark._jvm.java.util.HashMap()
    for key, value in {'m04.operation': operation, 'm04.step': step, 'm04.input': input_digest}.items():
        props.put(key, value)
    spark._jvm.gdelt.storage.Commit.execute(spark._jsparkSession, sql, props)


def table_identity(spark, name):
    table = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, name)
    table.refresh()
    snapshot = table.currentSnapshot()
    return {'table_uuid': str(table.uuid()), 'snapshot_id': snapshot.snapshotId() if snapshot else None,
            'location': table.location(), 'schema_id': table.schema().schemaId(),
            'schema_json': spark.table(name).schema.json()}


def committed_step(spark, name, operation, step, input_digest):
    # ancestors_of() metadata table history identifies the canonical lineage; all snapshots
    # alone could include abandoned branch commits after an administrative rollback.
    rows = spark.sql(f"SELECT snapshot_id, summary FROM {name}.snapshots WHERE "
                     f"snapshot_id IN (SELECT snapshot_id FROM {name}.history WHERE is_current_ancestor=true)").collect()
    for row in rows:
        summary = row['summary']
        if summary.get('m04.operation') == operation and summary.get('m04.step') == step:
            if summary.get('m04.input') != input_digest:
                raise ValueError('Commit identity/input mismatch')
            return {**table_identity(spark, name), 'snapshot_id': row['snapshot_id']}
    return None
