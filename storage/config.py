"""Connection settings and runtime profile; imports never contact services."""
from dataclasses import dataclass, field
import json
import os
from pathlib import Path
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parent.parent


def _python_pins():
    # These repository files use exact pins only; this is not a pip resolver.
    pins = {}
    for path in (ROOT / 'requirements.txt', ROOT / 'storage/requirements.txt'):
        for line in path.read_text().splitlines():
            if line.strip() and not line.startswith(('#', '-r ')):
                name, version = line.split('==')
                if name in pins and pins[name] != version:
                    raise ValueError(f'Conflicting dependency pin: {name}')
                pins[name] = version
    return pins


PYTHON_PINS = _python_pins()
VERSIONS = json.loads(Path(__file__).with_name('runtime-versions.json').read_text())
VERSIONS.update(spark=PYTHON_PINS['pyspark'], py4j=PYTHON_PINS['py4j'])
SPARK_LINE = '.'.join(VERSIONS['spark'].split('.')[:2])
SCALA_BINARY = '.'.join(VERSIONS['scala'].split('.')[:2])
PACKAGES = (
    f"org.apache.iceberg:iceberg-spark-runtime-{SPARK_LINE}_{SCALA_BINARY}:{VERSIONS['iceberg']}",
    f"org.apache.iceberg:iceberg-aws-bundle:{VERSIONS['iceberg']}",
    f"org.postgresql:postgresql:{VERSIONS['postgresql_jdbc']}",
)
# B′ (X1): GCSFileIO is in the Iceberg Spark runtime; the bundle supplies the Google client libraries.
# It is loaded from a pinned file through spark.jars, never spark.jars.packages: PySpark puts package
# JARs on the Python path, and the bundle's proto-only top-level grpc/ directory then imports as an
# empty namespace package that breaks the Python Google client (X1 finding F5).
GCP_PACKAGE = f"org.apache.iceberg:iceberg-gcp-bundle:{VERSIONS['iceberg']}"
GCP_BUNDLE_SHA256 = '8ca80292913a5868ccad3d87dc9b1f27aedfe25dd90ec1bcf2b0cc98cf5ee286'
BUILD_PROFILE = (f"spark-{VERSIONS['spark']}-scala-{SCALA_BINARY}"
                 f"-iceberg-{VERSIONS['iceberg']}-jdbc-{VERSIONS['postgresql_jdbc']}")


def check_python(version=None):
    actual = tuple(sys.version_info[:3] if version is None else version)
    expected = tuple(map(int, VERSIONS['python'].split('.')))
    if actual != expected:
        raise ValueError(f"M04 requires Python {VERSIONS['python']}; got {'.'.join(map(str, actual))}")


def check_java_home():
    """Catch stale launcher selection without changing the caller's environment."""
    home = os.environ.get('JAVA_HOME')
    if home:
        java = Path(home) / 'bin/java'
        if not java.is_file():
            raise ValueError('JAVA_HOME has no bin/java; select the existing pinned JDK')
        result = subprocess.run([str(java), '-version'], capture_output=True, text=True, check=True)
        version = re.search(r'version "([^"]+)"', result.stderr + result.stdout)
        if not version:
            raise ValueError('Cannot identify JAVA_HOME runtime version')
        if version[1].split('.')[0] != VERSIONS['java'].split('.')[0]:
            raise ValueError(f"JAVA_HOME selects Java {version[1]}; M04 requires {VERSIONS['java']}")


def check_jvm(spark, scala, java):
    expected_java = VERSIONS['java']
    if (spark != VERSIONS['spark'] or scala != VERSIONS['scala']
            or not (java == expected_java or java.startswith(expected_java + '-'))):
        raise ValueError(f"M04 requires Spark {VERSIONS['spark']}, Scala {VERSIONS['scala']}, "
                         f"Java {expected_java}; got Spark {spark}, Scala {scala}, Java {java}")


@dataclass(frozen=True)
class Settings:
    endpoint: str = 'http://127.0.0.1:8333'
    region: str = 'us-east-1'
    bronze_bucket: str = 'gdelt-bronze'
    warehouse: str = 's3://gdelt-curated/warehouse'
    scratch: str = '.local-data/m04-scratch'
    master: str = 'local[1]'
    namespace: str = 'silver'
    control_dsn: str = field(default='', repr=False)
    catalog_uri: str = 'jdbc:postgresql://127.0.0.1:5432/iceberg'
    catalog_user: str = 'm04_catalog'
    catalog_password: str = field(default='', repr=False)
    max_archive_bytes: int = 536870912
    # C1 hybrid: Bronze archives/manifests may live in GCS (gs://) while Iceberg stays on S3/SeaweedFS.
    bronze_scheme: str = 's3'
    gcs_project: str = ''
    # Local read-only GCS Bronze: a directory mirroring gs://<bucket>/<key> as <root>/<bucket>/<key> (storage.objects).
    local_bronze_root: str = ''

    @classmethod
    def environment(cls, control_role=None):
        mapping = {'endpoint': 'M04_S3_ENDPOINT', 'region': 'M04_S3_REGION',
                   'bronze_bucket': 'M04_BRONZE_BUCKET', 'warehouse': 'M04_WAREHOUSE',
                   'scratch': 'M04_SCRATCH', 'master': 'M04_SPARK_MASTER',
                   'namespace': 'M04_NAMESPACE', 'control_dsn': 'M04_CONTROL_DSN',
                   'catalog_uri': 'M04_CATALOG_URI', 'catalog_user': 'M04_CATALOG_USER',
                   'catalog_password': 'M04_CATALOG_PASSWORD', 'bronze_scheme': 'M04_BRONZE_SCHEME',
                   'gcs_project': 'M04_GCS_PROJECT', 'local_bronze_root': 'M04_LOCAL_BRONZE_ROOT'}
        values = {k: os.environ[v] for k, v in mapping.items() if v in os.environ}
        if control_role is not None:
            if control_role not in ('INGESTION', 'CANONICAL'):
                raise ValueError('Unknown control workflow role')
            # Role-specific credentials take precedence; never fall back to an admin DSN.
            dsn = os.environ.get(f'M04_{control_role}_DSN')
            if dsn:
                values['control_dsn'] = dsn
        return cls(**values)

    def __post_init__(self):
        if not re.fullmatch(r'[a-z][a-z0-9_]{0,47}', self.namespace):
            raise ValueError('Namespace must be a lowercase SQL identifier')
        if not self.warehouse.startswith(('s3://', 'gs://')):
            raise ValueError('An S3 or GCS warehouse is required; no local fallback')
        if self.bronze_scheme not in ('s3', 'gs'):
            raise ValueError('Bronze scheme must be s3 or gs')

    def bronze_uri(self, key):
        """Absolute Bronze object URI; existing s3:// manifests keep their recorded URIs."""
        return f'{self.bronze_scheme}://{self.bronze_bucket}/{key}'

    def scratch_path(self):
        path = Path(self.scratch).resolve()
        path.mkdir(parents=True, exist_ok=True)
        return path
