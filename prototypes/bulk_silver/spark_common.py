"""Local Spark session for the bulk-Silver assessment: pinned Iceberg runtime, Hadoop catalog on a temp warehouse."""
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
IVY = Path.home() / '.ivy2.5.2/jars'
RUNTIME = IVY / 'org.apache.iceberg_iceberg-spark-runtime-4.1_2.13-1.12.0.jar'


def session(warehouse, cores=4, memory='2g', name='bulk-silver', jars=()):
    from pyspark.sql import SparkSession
    os.environ.setdefault('JAVA_HOME', '/usr/lib/jvm/java-17-openjdk-amd64')
    Path(warehouse).mkdir(parents=True, exist_ok=True)
    spark = (SparkSession.builder.master(f'local[{cores}]').appName(name)
             .config('spark.jars', ','.join((str(RUNTIME), *map(str, jars))))
             .config('spark.driver.memory', memory)
             .config('spark.sql.extensions', 'org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions')
             .config('spark.sql.catalog.lake', 'org.apache.iceberg.spark.SparkCatalog')
             .config('spark.sql.catalog.lake.type', 'hadoop')
             .config('spark.sql.catalog.lake.warehouse', 'file://' + str(Path(warehouse).resolve()))
             .config('spark.sql.session.timeZone', 'UTC')
             .config('spark.sql.shuffle.partitions', str(cores * 2))
             .config('spark.ui.enabled', 'true').config('spark.ui.showConsoleProgress', 'false')
             .config('spark.local.dir', str(Path(warehouse).resolve().parent / 'spark-local'))
             .config('spark.sql.optimizer.runtime.rowLevelOperationGroupFilter.enabled', 'false')
             .getOrCreate())
    spark.sparkContext.setLogLevel('ERROR')
    return spark
