"""B′ Silver table contract shared by the historical bootstrap (M6) and the incremental stream (M3/M4).

One definition, used by both writers, so a namespace created by either path has the same layout (data flow §4,
ADR-010):
- `observations`: the thin identity/provenance index (`storage.silver.OBSERVATION_SCHEMA`); payloads stay in Bronze;
- `quarantine`: complete normalized rejected rows (`storage.silver.SCHEMA`);
- `events`, `mentions`, `gkg`: canonical rows (`storage.silver.CANONICAL_SCHEMA`);
- every table partitioned by `days(observed_at)`, Iceberg format v2 with merge-on-read deletes/updates/merges.

`CREATE ... IF NOT EXISTS` only: an existing table is never altered here. A namespace written with the pre-ADR-010
wide observations layout is refused by the writers (`Silver.require_thin`), never migrated in place.
"""
from storage.silver import CANONICAL_SCHEMA, DATASETS, OBSERVATION_SCHEMA, SCHEMA

MERGE_ON_READ = ("'format-version'='2', 'write.delete.mode'='merge-on-read', "
                 "'write.update.mode'='merge-on-read', 'write.merge.mode'='merge-on-read'")


def initialize_silver(spark, prefix):
    """Create the namespace `prefix` (e.g. `lake.<namespace>`) and its B′ Silver tables if absent."""
    spark.sql(f'CREATE NAMESPACE IF NOT EXISTS {prefix}')
    for name, schema in (('observations', OBSERVATION_SCHEMA), ('quarantine', SCHEMA)):
        spark.sql(f'''CREATE TABLE IF NOT EXISTS {prefix}.{name} ({schema}) USING iceberg
                       PARTITIONED BY (days(observed_at)) TBLPROPERTIES ({MERGE_ON_READ})''')
    for name in DATASETS:
        spark.sql(f'''CREATE TABLE IF NOT EXISTS {prefix}.{name} ({CANONICAL_SCHEMA}) USING iceberg
                      PARTITIONED BY (days(observed_at)) TBLPROPERTIES ({MERGE_ON_READ})''')
