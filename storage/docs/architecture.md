# Phase 2 architecture

**Approved prototype amendment, 2026-11-21:** [ADR-002](../../docs/architecture/adr/ADR-002-prototype-bronze-append-only.md) retains SeaweedFS and replaces storage-enforced Bronze immutability with an application append-only convention. Original archives, deterministic identities, verification and frozen manifests remain. Subsequent Bronze references to "immutable" describe logical application behavior, not backend retention or protection against direct credential use. Strict C06 is not a prototype gate. M04 bounded Silver and minimum bounded M05 now have executed service evidence; full Phase 2 acceptance remains incomplete. M06 remains excluded.

**Status: approved design baseline; bounded M04/M05 implemented, full acceptance incomplete.** See [approval and status vocabulary](../README.md) and [observed evidence](validation.md). The accepted [ADR-001](../../docs/architecture/adr/ADR-001-spark-hybrid-baseline.md) governs architectural direction. The [implementation plan](implementation-plan.md) owns Phase 2 sequencing; [contracts](data-contracts.md) and [recovery](recovery-and-consistency.md) own storage interfaces and failure behavior. Minimum M05 is implemented; M06 remains deferred. The [final verification](phase2-final-verification.md) separates passing paths from missing acceptance evidence.

## Components and data flow

The project-level [data-flow document](../../docs/architecture/data_flow.md) owns the end-to-end diagram; the [Phase 2 overview](../../docs/modules/phase2.md) owns the module reading map. The bounded Bronze → Silver → Gold path, SQL expected coverage and durable corrections are implemented with local evidence. Full historical-baseline, restore/maintenance and broader fault qualification remain incomplete.

The component boundaries below describe the storage module. Arrows/target paths in the remaining diagrams do not imply a shared transaction or implemented continuous processing.

Bronze, staging and Iceberg objects use the S3 endpoint. PostgreSQL data files/backups have their own persistence requirements. Catalog metadata files reside with Iceberg objects; catalog registration/current metadata references reside in PostgreSQL. An object prefix called `catalog/` is not a catalog implementation.

| Component | Responsibility and boundary |
| --- | --- |
| Object storage | Persist original bytes, immutable manifests, staging and Iceberg objects; no canonical record selection or analytical acceptance |
| Kafka | Acknowledged transport, bounded retention and rate-controlled replay; not the long-term rebuild archive |
| Spark | Parallel archive/record reads, shared transformations, canonical write preparation and bounded analytics |
| Parquet | Columnar data-file format; not a table transaction mechanism |
| Iceberg | Individual-table commits, snapshots, schema/partition evolution and maintenance using supported APIs |
| PostgreSQL JDBC catalog | Authoritative table registration and metadata references through Iceberg APIs |
| PostgreSQL application control | Durable acquisition/publication progress, frozen expected selections and coverage, operation receipts, snapshot vectors, dirty work/repair revisions and accepted-generation pointers |

Atomicity boundaries are defined in [recovery and consistency](recovery-and-consistency.md#guarantee-boundaries). Iceberg commits, S3 uploads, Kafka acknowledgements and application-control transactions do not form one transaction.

## Historical and incremental paths

```text
+--------------------------------------+    +--------------------------------------+
| Historical bulk / rebuild            |    | Incremental transport path           |
| Registered Bronze source versions    |    | Validated local source archive       |
+--------------------------------------+    +--------------------------------------+
                    |                                           |
                    v                                           v
+--------------------------------------+    +--------------------------------------+
| Freeze parsing-batch manifest        |    | Upload / verify / register Bronze    |
| Pin source and transformation IDs    |    | Required before publication          |
+--------------------------------------+    +--------------------------------------+
                    |                                           |
                    v                                           v
+--------------------------------------+    +--------------------------------------+
| Spark batch reads Bronze directly    |    | Parse registered source / publish    |
| Parse / normalize / stage            |    | Kafka acknowledged transport         |
+--------------------------------------+    +--------------------------------------+
                    |                                           |
                    v                                           v
                    |                       +--------------------------------------+
                    |                       | M06: streaming normalization         |
                    |                       | [future]                             |
                    |                       +--------------------------------------+
                    |                                           |
                    +---------------------+---------------------+
                                          |
                                          v
                      +--------------------------------------+
                      | Same canonical Silver contract       |
                      | Owner commits / snapshot vector      |
                      +--------------------------------------+
                                          |
                                          v
                      +--------------------------------------+
                      | M05: Gold + baselines [bounded]       |
                      +--------------------------------------+
```

The left path suits bulk loading and rebuilds; the right path suits incremental delivery. Registered historical sources can also take the Kafka publication/replay path shown above.

Historical bulk work reads Bronze directly; historical Kafka replay is an explicit transport/recovery experiment, not a required bulk-processing path. Every historical job pins source versions and transformation versions. Archive-level parallel reads must preserve ZIP member and 1-based row provenance; ordinary Spark CSV loading must not be assumed to supply this contract automatically.

Incremental publication is allowed only after durable source registration. Kafka rows reference source/version identity; they do not need to be converted back into Bronze. A Kafka envelope archive would not preserve exact ZIP bytes or rejected rows and is not required. Existing Phase 1 publications precede this remote durability rule: M04b must reconcile their source versions before claiming the new guarantee.

Historical rebuild uses isolated candidate tables, compares them with a defined reference and switches a coherent input vector through the canonical owner. It does not truncate live canonical tables. Independent historical/staging jobs cannot bypass the owner. M06 will later validate consumer processing barriers and checkpoint recovery separately.

## Module boundaries

Arrows in this diagram indicate module dependencies and implementation order.

```text
+--------------------------------------+    +--------------------------------------+
| Phase 1: local ingestion             |    | M04a: compatibility / catalog        |
| Existing landing interfaces          |    | Required foundation for M04b         |
+--------------------------------------+    +--------------------------------------+
                    |                                           |
                    +---------------------+---------------------+
                                          |
                                          v
                      +--------------------------------------+
                      | M04b: durable Bronze + handoff       |
                      +--------------------------------------+
                                          |
                                          v
                      +--------------------------------------+
                      | M04c: canonical Silver + rebuild     |
                      +--------------------------------------+
                                          |
                                          v
                      +--------------------------------------+
                      | M05: bounded Gold + baselines        |
                      | [minimum bounded path implemented]   |
                      +--------------------------------------+
                                          |
                                          v
                      +--------------------------------------+
                      | M06: continuous processing           |
                      | Consumer checkpoint / recovery       |
                      | [future, separate authorization]     |
                      +--------------------------------------+
```

M04a uses disposable fixtures to prove a storage/runtime combination, permissions and commit-metadata support. It does not implement ingestion state machines or canonical business processing. M04b owns remote Bronze and producer publication completion. M04c owns canonical facts, operation reconciliation and rebuild. M05 owns the bounded analytical reference, correction dependencies and coherent Gold publication. Infrastructure roles need not become separate services.

## Object storage and portability

**Selected prototype backend:** SeaweedFS ordinary S3 is retained under ADR-002. Current tested paths and remaining image-provenance/restore qualification are recorded in the [final verification](phase2-final-verification.md). Its Apache-2.0 source, published binaries/containers and combined local deployment are practical reasons to evaluate it. They are not compatibility or resource measurements. Record the exact release, source revision, image digest or binary checksum, license/notice files and retrieval/build provenance before use. Candidate versions are loaded by [config.py](../config.py) from [runtime-versions.json](../runtime-versions.json) and [Python requirements](../requirements.txt); selected local paths have passed service checks, while the full acceptance matrix remains incomplete. [Official SeaweedFS distribution and license](https://github.com/seaweedfs/seaweedfs).

Exclude SeaweedFS-specific Iceberg catalogs, table buckets and automatic table management. Use ordinary buckets and the existing PostgreSQL JDBC catalog. Select only the required S3 operations and test them against the pinned artifact. No backend replacement is part of this prototype decision; report unsupported semantics as limitations rather than reopening backend selection during ordinary operation.

Endpoint, region, credentials, bucket names, warehouse location and scratch paths are external configuration. The current Python client and native FileIO both set path-style access to true; this baseline does not expose a path-style configuration switch. Avoid provider-specific object version IDs as source identities. Iceberg S3FileIO, raw-archive I/O and future checkpoint I/O may use different connectors; one passing path does not validate the others. [Iceberg object FileIO](https://iceberg.apache.org/docs/latest/aws/).

Cloud migration must verify object checksums and catalog references. Iceberg metadata can contain absolute file URIs: replacing the endpoint alone is not a proven relocation procedure. Preserve compatible locations or test supported relocation/rebuild before switching. Keep the previous objects and metadata protected until the migrated input vector is validated.

## PostgreSQL separation

One local PostgreSQL server may host both responsibilities, using the existing separate control/catalog databases and credentials/grants. Catalog credentials are consumed through Iceberg; application SQL modifies only its control schema. Never update JDBC catalog internal tables directly, including during recovery. Independent workers cannot mutate canonical catalog/control state. Read-only roles cannot accept generations. [JDBC catalog requirements](https://iceberg.apache.org/docs/latest/jdbc/).

This shared server is an availability dependency, not a distributed transaction coordinator. Backup/restore must cover both logical stores plus referenced objects; restoring one without reconciliation can invalidate receipts and pointers.

## Initial deployment assumptions

**Initial hypotheses:** tiny fixtures, Spark `local[1]`, explicitly low shuffle partitions and one object endpoint/PostgreSQL server. Kafka is not required for M04a. Resource evidence must include host available RAM, process/container RSS, disk allocation and growth, scratch peak, runtime and swap activity; no capacity is promised. The previously reported host has approximately 6.6 GiB RAM; check current headroom rather than treating that total as available.

Use configured disk-backed scratch for substantive intermediates; `/tmp` may be tmpfs. Do not use swap as the processing budget. The user operates Docker/deployments manually; do not change daemon permissions or request privileged setup. Manual setup is described in [operations](operations.md). Later multi-host storage placement, redundancy and executor failure tests remain required by [project requirements](../../docs/project/requirements.md).

## Existing-document clarifications

- Phase 1 landing is local. M04 remote Bronze is implemented and verified for the tested application append-only path; neither local nor remote naming conventions enforce storage immutability.
- M03 stores row delivery offsets locally, but has no explicit durable completed-file barrier interface. M04b supplies that interface.
- Earlier “workers are staging-only” language means independent jobs; owner-managed Spark write executors need data-file write access.
- The older Phase 2 roadmap shorthand omitted explicit durable-Bronze ownership; M04a/b/c makes it explicit without creating another top-level module.
- Typed equality and pinned-runtime/native-operation fixtures have local evidence. Retention durations, full restore/maintenance and measured resource/distributed qualification remain incomplete. Metric/window definitions stay in their linked authorities.
