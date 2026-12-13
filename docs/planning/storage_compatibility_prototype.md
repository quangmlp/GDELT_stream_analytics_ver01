# Storage integration validation

**Current prototype/evidence:** [ADR-002](../architecture/adr/ADR-002-prototype-bronze-append-only.md) selects SeaweedFS with application append-only Bronze. The [fresh Phase 2 verification](../../storage/docs/phase2-final-verification.md) supersedes earlier candidate/blocked-service status below; original case definitions remain requirements, with strict C06 explicitly outside the prototype gate.

Status: compatibility case definitions retained; selected local paths have executed evidence in the [verification/addendum](../../storage/docs/phase2-final-verification.md). Full qualification remains incomplete. Candidate A is accepted under [ADR-001](../architecture/adr/ADR-001-spark-hybrid-baseline.md). The former requirement to validate a wholly untested combination describes the earlier baseline, not current implementation status.

The approved Phase 2 [M04a plan and C01–C09 matrix](../../storage/docs/implementation-plan.md#m04a--storage-compatibility-and-catalog-foundation) now own the detailed prototype scope and evidence requirements. SeaweedFS ordinary S3 is the selected coursework prototype backend, not a qualified production dependency. C01–C05 below retain the original case lineage; isolated metadata/permission/uncertainty fixtures now belong to M04a, while full acquisition and canonical recovery implementation stays in M04b/M04c. The subsequent full M04 task authorizes M04a/b/c application implementation; [service evidence](../../storage/docs/phase2-final-verification.md) records passing local paths separately from still-blocked full recovery and fault qualification.

## Scope and version manifest

When implementing storage, test the actual Spark/Scala/JDK/Python, Iceberg runtime/extensions, PostgreSQL/JDBC driver and selected S3-compatible endpoint together. Record resolved versions/image digests, configuration and exact commands. No version combination or storage endpoint is verified by this document. Select only dependencies needed by that integration; do not install the entire stack for parser tests.

Use the existing [JDBC catalog](https://iceberg.apache.org/docs/latest/jdbc/), [Iceberg commit](https://iceberg.apache.org/docs/latest/reliability/) and [object FileIO](https://iceberg.apache.org/docs/latest/aws/) documentation during implementation. Table I/O and Spark checkpoint I/O may use different connectors; test each actual path when its consumer is built.

## Hardware and infrastructure information to confirm

The user reports approximately 6.6 GiB RAM/7.6 GiB swap. Check actual available RAM, CPU/quotas, free disk/scratch and installed runtimes as needed for each module. The execution host may differ from the user's machine. Before a Spark/storage session, confirm endpoint/database permissions and cap resources; do not rely on swap. Final multi-host capacity, network, persistent volumes and funding remain unconfirmed and are addressed with distributed deployment.

## Initial storage integration prototype

Use tiny normalized fixtures, one local Spark process, one PostgreSQL JDBC catalog and one object endpoint, without Kafka/ClickHouse/Grafana. This validates a storage combination, not a production coordinator or distributed durability.

| Case | Operation | Expected evidence |
| --- | --- | --- |
| C01: load/catalog | Start clean process, create/reopen a JDBC-catalog table | Correct dependency classes/configuration, persisted table references and recorded versions |
| C02: object integrity | Small/multipart upload, read, interrupted upload and endpoint restart | Completed byte hashes match; incomplete upload is not registered as completed |
| C03: table operations | Append keys {1,2}, repeat deduplicated MERGE, update 2, insert 3, delete 1 | Duplicate replay retains two initial facts; final keys/values are exactly {2,3}; failures are surfaced |
| C04: snapshots/schema | Read old/current snapshots and add an optional field | Old {1,2} snapshot remains readable; current {2,3} values, UTC/string/nested/null semantics match independent fixtures |
| C05: persistence/restore | Restart components and restore disposable catalog metadata against retained objects | Same committed references/data reopen without manually reconstructing pointers |

Retain commands, configuration, expected/actual values, hashes, snapshot IDs and resource observations. Report failures and unrun cases; a successful fixture cycle establishes only the tested combination. A local-filesystem substitute does not demonstrate the selected object endpoint. Iterate incompatible dependencies/settings during storage implementation before relying on them.

## Later module validation

The earlier P01–P09 prototype inventory is consolidated here. C01–C05 cover its basic dependency, object, table, snapshot and persistence cases. Preserve the remaining technical work with its consumer:

- M04/M06: interrupted or unknown table commits, intent/receipt reconciliation, staging-only permissions, competing window owners and stale-token rejection. Follow the [data-flow protocol](../architecture/data_flow.md#12-legacy-frozen-epoch-path-migration-and-experiments-only); a PostgreSQL lease does not itself fence an Iceberg writer.
- M06: actual Kafka offsets and remote checkpoint restart/loss. A rate/local-file source alone cannot prove Kafka recovery.
- M04 maintenance: compaction/expiry must protect active readers, snapshots and repair plans.
- M07: partial serving export, activation retry/order and disappearing dimensions, using the [recovery experiments](experiment_plan.md#experiment-4--fault-tolerance-and-recovery).
- Distributed integration: multiple executors/hosts, storage placement and node interruption against the chosen replication policy.

These are tests of implemented behavior, not another architecture approval/exit checklist. No exactly-once, throughput or failover claim follows from this plan or from the accepted architecture.
