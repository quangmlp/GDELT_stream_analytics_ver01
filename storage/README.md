# M04 storage foundation

> **Architecture status (2026-12-11).** The accepted B′ target ([ADR-008](../docs/architecture/adr/ADR-008-continuous-slot-incremental-spark.md)) moves Iceberg Silver/Gold to GCS after qualification and retires SeaweedFS after migration. It uses one Silver namespace per domain with locator partitioning and key-scoped canonical updates, and replaces bounded full-recompute Gold with slot-incremental Gold (`m05-v2` / `m05-v3`). The SeaweedFS and bounded-Gold statements below describe the implemented legacy prototype. Target design: [data flow](../docs/architecture/data_flow.md), [window computation](../docs/architecture/window_computation.md).

**Current closure status (2026-11-22):** the local Bronze → canonical Silver → bounded Gold path, durable coverage reconstruction and bounded correction/revision contracts have executed evidence. Original Phase 2 acceptance remains incomplete. Use the [project-level Phase 2 overview](../docs/modules/phase2.md) for the reading map and [verification/addendum](docs/phase2-final-verification.md) for commands, counts and remaining criteria.

**Prototype decision, 2026-11-21:** SeaweedFS is retained. [ADR-002](../docs/architecture/adr/ADR-002-prototype-bronze-append-only.md) defines Bronze as **application-level append-only**, not storage-enforced immutable. Original bytes/checksums, deterministic versions, frozen batches and registration ordering remain required. Strict C06 is historical evidence, not a prototype gate. Follow [prototype setup and acceptance](docs/operations.md#prototype-bronze-append-only) before writing. M04c and then M05 follow practical M04b acceptance; M06 remains excluded. Older candidate/qualification statements below describe the recovered baseline.

**Status: practical prototype M04b storage/handoff and M04c native ingest/retry/rebuild smoke tests PASS; full recovery/restore validation remains; bounded M05 is now implemented with evidence in its runbook.** [Validation](docs/validation.md) records actual results. SeaweedFS is the selected prototype backend; no strict-immutability qualification gate applies. M05 Gold analytics uses the existing Spark/Iceberg stack; M06 now has a locally exercised Structured Streaming implementation; see the [Phase 3 guide](../docs/modules/phase3.md) and [execution evidence](../docs/modules/phase3-verification.md) for verification status and limits.

**Phase 3 integration, 2026-11-22:** the preceding Phase 2 status records do not describe
current M06 implementation. [Processing/M06](../docs/modules/phase3.md) now reuses
`Silver.apply()` for bounded normalized Kafka input, `normalize_parsed()` for shared
typed projection, owner-held internal calls, and explicit streaming source-completion
bindings in Gold. Its [local verification](../docs/modules/phase3-verification.md)
does not relabel original Phase 2 closure or restore qualification.

M04 extends [Phase 1 ingestion](../ingestion/README.md) from local landing ZIPs to verified, registered durable Bronze and canonical Silver. It preserves the accepted [Spark hybrid architecture](../docs/architecture/adr/ADR-001-spark-hybrid-baseline.md): original ZIPs/manifests in ordinary S3; Kafka transport/replay; Spark transformations; Parquet-backed Iceberg tables. Historical ingestion and isolated rebuild read Bronze directly, without Kafka replay.

PostgreSQL has separate catalog and application-control databases/credentials. Iceberg owns individual-table commits and snapshots; application state records progress, owner markers, operation receipts and complete Silver snapshot vectors. There is no PostgreSQL/Iceberg cross-system transaction. Consumers use completed heads, not independently chosen latest-table snapshots. Original sources and existing data contracts are unchanged.

## Structure

```text
storage/
  __init__.py, __main__.py     package and CLI entry
  cli.py                      arguments, dispatch, resource lifetime
  config.py                   environment settings, pins and runtime checks
  control.py                  PostgreSQL progress, receipts and ownership
  coverage.py                 frozen expected slots, dispositions and reconstruction
  repairs.py                  bounded invalidation, dependency revisions and retry
  local.py                    Phase 1 atomic files/serialization/locks
  manifests.py                immutable identities, bytes and artifact hashing
  objects.py                  S3 conditional create, verify and spool
  bronze/
    __init__.py, local.py      existing Phase 1 landing interfaces
    remote.py                 durable promotion, selection and frozen batches
  publication.py              registered-source Kafka handoff
  normalize.py                pure canonical projection and typed equality
  silver.py                   archive execution, canonical writes and rebuild
  gold.py                     bounded metrics, baselines and generation acceptance
  spark.py                    session, SQL metadata bridge and snapshot reads
  acceptance.py               opt-in service fixtures/evidence
  prepare.py                  manual candidate credential-file preparation
  build.py                    local-JAR-only metadata bridge compiler
  jvm/Commit.java             small Iceberg SQL metadata wrapper
  sql/                        bootstrap/control, owner grants, prerequisite migration
  compose.yaml, env.example   user-operated services and safe example settings
  bronze-policy.json          historical strict-policy evidence, not prototype enforcement
  requirements.txt            Python pins; includes root Kafka requirement
  runtime-versions.json       Python/JDK/Scala/Iceberg/JDBC/service pins
  docs/                       design, operations, audit and validation
```

`runtime.py` was merged into `config.py`; no replacement package hierarchy was introduced. Phase 1 still uses `storage.local` and `storage.bronze` exports. Generated caches remain ignored; runtime binaries, datasets and logs belong outside the tracked source files. [Audit and responsibility decisions](docs/refactor-audit.md) explain what was retained and simplified.

## Runtime and one project environment

Runtime pins are read from the existing requirement files and `runtime-versions.json`;
this table summarizes **dated evidence**, not current service availability. Full artifact
provenance/resource/failure qualification remains subject to the original acceptance plan.

| Component | Selected profile | Recorded local evidence |
| --- | --- | --- |
| Python | 3.14.4, existing `.venv` | Offline suite and SQL/S3 clients exercised |
| Spark / Scala | PySpark 4.1.3 / Scala 2.13.17 | Native Silver/Gold commits, snapshots, worker and numerical fixtures |
| JVM | 17.0.21.0.3+1-1-26.04.1-Ubuntu | Pinned existing JDK; native regressions passed with explicit JAVA_HOME |
| Iceberg | 1.12.0, Spark `4.1_2.13`, matching AWS bundle | Native metadata bridge and local S3/JDBC paths exercised |
| PostgreSQL / JDBC | 16.10 / 42.7.8 | Separate control/catalog paths and actual reconnect reconstruction tested |
| Object storage | SeaweedFS 4.53 | Application append-only archive/readback paths tested; no backend immutability claim |

Python 3.14 support is explicit in [Spark 4.1](https://spark.apache.org/releases/spark-release-4.1.0.html); its documented JVM choices are [Java 17/21](https://spark.apache.org/docs/4.1.3/index.html). The project pins Java 17 for reproducibility. [Iceberg's support matrix](https://iceberg.apache.org/multi-engine-support/) includes the selected Spark line. These upstream statements do not prove this project's full stack works.

Reuse the existing environment; no second environment is required:

```bash
source .venv/bin/activate
python --version
python -m storage --help
python -m storage.acceptance --help
python -m storage.build --help
```

Non-Spark CLI commands need their S3/PostgreSQL/Kafka clients, not Java or PySpark. Spark drivers/workers need matching Python and packages; Java is a separate runtime. `config.py` derives Spark/Py4J from `requirements.txt` and reads other pins from JSON. Compose image references are checked against those pins by tests. Transitive Python pins are retained for reproducibility; no dependencies were added or installed by this audit.

## Configure and run

Follow [operations](docs/operations.md) to select the existing JDK 17, prepare missing dependencies manually when ready, configure scoped credentials from `env.example`, and load your existing local settings. Do not overwrite existing configuration. The builder reuses a local matching Iceberg runtime JAR and requires its publisher SHA-256; it never downloads Spark, Java or dependencies.

The **user** starts PostgreSQL and the retained SeaweedFS service manually using the supplied Compose profile, then applies the reviewed SQL setup/grants and verifies prototype access. The historical strict policy is not a required prototype policy; follow the exact existing-state safeguards in the runbook. Kafka is required only for publication integration. The agent does not operate these services. After setup, use the authoritative walkthrough for the operation you need:

- [M04 first run](docs/operations.md#minimal-first-run-walkthrough): promote completed landing registrations, inspect actual version IDs, freeze, ingest and verify pinned Silver.
- [Durable Kafka publication](docs/operations.md#durable-publication): a separate optional branch, not a prerequisite for bounded Silver ingestion.
- [Coverage and bounded repair](docs/phase2-prerequisites.md): reviewed additive setup, frozen expected slots, SQL reconstruction and revision-bound recomputation. Current ingest/Gold paths require these tables even without `--selection-id`.
- [M05 Gold](docs/m05-operations.md): bounded windows/baselines and accepted-generation inspection.
- [Rebuild/recovery](docs/operations.md#rebuild-and-fail-closed-recovery): matching artifacts, isolated candidates and explicit stopped-owner procedures.

Never edit an existing frozen binding to match newer source. Keep historical batches with
their pinned artifact; documentation edits do not change that artifact.

## Tests and evidence

From the activated project environment:

```bash
python -m unittest discover -s tests -v
python -m unittest discover -s tests -p test_storage.py -v
python -m unittest discover -s tests -p test_storage_runtime.py -v
python -m compileall -q ingestion storage tests
```

These run offline fixtures/doubles; live-source, broker and Spark-worker tests are opt-in. Selected C01–C09/B/S/R paths have recorded local execution; full restart/restore, broader faults and maintenance are still unqualified. Historical C06 remains FAIL / INCOMPLETE. [Validation](docs/validation.md) lists exact results and manual commands; [operations](docs/operations.md#validation-commands-and-limitations) explains the acceptance procedures. A skipped test is not a pass.

Design references: [architecture](docs/architecture.md), [data contracts](docs/data-contracts.md), [recovery and consistency](docs/recovery-and-consistency.md), [implementation order](docs/implementation-plan.md). **Approved design baseline** describes required behavior; **initial hypotheses** describe unmeasured layouts/resource settings; incomplete qualification includes representative real historical baselines, full restore/maintenance and broader broker/driver faults. No production readiness or end-to-end exactly-once guarantee is claimed.

## M05 bounded Gold

Read the [M05 runbook](docs/m05-operations.md) for `storage gold` and `storage inspect-gold`: exact bounded A01–A07, pinned Silver inputs, historical baselines and complete-generation publication. Existing infrastructure/configuration is reused; M06 remains excluded.
