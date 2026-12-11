# Phase 2 implementation plan

**Prerequisite implementation, 2026-11-22:** [Durable coverage and bounded repair](phase2-prerequisites.md) implements expected-slot reconstruction and conservative bounded correction/revision contracts. See the dated [verification addendum](phase2-final-verification.md#prerequisite-implementation-addendum--2026-11-22) for actual SQL/native evidence and remaining qualification gaps. Original acceptance groups below are preserved; this does not authorize M06 or establish full Phase 2 closure.

**M05 continuation, 2026-11-21:** The owner subsequently authorized the minimum runnable bounded M05 path. Its implementation, exact commands, executed Gold generation and remaining original acceptance gaps are recorded in the [M05 runbook](m05-operations.md). Earlier statements excluding M05 describe the original M04-only authorization; M06 remains excluded. The original M05 acceptance criteria below are preserved.

**Owner-approved prototype amendment, 2026-11-21:** [ADR-002](../../docs/architecture/adr/ADR-002-prototype-bronze-append-only.md) retains SeaweedFS and substitutes practical application append-only acceptance for strict storage immutability. C06's historical failure is not rewritten or used to block this prototype. Current Bronze acceptance is `tests/test_bronze_append_only.py`: verified new writes, matching retries without PUT, conflict rejection, registration ordering, uncertain outcomes and downstream reads. After these pass, continue M04c and then the specified M05 work; M06 remains excluded. This supersedes older authorization/strict-immutability gates below without waiving analytical, identity or recovery requirements.

**Original authorization scope (historical): M04 implementation authorized; validation tracked separately.** The owner's “M04 — Storage Foundation: Full Implementation” instruction authorizes M04a/b/c, including code, fixtures and manual infrastructure instructions. M05 was subsequently authorized as noted above; M06 remains excluded. [Architecture](architecture.md), [contracts](data-contracts.md) and [recovery](recovery-and-consistency.md) specify the required behavior. Runtime acceptance is recorded in [validation](validation.md), not inferred from implementation.

## Current implementation work plan

The original sequence below is retained as requirement history, not a claim that these modules are still absent. Current implementations and remaining evidence gaps are indexed in the [Phase 2 overview](../../docs/modules/phase2.md) and [verification/addendum](phase2-final-verification.md). Candidate-adoption wording in the original M04a objective is superseded by ADR-002; original test definitions remain unchanged.

1. Reuse Phase 1 `Source`, checksum/ZIP validation, pure row parsers, transport envelopes and rate limiter. Preserve the existing local-only CLI and explicitly distinguish it from the M04 durable publication entry point.
2. Add pinned configuration, ordinary S3 and PostgreSQL application adapters, schema/grants and manual infrastructure setup. Keep the JDBC catalog separate from application tables. Validate optional dependencies lazily so offline tests remain usable.
3. Implement immutable manifests, verified Bronze promotion, persistent source states, fixed batch selection and SQL-backed producer handoff. Test interruption and empty/malformed input without services using deterministic boundary doubles.
4. Implement Spark/Iceberg canonical source observations, globally resolved fact tables, provenance/quarantine, operation snapshot metadata, fail-closed ownership, historical ingestion and isolated rebuild from remote Bronze.
5. Add service-dependent acceptance tests, operational inspection/reconciliation commands and evidence reporting. Run all feasible local application tests and compilation. Leave infrastructure-operated cases explicitly NOT RUN/BLOCKED until the user supplies running services.

Compatibility risks: reuse the existing project `.venv`; Python package pins are defined in `storage/requirements.txt`, other runtime pins in `runtime-versions.json`, and `config.py` loads both without downloads. The storage profile targets Python 3.14.4 with Spark 4.1.3/Scala 2.13.17 and Iceberg 1.12.0; Java/Scala/Iceberg artifacts must match; SQL commit metadata needs actual JVM-path testing; S3 conditional-create and credential boundaries must pass against SeaweedFS before adoption. No architecture replacement is authorized or assumed if those tests fail.

## Sequence and evidence rules

Implement **M04a → M04b → M04c → M05**, one scoped module at a time. Each requires independent tests before integration, evidence review and current documentation. M04a's disposable fixtures must not become an implicit implementation of M04b/M04c. M06 continuous consumption, consumer processing barriers and checkpoint recovery are deferred/future work and need separate validation/authorization.

For every completed case retain code revision, exact invocation, UTC times, pinned artifacts/configuration without secrets, fixture manifests/hashes, independent expected versus actual results, operation/attempt IDs, relevant offsets/table UUIDs/snapshots, raw measurements and failure timeline. Mark failed/skipped cases explicitly. A command exit code alone is insufficient correctness evidence. Large artifacts stay outside Git with versioned retrieval manifests.

## M04a — Storage compatibility and catalog foundation

**Objective:** establish whether the preferred SeaweedFS ordinary-S3 candidate, PostgreSQL JDBC catalog and selected Spark/Iceberg runtime work together within the local budget. SeaweedFS is not adopted by this plan or by a passing unrelated S3 client test.

**Inputs/dependencies:** tiny synthetic normalized fixtures with independent expected values; approved design contracts; current host capacity; user-operated object endpoint and PostgreSQL. Kafka is not required. Retain the existing [C01–C05 prototype lineage](../../docs/planning/storage_compatibility_prototype.md).

**Scope/responsibilities:** select/pin a candidate matrix; use supported JDBC catalog and Iceberg S3FileIO; isolate application/control and catalog credentials; exercise actual write/read/metadata/restore paths in disposable namespaces. Validate an archive-access fixture separately from Iceberg table I/O. Do not implement acquisition orchestration, production publication progress, canonical business policy or a custom transaction system.

**Outputs/deliverables:** reproducible version/configuration manifest, fixture definitions/results, supported-operation/permission matrix, restoration evidence and resource report. Candidate setup/configuration is now supplied with [manual operations](operations.md); no user-managed services have been operated by the coding agent.

### Artifact and resource manifest

Exact versions are **pending validation**, not placeholders to resolve as “latest” during reproduction. Record:

| Category | Required evidence |
| --- | --- |
| Runtime | OS/architecture, Spark patch version, Scala binary version, JDK/Python versions and actual resolved classpath |
| Iceberg | Runtime artifact matching Spark/Scala, Iceberg version/extensions, chosen table format version, AWS bundle/FileIO dependencies |
| Catalog | PostgreSQL version, JDBC driver artifact/checksum, isolation/configuration, separate database/schema grants |
| Object endpoint | SeaweedFS release/source revision, image digest or binary checksum/build provenance; license/notice and distribution source; ordinary S3 settings and persistence paths |
| Host/configuration | Current RAM/available headroom, CPU, free disk, filesystem type, disk-backed scratch, process/container limits, Spark master and shuffle settings |
| Measurements | Idle/peak RSS per component, total host headroom, swap activity, allocated/used storage, scratch peak, object/file counts and elapsed duration per case |

Use Spark `local[1]`, tiny fixtures and an explicitly low shuffle count initially. Agree a numerical RAM/disk budget from current headroom before running; record both budget and observed peaks. Stop/reduce fixture size if the budget is exceeded. `/tmp` may be tmpfs; use configured disk-backed scratch for substantial intermediates. Kafka/serving/monitoring stacks need not run. The user operates Docker manually; do not change daemon permissions, require elevated privileges or run deployment commands autonomously.

### Compatibility prototype matrix

| Case | Operation | Required observable evidence |
| --- | --- | --- |
| C01 — load/catalog | Create/reopen a JDBC-catalog table in a fresh Spark process | Classes resolve, table UUID/location persists, catalog/control grants are separate, runtime artifacts are recorded |
| C02 — object integrity | Small/multipart PUT, HEAD/GET/range/list/delete; interrupt/abort multipart; endpoint restart | Byte hashes/ranges match; incomplete parts are not completed objects; ordinary S3 operation inventory and persistence behavior recorded |
| C03 — table operations | Append keys `{1,2}`; deduplicated MERGE same input; update 2/insert 3; delete 1 | Initial logical count remains two on retry; final keys/values equal independent `{2,3}` fixture; no custom metadata manipulation |
| C04 — snapshots/schema | Read old/current snapshots; add optional column; round-trip UTC/string/nested/null data | Old `{1,2}` remains readable; new `{2,3}` and schema/null meanings match fixtures |
| C05 — restart/restore | Restart components; restore quiesced disposable catalog/control plus retained object state | Same table UUIDs/committed references reopen via catalog APIs; deliberate mismatches are detected |
| C06 — authorization | Attempt canonical writes with independent staging credentials; write with owner-managed job | Worker catalog/data/control writes denied; staging permitted; owner job/executor data writes succeed; readers cannot mutate |
| C07 — commit metadata | Actual MERGE, delete and append/write paths with operation/table-step/input metadata; repeat no-op | Corresponding snapshot metadata is retrievable in chosen runtime/Python-JVM path; no-op handling is explicit; later property update is not accepted as equivalent |
| C08 — isolated uncertainty | Fault after a fixture commit but before receipt; interrupt acknowledgement; resume after old attempt stopped | Recover snapshot identity or explicit no-op; no blind append; unresolved outcome blocks dependent acceptance; this is a fixture demonstration, not M04c orchestration |
| C09 — resource and archive access | Read a small ZIP member through the intended raw-object path with source-row provenance; measure all cases | Correct bytes/member/row numbering; allocated storage and RSS/scratch peaks fit the declared budget; Iceberg success is not substituted for archive-path evidence |

**Acceptance:** C01–C09 pass on the actual endpoint/runtime with expected/actual evidence and declared limits. Required unsupported operations/metadata/permissions fail the candidate or trigger an explicit supported-path review. No automatic backend switch, distributed-readiness claim or throughput claim follows. Record the tested artifact and adoption recommendation separately; production dependency adoption remains an explicit review decision.

**Risks/questions:** exact pins, dependency conflicts, S3 operation/authorization gaps, hidden storage allocation, runtime metadata support and local headroom. Verify supported APIs against official [Spark catalog/write options](https://iceberg.apache.org/docs/latest/spark-configuration/), [JDBC](https://iceberg.apache.org/docs/latest/jdbc/) and [object FileIO](https://iceberg.apache.org/docs/latest/aws/) documentation for the pinned version.

## M04b — Durable Bronze and ingestion handoff

**Objective:** establish remotely verifiable source evidence and publication progress that survives loss of local ingestion directories.

**Inputs/dependencies:** M04a evidence and reviewed endpoint choice; Phase 1 ZIPs/registrations/discovery snapshots/parsers/publisher; source/parsing manifest contracts; PostgreSQL application schema and scoped credentials. A user-operated Kafka broker is required for publication integration tests, not for archive-only tests.

**Scope/responsibilities:** implement the two state machines, content-addressed uploads/verification, immutable manifests, source coverage/conflicts, durable-before-publish gate, SQL cursor/barrier transactions, empty-file completion and local-state reconstruction. Freeze parser/output/destination identities. Preserve at-least-once semantics and replay isolation. No consumer checkpoint guarantee is in scope.

**Outputs/deliverables:** registered durable Bronze versions and parsing batches; acquisition/publication attempts and receipts; explicit completed-file barrier interface; migration/recovery runbook and audit queries; telemetry for bytes, slots/gaps, failures, upload verification, acknowledgement counts and unresolved work.

**Phase 1 modifications required later:** add remote promotion/object references; gate publication; move authoritative progress to application PostgreSQL; add explicit barrier/incarnation completion. Reuse source IDs, HTTP/ZIP validation, parsers, stable envelopes and rate control. Local filesystem locks/atomic rename are not distributed substitutes. Verify legacy registrations and local publication evidence before import; preserve existing IDs/raw bytes and version any actual incompatible envelope/schema change.

| Required test group | Acceptance evidence |
| --- | --- |
| Archive repeat/corruption/conflict | Same version uploads/registers once logically; changed content retains another version and blocks unresolved selection; remote hashes match |
| Acquisition boundary faults | Crash at every state transition and before/after manifest/SQL registration recovers without registering partial/unverified bytes |
| Gaps and empty inputs | Missing/404/invalid remain distinct; valid empty has explicit completion; all-rejected input retains degraded quality |
| Publication ordering/failure | Out-of-order callbacks, partial failures and unresolved sends cannot finalize a barrier; all accepted rows and prior attempts are accounted before completion |
| Acknowledgement/SQL gap | Crash after Kafka delivery but before SQL may duplicate; durable cursor never skips unproven rows; retries retain stable IDs |
| Local and database state loss | Delete only disposable test-local directories; restore progress from SQL/S3; simulated old backup causes conservative replay, never guessed barriers |
| Broker lifecycle | Retention, topic recreation, partition inventory changes and destination epoch changes invalidate incompatible progress; restart with preserved log is distinguished |
| Integrated fixture | Source-version → remote registration → parse → Kafka consumer inspection reconciles total/accepted/rejected and delivery attempts; consumption inspection is not M06 processing proof |

**Acceptance:** all groups pass with source/version/manifest IDs, attempt dispositions and exclusive barrier vectors; no source publishes before durable registration; progress survives disposable local loss. Completion is demonstrably producer publication completion only. Existing real-source parsing rejection evidence is preserved, not hidden by the storage migration.

**Risks/questions:** publication-state write volume, parser-output determinism, source changes during recovery, topic-ID API availability and safe quiescence of old producer attempts. Resolve physical SQL schemas and serializer fixtures before consumers are implemented; measure checkpoint batching without weakening proof.

## M04c — Canonical Silver and rebuild/recovery

**Objective:** derive reproducible canonical facts from fixed Bronze selections or normalized batches, with global identity, explicit disputes and recoverable table commits.

**Inputs/dependencies:** M04a supported table/metadata/permission paths; M04b durable source/parsing manifests and quality evidence; complete versioned field mappings required by analytical consumers; independent correctness fixtures.

**Scope/responsibilities:** bounded Spark archive reads/staging, explicit typed schemas, canonical equality/provenance, deterministic global MERGE, disputes/retractions/quarantine, canonical owner permissions, operation/table-step metadata, no-op/unknown reconciliation, complete snapshot vectors, dirty-key evidence and isolated rebuild. Use supported Iceberg compaction/evolution/retention; do not add a second transaction engine or external key index by default.

**Outputs/deliverables:** Silver fact/provenance/quality tables; schema/mapping fixtures; operation intents and per-table receipts; coherent Silver input vectors and invalidations; rebuild/restore/maintenance runbooks; file/shuffle/rewrite/commit-queue measurements. Independent staging jobs remain unable to publish canonical state.

| Required test group | Acceptance evidence |
| --- | --- |
| Identity and retries | Same inputs within/across batches yield identical logical facts and provenance; fixture contains duplicates across date partitions |
| Conflict/retraction | Equal cross-feed values collapse; unequal event/GKG payloads remain disputed; later conflict retracts prior eligibility and invalidates old/new contributions |
| Schema/quality | Required fields, UTC/date/null/code semantics, geography/country mapping and nested labels match independent fixtures; raw rejects remain recoverable |
| Table-step recovery | Crash before/after commits/receipts, timeout, no-op and partly committed multi-table operations reconcile via actual metadata; unknown work blocks dependent acceptance |
| Ownership/permissions | Independent writes denied; managed executors can write owner data; no takeover while old driver/tasks can still commit |
| Rebuild and restore | Isolated rebuild matches the fixed-input reference; approved cutover pins a complete vector; restored catalog/control mismatch is detected |
| Maintenance protection | Compaction preserves logical results; expiry/cleanup cannot delete accepted, repair, rebuild or unknown-commit evidence; old protected snapshots remain readable |

**Acceptance:** all groups pass; counts reconcile accepted/duplicate/disputed/quarantined outcomes; no retry inflation or date-limited deduplication; receipt recovery and rebuild parity are observed. Report exact fixtures/configuration and limitations. Measurements inform layout tuning; they do not establish distributed execution.

**Risks/questions:** actual source conflict rates, complete typed equality, global lookup costs, timestamp-changing updates, logical-hash encoding, metadata evidence retention and resource-heavy MERGE. Approve any changed identity/correction policy with migration evidence rather than last-arrival selection.

## M05 — Bounded Gold analytics and baselines

**Objective:** produce the exact historical analytical reference and coherent versioned Gold outputs that later continuous processing can reuse.

**Inputs/dependencies:** M04c complete Silver snapshot vector and change evidence; source/quality revisions; explicit window endpoints/clock; pinned policies and historical baseline cutoff. [Metric catalogue](../../docs/project/business_problem.md#mandatory-analytics-catalogue) owns required outputs; [window computation](../../docs/architecture/window_computation.md) owns endpoint semantics. Do not redefine formulas in another document.

**Scope/responsibilities:** implement A01–A07 country/category/attention/geography/rolling/burst outputs, exact distinct-document/pair semantics, denominators, complete-generation validation/acceptance/reads, baseline versioning and bounded late repair/dependency propagation. Preserve `[T-W,T)` with 15m steps for W=15m/1h/24h. Do not sum distinct-count scalars across cells. Online scheduling and consumer checkpoint coupling remain future M06.

**Outputs/deliverables:** Gold window/baseline/score tables and immutable generation manifests; accepted-pointer reader contract; independent arithmetic fixtures; bounded repair/reference interface; generation/coverage/repair/file-cost telemetry and restore/retention instructions.

| Required test group | Acceptance evidence |
| --- | --- |
| Numerical reference | Existing hand-calculated fixture and extended independent fixtures match counts/shares/HHI/scores within predefined float tolerances |
| Boundary/distinct/population | UTC boundaries, repeated documents/pairs, cross-feed overlap and missing labels yield correct full-window counts; no join multiplication |
| Coverage and baselines | Missing differs from zero; degraded/insufficient-support outputs labeled; N=0 unavailable; historical cutoff and as-of availability prevent leakage |
| Multi-table publication | Failure after any table/manifest step leaves old generation selected; acceptance requires every output; reader pins one manifest/snapshot vector |
| Retry/stale/empty output | Lost acceptance acknowledgement resolves by ID; stale revisions rejected; retries do not duplicate rows; disappearing dimensions and all-empty releases replace completely |
| Late correction | Changed facts/coverage invalidate old/new window contributions, training dependencies and scores; repaired new versions match clean bounded recomputation |
| Protection/restore | Active readers, accepted baseline/input vectors and pending repair remain readable through tested maintenance and restore |

**Acceptance:** all required metric/window endpoints match the bounded reference; every accepted generation includes the full required table inventory and provenance; partial/stale candidates cannot be read through the accepted-reader contract. Baselines/scores preserve original as-of versions and corrected versions separately. No measured alert quality or low-latency claim is implied.

**Risks/questions:** exact-distinct/shuffle costs, repeated 24h reads, baseline dependency growth, deterministic logical hashes and physical output layout. Thresholds/hot horizon/file sizes remain hypotheses until measured. Seven-day workload profiling does not supply a complete 28-day analytical baseline.

## Exit and deferred work

Phase 2 is complete only with a pinned durable Bronze selection reproducibly rebuilding canonical Silver and complete Gold generations, required failure evidence, documented limitations and protected recovery metadata. Record failures/unrun cases rather than claiming success from architecture approval.

M06 continuous processing/checkpoint recovery, serving/dashboard implementation, actual multi-node deployment and scale/fault experiments remain separate authorized phases. The original M04-only task excluded M05; the subsequent owner authorization enabled the minimum bounded M05 now implemented. M06 remains excluded. See the [final verification](phase2-final-verification.md) for the uncompleted original exit criteria. See [operations](operations.md) and [current evidence](validation.md) before claiming module completion.
