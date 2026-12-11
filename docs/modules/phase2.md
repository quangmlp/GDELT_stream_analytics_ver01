# Phase 2 — Storage, canonical history and bounded analytics

Status reviewed 2026-11-22. The implemented local pipeline reads Phase 1 landing
archives, registers verified Bronze, produces canonical Silver and accepts coherent
bounded Gold generations. Durable expected coverage and bounded repair/revision
contracts are implemented and locally verified. **Original Phase 2 acceptance remains
incomplete**; use the [verification report and latest addendum](../../storage/docs/phase2-final-verification.md)
for criterion-level evidence, rather than treating this overview as a new acceptance gate.

## Documentation responsibilities

| Topic | Authoritative document |
| --- | --- |
| Project architecture, component boundaries and data movement | [Architecture baseline](../architecture/recommended_architecture.md), [responsibilities](../architecture/component_responsibilities.md), [data flow](../architecture/data_flow.md) |
| Original M04a/M04b/M04c/M05 requirements and acceptance groups | [Phase 2 implementation plan](../../storage/docs/implementation-plan.md) |
| Module architecture and storage/catalog separation | [Storage architecture](../../storage/docs/architecture.md) |
| Source, batch, canonical and generation identities/formats | [Storage contracts](../../storage/docs/data-contracts.md); [source semantics](../data/preliminary_data_model.md) |
| Metrics, populations, UTC windows and baseline formula | [Analytics catalogue](../project/business_problem.md#mandatory-analytics-catalogue), [window contract](../architecture/window_computation.md) |
| Setup, configuration, Bronze/Silver commands and troubleshooting | [M04 runbook](../../storage/docs/operations.md) |
| Gold computation, persistence and pinned inspection | [M05 runbook](../../storage/docs/m05-operations.md) |
| Expected coverage, SQL reconstruction and bounded repairs | [Prerequisite contracts and runbook](../../storage/docs/phase2-prerequisites.md) |
| Retry, ownership, unknown outcomes, rebuild and restore requirements | [Recovery and consistency](../../storage/docs/recovery-and-consistency.md) |
| Actual executed checks and remaining acceptance gaps | [Final verification/addendum](../../storage/docs/phase2-final-verification.md); [dated validation archive](../../storage/docs/validation.md) |

This page owns the Phase 2 reading map and module relationships. Commands remain in
the runbooks; formulas, recovery protocols and test results are not duplicated here.

[Phase 3](phase3.md) now integrates the bounded M04/M05 paths with Kafka streaming,
consumer completion and automatic local scheduling/recovery. Its separate
[verification](phase3-verification.md) does not change these historical Phase 2 results
or reopen deferred acceptance work.

## Modules and handoffs

| Module | Inputs → implemented outputs | Boundary |
| --- | --- | --- |
| M04a — compatibility/catalog | Pinned Python/Spark/Java/Iceberg/JDBC and S3 configuration → tested object/table paths and native commit metadata | Existing local services; full resource/failure/restore qualification is incomplete |
| M04b — durable Bronze/handoff | Completed Phase 1 ZIP + registration → verified archive/source manifest and SQL registration; selected versions → frozen batch; optional registered-source publication → SQL cursor/producer barriers | Registration follows remote verification. Publication is separate from Silver ingestion |
| M04c — canonical Silver | READY frozen batch + matching application artifact → observations, quarantine and canonical events/mentions/gkg; operation receipts → completed snapshot-vector head | Native Iceberg per-table commits; global identity/conflicts and accepted multi-table view are application responsibilities |
| M05 — bounded Gold/baselines | Pinned Silver head + explicit ends/as-of clock → windows, baselines, bursts, generation manifest and accepted Gold head | Strict analytics use VALID facts; readers pin one complete generation |
| Coverage and bounded repair | Frozen expected slots + verified source/publication bindings → reconstructible dispositions; Silver/coverage changes → durable repair revision → new accepted Gold generation | Conservative whole published-range recomputation, including 28-day training dependencies; no automatic scheduling |

### Phase 1 relationship

[Phase 1](ingestion.md) owns discovery, HTTP download, ZIP validation, pure parsers and
its local publication/replay interfaces. `storage promote --root .local-data` imports
completed landing registrations; it does not download sources. Existing source and row
identities are reused. Standalone Phase 1 local checkpoints are not SQL-authoritative
M04 publication evidence.

For coverage-aware execution, freeze an expected selection before local files can be
lost, import/reconcile verified sources, then freeze its registered versions and artifact.
A missing file is not an empty source. Legacy explicit-version batches remain usable
with their matching artifact, but do not acquire a durable expected-range claim
retroactively. Follow the [coverage procedure](../../storage/docs/phase2-prerequisites.md#durable-expected-coverage-before-acquisition).

### Persistence and consistency boundaries

- SeaweedFS stores original ZIPs/manifests and curated Iceberg files. Under accepted
  [ADR-002](../architecture/adr/ADR-002-prototype-bronze-append-only.md), Bronze follows
  **application-level append-only** conventions, not storage-enforced immutability.
- One PostgreSQL server hosts separate control and Iceberg catalog databases/credentials.
  Application control owns registrations, selections, coverage, publication progress,
  receipts, owners, repairs and accepted heads. Iceberg APIs own catalog internals.
- Kafka is optional for the direct bounded Bronze → Silver path. Durable `storage publish`
  records producer acknowledgements/barriers; these do not prove downstream completion.
- Gold acceptance checks pinned input/revision bindings and the previous pointer in SQL
  after verifying native table writes and the manifest. No cross-system or multi-table
  Iceberg transaction is claimed. Unknown outcomes retain evidence for reconciliation.

## Verification status and operational limits

The latest report records 121 passing offline tests (21 opt-in skips), actual PostgreSQL
reconnect reconstruction, native corrected/clean Iceberg parity and an approved S3/JDBC
test-namespace Gold run. These are recorded prior executions, not tests rerun by this
documentation review; they do not establish current service availability.

Remaining limits are explicit:

- Real-source Gold output is readable, but its strict historical baseline support was
  zero. Nonzero synthetic baseline/correction fixtures do not qualify representative
  complete real training history.
- Full control/catalog/object restore, broader broker/driver faults and protected
  maintenance remain unqualified. Retain referenced snapshots, manifests and repair
  evidence; do not enable expiry or generic object lifecycle deletion.
- Direct credential-holder overwrite/deletion is outside prototype append-only protection.
  Historical strict C06 remains FAIL / INCOMPLETE; it is not relabeled as passed.
- Local fixture success does not establish distributed performance, production durability
  or full original Phase 2 closure. This page adds no requirements or later-phase plan.
