# Global News Event Stream Analytics with GDELT

Candidate A is the accepted Spark hybrid architecture under [ADR-001](docs/architecture/adr/ADR-001-spark-hybrid-baseline.md). Phase 0 is complete. Phase 1 implements local ingestion, Kafka publication and historical replay. Phase 2 implements verified remote Bronze, canonical Spark/Iceberg Silver, bounded Gold, durable coverage reconstruction and bounded corrections. Full Phase 2 acceptance remains incomplete; local evidence is distinct from distributed or production qualification.

For the original local prototype, [ADR-002](docs/architecture/adr/ADR-002-prototype-bronze-append-only.md) retained SeaweedFS with an application append-only Bronze convention. It is now superseded for new deployments by GCS Bronze ([ADR-005](docs/architecture/adr/ADR-005-bronze-on-gcs.md)). Under ADR-008, SeaweedFS is retired after GCS Iceberg qualification. "Immutable Bronze" is not a storage-enforced guarantee. Historical C06 failures are preserved and do not block prototype M04b/M04c/M05 progress.

M04 has [application workflows and manual setup](storage/docs/operations.md) for Bronze and canonical Silver. Practical Bronze handoff and native Silver ingest/retry/rebuild tests have [passed on existing services](storage/docs/validation.md); full recovery/restore acceptance remains incomplete. The [final Phase 2 verification and 2026-11-22 addendum](storage/docs/phase2-final-verification.md) record tested coverage/correction contracts and the remaining historical-baseline, restore, maintenance and broader fault-qualification gaps. Bounded [Gold/M05](storage/docs/m05-operations.md) is implemented. [Phase 3/M06](docs/modules/phase3.md) adds Structured Streaming in `processing/`, shared normalization/Silver application, consumer completion, bounded analytics, timer/repair and checkpoint recovery. Its [verification report](docs/modules/phase3-verification.md) distinguishes passed local gates from remaining checks; this is not a distributed-readiness claim.

[Phase 4/M07–M08](docs/modules/phase4.md) adds accepted-Gold ClickHouse publication and a provisioned Grafana dashboard under `serving/`. Its [runbook](docs/operations/phase4.md) and [verification record](docs/modules/phase4-verification.md) distinguish implementation from actual local acceptance.

The deployed pipeline runs on GKE with the legacy frozen-epoch model and M09 operational telemetry.

**Target architecture.** The accepted target is **B′, continuous slot-incremental Spark** ([ADR-008](docs/architecture/adr/ADR-008-continuous-slot-incremental-spark.md), 2026-12-11):
- GDELT → Bronze (GCS) → Kafka → one long-running Spark Structured Streaming application → Iceberg Silver/Gold (GCS) → ClickHouse → Grafana;
- historical backfill runs as Spark batch from Bronze.

It is partially implemented, locally only: the M1 analytical core (partially qualified) and the M6 historical bootstrap (qualified on synthetic data and one real 8-slot sample) run on a laptop ([status](docs/README.md#current-status)). No B′ component is deployed, and the 120 s p95 latency objective is not yet demonstrated. For running, troubleshooting, performance work and the dated current status, start at the [documentation index](docs/README.md).

## Phase 1 ingestion

The canonical component documentation lives alongside its implementation:

- [Ingestion overview](ingestion/README.md): scope, workflows and code organization.
- [Technical design](ingestion/DESIGN.md): interfaces, data contracts and delivery semantics.
- [Operations](ingestion/OPERATIONS.md): prerequisites, local Kafka, commands, tests and troubleshooting.

Run from the repository root using `python3 -m ingestion`; prepare the environment using the operational guide. Historical download, incremental publication and historical replay are separate operations. Local fixture/Kafka tests do not establish distributed readiness or scalability.

## Authoritative documentation

| Topic | Document |
| --- | --- |
| Project context and current state | [Project context](docs/project/project_context.md) |
| Mandatory coursework scope | [Requirements](docs/project/requirements.md) |
| Accepted architecture decisions | [ADR index](docs/architecture/adr/README.md). Target: [ADR-008 (B′)](docs/architecture/adr/ADR-008-continuous-slot-incremental-spark.md); engine baseline: [ADR-001](docs/architecture/adr/ADR-001-spark-hybrid-baseline.md) |
| Target architecture (B′) | [Architecture baseline](docs/architecture/recommended_architecture.md) |
| Data flow, slot ledger, handoff, recovery | [Data flow](docs/architecture/data_flow.md) |
| Module boundaries | [Component responsibilities](docs/architecture/component_responsibilities.md) |
| Record/file identities, timestamps and validation | [Working data contracts](docs/data/preliminary_data_model.md) |
| Metric definitions and baseline formula | [Analytics specification](docs/project/business_problem.md) |
| Exact slot-incremental Gold, `m05-v3` | [Window computation](docs/architecture/window_computation.md) |
| Window-scoped quality `m05-v2` | [ADR-007 §7](docs/architecture/adr/ADR-007-window-scoped-quality.md#7-accepted-policy-m05-v2-2026-12-11-normative) |
| B′ migration plan | [Roadmap](docs/planning/development_roadmap.md#b-migration-plan) |
| Existing source evidence | [Dataset analysis](docs/data/gdelt_dataset_analysis.md) |
| Current work sequence and first module | [Development roadmap](docs/planning/development_roadmap.md) |
| Later workload investigation | [Profiling procedure](docs/planning/gdelt_workload_profiling.md) |
| Storage integration validation | [Compatibility prototype](docs/planning/storage_compatibility_prototype.md) |
| Phase 2 scope, module relationships and documentation map | [Phase 2 overview](docs/modules/phase2.md) |
| Storage implementation and detailed runbooks | [Storage module](storage/README.md) |
| Phase 2 executed evidence and outstanding acceptance | [Final verification and addendum](storage/docs/phase2-final-verification.md) |
| Phase 3 implementation and execution | [Processing guide](docs/modules/phase3.md), [runbook](docs/operations/phase3.md), [verification](docs/modules/phase3-verification.md) |
| Quantitative experiments and recovery evaluation | [Experiment plan](docs/planning/experiment_plan.md) |

[Candidates](docs/architecture/architecture_candidates.md) and [comparison](docs/architecture/architecture_comparison.md) preserve Phase 0 decision history and diagrams. The old [Phase 0 completion plan](docs/planning/phase0_completion_plan.md) is superseded and imposes no entry requirements. Significant architecture changes use ADRs; routine implementation choices and contract clarifications belong with the relevant module, tests and existing specifications.
