# Requirements and acceptance evidence

Status: coursework constraints preserved from the user brief; acceptance details below are proposals.

| ID | Mandatory requirement | Evidence required before final completion |
| --- | --- | --- |
| R01 | Kubernetes or cloud deployment with actual distributed processing and storage | Reproducible manifests/configuration, node placement, multiple compute workers, storage distribution/replication evidence; Compose alone fails |
| R02 | Automated historical retrieval | Fixed date-range manifest, checksums, retry and missing-file report, rerun producing the same selected inputs |
| R03 | Automated incremental retrieval | Polling plus gap reconciliation, durable progress ledger, restart test, upstream-to-serving freshness |
| R04 | Kafka or equivalent distributed messaging | Partitioned replicated log, producer/consumer configuration, offsets and lag measurements |
| R05 | Bronze/Silver/Gold storage | Immutable raw bytes and provenance; typed validated facts/quarantine; versioned aggregate outputs |
| R06 | Historical analytical workloads and streaming updates | Bounded history query and ongoing incremental updates, including a documented overlap/correction policy |
| R07 | Distributed batch processing | Historical normalization, aggregates and baselines executed across workers |
| R08 | Distributed stream processing | Ongoing event-time analytics executed across workers, with checkpoint state and replay evidence |
| R09 | Multiple event-time windows and late data | 15-minute, 1-hour and 24-hour rolling views, explicit timestamp/watermark definitions, on-time/late/beyond-horizon fixtures |
| R10 | Historical baselines and burst detection | Ranked topics relative to earlier behavior, baseline version/support, zero/missing distinction and no future-data leakage |
| R11 | Event counts by country and time | Distinct-event counts by action country, missing-country bucket and explicit time basis |
| R12 | Event-category distribution | CAMEO root/base/action grouping with code strings preserved |
| R13 | Emerging themes and entities | Distinct-document theme/person/organization trends and burst rankings using GKG |
| R14 | Media-attention trends | Event-document attention through Mentions plus source/document topic trends |
| R15 | Geographic concentration | Country shares/concentration and coordinate visualization with missing-data coverage |
| R16 | Historical storage, near-real-time serving and dashboard | History retained in durable storage, interactive views, freshness/completeness labels and drill-down |
| R17 | Pipeline monitoring | Ingestion gaps, errors, lag, rates, latency, resources, checkpoints and recovery visible |
| R18 | Throughput experiments | Input-rate sweep reporting records/s, bytes/s, processing rate, lag and resources |
| R19 | Window experiments | Window-size comparisons with latency, state and resource costs |
| R20 | Scale-out experiments | Worker-count comparisons, fixed-workload configuration and throughput/latency analysis |
| R21 | Fault-tolerance experiments | Worker/consumer termination; loss/duplicate checks, checkpoints, offsets and recovery time; explain observed semantics |
| R22 | Data-volume investigation | Measured dataset selection and size accounting; aim for about 20–100 GB processed, or explicitly justify a smaller distributed workload |

The prototype-specific [ADR-002](../architecture/adr/ADR-002-prototype-bronze-append-only.md) explicitly substitutes application append-only Bronze for storage-enforced immutability locally. It does not waive integrity, provenance, analytical correctness or the original recovery criteria. [Phase 2 status](../modules/phase2.md) distinguishes that accepted amendment from incomplete qualification. The original requirement inventory above is preserved.

## Constraints and gates

Architecture discovery and approval are complete under [ADR-001](../architecture/adr/ADR-001-spark-hybrid-baseline.md). Proceed module by module: scoped design → implementation → independent tests → integration tests → relevant performance evaluation → documentation → commit only if requested. Do not silently change the working architecture or data semantics; significant architectural changes use ADRs.

Local Ubuntu is an initial development environment, not the final distributed-system evidence. Preserve configurable storage URIs, endpoints, checkpoints and resource limits. Hardware and deployment availability remain as recorded in [project context](project_context.md).

No hard numeric latency, throughput, availability or query-time SLO was supplied. The project-level objective of source-ready-to-dashboard p95 ≤ 120 s ([ADR-008](../architecture/adr/ADR-008-continuous-slot-incremental-spark.md) A19) is the team's own target, not a coursework requirement, and it is not yet demonstrated. Candidate targets in the [experiment plan](../planning/experiment_plan.md) are hypotheses for review. GDELT's upstream publication cadence limits achievable news freshness independently of processing speed.

The 20–100 GB figure is a recommended target, not permission to inflate volume through replication or duplicate replay. Report compressed input, expanded input, normalized physical bytes, logical record counts and replication overhead separately. Select the final interval after profiling and resource review.

## Phase 0 record — completed

Phase 0 produced dataset evidence, architecture alternatives, diagrams, a comparison, working contracts and experiment plans. The owner accepted Candidate A and closed discovery. Profiling, full field mapping and compatibility validation continue with implementation; none is a prerequisite for starting Phase 1. Architecture approval does not assert measured performance or distributed readiness. The [roadmap](../planning/development_roadmap.md) defines the current first task.

## Common acceptance invariants

1. Every selected input file has a terminal outcome: stored/validated, quarantined with reason, or unresolved and visible.
2. Reruns preserve raw evidence and do not silently increase canonical counts.
3. Window results identify their dataset population, time basis, input cutoff and revision.
4. Recovered outputs converge to the bounded reference for the same validated input set under the documented correction policy.
5. Dashboard consumers never add overlapping historical and live totals together.

See [candidate coverage](../architecture/architecture_candidates.md#coursework-coverage-for-both-candidates) for the proposed implementation of each requirement.
