# Working architecture baseline

**Candidate A is accepted under [ADR-001](adr/ADR-001-spark-hybrid-baseline.md); Phase 0 is complete.** This document summarizes the current architecture and conditional choices. The [roadmap](../planning/development_roadmap.md) owns implementation order. Candidate B remains in the [historical candidates/comparison](architecture_candidates.md), not an active workstream.

## Baseline components and flow

GDELT files → immutable Bronze archives → Kafka transport/replay → Spark batch/Structured Streaming → canonical Silver and versioned Gold → rebuildable analytical serving/dashboard. Historical bulk processing can read Bronze directly; Kafka retention is not the archive. Keep monitoring and configuration portability with each module.

| Responsibility | Working baseline |
| --- | --- |
| Ingestion/data | Events, Mentions and GKG; source/feed identity and working inclusion rules in the [data contract](../data/preliminary_data_model.md) |
| Compute | Shared Spark transformations; bounded batch/reference functions inside streaming micro-batches |
| Windows | Exact 15m/1h/24h rolling views, initially bounded recomputation; [window document](window_computation.md) owns the algorithm/cost model |
| Historical storage | Prototype application-append-only Bronze under [ADR-002](adr/ADR-002-prototype-bronze-append-only.md); implemented Parquet/Iceberg Silver/Gold with PostgreSQL JDBC catalog |
| Coordination | One canonical commit owner initially; staged workers, complete-generation acceptance and ordered serving activation; [data flow](data_flow.md) owns details |
| Serving/monitoring | ClickHouse serving projection, Grafana dashboard and Prometheus metrics as the current design; validate with their modules |
| Deployment | Small local sessions first; actual multi-node Kubernetes/cloud processing and storage later |

## Conditional choices and validation work

The selected local Spark/Iceberg/PostgreSQL JDBC/SeaweedFS paths have executed compatibility and bounded pipeline evidence. The [Phase 2 overview](../modules/phase2.md) links the [verification/addendum](../../storage/docs/phase2-final-verification.md), including durable coverage and bounded repair results. Original [compatibility cases](../planning/storage_compatibility_prototype.md) remain requirements: full restore, broader fault/maintenance, runtime-artifact provenance and resource qualification are not established by passing local fixtures.

Start with bounded recomputation. Exact 15m aggregate/membership cells and native state optimizations remain optional until [Experiment 2A](../planning/experiment_plan.md#experiment-2a--bounded-recomputation-cost-and-15m-optimization) shows a useful improvement with the same correctness. H1–H7 remain provisional experiment hypotheses, not measured SLOs. Do not build Candidate B in parallel or select additional products during Phase 1.

Structured Streaming/custom publication, Kafka and ClickHouse do not together establish exactly-once processing automatically. Canonical retry safety, pending/unknown commits, ownership/fencing and serving visibility require module-level failure tests. Preserve snapshot/offset/version evidence before claiming recovery semantics.

## Provisional resource estimates

These are retained planning estimates, not measured requirements or available allocations. User-reported physical RAM is approximately 6.6 GiB; CPU, free disk and final infrastructure remain unverified.

### Minimum local development

The first parser uses only local rows/fixtures and Python; it requires no always-running services. Later, start one small boundary at a time. Previous indicative application-RAM estimates are 1.5–2.5 GiB for local Spark batch, 0.8–1.4 GiB for Kafka plus producer/consumer, 2.2–3.8 GiB for Spark plus object endpoint/catalog, and 1–2 GiB for small serving/dashboard fixtures. Verify actual RSS and host headroom rather than treating these estimates as limits that will work.

Allow for runtimes/images, retained samples and scratch separately; check actual free disk before large retrieval. Swap does not substitute for memory in experiments. Do not attempt the complete stack on the laptop merely to demonstrate integration.

### Recommended distributed deployment and final experiments

A retained starting scenario is three workers of about 4 vCPU/16 GiB each, plus control-plane capacity, with roughly 0.8–1.5 TiB aggregate disk before replication/retention overhead is allocated. A smaller three-host 8 GiB/host pilot can establish placement/restart behavior on a small corpus. These scenarios are unverified and do not promise throughput.

Calculate physical disk from replicated Bronze/Silver/Gold, retained Kafka log, serving copies, shuffle, checkpoints and headroom. Do not count replicas or duplicate replay as unique processed data. Size the final corpus/workers from ingestion/storage measurements. University or existing multi-host resources are possible paths; access/funding is not confirmed. A single-host Kubernetes simulation does not establish independent failure domains or horizontal scaling.

## Risks to revisit during implementation

- Actual main/translingual overlap, schema/encoding anomalies and document/entity ambiguities.
- Repeated 24h scans, exact distinct memberships, skew and commit-owner queue/repair costs.
- Storage/catalog/checkpoint compatibility, metadata restore and unknown commit outcomes.
- Failover availability and consistent serving activation, especially when replicas are added.
- Final distributed capacity/budget and the measured interval needed for the volume target.

These are implementation/validation work, not reasons to reopen Phase 0 or require another exit checklist. Significant baseline changes use follow-on ADRs; routine parsing/configuration details are resolved with source evidence and tests.
