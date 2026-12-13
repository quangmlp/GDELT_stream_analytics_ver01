# ADR-001: Spark hybrid working architecture baseline

- Status: **Accepted**.
- Decision and acceptance date: 2026-11-09.
- Decision owner: project owner/user.
- Approval evidence: the owner explicitly instructed, “Use Candidate A (Spark hybrid) as the approved working baseline,” to close Phase 0 and begin the Phase 1 transition.
- History: this record was previously Proposed during architecture discovery. Acceptance records architectural direction; it does not assert that prototypes or experiments passed.
- Refined by: [ADR-008](ADR-008-continuous-slot-incremental-spark.md) (2026-12-11).
  - The Spark hybrid engine choice stands.
  - ADR-008 fixes the target processing model: continuous slot-incremental Structured Streaming, with separate batch
    applications for history.
  - It also fixes the target storage: Iceberg on GCS.

## Context

The coursework requires distributed batch/stream processing and storage, reproducible ingestion, Bronze/Silver/Gold layers, historical baselines, event-time windows, analytical serving, recovery experiments and eventual Kubernetes/cloud deployment. Initial development is local and resource constrained.

## Decision

**Prototype Bronze amendment (2026-11-21):** [ADR-002](ADR-002-prototype-bronze-append-only.md) supersedes storage-enforced Bronze immutability with an application append-only convention. The processing architecture below is unchanged.

Use Candidate A as the project's working architecture baseline:

- Bronze retains immutable checksum-addressed source archives; Kafka provides transport and controlled replay.
- Spark batch and Structured Streaming share parsing and analytical functions. Start with exact bounded recomputation for 15m/1h/24h rolling views.
- Canonical Silver and versioned Gold preserve reproducible inputs/results. Coordinate canonical commits and complete-generation publication as described in [data flow](../data_flow.md).
- Analytical serving is a rebuildable projection, with dashboard and monitoring separated from processing.
- Implement small modules independently before integration, initially locally and eventually on distributed infrastructure.

The [architecture baseline](../recommended_architecture.md) summarizes components, [data contracts](../../data/preliminary_data_model.md) record working semantics, and the [roadmap](../../planning/development_roadmap.md) owns implementation order.

## Conditional choices

Iceberg over Parquet with PostgreSQL JDBC catalog remains preferred, **subject to compatibility validation with the selected S3-compatible store and runtime versions during storage implementation**. No endpoint/version combination is accepted as verified by this ADR.

Intermediate 15m cells, native incremental state and other performance optimizations remain conditional on correctness and measured benefit. Keep bounded recomputation first. Numerical experiment targets remain hypotheses. End-to-end exactly-once processing is not claimed.

Candidate B remains a documented alternative, not an active implementation path. Reconsidering it or making another significant architecture change requires a new ADR and supporting evidence; no parallel Flink implementation is planned.

## Consequences and implementation follow-up

Shared Spark logic and versioned results support reproducible correction. Repeated 24h scans, exact distinct operations, commit-owner contention/failover, external serving consistency and metadata recovery need implementation tests and experiments. Distributed infrastructure/budget remain unconfirmed.

The owner has closed Phase 0. A seven-day profile, full positional field mapping and full compatibility prototype are **not prerequisites for Phase 1**. Refine contracts against real source files and parser/integration tests as modules are built. Validate storage compatibility before relying on that storage combination, and processing guarantees before claiming them. Routine implementation details do not require individual ADRs or another architecture approval.
