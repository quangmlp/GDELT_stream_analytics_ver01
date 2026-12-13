# ADR-008: Continuous slot-incremental Spark architecture (B′)

- Status: **Accepted** (2026-12-11), as the target architecture. Implementation has not started. Nothing in this ADR
  claims measured performance.
- Date: 2026-12-11.
- Decision owner: project owner/user.
- Approval evidence:
  - The owner selected "B′ – Continuous Slot-Incremental Spark" as the target architecture and approved decision
    register A1–A20 below. That register was supplied in the owner's consolidation instruction of 2026-12-11.
  - The owner also approved the detailed analytical decisions, which are recorded in this ADR, in
    [ADR-007](ADR-007-window-scoped-quality.md) (amended) and in [window computation](../window_computation.md).
- Supersedes: [ADR-003](ADR-003-frozen-epoch-kubernetes-deployment.md) as the **live processing model**. Frozen epochs
  remain available for migration and experiments only. Also [ADR-006](ADR-006-incremental-gold.md) options B, C and D.
- Amends:
  - [ADR-007](ADR-007-window-scoped-quality.md), now Accepted as policy `m05-v2`.
  - [ADR-005](ADR-005-bronze-on-gcs.md), now Accepted: GCS is the Bronze target.
  - [ADR-004](ADR-004-validation-and-identity-contracts.md): bounded reference validation moves off the freshness
    path.
- Refines: [ADR-001](ADR-001-spark-hybrid-baseline.md). The Spark hybrid remains the engine choice.
- Review history (not normative): [B′ design review](../b_prime_design_review.md), plus the independent architecture
  review and design-closure discussions of 2026-12-11.

## Context

The deployed attempt-9 pipeline runs frozen cumulative epochs (ADR-003). Every epoch:
- re-admits the whole domain population into a new Silver namespace;
- recomputes the full Gold generation (all ends × 29 days × 3 widths);
- runs a full reference rebuild;
- publishes the whole generation to ClickHouse through digest passes.

Eight Kubernetes Jobs are started by hand in sequence.

| Measurement (attempt 9) | Value |
|---|---|
| Newest slot → Grafana, livea epoch 1 | 4,240 s. n=1, dominated by a configured 30-minute acquisition delay and 15-minute polling |
| Freeze → activation | 906 s |
| Silver, one micro-batch of 1 record | 110 s |
| Gold | 90–114 s |
| Full-generation serving | 112–487 s |
| Spark trigger overhead | 1–3 s. Spark is not the bottleneck |

Work grows with total history on every update, so the model can't deliver low-latency incremental analytics.

The output contract is a second obstacle. One generation's endpoint held about:
- 179k window rows;
- 214k dense baseline rows;
- 214k dense burst rows;
- 156 MiB of embedded document-URL arrays.

That was with only about 2 h of data and no history (measured in `gdelt_serving`). The global quality rule (ADR-007)
also prevents any RANKED result in cumulative operation.

## Decision

**Target live path:**

```text
GDELT → immutable Bronze (GCS) → Kafka → Spark Structured Streaming (one long-running application)
      → Iceberg Silver/Gold (GCS) → ClickHouse → Grafana
```

**Historical path:**

```text
immutable Bronze (GCS) → Spark batch applications → the same Iceberg Silver/Gold
```

**Technology decisions:**
- Spark Structured Streaming, not Flink.
- No dual-sink analytical processing. No Gold logic duplicated in ClickHouse.
- Kafka carries incremental data and supports replay. Historical backfill reads Bronze directly.
- GCS is the target store for Bronze, Silver and Gold.
- SeaweedFS is retired only after GCS Iceberg qualification and a successful migration.
- PostgreSQL keeps the Iceberg JDBC catalog and the necessary control metadata: the slot ledger, publisher cursor and
  stage markers.
- ClickHouse remains the serving layer, Grafana the visualization layer, GKE the execution environment.

**Data organization:**
- One durable Silver namespace per domain.
- One long-running Structured Streaming application for incremental processing.
- Separate Spark batch applications for history.

**Legacy path:** the frozen-epoch path remains runnable during migration and experiments. It leaves the normal live
path after the replacement passes qualification.

### Decision register

| ID | Decision | Status |
|---|---|---|
| A1 | Adopt continuous slot-incremental Spark architecture B′ | Accepted |
| A2 | Remove frozen cumulative epochs from normal live operation | Accepted |
| A3 | Keep the full reference oracle outside the freshness path | Accepted |
| A4 | Historical batch reads Bronze directly from GCS | Accepted |
| A5 | Incremental data travels through Kafka | Accepted |
| A6 | One durable Silver namespace per domain | Accepted |
| A7 | Incremental key-scoped Silver canonicalization | Accepted, subject to equivalence tests |
| A8 | Slot-based incremental Gold | Accepted |
| A9 | Exact distinct counting through the gap algorithm | Accepted, subject to property tests |
| A10 | Sparse baseline and burst output contract `m05-v3` | Accepted |
| A11 | Window-scoped quality policy `m05-v2` (ADR-007) | Accepted |
| A12 | Independent publication of 15m, 1h and 24h results | Accepted |
| A13 | Endpoint-level ClickHouse revisions | Accepted |
| A14 | Document evidence moved to separate drill-down tables | Accepted |
| A15 | Iceberg Silver/Gold on GCS | Accepted after qualification |
| A16 | Retire SeaweedFS after a successful GCS migration | Accepted |
| A17 | Historical bootstrap completes before live streaming starts | Accepted |
| A18 | Periodic reference reconciliation replaces inline reference rebuilds | Accepted |
| A19 | Target source-ready-to-dashboard latency p95 ≤ 120 seconds | Project SLO; **not yet demonstrated** |
| A20 | No Flink and no dual-sink analytical path | Accepted |

### Deployment principles

- Single replicas are acceptable where the coursework doesn't require high availability.
- Distributed computation is demonstrated by Spark workers on separate Kubernetes nodes.
- Operational state and Spark checkpoints persist across pod replacement: a persistent volume, or GCS after
  qualification. Ephemeral driver-local storage is never used for recovery.
- Historical processing is separated from live processing. No historical writer runs concurrently with the live
  Silver writer without an explicit coordination design (A17 serializes the bootstrap).
- No additional node pool is approved without resource evidence.

### Detailed decisions and where they are specified

| Topic | Canonical specification |
|---|---|
| Architecture overview, component roles, infrastructure | [Architecture baseline](../recommended_architecture.md) |
| Data flow, slot ledger, Kafka markers, incremental Silver, bootstrap/handoff, commit and recovery model | [Data flow](../data_flow.md) |
| Exact incremental Gold: cells, gap algorithm, sparse `m05-v3`, corrections, independent widths | [Window computation](../window_computation.md) |
| Quality policy `m05-v2` | [ADR-007](ADR-007-window-scoped-quality.md) |
| Layer data contracts | [Data model](../../data/preliminary_data_model.md#b-layer-contracts-target) |
| ClickHouse publication and dashboard query contract | [Phase 4 module, `m05-v3` serving contract](../../modules/phase4.md#b-target-serving-contract-m05-v3) |
| Latency SLO definition and qualification protocol | [Experiment plan](../../planning/experiment_plan.md#b-latency-and-qualification-protocol) |
| Migration from frozen epochs | [Roadmap](../../planning/development_roadmap.md#b-migration-plan) |

## Alternatives considered

| Alternative | Why rejected |
|---|---|
| Keep frozen epochs and optimize them | Cumulative re-admission and full-generation work are structural costs. Fixed per-epoch overhead alone exceeds the target |
| Flink | The measured bottleneck is full recomputation, Job orchestration and full-generation serving, not micro-batch latency. A rewrite with new operational surface and no demonstrated benefit |
| Dual-sink or hot ClickHouse path | Saves about one Iceberg commit. Creates a second source of truth for corrections and late data, and duplicates analytics logic |
| ClickHouse-computed windows | Splits Gold logic across two engines (rejected by A20). If exact 24 h Gold misses its performance gate, the response is Spark-side tuning or an explicit owner decision on the 24 h freshness target. Logic is not duplicated |

## Consequences

- Live work becomes proportional to the new slot, not to cumulative history.
- Correctness rests on:
  - deterministic identities;
  - per-source completion evidence in the slot ledger;
  - stage-level commit markers;
  - durable Spark checkpoints;
  - recompute-not-increment steps;
  - complete endpoint revisions;
  - an independent periodic oracle.
- Exactly-once **processing** is not claimed. The claim is exactly-once **observable analytical results**.
- New contract versions:
  - `m05-v2`: window-scoped quality;
  - `m05-v3`: sparse baselines and bursts, no URL arrays in windows, endpoint-level revisions.

  Old publications are compared through the densifier, not row by row.
- The analytic formulas, thresholds and ranking semantics of `m05-v1` are unchanged, apart from the quality attribution
  in `m05-v2`.
- **Open gates.** Each needs measurement, not redesign:
  - GCS Iceberg qualification;
  - exact 24 h Gold time;
  - ClickHouse publication time and bytes per day;
  - occurrence repeat rate;
  - the rejected-row slot-attribution assumption;
  - the 120 s SLO itself.
