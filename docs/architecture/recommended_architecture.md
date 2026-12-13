# Architecture baseline: B′ continuous slot-incremental Spark

**Status:** target architecture, accepted under [ADR-008](adr/ADR-008-continuous-slot-incremental-spark.md)
(2026-12-11). It refines the Spark hybrid of [ADR-001](adr/ADR-001-spark-hybrid-baseline.md).

- **Implementation has not started.** The running attempt-9 deployment still uses the legacy frozen-epoch model
  ([ADR-003](adr/ADR-003-frozen-epoch-kubernetes-deployment.md), now superseded for live processing) until B′ passes
  qualification.
- No latency or throughput figure in this document is a measured B′ result.
- The pre-B′ (Candidate A) version of this document is in Git at commit `2c4a751`. The decision index is the
  [ADR index](adr/README.md).

## 1. Target data paths

```text
LIVE (critical path, always running)

 GDELT lastupdate*.txt (poll) / masterfilelist* (gap recovery)
   │
   ▼
 Ingest service ──► Bronze on GCS (create-only, Workload Identity)
   │  publish rows (idempotent producer, acks=all)      slot ledger + cursor (PostgreSQL)
   ▼                                   ▲ completion markers               ▲ consumed / dirty
 Kafka (events / mentions / gkg topics)                                    │
   ▼                                                                       │
 Spark Structured Streaming (ONE long-running application; persistent checkpoint)
   foreachBatch: Silver (key-scoped canonical) → Gold cells → endpoint Gold (per width)
                 → ClickHouse revision rows → release row
   │  Iceberg Silver/Gold on GCS (PostgreSQL JDBC catalog)
   ▼
 ClickHouse (endpoint revisions, evidence, releases) ◄── Grafana (released views only)

HISTORICAL / OFF-PATH

 Bronze on GCS ──► Spark batch applications ──► the same Iceberg Silver/Gold
                   (bootstrap completes BEFORE live streaming starts; serialized writer)
 Reconciliation: periodic full single-pass oracle (Gold.compute) vs released revisions
 Maintenance: Iceberg compaction / snapshot expiry; ClickHouse revision clean-up
```

**What runs where:**
- Historical bulk processing reads Bronze directly; Kafka retention is not the archive.
- Incremental data always travels through Kafka.
- There is one durable Silver namespace per domain and one long-running streaming application.
- Historical batch applications write the same tables, serialized with the live writer (see
  [data flow §6](data_flow.md#6-historical-bootstrap-and-live-handoff)).

## 2. Component roles

| Component | Role in B′ | Not responsible for |
|---|---|---|
| Ingest service | Polls `lastupdate.txt` / `lastupdate-translation.txt`; recovers gaps through the existing `masterfilelist` cache; downloads, validates and writes Bronze; publishes rows; writes completion markers | Analytical completeness |
| Bronze (GCS) | Immutable original ZIPs and manifests (create-only, [ADR-005](adr/ADR-005-bronze-on-gcs.md)) | Table state |
| Kafka | Incremental transport and bounded replay within retention | Long-term archive; completion proof on its own |
| PostgreSQL | Iceberg JDBC catalog; slot ledger (source versions, expected counts, per-partition offsets, consumed state); publisher cursor; dirty-endpoint queue | News payloads; analytical results |
| Spark Structured Streaming | Live Silver, Gold cells, endpoint Gold and serving publication, in one ordered `foreachBatch` | History bootstrap |
| Spark batch | Historical bootstrap from Bronze; periodic reconciliation oracle; Iceberg maintenance | Live freshness |
| Iceberg on GCS | Silver and Gold tables, per-table atomic commits, snapshot provenance | Multi-table transactions |
| ClickHouse | Serving projection: complete endpoint revisions, evidence, releases, `released_*` views | Analytical logic |
| Grafana | Read-only dashboards over released views; operational dashboards over `gdelt_ops` | Metric computation |
| GKE | Distributed execution: Spark workers on separate nodes, persistent volumes | — |

**Legacy:** SeaweedFS holds legacy Iceberg data for the frozen-epoch path only. It is retired after GCS Iceberg
qualification and migration (ADR-008 A15/A16). It is **not** target storage.

## 3. Technology decisions (ADR-008)

- Spark Structured Streaming, not Flink.
- No dual-sink analytical path.
- No Gold logic in ClickHouse.
- No new technologies without a demonstrated requirement.

## 4. Deployment principles

- Single replicas are acceptable where the coursework doesn't require high availability.
- Distributed computation is shown by Spark workers on separate Kubernetes nodes.
- Spark checkpoints and operational state persist across pod replacement: a persistent volume, or GCS after
  qualification. Ephemeral driver-local storage is never used for recovery.
- History is separated from live processing. The bootstrap completes before live streaming starts. There is no
  concurrent historical writer to the live Silver namespace without an explicit coordination design.
- **No additional node pool without measured resource contention.** The current cluster is 2 × e2-standard-4, with
  CPU requests at about 81–91% of allocatable.

## 5. Analytical contracts (summary)

| Contract | Content | Owner document |
|---|---|---|
| Windows | UTC half-open `[E − w, E)`, w ∈ {15 min, 1 h, 24 h}, ends every 15 min. Each width is published independently | [Window computation](window_computation.md) |
| Distinct counts | Exact. Per-quarter occurrences with the gap algorithm; no approximation | [Window computation](window_computation.md) |
| Quality | `m05-v2`, window-scoped | [ADR-007 §7](adr/ADR-007-window-scoped-quality.md#7-accepted-policy-m05-v2-2026-12-11-normative) |
| Output | `m05-v3`: sparse baselines and bursts, no URL arrays in window rows, per-quarter evidence | [Window computation](window_computation.md), [data model](../data/preliminary_data_model.md#b-layer-contracts-target) |
| Serving | Complete endpoint revisions with release-gated visibility | [Phase 4 serving contract](../modules/phase4.md#b-target-serving-contract-m05-v3) |
| Formulas | `m05-v1` metric definitions, 28-day same-time-of-day baselines, support 7, count 10, excess 5, epsilon and sigma floor 1e-4 — **unchanged** | [Analytics specification](../project/business_problem.md) |

## 6. Performance objective

**Project SLO (ADR-008 A19): source-ready-to-dashboard p95 ≤ 120 s, measured per width.**
- This is a project-level objective. The coursework does not set a numeric latency SLA.
- It is **not demonstrated**. The withdrawn 102-second engineering budget is not evidence.
- Definitions and the qualification protocol are in the
  [experiment plan](../planning/experiment_plan.md#b-latency-and-qualification-protocol).

## 7. Open gates

These need measurement, not redesign. Each is tracked in the [roadmap](../planning/development_roadmap.md#b-migration-plan):
- Iceberg on GCS (GCSFileIO and Workload Identity) qualification;
- Silver probe and merge-on-read cost;
- exact 24-hour Gold time and output size;
- ClickHouse publication time and bytes per day;
- the occurrence repeat rate;
- rejected-row slot attribution (ADR-007 §7.5);
- Kafka and ClickHouse capacity (each PVC is 10 Gi).
