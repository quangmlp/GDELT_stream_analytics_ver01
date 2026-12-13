# B′ deployment review and qualification preparation

**Date:** 2026-12-12. **Scope:** read-only review of the repository and the live GKE cluster against
[ADR-008](../architecture/adr/ADR-008-continuous-slot-incremental-spark.md), plus a qualification plan. Nothing
was deployed, published or changed on the cluster except two throwaway read-only check pods (deleted) and the
read-only `gdelt-health` Job (left in place, `Completed`). Evidence: `.local-data/k8s-readiness-20261212/`
(`SHA256SUMS`).

## 1. Verdict

**The deployed pipeline is not B′.** The cluster runs the legacy frozen-epoch path (ADR-003). ADR-008 supersedes that
path as the live processing model but keeps it runnable until the M7 cutover. B′ exists today only as:

- analytical code tested locally (M1, partly qualified);
- a qualified, empty GCS Iceberg warehouse (M2).

The live components that B′ requires (M3–M6) are not implemented: the slot ledger, completion markers, the
long-running streaming application, continuous Silver, `m05-v3` serving and bootstrap/handoff.

**Consequence for the planned live smoke.** A live smoke run now would exercise only the legacy path. That path
already has live evidence: livea, 2 epochs COMPLETE and served; C5 boundary-kill recovery passed on cdayc. A new run
would mainly show that the cluster still works. It would not qualify any B′ component. A B′ live smoke becomes
possible after M3–M5 exist (§4).

## 2. Current deployment against ADR-008

| ADR-008 element | Target | Actual state | Status |
|---|---|---|---|
| Live processing model (A1, A2) | One long-running Structured Streaming app, slot-incremental | Hand-started Jobs per frozen cumulative epoch; driver `trigger(availableNow=True)`, Gold once per epoch | **Legacy deployed; B′ not implemented** |
| Bronze on GCS (ADR-005) | GCS | `gs://gdelt-a9-bronze-aed0ab65`, written by C1 supervise | **Deployed** |
| Incremental data via Kafka (A5) | Ledger-driven publisher with completion markers | `prepare epoch` publishes a frozen batch with an exclusive offset range; Kafka TLS, 3 topics × 3 partitions | Legacy mechanism; **markers not implemented** |
| Slot ledger and markers (data flow §3) | PostgreSQL ledger `ACQUIRED → PUBLISHED → CONSUMED` | No code (`slot_ledger`, `lastupdate` polling: none found). C1 supervisor state is a JSON file on the epoch PVC | **Not implemented** |
| Silver: one durable namespace per domain (A6, A7) | Key-scoped incremental canonicalization, merge-on-read | One new Silver namespace per epoch (`p5_s_<epoch>`), re-admitting the whole domain population (livea epoch 2 Silver ≈ 780 MB for 2 h) | **Not implemented** |
| Iceberg Silver/Gold on GCS (A15) | GCS lake + JDBC catalog | Production tables on SeaweedFS. B′ warehouse `gs://gdelt-a9-lake-ebef9616` + catalog `iceberg_bprime` exist and passed X1 Stage 2; no workload uses them | **Qualified, not in use** |
| Exact distinct, gap algorithm (A9) | Incremental cells | `storage/gold_cells.py`; R2 property tests pass locally (X3). Replay prototype `prototypes/replay/` | **Implemented locally; not deployed** |
| Sparse `m05-v3` (A10) | Sparse baselines and bursts | `output_contract` in `Gold.compute`, densifier; R3 tests pass. Window rows still carry URL arrays (drop deferred to M5) | **Implemented locally, partial** |
| Quality `m05-v2` (A11) | Window-scoped quality | `quality_policy` in `Gold.compute`/`coverage_rows` | **Implemented locally**; **R1 passed** on real P11 data (145,257 / 211,116; [M1](m1_qualification.md)) |
| Endpoint assembler (window computation §5) | Per-endpoint assembly per width | `storage/gold_assembly.py` (promoted 2026-12-12); the replay prototype is now an adapter over it | **Implemented, partially qualified** ([M1](m1_qualification.md)) |
| Independent widths, endpoint revisions, evidence tables (A12–A14) | ClickHouse revisions, releases, evidence drill-down | Serving publishes one whole generation per release (legacy M07). Scopes `p5_g_*`, `p4_real_*` all `m05-v1` dense | **Not implemented** |
| Reference off the freshness path (A3, A18) | Periodic reconciliation | Reference rebuild Job runs inline per epoch | **Not implemented** |
| Bootstrap then live (A17, M6) | Batch `[W − 28 d, W)` from Bronze, then handoff | No bootstrap application; the replay prototype is a benchmark harness, not a bootstrap | **Not implemented** |
| Durable checkpoints (deployment principles) | PVC or GCS | Legacy: epoch PVC. B′: X1 check 7 passed (PVC checkpoint across pod termination) | Legacy deployed; **B′ qualified in X1** |
| SeaweedFS retirement (A16) | After migration | In use, 10Gi PVC | Pending M7 |

**Images.** Workers and the config run application image `bb7b8c25…` (commit `2c4a751`, artifact `a1ff2707`). The B′
X1/X3 image `c8f110fb…` (tag `bprime-x1x3-20261212`) exists but runs only in qualification Jobs. None of the
uncommitted M1 code is deployed as a pipeline.

## 3. Measured cluster readiness (2026-12-12 09:00–10:00 UTC)

| Item | Result |
|---|---|
| Cluster | GKE 1.35.8, 2 × e2-standard-4 (allocatable 3.92 CPU, 13.0 GiB each), namespace `gdelt-a9`, `validate-config` VALID (`3beb2378…`), `preflight --cluster` OK (repository checks only) |
| Health Job | `HEALTHY_DEPENDENCIES_ONLY`: ClickHouse ok, Grafana ok, Postgres `m04_canonical`, Kafka topic ids resolved over TLS, SeaweedFS plaintext port blocked, 0 unfinished operations, canonical owner STOPPED |
| Spark | Master ALIVE, 2 workers ALIVE on separate nodes, **4 cores / 8 GiB executor memory in total**, 0 active apps |
| Grafana | 4 dashboards; datasources `gdelt-clickhouse`, `gdelt-ops`, `gdelt-gcm` healthy; probe user has no admin API (403) |
| ClickHouse active releases | `p5_g_{cday,cdayb,cdayc,livea}` seq 2, `p4_real_581c4d468a2f` seq 1; newest accepted 2026-12-10T16:53Z |
| Exposure | All 13 services are ClusterIP; no public endpoints |
| Domains (epoch PVC, read-only) | cday, cdayb, cdayc, livea: COMPLETE; smoa/smob/smoc: PREPARED. All 12 prepared works terminal (COMPLETE) |
| **CPU requests** | rh0f 91%, sjd9 81%. A 500m / 4Gi driver Job fits only on sjd9 (≈744m, ≈4.9 GiB free) |
| **Ephemeral storage requests** | 17Gi of 17.5 GiB per node (96%), held by the X3 worker scratch patch; owner decision on restoring 8Gi still pending |
| **SeaweedFS** | 10Gi PVC, 6.0 GB used, **3.7 GB free**. Floor is 2 GiB (runbook §7). A legacy hourly epoch adds ≈0.3 GB × hours of cumulative Silver |
| Epoch PVC | 9.75 GiB, 7.98 GiB free (acquisition landing 1.41 GiB) |
| Kafka / ClickHouse / Postgres PVCs | 5.5 / 7.8 / 9.7 GB free |
| Bronze on GCS | 582 objects, 1.32 GiB in 97 distinct slots (not contiguous), 2026-12-07 12:00 → 2026-12-11 01:30; supervisor cursor ≈32 h behind |
| Quotas (read) | `SSD_TOTAL_GB` 240 / 250 in us-central1 (pd-balanced counts); `CPUS_ALL_REGIONS` 8 / 12 |

## 4. Qualification plan (per migration step)

Each step keeps the roadmap gate. "Runs on" says what the existing cluster can do without new paid resources.

| Step | Remaining work | Qualification | Runs on | Approval needed |
|---|---|---|---|---|
| **M1** analytical core | Close R1 (P11 `m05-v2` replay, 145,257 / 211,116). Close R5: real-data endpoints 17–23 and 25–31, and real-data `m05-v2`. Promote the assembler from `prototypes/replay` to a production module (A14 evidence, A12 per width) | R1, R2, R3, R5 on stored livea/q1 Silver | Laptop | None (local) |
| **M2** storage | Residuals from data flow §10: JDBC catalog pointer swaps under retries; Kafka disk sizing with compression. Adopt the four X1 findings (x1 §4) | Scratch-namespace Jobs, as in X1 | Existing cluster, B′ bucket | Job runs on the cluster (state-changing class) |
| **M3** ingest and markers | Implement `lastupdate*` polling, `masterfilelist` gap recovery, the PostgreSQL slot ledger and completion markers | 24 h of markers consistent with Bronze; publisher restart; duplicate re-send gives identical markers and no duplicate rows | Existing cluster; separate topic prefix | New Kafka topics and a ledger schema |
| **M4** continuous Silver | Long-running streaming app (Deployment, persistent checkpoint), locator partitioning, dedup append, key-scoped canonical with merge-on-read, stage markers | Equivalence with full `canonical_sql`; crash and replay at each commit boundary (data flow §7.3); scan and rewrite amplification | Existing cluster: 1 driver + 4 executor cores, contending with legacy Jobs | Long-running driver; no legacy Jobs in parallel |
| **M5** serving `m05-v3` | ClickHouse revisions, evidence, releases, released views, drill-down panel | R4; publication time; bytes per day (sets PVC sizing) | Existing ClickHouse, new database | New ClickHouse objects and a Grafana panel |
| **M6** bootstrap | Batch `[W − 28 d, W)` from GCS Bronze into the B′ warehouse; handoff | Ledger complete below `W`; reconciliation passes | Bronze ≈1.4 GB/day (measured mean 14.6 MB/slot over 97 stored slots) ⇒ ≈39 GB for 28 days; ~20 GB ≈ 14 contiguous days | Bronze acquisition of ≈4 weeks |
| **M7** cutover | — | ≥ 96 consecutive live slots; p95 per width; isolation test; recovery tests (driver, executor, serving, Kafka/Postgres/ClickHouse restarts) | Existing cluster if M4–M6 measurements show headroom | Cutover and SeaweedFS retirement |

**Ordering.** Per the roadmap, M1 first. M3 can run in parallel with M1. M4 needs M2. The live smoke that the
2026-12-12 mission describes (acquisition → Kafka → Silver → Gold → ClickHouse → Grafana over consecutive slots) is
the M7 protocol on a small scale. It can only run on B′ after M3–M5.

## 5. The ~20 GB contiguous replay, re-scoped to B′

- **Target store.** The replay belongs in M6 (bootstrap) and must write to the B′ GCS warehouse, the accepted
  storage. SeaweedFS (3.7 GB free, expansion not allowed) cannot hold it: legacy Silver is ≈5× the compressed
  Bronze size (≈58 MB Bronze/h at the measured mean, against ≈310 MB Silver for livea epoch 1).
- **Input.** About 14 contiguous days of Bronze for ~20 GB (measured mean 14.6 MB per slot, ≈1.4 GB/day; the full
  28-day bootstrap is ≈39 GB). Only 1.32 GiB is
  on GCS today, with gaps, so acquisition comes first. The new Bronze adds under $1/month of GCS standard storage (estimate);
  in-region reads are free.
- **Compute.** The cluster has 4 executor cores and 8 GiB, the same core count as the laptop. The local r7 rate
  (125 s Gold for 32 endpoints over ≈0.4 GB) shows a 120 s target for 20 GB is out of reach on this hardware. The
  benchmark should measure the real rate and scaling, not attempt the target. The headroom without a quota
  increase is one more e2-standard-4 (8 / 12 vCPU); that needs owner approval.
- **Correctness reference.** `Gold.run` (`m05-v1` dense, or `m05-v2`) on the same Silver. Gap-cell results stay
  labelled experimental until R5 closes.
- **Measurement.** Bronze → verified Gold → ClickHouse release → Grafana query, per stage, with the Spark REST stage
  metrics already in `prototypes/replay/bench.py` (shuffle, spill, task skew) plus node CPU, memory and network.

## 6. Recommendations and decisions for the owner

1. **Do not run the legacy live smoke as B′ evidence.** At most one legacy epoch in a new domain, as a cluster
   liveness check. It would cost ≈0.3–0.8 GB of SeaweedFS headroom.
2. **Next work: close M1 locally** (R1, R5 remainder, assembler promotion). It needs no cluster resources.
3. **Then start M3** (ledger and markers) in parallel, and the **M2 residuals** on the existing cluster.
4. **Pending decisions:**
   - restore the workers' scratch request to 8Gi or keep 17Gi;
   - whether to acquire ~14 (replay) or 28 (bootstrap) contiguous days of Bronze for M6;
   - whether any extra node is acceptable for M6/M7 measurements.

## 7. Not done in this review

- No pipeline command, no new epoch or domain, no serving action, no image change, no worker restart.
- Kafka consumer lag and topic sizes were not read (the health Job only resolved topic ids).
- The `gdelt-health` Job and the earlier leftover pods (`gdelt-silver-compare*`, `gdelt-serving-qual-1213k`) were not
  removed. Deleting Jobs needs approval.

## 8. Update 2026-12-12: M1

M1 is **PARTIALLY QUALIFIED**. See the [M1 qualification](m1_qualification.md).
- R1 passed on real P11 data.
- The assembler is promoted to `storage/gold_assembly.py`; its receipts equal the r7 candidate.
- R5 compared 8 of the 14 outstanding `m05-v1` endpoints, all exact. It was then stopped by the owner because of its
  local runtime. Not compared: `m05-v1` endpoints 26–31 and every `m05-v2` endpoint.
