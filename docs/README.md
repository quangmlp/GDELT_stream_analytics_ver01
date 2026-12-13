# Documentation index

Start here. Requirements and architecture decisions are listed in the root [README](../README.md#authoritative-documentation). This index covers running, troubleshooting and performance work on the current deployment.

**Target architecture (accepted 2026-12-11; partially implemented locally, not deployed): B′, continuous slot-incremental Spark.**
- Decision: [ADR-008](architecture/adr/ADR-008-continuous-slot-incremental-spark.md). Overview: [architecture baseline](architecture/recommended_architecture.md). All ADRs: [ADR index](architecture/adr/README.md).
- Design: [data flow](architecture/data_flow.md), [window computation](architecture/window_computation.md), [serving contract](modules/phase4.md#b-target-serving-contract-m05-v3).
- Plan: [migration plan](planning/development_roadmap.md#b-migration-plan) and [qualification protocol](planning/experiment_plan.md#b-latency-and-qualification-protocol).
- The day-to-day documents below operate the **legacy frozen-epoch** deployment, which stays in use until B′ passes qualification.

## Day-to-day documents

| Need | Document |
|---|---|
| Run, inspect, stop and recover the deployed pipeline | [Cluster operations guide](operations/cluster_operations.md) |
| What Silver does per micro-batch and where the time goes | [Silver processing and performance](../storage/docs/silver-performance.md) |
| Performance baseline, experiments and next steps | [Performance optimization](planning/phase6/performance-optimization.md) |
| Operational telemetry (`gdelt_ops`) and Grafana operational dashboards | [Telemetry guide](operations/telemetry.md) |
| Serving (M07) and the analytical dashboard (M08) | [Phase 4 module](modules/phase4.md), [Phase 4 runbook](operations/phase4.md) |
| Image packaging and local kits | [Packaging](operations/deployment_packaging.md), [foundation](operations/deployment_foundation.md) |
| Legacy deployment design and frozen epochs (superseded as the live model by ADR-008) | [ADR-003](architecture/adr/ADR-003-frozen-epoch-kubernetes-deployment.md), [deployment design](architecture/deployment_design.md) |
| History and verification of the operational stages | [Stage C record](verification/stage_c_operational.md), [hardening log](verification/stage_c_hardening_log.md), [attempt-9 plan](operations/attempt9_deployment_plan.md) |
| Measured Silver run records | [`logs/silver-performance/`](../logs/silver-performance/README.md) (local, git-ignored) |

Raw evidence lives in `.local-data/<run>/` (git-ignored, checksummed). Documents link to it rather than copying it.

## Current status

**Snapshot 2026-12-11.** This is a dated record, not permanent architecture. Check `git log` and the live cluster before relying on it.

| Area | State |
|---|---|
| Deployment | GKE attempt 9, namespace `gdelt-a9`, deployment id `gdelt-a9-01`, 2 × e2-standard-4 nodes. Attempt 8 is scaled to zero and retained |
| Image and artifact | Application image 7: `sha256:bb7b8c25…`, commit `2c4a751`. Processing artifact `a1ff2707`. Serving digest `eecb9a43` |
| Domains | cday, cdayb, cdayc, livea: all epochs COMPLETE. livea epoch 2 is served as sequence 2 (publication `8600b8cc…`), and its old plan `b31ace3c…` is ABANDONED; its staged rows aren't purged. The experiment domains smoa, smob and smoc are each PREPARED, never served |
| Functional and recovery milestones | Frozen epochs with C1–C5: supervised acquisition, planner, serialized completion, recovery. Gold once per epoch. Boundary-kill recovery passed (cdayc). Streaming serving qualified live on 1.21M rows. One release per Gold generation; ABANDONED state. M09 telemetry live |
| Silver | Unchanged since `a1ff2707`. The `--max-offsets` planner fix (`2c4a751`) gives one micro-batch for the 99,881-offset workload (driver 459 s against 555 s) |
| Open performance issues | Canonical recompute plus copy-on-write rewrite every batch. Double decode. Repeated full scans and count queries. Python completion re-parse. GKG step variance (cause unknown). No task-level Spark metrics |
| Other open items | The Grafana reader's 1M-row limit isn't fixed. Uncommitted reader-limit and memory notes in `docs/modules/phase4.md` await owner review. The isolated serving qualification database `gdelt_serving_q1` is retained |
| B′ M1 analytics (2026-12-12) | **PARTIALLY QUALIFIED**, local only, not deployed. R1 passed on real P11 data. The assembler is promoted to `storage/gold_assembly.py`. R5 was stopped on purpose; open: `m05-v1` endpoints 26–31 and all `m05-v2` endpoints. See the [M1 qualification](verification/m1_qualification.md) |
| B′ M2 storage: X1 Iceberg on GCS (2026-12-12) | **PASS** on GKE in a scratch bucket and catalog: Workload Identity, merge-on-read, compaction, expiry, restart and concurrency checks; commit p95 1.03 s against the 2 s gate. Four configuration findings for B′ production; F5 is fixed in `storage.spark`. A permanent B′ warehouse passed a smoke test. No production workload uses it. See the [X1 record](verification/x1_gcs_qualification.md) |
| B′ M6 bootstrap (2026-12-12) | **Implemented, locally qualified** on synthetic data (16/16), plus a real-data run on the 8-slot P11 sample (oracle equal at 03:45). Not cloud-qualified, not deployed. Includes the two-day dataset inventory, the cloud replay plan and UNRESOLVED-operation reconciliation (25/25 real-failure checks). See the [M6 record](verification/m6_bootstrap_qualification.md) |
| B′ M3/M4 incremental slice (2026-12-12) | **Implemented, not qualified**, local only, not deployed. End-to-end-tested locally (28/28 for scenarios A–D and F, run4) before later changes that have passed unit and isolated PostgreSQL trigger tests but no end-to-end run. Incremental-versus-rebuild comparison (E) not run; recovery of the paused test operation is unverified. Paused. See the [interim record](verification/m3_local_incremental_qualification.md) |
| B′ deployment review (2026-12-12) | The deployed pipeline is still the legacy frozen-epoch path. B′ components M3–M6 are not implemented. M1 is partly qualified locally and M2 passed (X1). See the [B′ deployment review](verification/bprime_deployment_review.md) |
| Next step (as of 2026-12-11) | B′ migration step M1: analytical core against existing Silver ([plan](planning/development_roadmap.md#b-migration-plan)). Legacy-path experiments such as E-S4 apply only while frozen epochs remain in use |
