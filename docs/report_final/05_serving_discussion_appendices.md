# Chapter 8 & Appendices — Serving, Dashboard, Discussion, Conclusion, and Supporting Records

> **Status:** Draft 1 (English, 2026-12-13), aligned with `00_outline_and_conventions.md` (Revision 2).
> **Evaluation rubric mapping (`problem.md` §9):** Chapter 8 directly serves *Dashboard, report, and presentation* (5%) and synthesizes end-to-end evidence across all criteria in Appendix A.
> **Conventions:** Value-type labels: **[M]** directly measured · **[D]** derived · **[E]** estimate · **[H]** hypothesis · **[NM]** not measured · **[TBD]** pending experiment. Main results use only evidence dated **2026-12-12 or later** (including 2026-12-13 verification records cited with explicit date and path).

---

# Chapter 8. Serving, Dashboard, Discussion & Conclusion

## 8.1 Release-Gated Analytical Serving in ClickHouse

In the continuous slot-incremental architecture (ADR-008 A12–A14; `docs/modules/phase4.md` §B), ClickHouse (`gdelt_serving`) functions strictly as a **disposable query projection**—never as a compute engine for Gold windows or burst scores. Moving from whole-generation exports (`112–487 s` in legacy attempt 9 *(context, pre-2026-12-12)*) to **per-endpoint revisions** decouples serving latency from historical depth:

1. **Per-endpoint revision tables:** For each ready or corrected endpoint `(scope, window_end, width_minutes)`, the streaming publisher writes one complete revision tagged with a deterministic `revision_id` and its pinned Iceberg Gold snapshot ID, alongside any missing quarter-level `evidence` drill-down rows.
2. **Count verification and release gating:** Before exposing a revision, the publisher verifies that the inserted ClickHouse row count matches the Iceberg Gold revision exactly, then inserts a single pointer row into the `releases` table.
3. **Atomic visibility via `released_*` views:** Grafana queries only `released_*` views joined against the latest valid release per `(scope, window_end, width_minutes)`. Partial inserts from a crashed export remain invisible and are cleaned up off-path.

```mermaid
flowchart LR
    GOLD[("Iceberg Gold on GCS<br/>Pinned Snapshot<br/>windows · baselines · bursts · evidence")]
    PUB["Serving Publisher<br/>Insert per-endpoint revision<br/>(scope, T, W, revision_id)"]
    REV[("ClickHouse Revision Tables<br/>Unpublished until verified")]
    CHK{"Row Count Matches<br/>Gold Snapshot?"}
    REL[("ClickHouse releases Table<br/>Atomic visibility pointer")]
    VIEW["released_* Views<br/>Latest valid release per (scope, T, W)"]
    GR["Grafana Dashboards<br/>Analytical & Operational<br/>(read-only, zero Gold logic)"]
    GC["Off-Path Cleanup<br/>Drop orphaned / superseded revisions"]

    GOLD --> PUB --> REV --> CHK
    CHK -- "Yes" --> REL --> VIEW --> GR
    CHK -- "No (crash / mismatch)" --> GC
    REV -. "orphans" .-> GC
```

*Fig. 8.1. Release-gated serving architecture in ClickHouse (`revisions → releases → released_* views → Grafana`). Source: `docs/modules/phase4.md` §B; ADR-008 A12–A14.*

**Current status:** The `m05-v3` serving layer is **Designed, not implemented** (`docs/report/project_report.md` §4, §11).

## 8.2 Analytical and Operational Dashboards in Grafana

To satisfy `problem.md` §5, Grafana dashboards **present precomputed Gold metrics and never redefine analytical logic** (no ad-hoc windowing, deduplication, or burst-score formulas in dashboard SQL). Operational dashboards read append-only telemetry from `gdelt_ops` (Kafka lag, stage durations, resource utilization, and `t0`–`t8` latency timestamps once instrumented).

| Serving / Dashboard Component | Current Status (2026-12-13) | Qualification Level |
|---|---|---|
| Legacy analytical dashboard (`m05-v1`) | Implemented for legacy `m05-v1` serving (A01–A07 panels, width/endpoint/label filters, release pinning). Live verification predates 2026-12-12 *(context only, not used as result)* | Legacy only |
| Legacy operational dashboards (`gdelt_ops`) | Implemented for legacy-path telemetry; no B′ `t0`–`t8` latency timestamps yet | Legacy only |
| Target ClickHouse serving (`m05-v3` revisions & `released_*` views) | Specified in `docs/modules/phase4.md` §B and ADR-008 A13–A14 | **Designed** |
| Target Grafana dashboard over `released_*` views + drill-down | Panels reading only `released_*` views and `evidence` drill-down | **Designed** |
| Emerging-event replay demonstration (`problem.md` §8) | Requires `≥ 7` days of valid history for real `RANKED` bursts | **Not verified** |

*Table 8.1. Status of ClickHouse serving and Grafana dashboards. Source: `docs/report/project_report.md` §4, §11.*

| Dashboard Query Suite (ClickHouse `released_*` Views) | Concurrency | P50 | P95 (Hypothesis H6 `≤ 3 s`) | P99 |
|---|---:|---|---|---|
| Top-$k$ bursting themes (`A07`, `15m`/`1h`/`24h`) | `2` sessions | `[TBD]` | `[TBD]` | `[TBD]` |
| Country activity & HHI (`A01`, `A05`) | `2` sessions | `[TBD]` | `[TBD]` | `[TBD]` |
| Event category & media-attention trends (`A02`, `A04`) | `2` sessions | `[TBD]` | `[TBD]` | `[TBD]` |
| Document evidence drill-down (`evidence`) | `2` sessions | `[TBD]` | `[TBD]` | `[TBD]` |

*Table 8.2. Dashboard query latency against target hypothesis H6 (`p95 ≤ 3 s`, pending `m05-v3` serving implementation and measurement on GKE). Source: `docs/planning/experiment_plan.md` (H6).*

## 8.3 Emerging-Event Replay Demonstration

The coursework requires a demonstration in which an emerging event becomes visible on the dashboard during replay (`problem.md` §8). Because `A07` enforces `support ≥ 7` valid prior same-time-of-day windows (§6.3), no real `RANKED` burst can be produced until at least **7 days** of valid historical data precede the replayed slot.

> **Fig. 8.2 `[TBD]` (Dashboard screenshot placeholder):** *Grafana dashboard displaying a real-data `RANKED` emerging theme during stream replay, showing current count $x$, expected count $N\mu$, excess, burst score, supporting source diversity, and `source_complete` status. To be captured once a `≥ 7`-day bootstrap (e.g., 9-day run `attempt g`) and `m05-v3` serving/dashboard are operational.*

## 8.4 Discussion

The measured evidence from `2026-12-12` and `2026-12-13` explains three central engineering behaviors of the platform:

1. **Where cost actually lives:** Parsing and Iceberg catalog commits (`p95 = 1.03 s` `[M]` on GCS) are not the dominant bottlenecks. Instead, cost is governed by **GKG byte concentration (`≈ 97.8–97.9%` `[D]`)**, **Silver payload duplication (`3.6×` legacy write amplification `[M]` local)**, **full-width shuffles (`82.87 GB` on 96 slots `[M]` GKE)**, and **full-cadence 24 h Gold output explosion (`123.8 M` window rows in attempt e `[M]` GKE)**.
2. **Accuracy-first optimization works when redundant work is removed:** Every major speedup—narrow-key Silver bulk canonicalization (`2,231 → 7.4 MB` shuffle `[M]` local), thin Silver observation index (`−90.0%` bulk shuffle, `−73.8%` Silver bytes `[M]` local), selective 14/27 GKG retention (`−77.9%` canonical GKG bytes `[M]` local), `lean` Gold persistence (`−24.5%` Gold time `[M]` local), and natural bootstrap cadence (`123.8 M → 7.2 M` window rows, Gold `4,600 → 1,351 s` `[M]` GKE)—preserved **exact `0/0` oracle equivalence** without resorting to approximate sketches or silent watermark drops (ADR-009).
3. **Fail-closed controls hold under real cloud stress:** Across 6 worker evictions at `8 Gi`, a `20 Gi` eviction in attempt 2, an executor heap OOM in attempt d, and two oracle OOMs in attempt e, the write-operation state machine (`PENDING`/`UNRESOLVED`), Iceberg snapshot receipts, persistent `canonical` write ownership, and digest-pinned image gates consistently halted execution rather than committing partial or corrupted state (`docs/report/project_report.md` §12).

## 8.5 Limitations and Unresolved Gaps

In keeping with scientific reporting rigor, this report discloses all material limitations:
- **Incremental-path GKE evidence gap (45% of rubric weight):** Although Iceberg on GCS (`X1`) and the two-day historical bootstrap (`attempt f`) are **Cloud qualified**, the incremental Kafka streaming path (`M3/M4`) has **not** executed on GKE. Consequently, Scenario E (incremental vs. rebuild), `t0`–`t8` freshness latency (SLO `p95 ≤ 120 s`), E01–E04 experiments, and the mandatory `problem.md` §6.4 GKE stream-worker/driver failure experiment remain `[TBD]`.
- **Two-node GKE trial quota:** Cluster capacity is capped at `2 × e2-standard-4` (`4` executor cores total). Scale-out past 2 independent workers (`4`/`8` workers in E03) is `NOT_RUN`, and the `20–100 GB` in `120 s` replay objective is infeasible on 4 cores (`≈ 140–700 vCPU` estimated `[E]`).
- **Workload scale:** The cloud-qualified corpus is `2.73 GB` (2 days) against the `20–100 GB` coursework target (`GOALS.md` §2).
- **Serving, dashboard, and real bursts:** ClickHouse `m05-v3` serving and Grafana dashboards over `released_*` views are *Designed* only; no real `RANKED` burst exists yet (`< 7` days evaluated).
- **Storage & failure gaps:** `UNRESOLVED` reconciliation is locally qualified on S3 (`25/25`), not yet verified against GCS failure modes; ADR-010/011 thin-Silver layout is locally tested (`n = 1` benchmarks) but not yet cloud-qualified with Kafka and the reference oracle; locator partitioning (`data_flow.md` §4.2) remains unimplemented.
- **Documentation drift:** Several repository status documents contain stale statements catalogued in Appendix E.

## 8.6 Conclusion and Future Work

This project designed, built, and systematically hardened a reproducible Big Data analytics platform for global news streams on GKE, GCS, Kafka, Spark, Apache Iceberg, PostgreSQL, ClickHouse, and Grafana. Its storage foundation (`X1`, 8/8 checks, commit `p95 = 1.03 s` `[M]`), create-only GCS Bronze provenance (`1,152 / 1,152` files `[M]`), analytical core (`A01`–`A07`, exact gap distincts, window-scoped quality `m05-v2`, sparse `m05-v3`, natural cadence ADR-012), and two-day historical bootstrap (`attempt f`, watermark oracle `0/0` differences across `15m`/`1h`/`24h` `[M]` GKE) are verified and fail-closed.

**Priority path to full coursework completion:**
1. Complete a `≥ 7`-day cloud bootstrap (e.g., 9-day `attempt g`) to unlock real `RANKED` bursts.
2. Deploy the incremental B′ Kafka publisher and long-running Structured Streaming app on GKE from the bootstrap watermark, verifying Scenario E and `t0`–`t8` latency.
3. Execute E01 (throughput), E02 (window size, after adding width isolation), E03 (`1` vs. `2` independent workers), and the mandatory `problem.md` §6.4 GKE failure-and-recovery experiment.
4. Implement `m05-v3` ClickHouse serving and Grafana `released_*` dashboards to capture the live/replay emerging-event demonstration.

**Future work (`problem.md` §7 stretch goals):** Once all minimum requirements are cloud-qualified, natural extensions include (a) benchmarking Apache Flink against Spark Structured Streaming on identical GDELT slots, (b) contrasting end-to-end transactional exactly-once sinks against our idempotent effectively-once design, (c) evaluating bounded watermarks vs. full late-slot correction propagation under controlled lateness distributions, and (d) adding automated topic-burst alerting with precision/recall evaluation against curated real-world news events.

---

# Appendices

## Appendix A. Evaluation Rubric Evidence Matrix (`problem.md` §9)

| Criterion (Weight) | Coursework Requirement | Project Implementation | Strongest Evidence (`≥ 2026-12-12`) | Qualification Level | Remaining Gaps (`[TBD]`) |
|---|---|---|---|---|---|
| **Architecture & streaming design (15%)** (Ch 1: 5%, Ch 2: 10%) | Distributed streaming design combining history and live/replayed updates | Continuous slot-incremental Spark (ADR-008): GCS Bronze, Kafka, Spark batch + Structured Streaming, Iceberg on GCS, ClickHouse, Grafana; ADR-009–012 | Accepted ADR-001–012; X1 PASS on GKE `[M]`; M6 two-day bootstrap cloud-qualified (`attempt f`, 2026-12-13) `[M]` | **Cloud qualified** (storage & 2-day bootstrap); streaming **Tested** locally | B′ streaming on GKE; `m05-v3` serving; live handoff |
| **Ingestion pipeline (15%)** (Ch 3) | Automated GDELT retrieval and publication to Kafka | Acquisition CLI, coverage selection, create-only GCS Bronze (ADR-005), slot ledger & idempotent Kafka publisher (`M3`) | `1,152 / 1,152` files registered on GKE with provenance (`576` new, 2026-12-12) `[M]`; `M3 run4` `28/28` local `[M]` | Acquisition: **Cloud qualified**; Kafka publisher: **Tested** (local) | `lastupdate` polling, `masterfilelist` gap recovery, B′ publisher on GKE (Table 3.5) |
| **Storage & data model (10%)** (Ch 4) | Immutable raw Bronze, normalized Silver, aggregate Gold | Create-only GCS Bronze; Iceberg MoR Silver (thin index ADR-010, 14/27 GKG ADR-011) & Gold (gap cells, `m05-v3`, ADR-012) on GCS; PostgreSQL control plane | X1 `8/8` PASS (`p95 = 1.03 s`) `[M]` GKE; 2-day Silver/Gold populated on GCS (`attempt f`, 2026-12-13) `[M]`; ADR-010/011 local benchmarks (`n = 1`, 2026-12-13) `[M]` | **Cloud qualified** (2-day GCS warehouse); ADR-010/011 **Tested** (local) | Representative `20–100 GB` amplification (Table 4.8); locator partitioning; ADR-010/011 cloud qualification |
| **Streaming processing correctness (20%)** (Ch 5 Part A) | Event time, windows, duplicates, late data, honest semantics | Semantic contracts (§5.1–5.7), receipts, `CONSUMED` proof (ADR-010 §5), periodic oracle `V1`–`V7` | `M3 run4` `28/28` local; `M6 synthetic` `16/16` local; reconciliation `25/25` local; `attempt f` watermark oracle `0/0` on GKE (2026-12-13) `[M]` | Bootstrap: **Cloud qualified** (2-day); Streaming: **Tested** (local) | Scenario E (Table 5.6); GKE streaming correctness (Table 5.7); no exactly-once claim |
| **Analytics (10%)** (Ch 6) | A01–A07, 15m/1h/24h rolling views, 28-day baseline, burst ranking | `Gold.compute`, gap cells, endpoint assembler, `m05-v2` quality, sparse `m05-v3`, natural cadence | `M1 R1` exact (`145,257 / 211,116`) `[M]` local; replay oracle `0/0` on 18 ends `[M]` local; `attempt f` watermark oracle `779,541` windows `0/0` `[M]` GKE (2026-12-13) | **Cloud qualified** (numerical parity on 2-day set) | Real `RANKED` bursts (needs `≥ 7` days, Table 6.8); full 32-end R5 sweep |
| **Throughput & scalability (15%)** (Ch 7) | E01 throughput, E02 window size, E03 scale-out, latency | Protocols E01–E04, `t0`–`t8` protocol, pre-experiment profiling harnesses | Pre-experiment profiling & cloud attempt e → f (`4,600 → 1,351 s` Gold) `[M]`; **no formal E01–E04 runs** | **Not verified** | E01–E04, `t0`–`t8` SLO (Tables 7.4–7.8); E02 width isolation (`NOT_READY`); 4/8 workers `NOT_RUN` |
| **Fault tolerance & recovery (10%)** (Ch 5 Part B) | Kill worker/consumer; loss, duplicates, checkpoints, offsets, recovery time | Operation state machine (`UNRESOLVED`), receipts, ownership release, checkpoints | Local kills (`M3` 4 pts, `M6` 4 pts, S3 `SIGKILL` `25/25`); X1 checkpoint restore on GKE `[M]`; fail-closed cloud incidents (attempts 1–2, d–e) `[M]` | **Locally qualified**; storage **Cloud qualified** | Mandatory `problem.md` §6.4 GKE stream worker/driver kill (Tables 5.11–5.12) |
| **Dashboard, report & presentation (5%)** (Ch 8) | Dashboard, emerging-event replay demo, technical report | Legacy `m05-v1` M08/M09 dashboards; `m05-v3` serving/dashboard designed; this final report draft | Final report draft (`00`–`05`) | **Partial** | `m05-v3` ClickHouse serving, Grafana `released_*` dashboard, replay demo (Fig. 8.2, Table 8.2) |

*Table 8.3. Evaluation rubric evidence matrix mapped to `problem.md` §9 (updated through 2026-12-13). Source: `problem.md` §9; `docs/report/project_report.md` Appendix A; `docs/verification/m6_bootstrap_qualification.md` §14 (2026-12-13); `docs/verification/silver_thin_index.md` (2026-12-13).*

## Appendix B. Architecture Decision Record Catalogue

| ADR | Title | Date | Status (2026-12-13) | Relationships |
|---|---|---|---|---|
| **ADR-001** | Spark hybrid working architecture baseline | 2026-11-09 | Accepted | Refined by ADR-008 |
| **ADR-002** | Application append-only Bronze for prototype (SeaweedFS) | 2026-11-21 | Accepted; **superseded for new deployments** by ADR-005 | Governs legacy SeaweedFS Bronze only |
| **ADR-003** | Kubernetes deployment with explicit frozen epochs | 2026-12-09 | **Superseded as live processing model** by ADR-008 | GKE/Spark Standalone deployment facts still in force |
| **ADR-004** | Source-row accounting, GKG identity (`gkg-v2`), bounded reference validation (`V1`–`V7`) | 2026-12-09 | Accepted; amended by ADR-008 and ADR-010 (`V2`) | Identities & accounting unchanged in target |
| **ADR-005** | Bronze archives and manifests on Google Cloud Storage | 2026-12-10 | Accepted (2026-12-11, via ADR-008) | Supersedes ADR-002 for new deployments; operational on GKE |
| **ADR-006** | True incremental Gold computation | 2026-12-10 | Option A accepted (legacy); Options B–D superseded by ADR-008 | Replaced by gap cells & endpoint revisions |
| **ADR-007** | Window-scoped Gold quality (`m05-v2`) | 2026-12-11 | Accepted (via ADR-008 A11) | Slot proxy for rejected rows disclosed as assumption |
| **ADR-008** | Continuous slot-incremental Spark architecture (`B′`, A1–A20) | 2026-12-11 | **Accepted target** | Refines 001; supersedes 003, 006 B–D; amends 004, 005, 007 |
| **ADR-009** | Accuracy first; performance from removing redundant work | 2026-12-12 | Principle accepted; O1 accepted for experimental replay only; O2–O3 proposed; O4 resolved by ADR-010 | Governs all optimization gates |
| **ADR-010** | Thin Silver observation index; Bronze is payload evidence | 2026-12-13 | Accepted; **implemented, not qualified** (`silver-thin-index`) | Resolves ADR-009 O4; amends ADR-004 D3 `V2` |
| **ADR-011** | Canonical GKG field retention (14 of 27 positions) | 2026-12-13 | Accepted; **implemented, not qualified** (`silver-thin-index`) | Builds on ADR-010; Bronze unchanged |
| **ADR-012** | Natural output cadence for historical bootstrap (`M6`) | 2026-12-13 | Accepted; **implemented, not qualified** (exercised in GKE attempt f) | Quarter tables stay 96/day; live path stays full cadence; pruning deferred |

## Appendix C. Reproduction Guide and Evidence Locations

| Evidence Package | Date | Primary Record / Artifact Path | Code Revision / Image |
|---|---|---|---|
| Cloud acquisition, freeze, image build, attempts 1–2 | 2026-12-12 | `docs/report/project_report.md` §3.2, §7, §10; `.local-data/m6-cloud-20261212/{image,acquisition,jobs,skew,update,report-snapshot,recovery}/` | Commit `6265935`; `application@sha256:1574a0d4…60e4` |
| Iceberg-on-GCS storage qualification (`X1`) | 2026-12-12 | `docs/verification/x1_gcs_qualification.md` | Commit `1c60b65` |
| M1 analytical core (`R1`), gap cells (`X3` local), replay profiling | 2026-12-12 | `docs/verification/m1_qualification.md`, `x3_local_qualification.md`, `e2e_performance_assessment.md` | Commit `16b4ae4` |
| Bulk Silver local prototype & amplification | 2026-12-12 | `docs/verification/bulk_silver_assessment.md` §6 | Local prototype |
| Incremental Kafka path (`M3/M4 run4`, local `28/28`) | 2026-12-12 | `docs/verification/m3_local_incremental_qualification.md` | Commit `6265935` |
| Thin Silver index & GKG retention (`ADR-010/011`) | 2026-12-13 | `docs/verification/silver_thin_index.md`; `.local-data/silver-thin-20261213/{evidence,bench}/` | Branch `silver-thin-index` (base `1fa4e6f`) |
| Cloud bootstrap attempts d, e, f (2-day cloud-qualified) | 2026-12-13 | `docs/verification/m6_bootstrap_qualification.md` §12–14; `.local-data/m6-cloud-{d,e,f}/run/` | Commit `da5315e`; `bprime-m6-20261213d` (`sha256:b2730b4e…8965`) |
| 9-day cloud bootstrap kit (`attempt g`, in progress) | 2026-12-13 | `.local-data/m6-cloud-g/` (no verification record yet) | Pending |

## Appendix D. Identifier-to-Term Glossary and Disambiguation Register

### D.1 Internal Identifiers → Standard Report Terms

| Internal Identifier | Standard Term in This Report |
|---|---|
| `B′` | Continuous slot-incremental Spark architecture (ADR-008) |
| `M1` … `M7` (single digit) | Migration milestones: M1 analytical core · M2 storage qualification · M3 ingest/markers · M4 continuous Silver · M5 `m05-v3` serving · M6 historical bootstrap · M7 qualification/cutover |
| `M01` … `M10` (two digits) | Logical module responsibilities (`docs/architecture/component_responsibilities.md`) |
| `X1` | Iceberg-on-GCS storage qualification gate (commit `p95 ≤ 2 s`) |
| `A01`–`A07` | Mandatory analytical metric IDs (`docs/project/business_problem.md`) |
| `m04-v1` / `m04-v2`, `gkg-v2` | Silver identity policy v1/v2; composite GKG key `(GKGRECORDID, collection_id, DocumentIdentifier)` |
| `m05-v1` / `m05-v2` / `m05-v3` | Gold global quality / window-scoped quality (ADR-007) / sparse output contract (ADR-008 A10) |
| `SRI`, `row_id`, `business_key`, `payload_hash` | Source-row identity `(file_version_id, row_number)`; occurrence identity; canonical business key; payload fingerprint (index only) |
| `Q*` | Set of quarter-hour buckets modified by a Silver batch |
| `E01`–`E04`, `FR` | Phase 6 experiments: input throughput, window size, scale-out, data volume; mandatory `problem.md` §6.4 failure-and-recovery experiment |
| `H1`–`H7`, `t0`–`t8` | Provisional numerical target hypotheses; end-to-end latency timestamps |

### D.2 Disambiguation Register (Identifier Collisions)

| Collision | Resolution in This Report |
|---|---|
| `M06` (incremental processing module; legacy "M06 reference oracle") vs. `M6` (historical bootstrap milestone) | Never written bare; full role names used |
| `M09` (telemetry `gdelt_ops` in code/dashboards) vs. `M09` (Phase 6 experiments in roadmap) | Distinguished explicitly as "telemetry" vs. "experiment programme" |
| `X3` (local gap-algorithm oracle tests) vs. `X3` (96-slot real Silver build on GKE) | Always qualified explicitly |
| `A01`–`A07` (metrics) vs. `A1`–`A20` (ADR-008 decisions) vs. `A1`–`A6` (Stage A tasks) | Metrics keep two digits; decisions carry `ADR-008` prefix; Stage A tasks appear in history only |
| Legacy `Experiment 4` (failure/recovery) vs. `E04` (data volume) | Written as `FR experiment` vs. `data-volume experiment (E04)` |
| `O1` (ADR-009 lean Gold persistence) vs. `O1` (`experiment_plan.md` Exp. 2A) | Always prefixed with source |
| `H1`–`H7` (target hypotheses) vs. `[H]` (value-type label) | Bracketed `[H]` is reserved strictly for the value-type label |

## Appendix E. Known Documentation Status Conflicts

The following stale or conflicting statements exist in repository documentation (`docs/report/project_report.md` Appendix C). They are recorded here for transparency and were **not** modified outside `docs/report_final/`:

| Document | Stale / Conflicting Statement | Reason Stale | Proposed Minimal Correction |
|---|---|---|---|
| `GOALS.md` §3 | ADR-008 "not yet implemented" | M1, X1, M6, and M3/M4 are committed (`16b4ae4`…`da5315e`) | State "partially implemented; not end-to-end qualified" |
| `GOALS.md` §5 | "Current boundary: work is still in local qualification" | GKE cluster deployed; X1 and 2-day M6 bootstrap cloud-qualified | Update boundary to reflect GKE foundation and B′ streaming gap |
| `docs/architecture/adr/ADR-008-*.md` | "Implementation has not started" (2026-12-11) | Superseded by subsequent commits and verification records | Add historical date note; cite verification records for status |
| `docs/README.md` status table | Cites legacy image `bb7b8c25…` and "M3–M6 not implemented" | Contradicts later rows and deployed images `1574a0d4…` / `b2730b4e…` | Refresh deployment row and mark B′ review as pre-C3 snapshot |
| `docs/verification/m6_bootstrap_qualification.md` §6, §8 | States 20 Gi scratch sufficient and single-process cloud freeze | Reverted to 8 Gi by renderer on `update-image`; two-Job identity split required | Sync rendered scratch default to 20 Gi; note identity-split deviation |
| `docs/operations/telemetry.md` vs. roadmap | Dual meaning of `M09` (telemetry vs. experiments) | Naming conflict already noted in `telemetry.md` | Assign distinct module IDs in roadmap |
