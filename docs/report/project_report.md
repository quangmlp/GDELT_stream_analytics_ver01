# Global News Event Stream Analytics with GDELT — Project Report

> **INTERIM DRAFT — 2026-12-12.** Not the final submission. Results in this draft are restricted to evidence produced
> on **2026-12-12 or later** (owner instruction). Earlier runs (legacy frozen-epoch cloud epochs, the 2026-11-29 audit,
> Stage C live runs) are cited only as context or history and are **not** used as results. Experiment result tables
> that have no evidence from 2026-12-12 onward are deliberately left blank (`—`).
>
> Authorities: coursework scope [`problem.md`](../../problem.md); project outcomes [`GOALS.md`](../../GOALS.md);
> technical decisions in the [ADR index](../architecture/adr/README.md). This report summarizes and links; it does not
> change any status in those sources.

## Evidence-status legend

**Qualification level** (used for components):

| Level | Meaning |
|---|---|
| Designed | Specified in an accepted ADR or architecture document; no code |
| Implemented | Code exists in a commit |
| Tested | Unit or integration tests pass; **not** end-to-end qualification |
| Locally qualified | End-to-end on a laptop against a defined correctness reference |
| Cloud qualified | End-to-end on GKE against a defined correctness reference |
| Representative | Measured on a representative workload (coursework target 20–100 GB) |
| Not verified | No evidence dated 2026-12-12 or later |

**Value type** (used for numbers): **M** directly measured · **D** derived from measured data · **E** estimate ·
**H** hypothesis · **NM** not measured.

---

## Executive summary

**Question.** How can a distributed streaming platform identify emerging events and significant changes in global news
attention with low processing latency and correct recovery behavior?

**Approach.** GDELT 2.0 Events, Mentions and GKG (main and translingual feeds) are acquired into immutable,
checksum-addressed Bronze on Google Cloud Storage. Spark normalizes them into Iceberg Silver tables and computes exact
15-minute, 1-hour and 24-hour Gold windows, 28-day baselines and baseline-relative burst rankings. Two operational paths
share the same transformation code and table contracts:

1. **Historical bootstrap (M6):** GCS Bronze → Spark batch → Iceberg Silver/Gold. It builds history and baselines.
   It does **not** use Kafka.
2. **Incremental / replay streaming (M3/M4):** Bronze → ingest/replay → Kafka → one long-running Spark Structured
   Streaming application → Silver/Gold → ClickHouse → Grafana.

**What is demonstrated as of 2026-12-12 (evidence dated today):**
- The analytical core (`m05-v2` quality, `m05-v3` sparse output, exact gap-algorithm distinct counts, endpoint
  assembler) reproduces an independently served real-data publication exactly and passes property tests against an
  exhaustive oracle (**locally qualified, partially**: M1 R5 incomplete).
- Iceberg on GCS works on GKE with Workload Identity: commit p95 **1.03 s** (M) against a 2 s gate (**cloud qualified**
  for storage operations, X1).
- The M6 bootstrap is **locally qualified** (synthetic 16/16 checks; a real 8-slot run equal to the oracle at one
  endpoint) and its UNRESOLVED-operation reconciliation passes 25/25 real-failure checks locally.
- The M3/M4 incremental streaming slice is **implemented and end-to-end-tested locally** for scenarios A–D and F
  (28/28), but **not qualified**: the incremental-vs-rebuild comparison has not run.
- A first **cloud** M6 bootstrap over two days (1,152 source files, **2,728,659,131 bytes** M) reached a verified frozen
  input batch, then was **stopped during Silver** after six Spark worker evictions (§5, §9). No Silver commit, no
  Gold, no validation.

**What is not demonstrated:** any of the four mandatory system experiments (throughput, window size, scale-out,
failure/recovery of a stream worker) with evidence dated today; end-to-end latency; Kafka streaming on GKE for the
target architecture; a real-data emerging-topic demonstration on the dashboard; the 20–100 GB workload.

---

## 1. Introduction, background and business problem

GDELT publishes machine-extracted news events (Events), event–article links (Mentions) and document-level themes,
persons, organizations and locations (GKG 2.1) every 15 minutes, in English ("main") and translated ("translingual")
feeds. The project turns these updates into windowed attention analytics and answers the central question:
**which topics increased most strongly in the latest window relative to historical behavior?**

Scope and analytical meaning are defined in the [analytics catalogue](../project/business_problem.md) (A01–A07).
Interpretation limits apply: higher attention is not severity; translation, syndication, outlet coverage and
extraction errors can create apparent bursts; no labeled ground truth exists, so detection *usefulness* is not
evaluated (only numerical correctness).

## 2. Architecture and design rationale

### 2.1 Accepted architecture (B′, ADR-008)

```text
                     GDELT lastupdate*.txt (poll) / masterfilelist* (gap recovery)
                                         │
                                         ▼
                     Ingest service ──► Bronze on GCS (create-only, Workload Identity)
                           │                        │                    slot ledger (PostgreSQL)
           publish rows (idempotent, acks=all)      │                    MISSING→ACQUIRED→PUBLISHED→CONSUMED
                           ▼                        │                    (+ HISTORICAL_COMMITTED from M6)
                   Kafka (events / mentions / gkg)  │
                           │                        ▼
   (2) INCREMENTAL / REPLAY PATH          (1) HISTORICAL BOOTSTRAP PATH (M6)
   one long-running Spark Structured      Spark batch: frozen inventory → Silver
   Streaming app, foreachBatch:           → Gold for [W−n, W) → validation vs oracle
   Silver → Gold cells → endpoint Gold    → completion record (+ HISTORICAL_COMMITTED)
                           │                        │
                           └────────┬───────────────┘   serialized writer: bootstrap completes
                                    ▼                   before streaming starts (data flow §6)
                    Iceberg Silver / Gold on GCS  (JDBC catalog in PostgreSQL)
                                    │
                                    ▼
                    ClickHouse (endpoint revisions, releases, evidence) ──► Grafana (released views only)
```

| Design choice | Rationale | Source |
|---|---|---|
| Spark Structured Streaming + Spark batch, not Flink | One transformation code base for history and live; Iceberg integration; coursework allows equivalents | ADR-001, ADR-008 |
| Bronze on GCS, create-only | Immutable source evidence; replay and rebuild from preserved input (problem §10) | ADR-005 |
| Kafka only for incremental data | Kafka retention is not the archive; bootstrap reads Bronze directly | ADR-008 A4/A5 |
| Exact distinct counts via per-quarter gap cells | No approximation; incremental maintenance of 15m/1h/24h windows | [window computation](../architecture/window_computation.md) |
| Window-scoped quality `m05-v2` | One parser reject must not degrade every window of a scope | ADR-007 |
| Sparse `m05-v3` output, release-gated serving | Output volume and serving cost dominate replay cost; per-endpoint atomic visibility | ADR-008 A10–A14 |
| No Gold logic in ClickHouse/Grafana | Dashboard presents computed results only (problem §5) | ADR-008 |

### 2.2 Why two historical paths exist, and what each proves

| | (1) Historical bootstrap (M6) | (2) Incremental / replay streaming (M3/M4) |
|---|---|---|
| Input | Frozen Bronze inventory for `[start, W)` | Kafka records published from Bronze, with completion markers |
| Engine | Spark batch | One long-running Structured Streaming application (`foreachBatch`) |
| Purpose | Initialize Silver/Gold history and 28-day baselines | Low-latency updates, late data, corrections |
| Shared | `normalize`, `canonical_sql`, gap cells, endpoint assembler, Silver/Gold table definitions (`bprime_tables`) | same |
| Evidence it can give | Batch correctness vs oracle, bulk throughput | Streaming correctness, offsets/checkpoints, latency, Kafka lag, stream recovery |
| Evidence it **cannot** give | Kafka throughput, offset/checkpoint recovery, streaming latency | — |

A successful M6 bootstrap is therefore **not** evidence of Kafka streaming correctness, throughput or checkpoint/offset
recovery.

### 2.3 Legacy path (context only)

The cluster currently also hosts the legacy **frozen-epoch** path (ADR-003, superseded as the live model by ADR-008):
cumulative epochs, Kafka offset ranges frozen per epoch, `availableNow` Spark runs, Gold once per epoch, one serving
release per epoch. Its live results predate 2026-12-12 and are not used as results here.

## 3. Dataset, acquisition, provenance and ingestion pipeline

### 3.1 Dataset

GDELT 2.0, six streams: {Events, Mentions, GKG} × {main, translingual}, 15-minute slots. Format: headerless TSV in ZIP;
Events 61 columns, Mentions 16, GKG 27 ([dataset analysis](../data/gdelt_dataset_analysis.md), schema facts).

**Measured volume for the current cloud window** (2026-12-10 00:00 → 2026-12-12 00:00 UTC, 192 slots), from the
recorded GCS object sizes of the frozen batch (M):

| Stream | Files | Bytes (compressed) |
|---|---:|---:|
| events/main | 192 | 14.5 MB |
| events/translingual | 192 | 11.4 MB |
| mentions/main | 192 | 19.4 MB |
| mentions/translingual | 192 | 15.1 MB |
| gkg/main | 192 | 903.8 MB |
| gkg/translingual | 192 | 1,764.4 MB |
| **Total** | **1,152** | **2,728,659,131 B (2.73 GB); 14.21 MB per slot (D)** |

GKG is 97.9% of bytes (D). The earlier "2.73 GB" planning figure was an estimate; this measured total confirms it.
Evidence: `.local-data/m6-cloud-20261212/report-snapshot/bronze-bytes.txt`, derived from `jobs/freeze.result.json`.

**Coursework workload target:** 20–100 GB. At 14.21 MB/slot (D), 20 GB ≈ 1,407 slots ≈ 14.7 days and 100 GB ≈ 73 days
(E, assumes the two-day density holds). The two-day run is an **initial integration workload**, not a large-scale
benchmark.

### 3.2 Acquisition and provenance (evidence dated 2026-12-12)

Acquisition of the 576 missing files used the existing deployment Jobs on the deployed image
`application@sha256:bb7b8c25…` (commit `2c4a751`):

| Step | Job | Result (M) | Evidence |
|---|---|---|---|
| Coverage selection | `prepare coverage-plan m6_2d_20261210` | FROZEN at 14:40:16Z; 1,152 expected sources | `acquisition/01-*` |
| Download, 12-10 00:00–01:45 | `ingestion historical` | 42 archived, 351,086,436 B downloaded in 8.97 s | `acquisition/02-*` |
| Download, 12-11 01:45 → 12-12 00:00 | `ingestion historical` | 534 archived, 1,521,402,637 B in 69.86 s | `acquisition/03-*` |
| Register into GCS Bronze | `prepare promote --selection-id` | 14:44:40–15:00:08Z; selection 1,152 / 1,152 REGISTERED | `acquisition/04-*` |

Download byte counts include the GDELT master file lists. Paths are relative to `.local-data/m6-cloud-20261212/`.

**Provenance checks (M):**
- The 582 previously registered sources were not updated.
- Pre-existing Bronze objects keep their original creation times. The 576 new objects were created at 2026-12-12T14:xx.
- One version per (dataset, feed, slot); 0 duplicates.

Bronze is create-only (`if_generation_match=0`). Every source carries a SHA-256-addressed manifest linking Silver/Gold
to source files, ingestion runs and code revision.

### 3.3 Kafka ingestion

Designed (data flow §2–§3) and implemented locally for B′ (`storage/ledger.py`, `processing/streaming/incremental.py`):
- an idempotent producer with `acks=all`;
- a PUBLISHED marker written after the flush;
- CONSUMED only when committed Silver reproduces the marker's publisher digest and the offsets cover every marker range.

Local end-to-end evidence: M3 run4 (§5.2). **No Kafka ingestion run of the B′ path on GKE.** Not implemented:
`lastupdate` polling and `masterfilelist` gap recovery for B′.

## 4. Bronze / Silver / Gold data model, storage layout and serving

| Layer | Storage | Content and identity | Lifecycle |
|---|---|---|---|
| Bronze | `gs://gdelt-a9-bronze-aed0ab65/bronze/<dataset>/<feed>/<slot>/…`, manifests `manifests/sources/<version>.json`, batches `manifests/batches/<id>.json` | Original ZIPs; `file_version` = identity(file_id, sha256); one bound version per source | Create-only; corrections create a new version, never overwrite |
| Silver | Iceberg on `gs://gdelt-a9-lake-ebef9616/warehouse`, catalog `iceberg_bprime`; tables `observations`, `quarantine`, `events`, `mentions`, `gkg` | Row identity from file version + row number (ADR-004); canonical keys unique; quarantine for invalid rows (e.g. INVALID_UTF8) | Merge-on-read, partitioned by `days(observed_at)`; receipted commits (operation and step in snapshot properties) |
| Gold | Iceberg, Gold namespace: `cells_distinct`, `cells_events`, `evidence`, `windows`, `baselines`, `bursts` | Windows per (end, width, metric, dimension); sparse baselines/bursts (`m05-v3`) | Versioned generations with `logical_digest` receipts |
| Serving | ClickHouse revisions + `releases`; `released_*` views | One complete revision per (scope, end, width) | Release-gated visibility; Grafana reads released views only |
| Control | PostgreSQL `control.m04.*` (sources, batches, operations, heads, owners, selections, coverage) | Operation state machine PENDING/RUNNING/UNRESOLVED/FAILED/COMPLETE; persistent `canonical` owner | Single canonical writer per domain |

Contracts: [data flow](../architecture/data_flow.md), [window computation](../architecture/window_computation.md),
[serving contract](../modules/phase4.md#b-target-serving-contract-m05-v3).

**Status:**
- Bronze on GCS is in use (M, today).
- The Silver/Gold GCS warehouse is cloud qualified for storage operations (X1, below).
- B′ Gold tables are populated locally only.
- B′ serving (`m05-v3` revisions) is **designed, not implemented**.

**X1, Iceberg on GCS on GKE (2026-12-12, M):** PASS on all eight checks:
- Workload Identity on the driver and executors;
- merge-on-read MERGE, compaction and expiry;
- 200 sequential commits: p50 0.82 s, p95 **1.03 s**, p99 6.60 s;
- interrupted-commit resume exactly once;
- concurrent appenders and a MERGE conflict;
- checkpoint recovery after pod termination;
- orphan detection.

Four configuration findings and one code fix (F5) are recorded in the [X1 record](../verification/x1_gcs_qualification.md).

## 5. Streaming semantics and correctness

### 5.1 Contracts (designed; ADR-008, data flow, window computation)

| Concern | Rule |
|---|---|
| Event time | Events: `DATEADDED` first observation; Mentions: mention observation time; GKG: document DATE as an observation proxy. Acquisition/publication time never replaces event time |
| Windows | UTC half-open `[E − w, E)`, w ∈ {15, 60, 1440} min, ends every 15 min; each width computed and released independently |
| Duplicates | Transport duplicates collapse on row identity; canonical facts deduplicated on business keys; conflicting duplicates become DISPUTED, never silently merged |
| Late data | No silent watermark drop: a late slot travels through Kafka as a correction; changed quarters, successor gaps, dirty endpoints and baseline dependents get new revisions |
| Offsets and checkpoints | A persistent checkpoint plus ledger markers. A slot is CONSUMED only when committed Silver matches its publisher digest and the offsets cover its marker ranges |
| Commit protocol | Per-table atomic Iceberg commits with receipts. A failed or unknown commit becomes UNRESOLVED and blocks canonical work until reconciled. A crashed writer's owner is released only after proof of stop |
| Semantics claim | **No end-to-end exactly-once claim.** Kafka publication is at-least-once across uncertain acknowledgements; deduplication plus receipts aim at effectively-once analytical outcomes, and that is only as strong as the evidence below |

### 5.2 Evidence (2026-12-12 only)

| Evidence | Scope | Result | Level |
|---|---|---|---|
| M3/M4 run4 ([record](../verification/m3_local_incremental_qualification.md)) | Local, synthetic fixtures, Kafka + Spark streaming | 28/28 checks:<br>• out-of-order slots and late markers;<br>• duplicate source delivery and duplicate Kafka messages (0 rows added);<br>• refused invalid transitions;<br>• hard kills after the observations commit, after Silver, after the ledger and before the Spark commit (all converged after restart);<br>• idle 1.7% of one core | Tested end to end locally; **not qualified** (no incremental-vs-rebuild comparison, scenario E) |
| M3 post-run4 changes | Unit and disposable-PostgreSQL trigger tests | 23 tests OK (18 pure, 5 PostgreSQL) | Tested |
| M6 synthetic ([record](../verification/m6_bootstrap_qualification.md)) | Local, 104 slots, 624 expected sources | 16/16:<br>• kills at Silver read, commit-before-receipt, after Gold windows and before completion (all resumed without duplication);<br>• oracle at all 104 ends, 0/0 differences;<br>• independent rerun with identical logical digests | Locally qualified |
| M6 real3 | Local, real P11 (8 slots, 48 files) | Silver 55,817 accepted + 3 quarantined; oracle at 03:45: windows 118,051, 0/0 differences | Locally qualified at one endpoint |
| UNRESOLVED reconciliation | Local, real S3 kill, lost receipt, rollback/expiry | 25/25: committed / not committed / ambiguous classified correctly; Silver equals a clean build after recovery | Locally qualified; GCS failure behavior **not verified** |
| Default test suite (C4 verification) | Pinned JDK 17.0.21.0.3 | 629 run, OK, 98 skipped | Tested |

**Not verified (no evidence from 2026-12-12 onward):**
- Kafka consumer kill or restart on GKE;
- checkpoint restoration on GKE for the B′ stream;
- offset behavior under worker loss;
- incremental-vs-full-rebuild equivalence.

## 6. Mandatory analytics

Definitions: [analytics catalogue](../project/business_problem.md); computation: [window computation](../architecture/window_computation.md).

| Requirement | Metric (grain, denominator) | Implementation | Evidence 2026-12-12 |
|---|---|---|---|
| Country/time counts (A01) | `count(DISTINCT event_id)` by action country; unknown bucket kept; total E | `Gold.compute`, gap cells (additive class) | M1 R1 real-data parity (below) |
| Category distribution (A02) | Same E by root/base/action code; share = count/E; levels never mixed | same | same |
| Emerging themes/entities (A03) | `x_d = count(DISTINCT doc)` per theme/person/org in WEB GKG; N = all eligible documents | gap-algorithm distinct families `gkg_label`, `gkg_total` | X3 exhaustive oracle tests; replay r3/r4 exact on sampled endpoints |
| Media attention trends (A04) | Mention pairs M, documents A, per-event `m_e` | families `mention_pair`, `mention_doc`, `mention_event` | same |
| Geographic concentration (A05) | Known-country share, HHI = Σ(n_c/K)², coverage K/E | derived from country counts | same |
| Rolling 15m / 1h / 24h (A06) | `[E−w, E)` at every quarter end | endpoint assembler `storage/gold_assembly.py` | M1, M6 oracle checks |
| Burst vs historical baseline (A07) | 28 same-time-of-day prior windows, support ≥ 7; score `(p−μ)/max(s, 1e-4)`; count ≥ 10, excess ≥ 5 | `BASELINE_SQL`, `BURST_SQL`, sparse `m05-v3` | R3 sparse tests (boundaries, ties, densified = dense) |
| "Which topics increased most strongly?" | RANKED theme bursts ordered by score, then excess, then dimension | `bursts.rank` | Synthetic fixtures only. **No real RANKED rows yet:** the real windows evaluated today have no 7-day history |

**M1 R1 (2026-12-12, real P11 data, local), M:**
- Local `Gold.compute` `m05-v1` equals the served publication exactly: windows 211,116, baselines 251,160 and bursts
  251,160, 0/0 differences in each.
- `m05-v2` quality-complete rows: **145,257 of 211,116**, all 18 groups equal to ADR-007 §4.
- R5 (the full `m05-v2` comparison over 32 endpoints) is incomplete; it was stopped on purpose.

**Replay Gold correctness (2026-12-12, local, real 32 slots):** gap-cell replay Gold equals the `Gold.compute` oracle
(multiset, every column) on endpoints 1–16, 24 and 32 (1,006,161 window rows for 1–16). Endpoints 17–23 and 25–31 are
not compared. The red checks (a changed denominator) are detected.

## 7. Deployment and runtime environment

| Item | Value (as of the 2026-12-12 snapshot) |
|---|---|
| Cluster | GKE `gdelt-trial`, us-central1-a; 2 × e2-standard-4 (3.92 vCPU, 13.0 GiB allocatable each); namespace `gdelt-a9` |
| Spark | Standalone: 1 master, 2 workers (one per node, anti-affinity), 2 cores / 4 GiB each, executors 3g. worker scratch emptyDir 8Gi from 15:09Z, **restored to 20Gi at 16:20Z** (§10) |
| Image (B′ M6 run) | `us-central1-docker.pkg.dev/project-a5f1dbbb-bd1f-421d-8e3/gdelt/application@sha256:1574a0d41d4490dbaaa182d62ab4d399711f244fd70bde32c0ef71d8093d60e4` |
| Image source | `deployment.package.export_source` of a clean detached worktree at commit **`6265935`**; processing artifact `193f0a8b…43fc`; base runtime layers `bb7b8c25…`; GCP bundle SHA-256 `8ca80292…` |
| Image gates | runtime verify PASS; offline build probe PASS; F5 classpath probe `CLASSPATH_PROBE_OK` |
| Live config | `update-image --artifact-transition` (owner-approved), 15:09Z: Spark master and workers moved `bb7b8c25` → `1574a0d4`; artifact `a1ff2707` → `193f0a8b` |
| Storage | Bronze `gs://gdelt-a9-bronze-aed0ab65`; lake `gs://gdelt-a9-lake-ebef9616/warehouse`; catalog `iceberg_bprime` (PostgreSQL) |
| Identities | `gdelt-driver` / `gdelt-worker` → `gdelt-bronze-reader` (Bronze read, lake objectAdmin); `gdelt-ingestion` → `gdelt-bronze-writer` (Bronze create) |

Commits relevant to the B′ code:
- `16b4ae4`: M1 analytical core.
- `1c60b65`: X1 GCS support.
- `5aa3df3`: shared contracts, M6 bootstrap and reconciliation.
- `6265935`: M3/M4 incremental slice (interim).

**Local evidence and GKE evidence are separate.** M1, M3, the M6 local runs, X3 and the replay profiling are laptop
results. X1, the X3 real build and the M6 cloud attempt are GKE results.

## 8. Performance and scalability experiments

### 8.1 Coursework experiments (results blank: no qualifying evidence dated 2026-12-12 or later)

| Experiment (problem §6) | Variable | Metrics required | Workload | Result |
|---|---|---|---|---|
| E1 Throughput | Replay rate (records/s) | input rate, processing rate, Kafka lag, CPU/memory/storage | B′ stream replay | — |
| E2 Window size | 15m vs 1h vs 24h | processing latency, resource cost | same pinned input | — |
| E3 Scale-out | Worker count on independent nodes | throughput, latency, efficiency | same stream workload | — |
| End-to-end latency | — | source-ready → dashboard p95 (project SLO ≤ 120 s, ADR-008 A19) | B′ stream | — |
| Data volume | 1×/2×/5×/10× | wall time, amplification | toward 20–100 GB | — |

Protocols: [experiment plan](../planning/experiment_plan.md), [E01–E04](../planning/phase6/).

### 8.2 Pre-experiment profiling dated 2026-12-12 (not substitutes for §8.1)

| Run | Environment | Workload | Result | Type |
|---|---|---|---|---|
| X3 real build | GKE, 4 executor cores, Silver path with per-batch canonical rebuild | 96 slots | 1,970.5 s; shuffle 82.87 GB; disk spill 39.29 GB; **5 worker evictions** (scratch then 8Gi); bench phase executor OOM | M |
| Bulk Silver prototype | laptop `local[4]` | 8 slots, 119.8 MB | 2.75 MB/s/core compressed; shuffle 7.4 MB vs 2,231 MB on the current path; identical tables | M (local) |
| Replay Silver | laptop `local[4]` | 32 real slots, 407 MB | 89.0 s, 296,609 rows | M (local) |
| Replay Gold (gap cells, `full` protocol), r4 | laptop `local[4]` | 32 endpoints | 171.6 s / 168.8 s (two runs); −25.7% vs 230.9 s baseline; RSS peak ≈4.6 GiB | M (local) |
| 20 GB through bulk Silver on 4 cores | — | — | ≈46 min | E |
| Silver throughput at 20/50/100 GB in 120 s | — | — | ≈140 / 350 / 700 vCPU | E |

Interpretation (H): Gold output volume × serving publication, and Gold per-endpoint computation, dominate replay cost
over Silver. The current 4-executor-core cluster cannot meet the 20–100 GB / 120 s replay objective on any measured
basis. Source: [performance assessment](../verification/e2e_performance_assessment.md).

### 8.3 Cloud M6 attempt 1 (two days), resource observations (M)

| Measure | Value |
|---|---|
| Bootstrap Job | 15:12:18Z start; pre-check matched the frozen batch; Spark log 15:12:50 → 15:50:41 |
| Spark stages reached | 0, 2, 5, 10, 11, 12, 15 (Silver input and pre-commit stages); stage 10 needed about 30 task runs for 16 tasks |
| Worker evictions | 6 (15:26:30 w1, 15:29:48 w0, 15:36:18 w1, 15:37:38 w0, 15:43:46 w1, 15:48:17 w0); all `Usage of EmptyDir volume "scratch" exceeds the limit "8Gi"` |
| Lost executors (driver log) | 6 |
| Worker `/work` sampled peak (`du -sb`, 20 s interval) | 13,487,494,055 B (spark-workers-1, 15:35:35Z) |
| Node free disk, minimum sampled | 17.9 GB; no node `DiskPressure`/`MemoryPressure` condition |
| Spark event log | Written to the driver's emptyDir; **lost** when the driver pod was deleted (NM: shuffle/spill totals) |

Evidence: `.local-data/m6-cloud-20261212/jobs/resource-samples.txt`, `bootstrap-attempt1.log`,
`report-snapshot/evicted-events.json`.

## 9. Failure and recovery

### 9.1 Coursework failure experiment (blank)

| Failure (problem §6.4) | Lost records | Duplicates | Checkpoint restoration | Offset behavior | Recovery time |
|---|---|---|---|---|---|
| Kill a stream worker/consumer (B′, GKE) | — | — | — | — | — |
| Kill the streaming driver (B′, GKE) | — | — | — | — | — |

### 9.2 Failure evidence dated 2026-12-12

| Case | Environment | Observation | Level |
|---|---|---|---|
| M3 hard kills (4 points) and ingest crashes | local | All converged after restart; duplicate Kafka messages added 0 rows | Tested end to end locally |
| M6 kills (Silver read, commit-before-receipt, after Gold windows, before completion) | local | Resumed from durable stage; the snapshot-evidence path avoided a duplicate commit | Locally qualified |
| Real object-store SIGKILL during a Silver commit (C1 of reconciliation) | local | UNRESOLVED; guard blocks unrelated work; classified NOT_COMMITTED; resumed to COMPLETE; Silver equals a clean build | Locally qualified |
| X1 interrupted commit and checkpoint recovery | GKE | Exactly-once step outcome; streaming batches contiguous, each committed once; in-flight batch re-executed (orphan files, no duplicates) | Cloud qualified (storage only) |
| M6 cloud attempt 1: worker evictions | GKE | Spark retried lost tasks; no Silver commit occurred; no partial state observed | Observed incidentally, **not an experiment** |
| M6 cloud attempt 1: operator stop | GKE | Graceful driver deletion 15:53:01Z, removed 15:53:34Z, on owner request | See §10 state |

## 10. Current cloud attempt: M6 two-day bootstrap snapshot

**Snapshot time: 2026-12-12T15:58:30Z** (read-only inspection). This supersedes the earlier summary that reported
"at least five evictions, latest 15:43:46Z, Silver operation PENDING": newer evidence shows a sixth eviction and an
operator stop.

| Stage | Result |
|---|---|
| 1. Image | **PASS**: digest `sha256:1574a0d4…60e4`, commit `6265935` |
| 2. Acquisition and coverage | **PASS**: 576 files acquired; selection `m6_2d_20261210` FROZEN; 1,152 / 1,152 REGISTERED |
| 3. Re-inventory | **PASS**: 1,152 bound versions, 0 unbound, one version per source |
| 4. Batch freeze (writer identity, separate Job) | **PASS**, after attempt 1 failed before any write (a NetworkPolicy label mismatch in the experiment Job) |
| 5. Freeze evidence | **PASS**:<br>• batch `bpb_55cb6fd7272a28bf6a66965a`, READY;<br>• manifest SHA-256 `0d9aba68…50c7`, GCS generation `1797087968322756`, 3,809,268 B;<br>• versions SHA-256 `430d6276…b7a`;<br>• source-object generations SHA-256 `6a7293c2…21d7`;<br>• bound code `6265935` / `193f0a8b…` |
| 6. Bootstrap (driver identity, unmodified `storage.bootstrap`) | **PARTIAL, stopped.** The pre-check confirmed the exact pre-frozen batch (match = true). Silver operation `388f0132…` was created at 15:41:11Z, PENDING, with **no Silver commit**. After 6 worker evictions the driver was stopped at 15:53Z on owner request |
| Gold, validation, completion | **NOT REACHED** |

**State at the snapshot (M):**
- bootstrap record `bootstrap:m6_2d_20261212a` RUNNING / stage PREPARED (stale: the process was killed);
- Silver operation `388f0132…` PENDING;
- persistent `canonical` owner **RUNNING** (stale, held by the stopped driver);
- Silver namespace `m6s_2d_20261212a` with 5 empty tables;
- no Gold namespace;
- 0 Spark applications;
- Job `gdelt-m6-bootstrap` Failed.

**Deviations from the single-process M6 procedure (documented, owner-approved):**
- **Identity split:** no single cloud identity can both create the Bronze batch manifest and write the lake, so the
  freeze ran as a separate writer-identity Job using the unmodified `Bootstrap.prepare` code path. The driver
  bootstrap then found and verified the identical batch.
- **Worker image:** a pickled closure from the new code (`storage.gold._blocks`) is absent from the deployed worker
  image, confirmed with a positive and negative control. The Spark workers were therefore moved to the new image with
  the guarded `update-image --artifact-transition`. One consequence is that legacy frozen epochs are read-only under
  the new artifact.

**Eviction analysis.**
- **Observed:** six kubelet evictions, each stating that the `scratch` emptyDir exceeded its 8Gi limit. The worker
  StatefulSet revision changed from 9 (20Gi, the owner-approved live patch of 12-12 01:52) to 10 (8Gi). Revision 10 was
  created by the 15:09Z `update-image`, which re-rendered the workers from the committed deployment code (8Gi). No node
  pressure condition; minimum node free disk 17.9 GB.
- **Hypothesis (H, not verified):** Silver shuffle and spill for 192 slots exceed 8Gi per worker. This is consistent
  with the X3 96-slot build (82.9 GB shuffle, evictions at 8Gi), but the event log that would confirm it was lost.

**Recovery and attempt 2** (2026-12-12, record `.local-data/m6-cloud-20261212/recovery/RECOVERY.md`), M:

| Step | Result |
|---|---|
| Inspection | Operation `388f0132…` PENDING with no active step and no receipts. All 5 Silver tables at their creation metadata, with 0 snapshots and no data files. **No commit occurred; recovery is unambiguous** |
| Stop proof | Old driver pod gone; `app-20261212151253-0000` FINISHED; 0 executors and 0 executor JVMs on both workers |
| Scratch restore | Worker `scratch` 8Gi → 20Gi (the only spec change); workers rolled one at a time and Ready on separate nodes |
| Owner release | Documented `storage release-owner … --previous-owner-stopped`, guarded on the dead attempt's marker; STOPPED at 16:21:08Z |
| Attempt 2 | Same spec, batch, image and selection; resume pre-check passed. `spark-workers-1` was **evicted at 16:39:46Z at the 20Gi limit** (sampled `/work` peak 20,531,502,095 B; worker-0 peak 14,829,720,057 B; node free ≥ 11.32 GB). Stopped at 16:41Z while the operation was still `PENDING` with no receipts |
| State after | Record RUNNING/PREPARED (2 attempts). Operation PENDING, uncommitted. **`canonical` owner RUNNING (stale, from attempt 2), not released.** Silver tables unchanged. Spark event log not captured (NM) |

Observed: the Silver input stage of this 192-slot batch needs more than 20 GB of scratch on at least one worker.
Each worker already requests 17Gi of the node's 17.5 GiB allocatable ephemeral storage. The cause inside Spark
(shuffle versus spill) is not measured.

**The single-process M6 procedure is not cloud-qualified.** The resume steps below were done for attempt 2 and failed
at the 20Gi limit; another attempt needs an owner decision on the workload or resources:
1. restore 20Gi scratch;
2. after proving the driver is dead, release the stale `canonical` owner;
3. rerun the same spec, which resumes from PREPARED.

Steps 1 and 2 are owner decisions.

## 11. Dashboard and demonstration

| Item | Status |
|---|---|
| Analytical dashboard (M08) | Implemented for the legacy `m05-v1` serving contract: A01–A07 panels, width/endpoint/label filters, release pinning. Its live verification predates 2026-12-12 (**not used**) |
| Operational dashboards (M09 `gdelt_ops`) | Implemented; legacy-path telemetry. No B′ t0–t8 latency timestamps yet |
| B′ dashboard over `released_*` views | **Designed, not implemented** |
| Emerging event visible during replay (required deliverable) | **Not demonstrated.** No real RANKED burst exists until at least 7 days of history are processed |

## 12. Discussion, limitations and conclusion

**Behavior explained by the evidence:**
- **Cost.** Replay cost is driven by Gold output volume and per-endpoint computation, not by parsing or Iceberg commits
  (commit p95 ≈1 s, M). Moving to sparse output and gap cells cut local Gold time by 26–29% (M) with exact oracle
  equality on the compared endpoints.
- **Shuffle and spill on the cloud.** Shuffle and spill on 4 executor cores with 8Gi scratch produce worker evictions
  on multi-day Silver builds (X3, and the M6 attempt today). The run makes no progress beyond task recomputation,
  rather than corrupting state: receipts and PENDING operations show no partial commit.
- **Correctness controls fail closed.** These fail-closed controls were exercised today; each stopped the run instead of
  producing wrong output:
  - a spec or code change after the freeze;
  - an unfinished-operation guard;
  - receipts;
  - network policy;
  - artifact gates.

**Limitations:**
- No coursework experiment results dated today.
- No B′ Kafka streaming on GKE.
- No end-to-end latency measurement.
- No real-data burst demonstration.
- The workload is 2.73 GB against the 20–100 GB target.
- Scale-out beyond 2 nodes is impossible on the trial quota without an approved change.
- GCS failure behavior is unqualified.
- Several status documents are stale (below).

**Conclusion (interim):**
- The analytical core and storage foundation are correct where tested.
- The architecture separates history (M6) from streaming (M3/M4) as designed.
- The decisive coursework evidence is still missing: streaming throughput, latency, scale-out and stream-worker
  failure recovery on the distributed deployment.

### Further evidence needed before final submission

1. Complete the two-day M6 bootstrap on GKE (with restored scratch): validation and a COMPLETE record.
2. Run the B′ stream on GKE from the bootstrap watermark, with Kafka; measure t0–t8 latency per width.
3. E1 throughput: replay-rate ladder with Kafka lag and resources.
4. E2 window-size comparison on the same pinned input.
5. E3 scale-out: 1 vs 2 workers on independent nodes.
6. Failure experiment: kill a stream worker and the driver; report lost/duplicate records against the reference,
   checkpoint/offset behavior and recovery time.
7. Replay demonstration with ≥ 7 days of history so a real RANKED burst appears on the dashboard.
8. A larger volume (toward 20 GB) after sizing from steps 1–3.

## Appendix A. Evaluation rubric evidence matrix (problem §9)

| Criterion (weight) | Coursework requires | Project implements | Strongest evidence (dated 2026-12-12) | Level | Missing / unverified |
|---|---|---|---|---|---|
| Architecture and streaming design (15%) | Distributed streaming design combining history and simulated live updates | B′ (ADR-008): GCS Bronze, Kafka, Spark Structured Streaming, Iceberg on GCS, ClickHouse, Grafana; separate bootstrap and stream paths | Accepted ADRs; X1 on GKE; M6 cloud attempt reached a frozen input | Designed; partly implemented; storage cloud qualified | B′ stream on GKE; serving `m05-v3`; handoff |
| Ingestion pipeline (15%) | Automated retrieval, publication to Kafka | Ingestion CLI, Bronze promote, coverage selections, ledger and markers (B′) | Today: 576 files acquired and registered with provenance on GKE; M3 local Kafka path 28/28 | Acquisition cloud-operational; B′ Kafka path locally tested | `lastupdate` polling, gap recovery, B′ publisher on GKE |
| Storage and data model (10%) | Immutable raw, normalized Silver, aggregate Gold | Create-only GCS Bronze; Iceberg Silver/Gold with receipts; control DB | X1 PASS; Bronze provenance checks today | Storage cloud qualified; B′ tables local | Populated Silver/Gold on GCS; compaction and expiry operations in use |
| Streaming processing correctness (20%) | Event time, windows, duplicates, late data, semantics | Contracts in §5; receipts; ledger CONSUMED rule | M3 run4 28/28 (local); M6 synthetic 16/16; reconciliation 25/25; M1 R1 | Locally tested or qualified | Scenario E; any GKE streaming correctness; exactly-once is not claimed |
| Analytics (10%) | Country/time, categories, themes/entities, attention, geography, 15m/1h/24h, bursts, top increase | A01–A07 in `Gold.compute`, gap cells, assembler | M1 R1 exact on real data; replay oracle equality on sampled endpoints; X3 exhaustive tests | Partially qualified | M1 R5; real RANKED bursts; endpoints 17–23, 25–31 |
| Throughput and scalability (15%) | Rate, window-size, scale-out experiments | Protocols E01–E04; profiling harnesses | Profiling only (§8.2); no experiment | Not verified | All of E1–E3, latency, data-volume ladder |
| Fault tolerance and recovery (10%) | Kill a worker/consumer; loss, duplicates, checkpoints, offsets, recovery time | Owner protocol, receipts, reconciliation, checkpoints | Local kills (M3, M6, reconciliation); X1 checkpoint recovery on GKE | Locally qualified; storage on GKE | The required stream-worker kill on GKE with loss/duplicate accounting |
| Dashboard, report, presentation (5%) | Dashboard; demo of an emerging event; report | Legacy M08/M09 dashboards; this draft | This interim report | Partial | B′ dashboard; replay demonstration |

## Appendix B. Reproduction pointers (2026-12-12 evidence)

| Item | Location |
|---|---|
| Image build context, export, logs, provenance | `.local-data/m6-cloud-20261212/image/` |
| Acquisition Jobs (records, logs, run script) | `.local-data/m6-cloud-20261212/acquisition/` |
| Freeze and bootstrap Jobs, runners, renderer, resource samples | `.local-data/m6-cloud-20261212/jobs/` |
| Worker-image skew test | `.local-data/m6-cloud-20261212/skew/` |
| Image update plan and result | `.local-data/m6-cloud-20261212/update/` |
| Snapshot (events, control state, byte totals) | `.local-data/m6-cloud-20261212/report-snapshot/` |
| M1, M6 local, reconciliation, M3, X1, X3, replay | the respective records under [`docs/verification/`](../verification/) |

## Appendix C. Stale or conflicting status statements (proposed corrections, not applied)

| Document | Statement | Why stale | Proposed minimal correction |
|---|---|---|---|
| `GOALS.md` §3 | ADR-008 "not yet implemented" | M1, X1, M6 and the M3/M4 slice are committed (`16b4ae4`…`6265935`) | "partially implemented; not qualified end to end" |
| `GOALS.md` §5 | "Current boundary: work is still in local qualification … do not assume … deployed to cloud" | GKE attempt 9 has run since 2026-12-10; X1 is cloud qualified; the M6 cloud attempt runs | State the actual boundary: cloud foundation deployed, B′ cloud qualification in progress |
| `docs/architecture/recommended_architecture.md` | "Implementation has not started" | Same as above | Reference the M1/M6/M3 records |
| `docs/README.md` status table | Image 7 `bb7b8c25…`, artifact `a1ff2707` | Spark moved to `1574a0d4…` / `193f0a8b…` at 15:09Z today | Update the deployment row |
| `docs/README.md`, B′ deployment review row | "M3–M6 are not implemented" | Contradicts the M6 and M3 rows in the same table | Mark the review as a dated pre-C3 snapshot |
| `docs/verification/bprime_deployment_review.md` §1 | Verdict "M3–M6 not implemented" | Superseded by `5aa3df3`, `6265935` | Add a superseded note |
| `docs/verification/m6_bootstrap_qualification.md` §6 | Workers have 20Gi scratch, judged sufficient for two days | Live 20Gi was reverted to 8Gi at 15:09Z and restored at 16:20Z; the committed renderer still says 8Gi, so the next `update-image` reverts it again; 20Gi was exceeded by the two-day Silver stage | Record both facts; move the scratch size into the rendered config |
| `docs/verification/m6_bootstrap_qualification.md` §8 | Single-process cloud plan | Identity split requires the two-Job freeze; worker-image alignment is required | Add the deviation |
| `docs/verification/e2e_performance_assessment.md` §8 item F | "approved scratch change already applied" | Reverted by today's image update | Note the revert |
| `docs/operations/telemetry.md` vs roadmap | "M09" means telemetry in code but experiments in the roadmap | Naming conflict (already noted in telemetry.md) | Resolve the module numbering |
