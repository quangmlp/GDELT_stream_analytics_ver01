# Chapter 5. Streaming Semantics, Correctness & Recovery

> **Status:** Draft 1 (English, 2026-12-13), aligned with `00_outline_and_conventions.md` (Revision 2).
> **Evaluation rubric mapping (`problem.md` §9):** This chapter carries **30%** of the coursework grade, divided into two separately assessed parts: **Part A — Streaming processing correctness (20%, §5.1–5.9)** and **Part B — Fault tolerance and recovery analysis (10%, §5.10–5.15)**.
> **Conventions:** Value-type labels: **[M]** directly measured · **[D]** derived · **[E]** estimate · **[H]** hypothesis · **[NM]** not measured · **[TBD]** pending experiment. Main results use only evidence dated **2026-12-12 or later** (including 2026-12-13 verification records cited with explicit date and path). All timestamps are UTC; windows are half-open `[T − W, T)`.

---

# Part A — Streaming Processing Correctness (20%)

## 5.1 Event-Time Semantics

In global news streams, arrival time at the ingestion pipeline fluctuates with upstream publication jitter, network outages, and historical backfills. Substituting acquisition or processing time for event time would shift news bursts into arbitrary intervals and make historical replay non-reproducible. The platform therefore anchors all window assignment strictly to **dataset-defined event time** (`docs/report/project_report.md` §5.1):

| Concern | Contract Rule |
|---|---|
| Event time | Dataset-specific observation timestamp (`observed_at`); acquisition or publication time never replaces event time |
| Windows | Half-open `[T − W, T)` in UTC, `W ∈ {15, 60, 1440}` min, advancing every 15 min; widths are computed and released independently |
| Duplicates | Transport duplicates collapse on `row_id`; canonical facts deduplicate on `business_key`; payload conflicts become `DISPUTED` and are never silently merged |
| Late data | No silent watermark drops; late slots enter via Kafka as corrections propagating through quarter cells, dirty endpoints, and dependent baselines |
| Offsets & checkpoints | Persistent driver checkpoint + PostgreSQL slot ledger; a source version becomes `CONSUMED` only after committed Silver matches its publisher digest and offsets cover its marker ranges |
| Commit protocol | Atomic per-table Iceberg commits with receipts; unknown outcomes enter `UNRESOLVED` and block canonical writes until reconciled; stale ownership is released only after proof of process termination |
| Semantics claim | **No end-to-end exactly-once claim.** Kafka publication and `foreachBatch` execution are at-least-once; deterministic identities, receipts, and recomputation target *effectively-once observable analytical results*, bounded by measured evidence |

*Table 5.1. End-to-end streaming semantic contract. Source: ADR-008; `docs/architecture/data_flow.md` §7; `docs/report/project_report.md` §5.1.*

| Dataset | Event-Time Field (`observed_at`) | Semantics & Rationale | Fallback / Invalid Handling |
|---|---|---|---|
| **Events** | `DATEADDED` | First-observation timestamp of the event in GDELT; avoids the coarser day-only `SQLDATE` field and aligns events to 15-min slots | Missing or unparseable timestamp routes row to `quarantine` (`TYPED_REJECT`) |
| **Mentions** | Mention observation timestamp (`MentionTimeDate`) | Timestamp at which GDELT observed the article mentioning an event; matches media-attention trend timing (A04) | Missing or unparseable timestamp routes row to `quarantine` (`TYPED_REJECT`) |
| **GKG 2.1** | `V2.1DATE` | Document publication/crawl timestamp acting as an observation-time proxy for theme/entity counts (A03, A07) | Missing or unparseable timestamp routes row to `quarantine` (`TYPED_REJECT`) |

*Table 5.2. Event-time definitions per dataset (extending Table 1.5 with validation fallbacks). Source: `docs/report/project_report.md` §5.1; ADR-004 D1.*

## 5.2 Sliding Windows and Width Independence

All mandatory analytical views cover half-open UTC intervals **`[T − W, T)`** for three widths `W ∈ {15 min, 1 h, 24 h}`, advancing on a **15-minute step** (`docs/project/business_problem.md`). Records are filtered to `[T − W, T)` *before* computing distinct counts or unioning labels.

To avoid scanning raw canonical tables repeatedly for overlapping windows, canonical rows are first aggregated into **quarter-hour cells** (`floor15(observed_at)`). An endpoint `(T, W)` assembles its result from the contiguous span of quarter-hour cells inside `[T − W, T)` (`1`, `4`, or `96` cells). Under ADR-008 A12, the three widths are **computed and published independently**: a heavy 24 h endpoint cannot block the publication of a 15 m or 1 h endpoint for the same timestamp `T`.

```mermaid
flowchart TB
    subgraph CELLS["Quarter-Hour Cells (UTC, 15-min grain)"]
        direction LR
        Q0["[T−24h, T−23h45m)"] --- DOTS["… 92 cells …"] --- Q93["[T−1h, T−45m)"] --- Q94["[T−45m, T−30m)"] --- Q95["[T−30m, T−15m)"] --- Q96["[T−15m, T)"]
    end

    W15["15m Window [T−15m, T)<br/>1 cell · published independently"]
    W60["1h Window [T−1h, T)<br/>4 cells · published independently"]
    W24["24h Window [T−24h, T)<br/>96 cells · published independently"]

    Q96 --> W15
    Q93 --> W60
    Q94 --> W60
    Q95 --> W60
    Q96 --> W60
    Q0 --> W24
    Q96 --> W24
```

*Fig. 5.1. Half-open 15-minute, 1-hour, and 24-hour sliding windows assembled independently from quarter-hour cells. Source: `docs/project/business_problem.md`; ADR-008 A12.*

## 5.3 Duplicate Handling and Conflict Resolution

Duplicate records occur at two distinct layers and are resolved deterministically without silent data loss (ADR-004 D1–D2; ADR-010 §Decision 2–3):

1. **Transport and replay duplicates:** Re-delivered Kafka messages or retried batches share the exact same occurrence identity `row_id = identity('silver-occurrence-v1', file_version_id, row_number, policy)`. Anti-joining incoming rows against committed `observations` within the batch's source versions collapses transport duplicates to zero added rows and leaves `source_occurrences` unchanged.
2. **Business duplicates across distinct source files:** Two distinct source rows sharing a canonical `business_key` (e.g., an event republished in a later file version) are checked on their typed payload. If their payloads match (verified on complete typed values, never by hash alone under ADR-010 §Decision 3), they collapse into a single `VALID` canonical row with `source_occurrences = n`.
3. **Payload conflicts (`DISPUTED`):** If two distinct occurrences under the same `business_key` carry differing typed payloads (confirmed via targeted Bronze re-derivation), the canonical row is marked **`DISPUTED`** and excluded from strict Gold analytics. Its displayed variant is chosen deterministically by `(observed_at, feed, file_version_id, row_number)`, while all individual occurrences remain indexed in `observations` and verifiable in Bronze.

## 5.4 Late Data and Corrections

Standard stream engines often rely on **event-time watermarks** to bound operator state, silently dropping any record arriving later than `watermark − allowedLateness`. This platform **explicitly rejects silent watermark drops** (`docs/report/project_report.md` §5.1) for two reasons:
1. GDELT's `translingual` feed routinely lags `main`, and upstream outages or `masterfilelist` gap recovery can deliver valid slots hours after their nominal window end. Dropping them silently would corrupt historical 28-day baselines for all future days.
2. Because all analytical state lives in durable Iceberg tables rather than in-memory Spark state stores (`docs/architecture/data_flow.md` §7.1), retaining historical quarter cells incurs no Spark JVM state-size bound.

Instead, every late slot or republished file travels through Kafka as a **correction**:
- Silver updates canonical tables and emits **`Q*`**, the set of affected quarter-hour buckets (old and new `floor15(observed_at)` of every inserted or modified canonical row, plus mention quarters whenever an event transitions `VALID ↔ DISPUTED`).
- Gold recomputes quarter cells (`occ`, `evidence`, `cells_*`) for `Q*` and updates successor gap pointers, then marks all overlapping endpoints `(T, W)` dirty, along with all **dependent baseline endpoints** at `T + k·24h` (`k = 1…28`), publishing new per-endpoint revisions.

```mermaid
flowchart LR
    LATE["Late Slot / Correction<br/>(via Kafka)"]
    SIL["Silver Canonical MERGE<br/>Emit changed quarters Q*"]
    CELL["Gold Quarter Overwrite<br/>occ · evidence · cells_*<br/>+ successor gap pointers"]
    DIRTY["Dirty Endpoints (T, W)<br/>15m · 1h · 24h overlapping Q*"]
    BASE["Dependent Baseline Endpoints<br/>(T + k·24h, W), k = 1…28"]
    REV["New Gold & ClickHouse Revisions<br/>(old revisions superseded atomically)"]

    LATE --> SIL --> CELL --> DIRTY --> BASE --> REV
    DIRTY --> REV
```

*Fig. 5.3. Late-data and correction propagation from changed quarter cells (`Q*`) to overlapping endpoints and dependent 28-day baselines. Source: ADR-006 §3, §5; `docs/architecture/data_flow.md` §4.3, §7.3.*

## 5.5 Offsets, Checkpoints, Sink Commits, and the Slot Ledger

Achieving correct recovery in Spark Structured Streaming over Kafka and Iceberg requires reasoning explicitly about **three independent state stores** that cannot participate in a single distributed two-phase commit:

1. **Kafka Offsets (broker log):** Immutable per-partition message positions retained within broker retention (target ≈ 72 h, `data_flow.md` §9). Kafka does not know whether Iceberg committed a batch.
2. **Spark Checkpoint (persistent driver volume):** Holds only `offsets/` and `commits/` metadata (no stateful Spark operators exist). Spark writes batch `n`'s offset range to `offsets/n` *before* invoking `foreachBatch(n)`, and writes `commits/n` *only after* `foreachBatch(n)` returns cleanly. If the driver crashes anywhere inside `foreachBatch(n)`, Spark restarts and **re-executes batch `n` with the exact same offsets and `batchId`**—i.e., **at-least-once execution** (`data_flow.md` §7.1).
3. **Iceberg Sink Commits (PostgreSQL JDBC catalog + GCS Parquet):** Each table write executes an atomic CAS pointer swap in PostgreSQL. If the driver crashes *after* Iceberg commits Silver (Step 2) or Gold (Step 5) but *before* Spark writes `commits/n` (Step 8), Spark will replay batch `n` on restart.

**How double counting is prevented across a mid-batch crash.** Because `foreachBatch` re-runs the same `(stream, batchId)` on restart, every write step inside `foreachBatch` checks its own durable **stage receipt** (`gdelt.stream`, `gdelt.batch`, `gdelt.step` embedded in Iceberg snapshot properties and PostgreSQL) before executing (`data_flow.md` §7.2):
- Committed steps are **skipped** without rewriting.
- Uncommitted derived steps **recompute from committed upstream Iceberg snapshots** rather than applying additive increments.
- Even if Kafka delivers duplicate records across different batches, Step 1 deduplicates on `row_id` and Step 2 recomputes canonical rows idempotently by `business_key`.
- A source version `v` advances to `CONSUMED` in the PostgreSQL slot ledger only when (a) distinct landed `row_id`s in `observations ∪ quarantine` equal `expected_records`, (b) committed offsets are `≥ last_offset` on every partition in the marker, and (c) a single Bronze read confirms the publisher digest and landed `payload_hash` values (ADR-010 §Decision 5).

```mermaid
sequenceDiagram
    autonumber
    participant K as "Kafka<br/>(State Store 1: Offsets)"
    participant CK as "Spark Checkpoint<br/>(State Store 2: offsets/ & commits/)"
    participant FB as "foreachBatch(batchId)<br/>(Single Streaming App)"
    participant ICE as "Iceberg on GCS<br/>(State Store 3: CAS Snapshots)"
    participant PG as "PostgreSQL<br/>(Ledger & Receipts)"
    participant CH as "ClickHouse<br/>(Serving)"

    K->>CK: Write batchId offset range to offsets/n
    CK->>FB: Invoke foreachBatch(batchId)
    FB->>ICE: Step 1: Dedup append observations & quarantine (check receipt)
    FB->>ICE: Step 2: Key-scoped canonical MERGE (check receipt)
    FB->>PG: Step 3: Txn (stream, batchId) — ledger CONSUMED, Q*, dirty endpoints
    FB->>ICE: Step 4: Per-quarter overwrite occ, evidence, cells_*
    FB->>ICE: Step 5: Assemble & commit Gold endpoints (15m/1h/24h independently)
    FB->>CH: Step 6–7: Insert revision rows, verify counts, insert release row
    FB->>CK: Step 8: Return → write commits/n (crash before here replays batchId)
```

*Fig. 5.2. Eight-step `foreachBatch` micro-batch lifecycle coordinating Kafka offsets, Spark checkpoints, Iceberg commits, PostgreSQL ledger state, and ClickHouse releases. Source: `docs/architecture/data_flow.md` §7.1–7.2; `docs/report/project_report.md` §2.1, §5.1.*

## 5.6 Commit Protocol and Write-Operation State Machine

All canonical Silver and Gold mutations are wrapped in a persistent **write-operation state machine** stored in PostgreSQL (`control.m04.*`) and guarded by a **single `canonical` write owner** per domain (`docs/report/project_report.md` §4, §5.1):

```mermaid
stateDiagram-v2
    [*] --> PENDING : Operation created & canonical owner acquired
    PENDING --> RUNNING : First step begins
    RUNNING --> COMPLETE : All steps committed with verified receipts
    RUNNING --> FAILED : Clean error before uncertain commit (canonical intact)
    RUNNING --> UNRESOLVED : Crash / timeout during Iceberg CAS commit<br/>(blocks all subsequent canonical work)
    UNRESOLVED --> COMPLETE : Reconciliation proves commit succeeded & resumes
    UNRESOLVED --> FAILED : Reconciliation proves commit did not occur (or rolls back)
    FAILED --> [*]
    COMPLETE --> [*]
```

*Fig. 5.4. Write-operation state machine enforcing fail-closed behavior on uncertain commits (`UNRESOLVED`). Source: `docs/report/project_report.md` §4, §5.1, §9.2.*

- **Uncertain commits (`UNRESOLVED`):** If a driver crashes or loses network connectivity during an Iceberg catalog commit, the operation enters `UNRESOLVED` and **blocks all unrelated canonical work** until reconciliation classifies each table as `COMMITTED`, `NOT_COMMITTED`, or `AMBIGUOUS` by inspecting Iceberg snapshot properties (`operation_id`, `step`, `logical_digest`).
- **Stale ownership release:** A crashed writer leaves the persistent `canonical` owner marked `RUNNING`. Ownership may be released **only after positive proof that the previous process has stopped** (driver pod gone, Spark application `FINISHED`, zero live executors on both workers; `docs/report/project_report.md` §10).

## 5.7 Bootstrap-to-Stream Handoff and Output Cadence

To eliminate concurrent writes to the same Silver namespace, the historical bootstrap (M6) and the live streaming application (M3/M4) execute **strictly sequentially** across a fixed quarter-hour boundary watermark **`W`** (ADR-008 A17; `docs/architecture/data_flow.md` §6):

```mermaid
sequenceDiagram
    autonumber
    participant ING as "Ingestion Service"
    participant BR as "GCS Bronze"
    participant M6 as "Historical Bootstrap (Spark Batch)"
    participant PG as "PostgreSQL Slot Ledger"
    participant K as "Kafka"
    participant SS as "Structured Streaming App"

    Note over M6,PG: Fix historical watermark W; streaming app is STOPPED
    par Bootstrap runs over [start, W)
        M6->>BR: Read frozen Bronze inventory (< W)
        M6->>PG: Commit Silver & Gold (natural cadence, ADR-012)<br/>Mark slots < W as HISTORICAL_COMMITTED
    and Ingestion continues for slots ≥ W
        ING->>BR: Acquire slots ≥ W into Bronze ONLY (not Kafka)
    end
    M6->>PG: Release canonical owner after validation passes
    ING->>K: Catch-up publish slots ≥ W in slot order + PUBLISHED markers
    Note over PG,SS: Record per-partition handoff offsets (never start from earliest)
    SS->>K: Start streaming query from recorded handoff offsets (full cadence)
```

*Fig. 5.5. Serialized bootstrap-to-stream handoff protocol at historical watermark `W`. Source: ADR-008 A17; ADR-012; `docs/architecture/data_flow.md` §6.*

During bootstrap, Gold writes `windows`, `baselines`, and `bursts` at **natural cadence** (`15m` every quarter, `1h` at `:00`, `24h` at `00:00` UTC), while persisting all five quarter-hour intermediate tables for all **96 quarters/day** (ADR-012). From handoff onward, the live streaming path writes **full cadence** (all three widths at every 15-minute endpoint) and can assemble any off-cadence 28-day baseline directly from the persisted quarter cells.

## 5.8 Verification Architecture

Rather than running an expensive inline Bronze-to-Silver re-ingest on every micro-batch, ADR-008 A3/A18 moves the full single-pass **reference oracle** (`Gold.compute`, policy `m05-v2`, densified) outside the freshness path as a periodic batch reconciliation job. Seven verification capabilities (`V1`–`V7`, ADR-004 D3, with `V2` amended by ADR-010 §Decision 6) preserve end-to-end correctness coverage:

| Capability | Purpose | Status After ADR-010 Amendment |
|---|---|---|
| **V1: Bounded batch Gold reference** | Recomputes `Gold.compute` over a pinned Silver snapshot and compares windows, baselines, and bursts against incremental Gold (`pending_correction = false`) | Unchanged; executed periodically off the freshness path (ADR-008 A18) |
| **V2: Canonical self-consistency audit** | Verifies (a) every `observations` index row matches Bronze re-normalization on thin columns (`quarantine` re-normalizes from stored source) and (b) `canonical_sql` over Bronze-derived full rows equals canonical tables on all columns | **Amended by ADR-010 §6:** re-derives full rows from Bronze instead of reading dropped `source_fields` in `observations` |
| **V3: Audit-time source-row accounting** | Independently recounts `T` from Bronze bytes and re-parses every persisted `PARSER_REJECT` to confirm identical `reason_code` | Unchanged (ADR-004 D1) |
| **V4: Hand-computed fixtures** | Deterministic scalar fixtures (e.g., support 7, rank 1 across widths; D2 GKG identity fixtures) catching shared-code analytical bugs | Unchanged |
| **V5: Archive/transport Silver parity** | Local qualification verifying archive and Kafka paths produce identical Silver under D1 parity rules | Unchanged (local gate; optional cloud diagnostic) |
| **V6: Full comparison reporting** | Compares every relation in fixed order and reports *all* differences before failing | Unchanged |
| **V7: Serving publication checks** | Verifies ClickHouse exported revisions equal accepted Gold snapshots and release views match | Unchanged (awaits `m05-v3` serving implementation) |

*Table 5.3. Verification capabilities `V1`–`V7` following the ADR-008 and ADR-010 amendments. Source: ADR-004 D3; ADR-008 A3, A18; ADR-010 §Decision 6.*

## 5.9 Correctness Evidence and Remaining Gaps

| Verification Suite (2026-12-12) | Scope & Environment | Measured Result [M] | Qualification Level |
|---|---|---|---|
| Incremental path (`M3/M4 run4`) | Local, synthetic fixtures, Kafka + Spark streaming | **28/28 checks PASS:** out-of-order slots & late markers; duplicate source/Kafka delivery (`0` rows added); refused invalid transitions; 4 hard kills converged after restart; idle `1.7%` of one core | Tested locally (**not qualified**: scenario E not run) |
| Post-run4 unit & DB triggers | Local, pure + disposable PostgreSQL | **23/23 tests PASS** (`18` pure, `5` PostgreSQL) | Tested |
| Historical bootstrap (`M6 synthetic`) | Local, `104` slots, `624` expected sources | **16/16 checks PASS:** 4 kill points resumed without duplication; oracle at all `104` ends (`0/0` differences); independent rerun with identical `logical_digest`s | Locally qualified |
| Historical bootstrap (`M6 real3`) | Local, real P11 (`8` slots, `48` files) | Silver `55,817` accepted + `3` quarantined; oracle at `03:45`: `118,051` window rows, **`0/0` differences** | Locally qualified (1 endpoint) |
| `UNRESOLVED` reconciliation | Local, real S3 `SIGKILL`, lost receipt, rollback/expiry | **25/25 checks PASS:** `COMMITTED` / `NOT_COMMITTED` / `AMBIGUOUS` classified accurately; Silver equals clean build | Locally qualified (GCS failure behavior not verified) |
| Default unit test suite (`C4`) | Local, pinned JDK `17.0.21.0.3` | **`629` run, OK** (`98` skipped) | Tested |

*Table 5.4. Correctness evidence dated 2026-12-12. Source: `docs/report/project_report.md` §5.2.*

On 2026-12-13, cloud bootstrap **attempt f** (`m6_2d_20261213f`, image `bprime-m6-20261213d`, commit `da5315e`, natural cadence, lean mode) completed end-to-end on GKE over the two-day window (`1,152` versions; `1,855,263` accepted Silver rows; accounting passed for `1,152 / 1,152` versions; `0` duplicate canonical keys) and passed oracle reconciliation at the watermark endpoint (`2026-12-12 00:00 UTC`, the sole endpoint with all three widths `15m`, `60m`, `1440m`):

| Oracle Table / Check (Watermark `2026-12-12 00:00 UTC`, 15m/1h/24h) | Rows on Each Side [M] (GKE) | Only in Bootstrap | Only in Oracle |
|---|---:|---:|---:|
| `windows` | `779,541` | `0` | `0` |
| `baselines` | `408,259` | `0` | `0` |
| `bursts` | `408,259` | `0` | `0` |
| `evidence` drill-down: distinct keys | `599,458` | `0` | `0` |
| `evidence` drill-down: `(key, source_name)` pairs | `3,739,489` | `0` | `0` |
| `evidence` drill-down: `(key, document_identifier)` pairs | `9,576,083` | `0` | `0` |
| Unexplained dropped arrays | `0` | — | — |

*Table 5.5. Cloud bootstrap (attempt f) oracle reconciliation at the two-day watermark on GKE (2026-12-13). An additional per-end oracle check at `2026-12-10 01:30 UTC` (15m width: `14,872` windows, `9,915` baselines/bursts) also showed `0/0` differences before the owner stopped the 32-end sweep due to runtime (`1,983 s` per end). Source: `docs/verification/m6_bootstrap_qualification.md` §14 (2026-12-13).*

| Scenario E Check | Scope | Expected | Measured Result |
|---|---|---|---|
| Incremental streaming Silver vs. full batch Silver rebuild | Identical real/synthetic corpus | `0/0` row differences across all 5 Silver tables | `[TBD]` |
| Incremental streaming Gold vs. full batch Gold oracle | Identical endpoints (`15m`, `1h`, `24h`) | `0/0` integer/string/eligibility differences; doubles within tolerance | `[TBD]` |

*Table 5.6. Incremental-vs-full-rebuild equivalence (Scenario E, pending). Source: `docs/report/project_report.md` §5.2.*

| GKE Streaming Correctness Check | Scope | Measured Result |
|---|---|---|
| Kafka end-to-end delivery & `CONSUMED` ledger proof on GKE | Live / replayed slots on GKE | `[TBD]` |
| Spark checkpoint & offset monotonicity across restarts on GKE | Driver restart under load | `[TBD]` |
| Late-slot correction propagation on GKE (`Q*` → dependent baselines) | Injected late slot | `[TBD]` |

*Table 5.7. Streaming correctness verification on GKE (pending). Source: `docs/report/project_report.md` §5.2.*

| Thin-Silver Qualification Gate (ADR-010 / ADR-011) | Status (2026-12-13) | Evidence |
|---|---|---|
| Local M6 bootstrap on thin layout (`thin-adr010`, real 8-slot P11) | **PASS [M] (local, `n = 1`):** `COMPLETE` in `208.0 s` (vs. `231.1 s` old); all 6 Gold digests (`cells_distinct`, `cells_events`, `evidence`, `windows`, `baselines`, `bursts`) and all 5 Silver row counts **identical** to old code | `docs/verification/silver_thin_index.md` §5b (2026-12-13) |
| Local unit & Spark suites (`test_silver_thin_index`, `test_silver_bulk_local`, `test_storage_local_bronze`) | **PASS [M] (local):** `669` default tests OK; `16/16` thin-index, `3/3` bulk-local, `7/7` local-bronze | `docs/verification/silver_thin_index.md` §9 (2026-12-13) |
| Local B′ Kafka harness (`processing.bprime_local`) on thin layout | **Pending** (`not run`) | `docs/verification/silver_thin_index.md` §8 |
| Reference oracle (`processing.batch.reference`) & cloud GCS qualification on thin layout | **Pending** (`not run`) | `docs/verification/silver_thin_index.md` §8–9 |

*Table 5.8. Qualification status of the thin-Silver layout (ADR-010/011). Source: `docs/verification/silver_thin_index.md` §5b, §8–9 (2026-12-13); ADR-010 §Qualification.*

---

# Part B — Fault Tolerance and Recovery Analysis (10%)

## 5.10 Failure Model and Fault-Injection Points

Distributed stream pipelines fail across distinct compute, coordination, and storage boundaries. Figure 5.6 maps the six fault-injection points defined by the experiment plan (legacy Experiment 4 and `experiment_plan.md` §B′ recovery tests):

```mermaid
sequenceDiagram
    participant PUB as "Kafka Publisher"
    participant K as "Kafka Broker"
    participant DRV as "Spark Driver<br/>(Checkpoint)"
    participant EX as "Spark Executors<br/>(2 Anti-Affine Nodes)"
    participant PG as "PostgreSQL<br/>(Catalog & Ledger)"
    participant GCS as "GCS Iceberg"
    participant CH as "ClickHouse Serving"

    Note over PUB: F1: Publisher crash mid-file<br/>(cursor resume; no marker until flush)
    PUB->>K: Produce rows
    Note over K,PG: F5: Broker / PostgreSQL interruption<br/>(batch fails closed; retries on recovery)
    K->>DRV: Read offset range
    DRV->>EX: Dispatch micro-batch tasks
    Note over EX: F2: Executor kill / worker eviction<br/>(Spark retries tasks; zero partial commit)
    Note over DRV: F3: Driver SIGKILL mid-foreachBatch<br/>(checkpoint replays batchId; receipts skip committed steps)
    EX->>GCS: Write Parquet files
    DRV->>PG: Atomic CAS commit + receipt
    Note over DRV,PG: F4: Crash during CAS commit<br/>(operation → UNRESOLVED; blocks until reconciled)
    DRV->>CH: Insert revision + release row
    Note over CH: F6: Partial ClickHouse insert<br/>(unreleased revision invisible; retry new attempt)
```

*Fig. 5.6. Fault model and injection points (`F1`–`F6`) across the streaming and serving pipeline. Source: `docs/planning/experiment_plan.md` (legacy Exp. 4); `docs/architecture/data_flow.md` §7.3.*

## 5.11 Recovery Mechanisms by Design

When an operator or orchestrator detects a failed writer or `UNRESOLVED` operation, recovery follows a strict five-step fail-closed procedure (`docs/report/project_report.md` §10):

```mermaid
flowchart LR
    DET["1. Detect Failure<br/>Job Failed / Pod Evicted /<br/>UNRESOLVED Operation"]
    STOP["2. Prove Process Termination<br/>Old driver gone · Spark app FINISHED<br/>0 live executors on both workers"]
    REL["3. Release Canonical Owner<br/>Guarded release-owner CLI<br/>bound to dead attempt marker"]
    REC["4. Reconcile UNRESOLVED<br/>Inspect Iceberg snapshot receipts:<br/>COMMITTED / NOT_COMMITTED / AMBIGUOUS"]
    RES["5. Resume Execution<br/>Rerun same spec / restart stream<br/>Committed steps skip; uncommitted recompute"]

    DET --> STOP --> REL --> REC --> RES
```

*Fig. 5.7. Five-step fail-closed recovery procedure for crashed writers and `UNRESOLVED` operations. Source: `docs/report/project_report.md` §10; `docs/architecture/data_flow.md` §7.2–7.3.*

## 5.12 Existing Recovery Evidence

| Failure Case (2026-12-12) | Environment | Observed Recovery Behavior [M] | Qualification Level |
|---|---|---|---|
| Incremental path (`M3`) hard kills at 4 points + ingest crashes | Local | Hard kills after `observations` commit, after Silver, after ledger, and before Spark commit all converged cleanly after restart; duplicate Kafka messages added `0` rows | Tested end-to-end locally |
| Historical bootstrap (`M6`) kills at 4 points | Local | Kills at Silver read, commit-before-receipt, after Gold windows, and before completion all resumed from durable stages; snapshot-evidence path avoided duplicate commits | Locally qualified |
| Real object-store `SIGKILL` during Silver commit (`C1` reconciliation) | Local (S3) | Operation entered `UNRESOLVED`; guard blocked unrelated canonical work; classified `NOT_COMMITTED`; resumed to `COMPLETE`; Silver equaled a clean build (`25/25` checks) | Locally qualified (GCS failure behavior not verified) |
| X1 interrupted commit & checkpoint recovery | GKE (GCS) | Interrupted commit resumed exactly once; streaming batches remained contiguous with each committed once; in-flight batch re-executed (orphan files detected, zero duplicates) | Cloud qualified (storage layer only) |
| Cloud bootstrap attempt 1: 6 worker evictions + operator stop | GKE | Spark retried lost tasks; zero Silver commits occurred; zero partial state left; graceful driver deletion (`15:53:01Z` → `15:53:34Z`) | Observed incident (**not an experiment**) |

*Table 5.9. Recovery evidence dated 2026-12-12. Source: `docs/report/project_report.md` §9.2.*

## 5.13 Observed Cloud Incidents and Fail-Closed Behavior

During cloud bootstrap hardening on GKE (`2026-12-12` and `2026-12-13`), several genuine resource failures occurred. **These are reported strictly as observed operational incidents—not controlled fault-injection experiments.** Their analytical value is confirming **fail-closed behavior**: across worker evictions, executor heap OOMs, and operator kills, no partial Silver or Gold state was ever committed or exposed.

| Cloud Run | Date | Incident / Failure Mode [M] (GKE) | Fail-Closed State & Recovery Action | Evidence Path |
|---|---|---|---|---|
| **Attempt 1** (`m6_2d_20261212a`) | 2026-12-12 | `6` kubelet worker evictions (`scratch` `emptyDir` exceeded `8 Gi` after `update-image` reverted `20 Gi` → `8 Gi`); operator stopped driver at `15:53Z` | Operation `388f0132…` remained `PENDING` with `0` receipts and `0` Iceberg snapshots across all 5 Silver tables. Recovery verified `0` live executors, restored `20 Gi` scratch, and executed guarded `release-owner` (`16:21:08Z`) | `docs/report/project_report.md` §10 |
| **Attempt 2** (`m6_2d_20261212a`) | 2026-12-12 | `spark-workers-1` evicted at `16:39:46Z` at the `20 Gi` scratch limit (sampled `/work` peak `20,531,502,095 B`; worker-0 peak `14,829,720,057 B`); stopped at `16:41Z` | Operation remained `PENDING` with `0` receipts; all 5 Silver tables unchanged; stale `canonical` owner left unreleased pending owner decision | `docs/report/project_report.md` §10 |
| **Attempt d** (`bprime-m6-20261213b`) | 2026-12-13 | Executor `OutOfMemoryError: Java heap space` in `Silver._verify_repeats` after `events` committed (16 unshuffled reader partitions of `~170 MB` compressed unrolled `0.4–1.7 GB` onto `3 GiB` heap; scratch peak only `2.9 / 20 GiB`) | Fail-closed stop. Reproduced locally (`55–60` unrolls at `93–96%` heap); fixed via `16 MiB` size-bounded `reader_groups` + `DISK_ONLY` persistence (`0` unrolls, heap peak `−570` to `−600 MiB`, identical v2 digests across all 5 Silver tables) | `docs/verification/m6_bootstrap_qualification.md` §12 |
| **Attempt e** (`bprime-m6-20261213c`) | 2026-12-13 | Silver `COMPLETE` (`1,172 s`) and Gold `ACCEPTED` (`4,600 s`, `123.8 M` window rows), then validation hit executor heap OOM twice (wide `evidence` Parquet row group, then memory-first `localCheckpoint` in oracle) | Zero evictions (`scratch` peak `8.5 / 20 GiB`). Resolved via natural cadence (ADR-012), `16 MiB` `evidence` Parquet row groups, `DISK_ONLY` oracle checkpoints, and exploded-row drill-down comparison | `docs/verification/m6_bootstrap_qualification.md` §13 |
| **Attempt f** (`bprime-m6-20261213d`) | 2026-12-13 | **Clean completion** in `6,305 s` (`0` OOMs, `0` evictions, `0` worker restarts; peak scratch `5.5 / 20 GiB`, worker anon memory `≤ 4.3 GiB`) | All integrity checks and watermark oracle passed (`0/0` differences, Table 5.5); cloud-qualified on the two-day dataset | `docs/verification/m6_bootstrap_qualification.md` §14 |

*Table 5.10. Cloud bootstrap incident, diagnosis, and fail-closed recovery log on GKE (2026-12-12 and 2026-12-13). Source: `docs/report/project_report.md` §10; `docs/verification/m6_bootstrap_qualification.md` §12–14 (2026-12-13).*

## 5.14 Coursework Failure-and-Recovery Experiment

The mandatory coursework failure-and-recovery experiment (`problem.md` §6.4) requires terminating a running stream worker/consumer and the streaming driver on GKE under active Kafka load and quantifying all five recovery dimensions. Because the incremental streaming path (M3/M4) has not yet been deployed on GKE, Table 5.11 remains `[TBD]`:

| Injected Failure on GKE (`problem.md` §6.4) | Lost Records | Duplicate Records | Checkpoint Restoration | Offset Behavior | Recovery Time |
|---|---|---|---|---|---|
| Kill a Spark stream worker / executor pod (active Kafka load) | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` |
| Kill the Spark Structured Streaming driver pod (`SIGKILL`) | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` |
| Interrupt Kafka publisher mid-version | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` |

*Table 5.11. Mandatory `problem.md` §6.4 failure-and-recovery experiment results on GKE (pending). Source: `problem.md` §6.4; `docs/report/project_report.md` §9.1.*

## 5.15 Processing-Semantics Statement

In strict adherence to `problem.md` §6.4 and ADR-008 (*Consequences*), **this report does not claim end-to-end exactly-once processing merely because Spark checkpointing is enabled.**

- **Execution semantics are at-least-once:** Across publisher restarts, uncertain Kafka acknowledgments, and driver crashes inside `foreachBatch`, source records and entire micro-batches can be delivered and executed more than once.
- **Target outcome semantics are effectively-once observable analytical results:** Through deterministic identities (`row_id`, `business_key`), stage-level Iceberg snapshot receipts, idempotent recomputation from committed snapshots, `UNRESOLVED` blocking, and release-gated ClickHouse views, every released endpoint is designed to equal the exact result of processing each source record once.
- **Evidentiary boundary:** Locally, this property is supported by `M3/M4 run4` (`28/28`), `M6 synthetic` (`16/16`), and `UNRESOLVED` reconciliation (`25/25`) `[M]`. On GKE, it is demonstrated for Iceberg storage operations (`X1`) and the two-day historical bootstrap (`attempt f`), but remains **unverified for the live Kafka streaming path** until the GKE failure-and-recovery experiment (§5.14) and Scenario E (§5.9) execute.

| Pipeline Boundary | Designed Guarantee | Observed Semantics on GKE (Post-FR Experiment) |
|---|---|---|
| Source → Kafka publication | At-least-once across restarts; idempotent producer within session; `PUBLISHED` marker after flush | `[TBD]` |
| Kafka → Silver analytical state | At-least-once `foreachBatch` execution; effectively-once Silver via `row_id` dedup, receipts, and `CONSUMED` proof | `[TBD]` |
| Silver → Gold visibility | Effectively-once per endpoint via per-quarter overwrite, recomputation, and `logical_digest` receipts | `[TBD]` |
| Gold → ClickHouse / Grafana serving | Atomic per-endpoint release gating (`releases` + `released_*` views); partial inserts invisible | `[TBD]` |

*Table 5.12. Classification of designed vs. observed processing semantics per pipeline boundary (pending §5.14 on GKE). Source: `problem.md` §6.4; ADR-008 Consequences; `docs/architecture/data_flow.md` §7.1.*
