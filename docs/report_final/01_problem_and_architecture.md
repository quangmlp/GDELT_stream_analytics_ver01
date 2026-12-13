# Chapters 1 and 2 — Problem, Requirements, GDELT Dataset, and System Architecture

> **Status:** Draft 2 (English, 2026-12-13), aligned with `00_outline_and_conventions.md` (Revision 2).
> **Evaluation rubric mapping (`problem.md` §9):** *Architecture and streaming design* (15% total) is split into Chapter 1 (5%, requirement and SLO framing) and Chapter 2 (10%, architecture design and rationale). Chapter 1 also supplies the dataset profile and workload sizing that support *Ingestion pipeline* (15%, Chapter 3) and *Throughput and scalability experiments* (15%, Chapter 7).
> **Conventions:** Value-type labels: **[M]** directly measured · **[D]** derived · **[E]** estimate · **[H]** hypothesis · **[NM]** not measured. Main results use only evidence dated **2026-12-12 or later** (including 2026-12-13 verification records cited with explicit date and path). Earlier measurements are labeled *(context, pre-2026-12-12)*. All timestamps are UTC; windows are half-open `[T − W, T)`.

---

# Chapter 1. Problem, SLO Requirements & GDELT Dataset Characteristics

## 1.1 Context and Business Question

Global news is a high-velocity, heterogeneous stream in which events, organizations, locations, and themes change continuously. Target users—media analysts, geopolitical research groups, and monitoring organizations—need to **distinguish a genuine surge in attention from routine fluctuations in publication volume**.

The coursework research question (`problem.md` §1) is:

> How can a distributed streaming platform identify emerging events and significant changes in global news attention with low processing latency and correct recovery behavior?

The central analytical question the platform must answer is: **"Which topics increased most strongly in the latest window relative to historical behavior?"** (`problem.md` §5; `docs/project/business_problem.md`).

Two interpretive boundaries are established upfront (`docs/project/business_problem.md`, *Interpretation and evaluation*):
- Higher media attention does **not** equate to higher real-world event severity. Machine translation, news syndication, shifts in source coverage, and extraction artifacts can all produce spurious bursts.
- The project has no ground-truth event labels. This report evaluates the **numerical correctness** of computed metrics against an independent reference oracle, not detection precision or recall.

## 1.2 Requirements Framework Before Technology Selection

Rather than starting from the assignment's reference stack (`GDELT → Kafka → Spark Structured Streaming/Flink → Iceberg → ClickHouse/Druid → Grafana/Superset`, `problem.md` §4), this report defines a **four-axis requirements framework** first. Every technology choice in Chapter 2 is justified against these four axes. The problem statement explicitly notes that the reference diagram is not a mandate to adopt every named technology (`problem.md` §4).

```mermaid
flowchart LR
    subgraph REQ["Requirements Framework (Four Axes)"]
        F["Axis 1 — Freshness<br/>Source-ready to dashboard SLO<br/>p95 ≤ 120 s"]
        H["Axis 2 — Historical Baseline<br/>28-day same-time baseline<br/>support ≥ 7"]
        Q["Axis 3 — Query Pattern<br/>Sliding 15m / 1h / 24h, 15m step<br/>burst ranking"]
        R["Axis 4 — Recovery & Reprocessing<br/>Immutable Bronze, replay,<br/>no observable loss or duplication"]
    end
    F --> C1["Per-update work proportional<br/>to new slots, not<br/>accumulated history"]
    H --> C2["History read from durable<br/>object storage, not<br/>Kafka retention"]
    Q --> C3["Exact distinct counting,<br/>per-endpoint outputs"]
    R --> C4["Deterministic identities, commit receipts,<br/>durable checkpoints, periodic oracle"]
```

*Fig. 1.1. The four requirement axes and their architectural consequences. Source: ADR-008 (Consequences), `docs/project/business_problem.md`, `docs/planning/experiment_plan.md` §B′.*

### 1.2.1 Axis 1 — Freshness

| Property | Specification | Source |
|---|---|---|
| Target | **Source-ready-to-dashboard latency, p95 ≤ 120 s**, reported separately per window width | ADR-008 A19; `experiment_plan.md` §B′ |
| Nature | Project-level SLO; the coursework statement sets no numerical latency SLA | `experiment_plan.md` §B′ |
| Status | **Not demonstrated** [NM]. An earlier 102 s engineering budget was withdrawn and is not evidence | ADR-008; `experiment_plan.md` |
| Measurement boundaries | `t0` (last required source file appears in `lastupdate*.txt`) → `t8` (first Grafana query returning the fully released endpoint) | `experiment_plan.md` §B′ |
| Acceptance thresholds | ≥ 96 consecutive live slots for p95; ≥ 300 samples before claiming p99 | `experiment_plan.md` §B′ |

*Table 1.1. Freshness requirements (Axis 1). Source: ADR-008 A19; `docs/planning/experiment_plan.md` §B′.*

**Design consequence.** GDELT publishes on a 15-minute cadence, so a 120 s budget is roughly 7.5× smaller than the inter-slot interval [D]. Each incremental update must therefore finish well before the next slot arrives. This rules out any design whose per-update work grows with accumulated history (see §2.4 on the legacy frozen-epoch path). Furthermore, `t0` starts when the upstream file is published rather than when the platform discovers it; polling intervals consume the same budget, so a 15-minute polling cycle would by itself violate the SLO [D].

### 1.2.2 Axis 2 — Historical Baseline

| Property | Specification | Source |
|---|---|---|
| Baseline definition | For each endpoint `T`, compare against same-width windows ending at `T − k·24h`, `k = 1…28` (same time of day) | `business_problem.md` (*Baseline and burst proposal*) |
| Ranking eligibility | At least **7** valid historical windows (source-complete, quality-passing, `N > 0`); `x ≥ 10`, `excess ≥ 5` | `business_problem.md`; ADR-007 §7.3–7.4 |
| Minimum data span | Earliest observation required is `min(T) − 28 days − 24 h`, i.e., **29 days** of data for a full 24 h baseline | `phase6/E02-window-size.md` (*Dataset/provenance*) |
| No future leakage | Any baseline used for endpoint `T` must have a training cutoff ≤ window start; replay must reconstruct only the baseline available at the simulated time | `business_problem.md` |

*Table 1.2. Historical baseline requirements (Axis 2). Source: `docs/project/business_problem.md`; ADR-007 §7; `docs/planning/phase6/E02-window-size.md`.*

**Design consequences.**
- The first `RANKED` burst result can appear only after at least 7 days of valid history. Consequently, **no `RANKED` burst has yet been produced on real data** (`docs/report/project_report.md` §6, §11).
- A full 29-day history for a 24 h baseline requires approximately `29 × 96 slots × 14.21 MB ≈ 39.6 GB` compressed [E], assuming the two-day density holds. This matches the ≈ 40 GB estimate in `experiment_plan.md` §B′.
- That history must remain readable on demand (for bootstrap, reconciliation, and bug fixes) without relying on message-broker retention.

### 1.2.3 Axis 3 — Query and Computation Pattern

| Property | Specification | Source |
|---|---|---|
| Windows | Half-open `[T − W, T)` in UTC, `W ∈ {15 min, 1 h, 24 h}`, **sliding every 15 minutes**. Tumbling 1 h or 24 h buckets alone do not satisfy the requirement | `business_problem.md`; `problem.md` §5 |
| Core aggregation | **Exact distinct counts**: distinct events, distinct documents carrying a label, distinct event–document pairs. Non-additive across time cells | `business_problem.md` (A01–A07); ADR-006 §3 |
| Central query | Themes ranked by burst score, then excess, then stable label identifier | `business_problem.md`; A07 |
| Output volume | Each endpoint requires `29 days × 3 widths = 87` window cells for baseline computation [D]. Under the legacy dense contract, one endpoint produced ≈ 179k window rows, 214k baseline rows, 214k burst rows, and 156 MiB of URL arrays *(context, pre-2026-12-12)* | ADR-006 §1; ADR-008 Context |

*Table 1.3. Query and computation pattern (Axis 3). Source: `docs/project/business_problem.md`; ADR-006 §1, §3; ADR-008 Context (context, pre-2026-12-12).*

**Design consequence.** Exact distinct counts cannot be updated incrementally by addition. The system must persist per-quarter *membership* and recompute affected windows via the gap algorithm (ADR-006 §3; ADR-008 A9). Approximate counting (HyperLogLog) was rejected because it alters published metrics (ADR-006 §4D; ADR-009 §Decision 1). Dense output size is an independent bottleneck from computation, motivating the sparse output contract `m05-v3` (ADR-008 A10).

### 1.2.4 Axis 4 — Recovery and Reprocessing

| Property | Specification | Source |
|---|---|---|
| Raw data | Bronze preserves ingested source data verbatim. Rule changes reprocess from Bronze rather than mutating raw records in place | `problem.md` §10; ADR-002; ADR-005 |
| Failure experiment | Terminate a stream worker or consumer; quantify lost records, duplicates, checkpoint restoration, offset behavior, and recovery time | `problem.md` §6.4 |
| Semantics claim | **Do not claim exactly-once merely because checkpointing is enabled.** The goal is *exactly-once observable analytical results*, not end-to-end exactly-once processing | `problem.md` §6.4; ADR-008 Consequences |
| Late data | No silent drops by watermark; late arrivals enter as corrections | `docs/report/project_report.md` §5.1 |

*Table 1.4. Recovery and reprocessing requirements (Axis 4). Source: `problem.md` §6.4, §10; ADR-002; ADR-005; ADR-008 Consequences; `docs/report/project_report.md` §5.1.*

**Design consequence.** Correctness rests on deterministic identities, per-source completion evidence in the slot ledger, staged commit markers, durable checkpoints, recomputation rather than additive mutation, and an independent periodic reference oracle (ADR-008 Consequences).

### 1.2.5 Overarching Constraint: Accuracy First, Performance Second

The project owner adopted a governing principle across all four axes (ADR-009, 2026-12-12): **correctness guarantees must never be traded for speed**. Performance gains must come from eliminating redundant work. Every optimization requires (1) proof of equivalence against the reference oracle, (2) a mapping showing where any displaced guarantee now lives, and (3) before/after measurements on identical real data.

The project objective of replaying 20–100 GB in roughly 120 s is a **project objective, not an SLA**, and is separate from the live freshness SLO. Neither has been demonstrated [NM].

## 1.3 GDELT 2.0 Dataset Characteristics

### 1.3.1 Source Structure

The coursework mandates **GDELT 2.0 Events**; **Mentions** and the **Global Knowledge Graph (GKG)** are optional (`problem.md` §2). This project adopts all three because mandatory metrics A03/A07 (emerging themes/entities and burst ranking) and A04 (media-attention trends) require GKG and Mentions (`docs/project/business_problem.md`). This choice is the primary driver of processing cost (§1.3.3).

| Dataset | Content | Columns | Canonical Business Key | Observation Time Used for Windows |
|---|---|---:|---|---|
| Events | Machine-extracted events (actors, actions, locations) | 61 | `GLOBALEVENTID` | `DATEADDED` (first observation) |
| Mentions | Event-to-article links | 16 | Fingerprint of all typed fields | Mention observation timestamp |
| GKG 2.1 | Document-level themes, persons, organizations, locations | 27 | `(GKGRECORDID, collection, DocumentIdentifier)` (`gkg-v2`) | `V2.1DATE` (observation-time proxy) |

*Table 1.5. The three GDELT 2.0 datasets. Source: `docs/report/project_report.md` §3.1, §5.1; ADR-004 D2.*

Each dataset is split into two feeds: **main** (English) and **translingual** (machine-translated), yielding 6 feeds that each publish one headerless, ZIP-compressed TSV file every 15 minutes.

Three empirical properties directly shaped the identity and validation contracts *(context, pre-2026-12-12 audit of 32 slots, 2026-12-08/09, ADR-004 §Evidence)*:
- **Parser rejections occur exclusively in GKG translingual** (8 of 32 files: 44 `INVALID_UTF8` rows and 90 `INVALID_COLUMN_COUNT` rows from a single blank-line block). This motivated an explicit source-row accounting contract (ADR-004 D1).
- **Translingual `GKGRECORDID` sequence numbers reset** after roughly 2,870 records, assigning the same ID to distinct documents (4,341 reused IDs in the 32-slot sample). Using `GKGRECORDID` alone as a unique key would silently drop 8.3% of sampled GKG documents, motivating the composite `gkg-v2` key (ADR-004 D2).
- Events exhibited zero key collisions (0 of 61,274 records); Mentions exhibited only exact duplicates (6 of 130,621 records).

### 1.3.2 Measured Volume of the Two-Day Cloud Set

Coverage window: `2026-12-10 00:00` → `2026-12-12 00:00 UTC` (192 quarter-hour slots). Compressed bytes come from GCS object sizes recorded in the frozen batch manifest [M].

| Feed | Files | Compressed Size (MB) | Share [D] |
|---|---:|---:|---:|
| Events / main | 192 | 14.5 | 0.53% |
| Events / translingual | 192 | 11.4 | 0.42% |
| Mentions / main | 192 | 19.4 | 0.71% |
| Mentions / translingual | 192 | 15.1 | 0.55% |
| GKG / main | 192 | 903.8 | 33.12% |
| GKG / translingual | 192 | 1,764.4 | 64.66% |
| **Total** | **1,152** | **2,728.66 (2,728,659,131 B)** | **100%** |

*Table 1.6. Files and compressed bytes per feed for the two-day cloud window. Files and bytes: [M], source `docs/report/project_report.md` §3.1 (evidence: `.local-data/m6-cloud-20261212/report-snapshot/bronze-bytes.txt`). Share: [D], computed from the per-feed MB column.*

| Derived Metric | Value | Calculation |
|---|---:|---|
| Mean compressed volume per slot (6 files) | **14.21 MB** [D] | `2,728,659,131 B / 192` |
| Mean GKG volume per slot | 13.90 MB [D] | `(903.8 + 1,764.4) MB / 192` |
| GKG share of total compressed bytes | **≈ 97.8–97.9%** [D] | `2,668.2 / 2,728.66 MB = 97.78%` from rounded per-feed MB in `bronze-bytes.txt` vs `97.9%` in interim report §3.1 |
| Events + Mentions share | ≈ 2.2% [D] | `60.4 / 2,728.66 MB` |
| GKG translingual-to-main ratio | 1.95× [D] | `1,764.4 / 903.8` |

*Table 1.7. Derived volume characteristics for the two-day cloud window. Source: `docs/report/project_report.md` §3.1; `.local-data/m6-cloud-20261212/report-snapshot/bronze-bytes.txt`.*

**Row density (context).** On the 32-slot audit sample *(context, pre-2026-12-12)*, 296,609 total rows comprised 61,274 Events, 130,621 Mentions, 104,580 GKG, and 134 parser-rejected rows. GKG accounted for ≈ 35% of rows [D] yet nearly all bytes, because each GKG row carries lists of themes, persons, organizations, locations (with character offsets), GCAM scores, and quotations. The 2026-12-12 local Silver replay on the same 32 slots (407 MB) likewise processed 296,609 rows [M] (`docs/report/project_report.md` §8.2). Because the 32-slot and 192-slot windows differ, row-to-byte comparisons across them are qualitative only.

**Uncompressed volume:** [NM] for the full two-day cloud set. Because the supplementary data-volume experiment (E04) uses *uncompressed* source bytes as its primary axis, this quantity must be measured during experiment execution. (On smaller 8-slot local sets, expansion ratios of 3.21× [D]—88.1 MB compressed to 283.1 MB expanded [M] in `docs/verification/silver_thin_index.md` §5, 2026-12-13—and 3.21× [D]—119.8 MB to 384.5 MB [M] in `docs/verification/bulk_silver_assessment.md` §6, 2026-12-12—were observed locally.)

**Acquisition rate (context for freshness).** Two historical acquisition jobs on 2026-12-12 downloaded 351,086,436 B in 8.97 s and 1,521,402,637 B in 69.86 s [M] (`docs/report/project_report.md` §3.2), i.e., 39.1 MB/s and 21.8 MB/s [D] (including master file lists). At 14.21 MB/slot, downloading one slot takes under 1 s [D]. Network download bandwidth is therefore unlikely to constrain the 120 s freshness SLO [H]; upstream GDELT publication jitter and polling cadence are the components that must be measured.

### 1.3.3 Why GKG Dominates Cost

1. **Byte share:** GKG accounts for ≈ 97.8–97.9% of compressed source bytes [D] (§1.3.2).
2. **Analytical fan-out:** A single GKG document emits many theme, person, and organization labels. Metric A03 counts distinct documents per label, so `(label, document)` pairs greatly exceed document counts, and `∑ x_d` across labels can exceed `N` (`docs/project/business_problem.md`, A03).
3. **Silver payload duplication (pre-ADR-010/011):** On an 8-slot real workload (119.8 MB compressed), the legacy Silver layout wrote 222.6 MB for `observations` and 211.4 MB for canonical GKG—roughly **3.6×** the compressed input [M] (local, 2026-12-12, `docs/verification/bulk_silver_assessment.md` §6). On a separate 8-slot real workload (88.1 MB compressed), `source_fields` alone accounted for **94.6%** of canonical GKG bytes (79.16 MB → 4.25 MB without `source_fields`) [M] (local, n = 1, 2026-12-13, `docs/verification/silver_thin_index.md` §6). ADR-010 (thin observation index) and ADR-011 (retaining 14 of 27 GKG positions, measured locally at 21.16 MB → 4.68 MB, −77.9% on 2 slots [M], local, n = 1, 2026-12-13, `docs/verification/silver_thin_index.md` §9) address this directly; both are implemented locally and **not yet qualified**.
4. **Shuffle and spill:** The 96-slot real Silver build on GKE (2026-12-12, legacy per-batch canonical rebuild) took 1,970.5 s, shuffled 82.87 GB, spilled 39.29 GB to disk, and suffered 5 worker evictions [M] (`docs/report/project_report.md` §8.2). Against ≈ 1.36 GB compressed input for 96 slots [E, at 14.21 MB/slot], shuffle volume was ≈ 60× input [E]. Locally, the Silver bulk prototype on 8 slots cut shuffle from 2,231 MB to 7.4 MB with identical output [M] (local, 2026-12-12, `docs/verification/bulk_silver_assessment.md` §6). Most of the shuffle was therefore redundant work in the legacy path rather than intrinsic data cost [H].

## 1.4 Workload Sizing and Justification

### 1.4.1 Conversion Against the Coursework Target

`GOALS.md` §2 targets a representative workload of **20–100 GB** where feasible; smaller workloads must be justified by data characteristics, record volume, ingestion rate, processing complexity, and experimental design, **without inflating metrics**.

| Compressed Volume Milestone | Equivalent Slots | Equivalent GDELT Days | Value Label |
|---|---:|---:|---|
| 2.73 GB (current cloud set) | 192 | 2 | [M] |
| ≈ 10.9 GB (8 days: 7-day minimum baseline + current day) | 768 | 8 | [E] |
| 20 GB | ≈ 1,407 | **≈ 14.7** | [E] |
| ≈ 39.6 GB (29 days: full 28-day baseline for 24 h windows) | 2,784 | 29 | [E] |
| 100 GB | ≈ 7,037 | ≈ 73.3 | [E] |

*Table 1.8. Mapping compressed volume targets to GDELT slots and days. Source: `docs/report/project_report.md` §3.1. Estimates [E] assume the two-day density (14.21 MB/slot) holds; actual density varies by day of week and news cycle and must be re-measured when selecting the corpus (E04).*

Twenty gigabytes corresponds to roughly two weeks of GDELT data—enough for `support ≥ 7` baselines, but short of a full 28-day history. Roughly **40 GB** is the minimum span for a full 24 h baseline. Both the analytical requirement (Axis 2) and the coursework volume target thus point to a multi-tens-of-gigabytes corpus.

### 1.4.2 Justification Framework for a Corpus Under 20 GB

If final experiments run on a corpus below 20 GB, the report justifies the boundary using measured constraints rather than fabricated projections:

| Factor | Measured / Derived Evidence | Label |
|---|---|---|
| **GKG payload complexity** | ≈ 97.8–97.9% of compressed bytes, multi-label fan-out, main + translingual feeds (§1.3.2–1.3.3) | [M]/[D] |
| **Shuffle/spill envelope on the current cluster** | Two-day bootstrap (192 slots, 2026-12-12) exceeded the 8 Gi scratch limit (6 evictions) and then the 20 Gi limit in attempt 2 (sampled `/work` peak 20,531,502,095 B on worker-1; zero Silver commits) (`docs/report/project_report.md` §8.3, §10) | [M] (GKE) |
| **Node ephemeral-storage ceiling** | Each worker already requested 17 Gi out of 17.5 GiB allocatable per node (`docs/report/project_report.md` §10) | [M] (GKE) |
| **GKE trial quota** | 2 × `e2-standard-4` (3.92 vCPU, 13.0 GiB allocatable each); no scaling past 2 nodes without owner approval (`docs/report/project_report.md` §7, §12; ADR-008) | [M] (GKE) |
| **Compute capacity** | 4 executor cores total. Silver bulk prototype reached 2.75 MB/s/core compressed locally [M]; 20 GB on 4 cores requires ≈ 46 min [E], and processing 20 / 50 / 100 GB in 120 s would require ≈ 140 / 350 / 700 vCPU [E] (`docs/report/project_report.md` §8.2) | [M] (local) / [E] |
| **24 h output volume** | Under full cadence on GKE (attempt e, 2026-12-13), two days produced **123.8 M** window rows [M] (GKE) and oracle reconciliation hit executor heap OOM twice (`docs/verification/m6_bootstrap_qualification.md` §13). Adopting natural cadence (ADR-012) cut bootstrap endpoints from 288 to 121/day (≈ 42%) [D] and reduced window rows to **7.2 M** (attempt f, 2026-12-13, `m6_bootstrap_qualification.md` §14) [M] (GKE) with zero value changes | [M] (GKE) / [D] |

*Table 1.9. Empirical constraints justifying a sub-20 GB corpus if required. Source: `docs/report/project_report.md` §7, §8.2–8.3, §10, §12; ADR-012; `docs/verification/m6_bootstrap_qualification.md` §13–14 (2026-12-13).*

**Reporting discipline** (`GOALS.md` §2; `phase6/E04-data-volume.md`):
- Never duplicate identical files to claim a larger unique corpus.
- Never shift timestamps or synthesize fake IDs to inflate real volume; any synthetic workload is labeled separately with independent expected outputs.
- Any unreachable volume tier is reported as **NOT_RUN** with its cause, never extrapolated.
- The two-day cloud set is explicitly an **initial integration workload**, not a large-scale benchmark (`docs/report/project_report.md` §3.1).

---

# Chapter 2. System Architecture & Design Rationale

## 2.1 Target Architecture: Continuous Slot-Incremental Spark

The accepted target architecture is **continuous slot-incremental Spark** (internal identifier B′, ADR-008, 2026-12-11), refining the hybrid Spark batch + Structured Streaming engine baseline of ADR-001. The platform operates two processing paths:

- **Historical bootstrap path (M6):** Bronze on GCS → Spark batch application → Iceberg Silver/Gold. It reads Bronze directly and **bypasses Kafka** (ADR-008 A4).
- **Incremental streaming / replay path (M3/M4):** Bronze → ingestion/replay publisher → Kafka → **one** long-running Spark Structured Streaming application (`foreachBatch`) → Iceberg Silver/Gold → ClickHouse → Grafana (ADR-008 A5).

Both paths **share one transformation codebase** (normalization, key-scoped canonicalization, quarter-hour cells, gap algorithm, endpoint assembler) and **write to the same Silver and Gold tables**. Writes to canonical Silver are **serialized**: a single canonical writer per domain, and the historical bootstrap must complete before live streaming begins (ADR-008 A17; `docs/report/project_report.md` §2.1, §4).

```mermaid
flowchart TB
    SRC["GDELT 2.0<br/>lastupdate*.txt (poll) · masterfilelist* (gap recovery)<br/>6 feeds × 15-min slots"]
    ING["Ingestion Service<br/>download · SHA-256 verify · manifest registration"]
    BR[("Bronze — GCS<br/>create-only (if_generation_match=0)<br/>Workload Identity · raw ZIPs + manifests")]
    LED[("PostgreSQL<br/>Iceberg JDBC catalog<br/>slot ledger · operations · write ownership")]

    SRC --> ING --> BR
    ING -. "slot state" .-> LED

    subgraph P1["(1) Historical Bootstrap Path — bypasses Kafka"]
        B1["Frozen Bronze inventory [start, W)"]
        B2["Spark batch"]
        B1 --> B2
    end

    subgraph P2["(2) Incremental Streaming / Replay Path"]
        K[["Kafka<br/>events · mentions · gkg<br/>idempotent producer, acks=all<br/>PUBLISHED marker"]]
        SS["Single long-running Spark Structured Streaming app<br/>foreachBatch · durable checkpoint"]
        K --> SS
    end

    BR --> B1
    BR -- "replay / new slots" --> K

    subgraph CORE["Shared Transformation Codebase"]
        N["Normalization + source-row accounting"]
        C["Key-scoped canonicalization"]
        G["Quarter-hour cells · gap distinct counting<br/>endpoint assembly · baseline · burst"]
        N --> C --> G
    end

    B2 --> CORE
    SS --> CORE

    W{{"Serialized Canonical Writer<br/>single writer per domain<br/>bootstrap completes before live stream (A17)"}}
    CORE --> W

    ICE[("Iceberg on GCS<br/>Silver: thin observation index + canonical tables<br/>Gold: quarter cells, windows, sparse baselines/bursts<br/>commit receipts")]
    W --> ICE
    W -. "receipts, CONSUMED" .-> LED

    ORA["Periodic Reference Oracle<br/>outside freshness path (A3/A18)<br/>re-derives from Bronze"]
    BR -.-> ORA
    ICE -.-> ORA

    CH[("ClickHouse<br/>per-endpoint revisions · releases")]
    GR["Grafana<br/>reads released views only"]
    ICE --> CH --> GR
```

*Fig. 2.1. End-to-end target architecture. Solid lines denote data flow; dashed lines denote control and verification flow. Source: ADR-008 §Decision; `docs/report/project_report.md` §2.1; ADR-010 (thin Silver index, Bronze as payload evidence).*

| Component | Role | Notes |
|---|---|---|
| GCS | Target object store for Bronze, Silver, and Gold | Bronze operational; Iceberg on GCS cloud-qualified for storage operations (8/8 checks, commit p95 1.03 s [M], `project_report.md` §4) |
| Kafka | Incremental transport and replay buffer | **Not** the historical archive |
| Spark Structured Streaming + Spark batch | Single processing engine for live and historical paths | No Flink |
| Apache Iceberg | Table format for Silver and Gold: snapshots, atomic per-table commits, merge-on-read | JDBC catalog backed by PostgreSQL |
| PostgreSQL | Control plane: Iceberg catalog, slot ledger, publisher cursors, stage markers, operation state machine | |
| ClickHouse | Analytical serving layer (per-endpoint revisions, release gating) | Contains no Gold logic |
| Grafana | Analytical and operational visualization; reads `released_*` views only | Never redefines metrics |
| GKE | Distributed execution environment | 2 nodes, Spark Standalone, worker anti-affinity |
| SeaweedFS | Legacy frozen-epoch storage only | Retired after GCS migration completes (ADR-008 A16) |

*Table 2.1. Component roles in the target architecture. Source: ADR-008 (*Technology decisions*); `docs/report/project_report.md` §2.1, §4.*

## 2.2 Trade-off Analysis on the Latency–Cost–Correctness Triangle

Every architectural candidate is evaluated across three vertices:
- **Latency:** ability to meet the Axis 1 freshness SLO (p95 ≤ 120 s).
- **Cost:** compute, storage, operational footprint, and number of codebases maintained.
- **Correctness:** single source of truth, exact distinct counts, late-data/correction handling, and reproducibility.

Under ADR-009, correctness is a **hard constraint**: any alternative that violates it is rejected regardless of latency or cost gains.

```mermaid
flowchart TB
    L["Latency<br/>(SLO p95 ≤ 120 s)"]
    CO["Cost<br/>(compute · storage · ops · codebases)"]
    CR["Correctness<br/>(hard constraint — ADR-009)"]
    L --- CO
    CO --- CR
    CR --- L
    X["Target Architecture:<br/>per-update work ∝ new slots<br/>one engine · one source of truth<br/>exact distincts · off-path periodic oracle"]
    L -.-> X
    CO -.-> X
    CR -.-> X
```

*Fig. 2.2. The latency–cost–correctness trade-off triangle and the position of the chosen architecture. Source: ADR-008; ADR-009.*

| Candidate | Latency | Cost | Correctness | Decision |
|---|---|---|---|---|
| Cumulative frozen epochs (legacy, ADR-003) | ✗ Work grows with history; freeze → activation 906 s, full-generation serving 112–487 s *(context, pre-2026-12-12)* | ✗ Rebuilds Silver and full Gold generation every epoch | ✓ Correct by construction | Superseded as live path (ADR-008) |
| Pure Lambda | ✓ Fast speed layer possible | ✗ Two analytical codebases | ✗ Both implementations must match exactly; double-counting risk at cutoff `T` | Rejected (ADR-009) |
| Pure Kappa through Kafka | ✓ | ✗ ≈ 40 GB compressed Kafka retention just for baseline replay | ⚠ History tied to broker retention | Rejected for history (ADR-008 A4/A5) |
| Flink replacing Spark | ≈ No demonstrated benefit at 15-min slot cadence | ✗ Full rewrite, added operational surface | ≈ | Rejected (ADR-008 A20) |
| Dual-sink / ClickHouse hot path | ✓ Saves roughly one Iceberg commit | ✗ Duplicated logic | ✗ Second source of truth for corrections/late data | Rejected (ADR-008 A20) |
| Window computation in ClickHouse | ≈ | ✗ Gold logic split across two engines | ✗ Decouples metric definitions from the oracle | Rejected (ADR-008 A20; `problem.md` §5) |
| **Continuous slot-incremental Spark (chosen)** | **Target:** work ∝ new slots; SLO not yet demonstrated [NM] | One engine, one codebase; 24 h cost is an open gate | ✓ Deterministic identities, recomputation (not addition), periodic oracle | **Accepted** (ADR-008) |

*Table 2.2. Comparison of architectural alternatives. Legend: ✓ satisfies · ✗ violates · ≈ neutral · ⚠ risk. Source: ADR-008 (§Alternatives, §Context; epoch timings are attempt-9 context, pre-2026-12-12); ADR-009 (§Alternatives).*

### 2.2.1 Why Not Pure Lambda

A pure Lambda architecture maintains a **batch layer** (full recomputation over history) alongside a **speed layer** (low-latency incremental view), merging their outputs at query time.

- **Cost:** Maintaining **two analytical implementations** of A01–A07 doubles the implementation and verification surface for every policy change (such as window-scoped quality `m05-v2` or `gkg-v2` keys). ADR-009 notes that Lambda requires two implementations to agree exactly and does not reduce replay volume.
- **Correctness — the cutoff `T` problem:** Merging requires partitioning observations cleanly at a cutoff `T`. For **distinct counts**, any document appearing on both sides of `T` (late arrivals, republished files, translingual lag behind main) is **double-counted** if layer counts are summed, or **dropped** if excluded from both. Because distinct counts are non-additive (ADR-006 §3), merging must occur at membership granularity—effectively building a third layer.
- **Latency:** Speed-layer sub-second latency is unnecessary at a 15-minute source cadence. In legacy runs, Spark trigger startup was only 1–3 s *(context, pre-2026-12-12)*; the real bottlenecks were full recomputation and full-generation serving (ADR-008 Context).

The chosen architecture preserves Lambda's core virtue—reproducible recomputation from immutable raw storage—without maintaining two codebases. Historical and live paths execute the **same code over the same tables**, while full recomputation is isolated to the periodic reference oracle (ADR-008 A18). `problem.md` §10 explicitly confirms that immutable Bronze does not require Lambda.

### 2.2.2 Why Not Pure Kappa Through Kafka

Pure Kappa treats the broker log as the sole source of truth, replaying Kafka from the beginning for every reprocess.

- **Historical volume:** A full 24 h baseline requires ≈ 29 days of history, ≈ 39.6 GB compressed [E] (§1.4.1), ≈ 97.8–97.9% of which is GKG [D]. Retaining that volume in Kafka (multiplied by replication factor) duplicates storage already held in Bronze.
- **Evidentiary semantics:** Bronze objects on GCS are create-only, SHA-256-verified, and tracked by immutable manifests (ADR-005). Kafka retention is an operational setting subject to truncation; as `docs/report/project_report.md` §2.1 states, *Kafka retention is not the archive*.
- **Bootstrap overhead:** Pushing 29 days of Bronze archives through Kafka adds redundant serialization, broker acknowledgment, and deserialization. ADR-008 A4 therefore reads historical data directly from Bronze, reserving Kafka for **incremental slots** and replay (ADR-008 A5).
- **Accepted trade-off:** Because the bootstrap uses Spark batch, it **cannot** demonstrate Kafka throughput or streaming offset recovery (§2.3); those proofs must come from the incremental path.

### 2.2.3 Why Spark Structured Streaming Rather Than Flink

| Criterion | Rationale | Source |
|---|---|---|
| Source cadence | GDELT publishes every 15 minutes; the SLO is 120 s, not milliseconds. Slot-aligned micro-batches fit the source cadence naturally | ADR-008 A19; `problem.md` §1 |
| Observed bottlenecks | Legacy Spark trigger startup was 1–3 s *(context, pre-2026-12-12)*; bottlenecks were full recomputation, job orchestration, and full-generation serving—none of which Flink solves automatically | ADR-008 Context, Alternatives |
| Engine unification | Batch (bootstrap, oracle) and streaming share DataFrame/SQL logic for normalization, canonicalization, and Gold | ADR-001; `project_report.md` §2.2 |
| Storage integration | Iceberg on GCS is cloud-qualified with Spark on GKE: Workload Identity, merge-on-read `MERGE`, compaction/expiry, interrupted-commit resume, checkpoint restore [M] | `project_report.md` §4 (X1) |
| Switching cost | Flink would require a full rewrite and added operational surface with no demonstrated benefit | ADR-008 Alternatives |
| Coursework scope | Both Spark Structured Streaming and Flink are accepted; comparing them is explicitly a stretch goal | `problem.md` §3, §7 |

*Table 2.3. Rationale for selecting Spark Structured Streaming over Flink. Source: ADR-001; ADR-008 A19, A20; `docs/report/project_report.md` §2.2, §4; `problem.md` §3, §7.*

**Scope of the claim:** This report does **not** claim that Spark is faster than Flink. It argues that, given the 15-minute cadence and measured bottlenecks, switching engines does not address the limiting factors, whereas engine unification lowers cost and correctness risk (ADR-008 A20).

### 2.2.4 Why Gold Logic Is Not Placed in ClickHouse or Grafana

1. **Single source of truth:** Late data and corrections mutate quarter-hour cells, endpoints, and dependent baselines up to +28 days ahead. Computing windows in ClickHouse would require mirroring every correction across two engines, creating a second source of truth (ADR-008 Alternatives, A20).
2. **Oracle coverage:** The reference oracle validates Gold against full recomputation from Bronze/Silver (ADR-004 D3 V1–V2, amended by ADR-010 §6). Analytical logic inside ClickHouse would sit outside oracle verification.
3. **Coursework rule:** Dashboards must *present* computed results rather than silently redefining analytical logic (`problem.md` §5; `GOALS.md` §2.4).
4. **Performance escalation path:** If exact 24 h Gold computation misses its performance gate, the remedy is Spark-side tuning or an explicit owner decision on the 24 h freshness target—**not** migrating Gold logic into ClickHouse (ADR-008 Alternatives).

ClickHouse serves strictly as a disposable query projection storing **per-endpoint revisions**, the `releases` table, and `released_*` views, so Grafana sees each endpoint atomically per release (ADR-008 A12–A14; `docs/report/project_report.md` §4). The `m05-v3` serving layer is currently **Designed** (`docs/report/project_report.md` §4).

## 2.3 What Each Processing Path Can and Cannot Demonstrate

| Dimension | (1) Historical Bootstrap | (2) Incremental Streaming / Replay via Kafka |
|---|---|---|
| Input | Frozen Bronze inventory for `[start, W)` | Kafka records published from Bronze, with completion markers |
| Engine | Spark batch | One long-running Structured Streaming app (`foreachBatch`) |
| Purpose | Initialize historical Silver/Gold and 28-day baselines | Low-latency updates, late data, corrections |
| Gold output cadence | **Natural:** 15m every quarter, 1h at `:00`, 24h at `00:00`; quarter tables still persisted for all 96/day (ADR-012) | **Full:** all three widths at every 15-min endpoint (ADR-012 §4) |
| **Can demonstrate** | Batch correctness vs oracle; bulk compute throughput; staged batch recovery (resume, UNRESOLVED reconciliation) | Streaming correctness; offset/checkpoint recovery; end-to-end latency; Kafka lag; stream worker/driver failure recovery |
| **Cannot demonstrate** | ✗ Kafka throughput<br/>✗ Stream offset/checkpoint recovery<br/>✗ Streaming latency & `t0–t8` SLO<br/>✗ `problem.md` §6.4 stream worker/consumer kill | ✗ Historical bulk bootstrap throughput (different workload) |
| Current evidence (≥ 2026-12-12) | **Local:** synthetic 16/16 checks; real 8-slot oracle match at 1 end; reconciliation 25/25 [M] (`project_report.md` §5.2). **GKE:** attempts 1–2 stopped in Silver on worker eviction with zero commits [M] (2026-12-12, `project_report.md` §10); **attempt f** completed in 6,305 s (natural cadence, lean) with watermark oracle 0/0 differences across 15m/1h/24h—**cloud-qualified on the two-day dataset** [M] (GKE, 2026-12-13, `docs/verification/m6_bootstrap_qualification.md` §14). Larger ranges and live handoff remain unverified | **Local:** 28/28 checks on scenarios A–D, F [M] (`project_report.md` §5.2); **not qualified** (incremental-vs-rebuild scenario E not run). **GKE:** **not run** |
| Primary `problem.md` §9 criteria | Storage (10%), Analytics (10%), partial Correctness | Streaming correctness (20%), Throughput/scalability (15%), Fault tolerance (10%) |

*Table 2.4. Evidentiary scope of the two processing paths. Source: `docs/report/project_report.md` §2.2, §5.2, §10; ADR-012; `docs/verification/m6_bootstrap_qualification.md` §14 (2026-12-13).*

**Reporting consequence.** Even though the historical bootstrap is now cloud-qualified on the two-day dataset (attempt f), a successful bootstrap **cannot** be presented as evidence of Kafka throughput, streaming latency, or stream offset/checkpoint recovery (`docs/report/project_report.md` §2.2). Three rubric criteria totaling **45%** of the grade (streaming correctness 20%, throughput/scalability 15%, fault tolerance 10%) depend on running **path (2) on GKE**, which remains unexecuted.

## 2.4 Architectural Evolution: From Frozen Epochs to Slot-Incremental Processing

This section documents *why* the architecture evolved. All measurements in Table 2.5 are **context from the legacy frozen-epoch path** (attempt 9, pre-2026-12-12) and are not used as main results.

| Legacy Frozen-Epoch Measurement (Attempt 9) | Value *(context, pre-2026-12-12)* | Implication |
|---|---|---|
| Newest slot → Grafana | 4,240 s (`n = 1`; dominated by 30-min configured ingest delay and 15-min polling) | Far above 120 s SLO |
| Freeze → activation | 906 s | Fixed per-epoch overhead alone exceeded the SLO |
| Silver, single 1-record micro-batch | 110 s | Work did not scale with new data |
| Gold computation | 90–114 s | Full-generation recomputation |
| Full-generation serving export | 112–487 s | Dense output was a standalone bottleneck |
| Spark trigger overhead | 1–3 s | Spark itself was not the bottleneck |

*Table 2.5. Legacy frozen-epoch measurements motivating the transition to continuous slot-incremental processing. Source: ADR-008 §Context (context, pre-2026-12-12).*

Two structural barriers prevented the legacy design from meeting the requirements (ADR-008 Context; ADR-007):
1. **History-proportional work:** Every epoch reloaded the entire population into a new Silver namespace and recomputed a full Gold generation. Before C3 optimization, per-batch Gold runtime grew from 45 s to 149 s as Silver accumulated—roughly quadratic in history *(context, pre-2026-12-12, ADR-006 §1)*.
2. **Global quality invalidation:** A single rejected row anywhere in the epoch marked every overlapping window incomplete, ensuring that A07 could **never** rank bursts in cumulative operation. ADR-007 resolved this via window-scoped quality (`m05-v2`).

```mermaid
timeline
    title Architecture Decision Evolution (2026)
    11-09 : ADR-001 — Hybrid Spark batch + Structured Streaming baseline
    11-21 : ADR-002 — Application-level append-only Bronze (SeaweedFS)
    12-09 : ADR-003 — GKE deployment with frozen epochs
          : ADR-004 — Source-row accounting, GKG gkg-v2 key, verification V1-V7
    12-10 : ADR-005 (proposed) — Bronze on GCS
          : ADR-006 (proposed) — True incremental Gold
    12-11 : ADR-008 — Continuous slot-incremental Spark (A1-A20)
          : ADR-005 and ADR-007 accepted via ADR-008
    12-12 : ADR-009 — Accuracy first, remove redundant work
    12-13 : ADR-010 — Thin Silver observation index
          : ADR-011 — Selective canonical GKG field retention
          : ADR-012 — Natural output cadence for historical bootstrap
```

*Fig. 2.3. Timeline of architectural decisions (ADR-001 through ADR-012). Source: `docs/architecture/adr/README.md` and individual ADR headers.*

## 2.5 Architecture Decision Matrix

| ADR | Decision | Status (2026-12-13) | Primary Axis | Relationships | Current Evidence Level |
|---|---|---|---|---|---|
| **001** | Hybrid Spark batch + Structured Streaming; shared logic; Iceberg preferred | Accepted | Correctness, Cost | Refined by ADR-008 | Engine operational |
| **002** | Application-level append-only Bronze on SeaweedFS (no WORM, no storage-level immutability) | Accepted; **superseded for new deployments** by ADR-005 | Recovery | Corrects ADR-001 expectation | Legacy data only |
| **003** | GKE + Spark Standalone, client-mode driver Jobs, digest-pinned images; frozen epochs | **Superseded as the live processing model** by ADR-008; deployment facts still in force | Recovery | Superseded by ADR-008 | GKE cluster operational |
| **004** | Source-row identity `(file_version_id, row_number)`; `ACCEPTED`/`TYPED_REJECT`/`PARSER_REJECT`; `gkg-v2` key; verification V1–V7 | Accepted; amended by ADR-008 and ADR-010 (D3 V2) | Correctness | Identities unchanged in target | Implemented; real-data audit *(context, pre-2026-12-12)* |
| **005** | Bronze on GCS: create-only (`if_generation_match=0`), separate writer/reader IAM, Workload Identity | Accepted (via ADR-008) | Recovery, History | Supersedes ADR-002 for new deployments | **Operational** on GKE [M] (`project_report.md` §3.2) |
| **006** | Incremental Gold: Option A (once per epoch) for legacy path | Option A accepted (legacy); Options B–D superseded by ADR-008 | Freshness, Cost | Largely superseded by ADR-008 | Historical |
| **007** | Window-scoped quality `m05-v2` (rules a/b/c; slot attribution for rejected rows is an *assumption*) | Accepted (via ADR-008 A11) | Correctness, Query | Adopted by ADR-008 | Matched prediction 145,257 / 211,116 on real data [M] (`project_report.md` §6) |
| **008** | **Continuous slot-incremental Spark (A1–A20):** single long-running Structured Streaming app; bootstrap reads Bronze; Kafka for incremental; one Silver namespace/domain; exact gap distincts; sparse `m05-v3`; per-endpoint revisions; Iceberg on GCS; periodic oracle; 120 s SLO; no Flink or dual-sink | Accepted (target) | All four axes | Refines 001; supersedes 003, 006 B–D; amends 004, 005, 007 | Partially implemented; not end-to-end qualified (`project_report.md`). SLO **not demonstrated** [NM] |
| **009** | Accuracy first; performance only by removing redundant work (oracle equivalence + guarantee mapping + before/after data). O1: `lean` Gold persistence for replay | Principle accepted; O1 accepted **for experimental replay only**; O2–O3 proposed; O4 resolved by ADR-010 | Correctness, Cost | Amends no prior ADR | O1: Gold 168.8–171.6 s → 128.0–128.9 s [M] (local, 2026-12-12, `project_report.md` §8.2) |
| **010** | Silver `observations` is a **thin identity/provenance index**; Bronze is payload evidence; `payload_hash` indexes only and never proves equality; completion proof and oracle V2 re-derive from Bronze | Accepted; **implemented, not qualified** (branch `silver-thin-index`) | Cost, Correctness | Resolves ADR-009 O4; amends ADR-004 D3 V2 | Local benchmarks (n = 1): total Silver 353.6 MB → 92.6 MB, local bootstrap Gold digests identical [M] (local, 2026-12-13, `docs/verification/silver_thin_index.md` §5–5b) |
| **011** | Canonical GKG `source_fields` retains 14 of 27 positions (identity, timestamps, themes/persons/organizations/locations, ALLNAMES) and nulls 13 unused positions; Bronze stays full | Accepted; **implemented, not qualified** (branch `silver-thin-index`) | Cost | Builds on ADR-010 | Local benchmark (2 slots, n = 1): canonical GKG 21.16 MB → 4.68 MB (−77.9%) [M] (local, 2026-12-13, `docs/verification/silver_thin_index.md` §9) |
| **012** | Bootstrap outputs (`windows`, `baselines`, `bursts`) use **natural cadence** (15m every quarter, 1h at `:00`, 24h at `00:00`); all five quarter tables still persisted 96/day; live path keeps full cadence; pruning/TTL deferred | Accepted; **implemented, not qualified** (ADR index) | Cost, Query | Relates to `window_computation.md` §3, §5 | Endpoints 288 → 121/day [D]; exercised in GKE attempt f (windows 123.8 M → 7.2 M, watermark oracle 0/0) [M] (GKE, 2026-12-13, `docs/verification/m6_bootstrap_qualification.md` §13–14) |

*Table 2.6. Architecture decision matrix (ADR-001 through ADR-012). Source: `docs/architecture/adr/README.md`, ADR-001…ADR-012, `docs/report/project_report.md`, `docs/verification/silver_thin_index.md` (2026-12-13), and `docs/verification/m6_bootstrap_qualification.md` §13–14 (2026-12-13). Implementation status supersedes the stale "Implementation has not started" line in ADR-008.*

## 2.6 Deployment Environment

The distributed runtime operates on Google Kubernetes Engine (GKE) in `us-central1-a` under namespace `gdelt-a9`. Two independent `e2-standard-4` nodes host the Spark Standalone workers with pod anti-affinity so each worker runs on its own physical node, satisfying the independent-node condition required for scale-out evaluation (`problem.md` §6.3; ADR-003 deployment facts still in force).

```mermaid
flowchart TB
    subgraph GKE["GKE Cluster: gdelt-trial (us-central1-a) · Namespace: gdelt-a9"]
        subgraph N1["Node 1 (e2-standard-4: 3.92 vCPU, 13.0 GiB allocatable)"]
            SM["Spark Master"]
            W0["Spark Worker 0<br/>2 cores · 4 GiB (3 GiB exec)<br/>20 GiB scratch emptyDir<br/>SA: gdelt-worker"]
            PG[("PostgreSQL<br/>Iceberg JDBC catalog<br/>slot ledger · operations")]
        end
        subgraph N2["Node 2 (e2-standard-4: 3.92 vCPU, 13.0 GiB allocatable)"]
            W1["Spark Worker 1<br/>2 cores · 4 GiB (3 GiB exec)<br/>20 GiB scratch emptyDir<br/>SA: gdelt-worker"]
            DRV["Driver Job / Streaming Pod<br/>client-mode · SA: gdelt-driver"]
            SVC["Kafka · ClickHouse · Grafana<br/>(0 replicas during bootstrap)"]
        end
        W0 <-. "pod anti-affinity<br/>(separate nodes)" .-> W1
    end

    subgraph GCP["GCP Storage & IAM (Workload Identity)"]
        BR[("GCS Bronze Bucket<br/>gs://gdelt-a9-bronze-aed0ab65<br/>writer: gdelt-bronze-writer<br/>reader: gdelt-bronze-reader")]
        LK[("GCS Lake Warehouse<br/>gs://gdelt-a9-lake-ebef9616/warehouse<br/>objectAdmin: gdelt-bronze-reader")]
    end

    ING["Ingestion Job<br/>SA: gdelt-ingestion"] --> BR
    W0 --> BR
    W1 --> BR
    W0 --> LK
    W1 --> LK
    DRV --> PG
    DRV --> SM
```

*Fig. 2.4. GKE deployment topology showing two independent worker nodes, anti-affinity, control services, and Workload Identity bindings to GCS. Source: `docs/report/project_report.md` §7; `docs/verification/m6_bootstrap_qualification.md` §14 (2026-12-13).*

| Item | Configuration |
|---|---|
| Cluster | GKE `gdelt-trial`, `us-central1-a`; 2 × `e2-standard-4` (3.92 vCPU, 13.0 GiB allocatable per node); namespace `gdelt-a9` [M] |
| Spark Standalone | 1 master, 2 workers (one per node via anti-affinity), 2 cores / 4 GiB each (3 GiB executor heap, 8 GiB container limit); worker scratch `emptyDir` restored from 8 Gi to 20 Gi on 2026-12-12 [M] |
| Application image (2026-12-12 baseline) | Digest-pinned `application@sha256:1574a0d4…60e4`, built from clean detached worktree at commit `6265935`; passed runtime verify, offline build probe, and F5 classpath probe (`CLASSPATH_PROBE_OK`) [M] |
| Application image (2026-12-13 attempt f) | Digest-pinned `bprime-m6-20261213d` (`application@sha256:b2730b4e…8965`), commit `da5315e`, code fingerprint `78643188…` [M] |
| Storage | Bronze `gs://gdelt-a9-bronze-aed0ab65`; Lake `gs://gdelt-a9-lake-ebef9616/warehouse`; Iceberg JDBC catalog `iceberg_bprime` in PostgreSQL [M] |
| Identities (Workload Identity) | `gdelt-driver` and `gdelt-worker` → `gdelt-bronze-reader` (Bronze read, lake `objectAdmin`); `gdelt-ingestion` → `gdelt-bronze-writer` (Bronze create-only) [M] |
| Auxiliary services during bootstrap | Kafka, ClickHouse, and Grafana scaled to 0 replicas during cloud bootstrap attempt f to preserve cluster headroom [M] |

*Table 2.7. GKE deployment configuration. Source: `docs/report/project_report.md` §7 (2026-12-12); `docs/verification/m6_bootstrap_qualification.md` §14 (2026-12-13).*

## 2.7 Requirement Traceability and Component Qualification Status

Table 2.8 maps each minimum requirement in `problem.md` §3 to its implementing components and current position on the qualification ladder (`Designed → Implemented → Tested → Locally qualified → Cloud qualified → Representative (20–100 GB) → Not verified`).

| Minimum Requirement (`problem.md` §3) | Implementing Components | Current Qualification Level | Key Remaining Gaps |
|---|---|---|---|
| 1. Automated ingestion into Kafka | Acquisition CLI, coverage selection, GCS Bronze create-only writer (ADR-005); Kafka idempotent publisher & completion markers (M3) | Acquisition: **Cloud qualified** (operational on GKE, 1,152 files registered [M]); Kafka publisher: **Tested** (local, 28/28 checks [M]) | `lastupdate` polling, `masterfilelist` gap recovery, B′ publisher on GKE |
| 2. Immutable raw, normalized Silver, aggregate Gold | GCS Bronze; Iceberg Silver (thin index ADR-010, GKG retention ADR-011) & Gold (gap cells, sparse `m05-v3`, natural cadence ADR-012) on GCS | Iceberg on GCS (X1): **Cloud qualified** (8/8 checks, p95 1.03 s [M]); Historical bootstrap (M6): **Cloud qualified** on 2-day set (attempt f, watermark oracle 0/0 [M], 2026-12-13); Thin Silver / GKG retention: **Tested** (local) | Representative 20–100 GB scale; thin Silver / GKG retention cloud qualification |
| 3. Streaming processing with multiple time windows | Single long-running Spark Structured Streaming app (`foreachBatch`), 15m / 1h / 24h sliding windows (M3/M4) | **Tested** (local, 28/28 scenarios A–D, F [M]) | Incremental-vs-rebuild equivalence (scenario E); any execution on GKE |
| 4. Analytical storage and near-real-time serving | Iceberg Gold on GCS; ClickHouse per-endpoint revisions, `releases`, `released_*` views (M5 / M07) | Analytical storage: **Cloud qualified** (2-day set); `m05-v3` serving: **Designed** | `m05-v3` ClickHouse publisher and release-gated views not implemented |
| 5. Dashboard, latency measurement, and failure/recovery testing | Grafana over `released_*` views (M08); `t0–t8` telemetry (M09); local kill/reconciliation tests and GKE FR experiment | Local recovery & reconciliation: **Locally qualified** (M6 16/16, reconciliation 25/25 [M]); Dashboard, `t0–t8` SLO, GKE stream FR: **Not verified** | B′ dashboard, replay burst demo (needs ≥ 7 days), `t0–t8` instrumentation, GKE stream worker/driver kill (§6.4) |

*Table 2.8. Traceability of `problem.md` §3 minimum requirements to components and qualification status. Source: `problem.md` §3; `docs/report/project_report.md` §4, §5.2, §9.2, §11, Appendix A; `docs/architecture/adr/README.md`; `docs/verification/m6_bootstrap_qualification.md` §14 (2026-12-13).*

## 2.8 Chapter Summary

- Architectural choices are driven by four explicit requirement axes (§1.2), with correctness enforced as a hard constraint (ADR-009).
- Continuous slot-incremental Spark uses **one engine and one transformation codebase** across both paths, **one source of truth** for Gold, and create-only Bronze on GCS as the foundation for reproducible reprocessing.
- Pure Lambda, pure Kappa, Flink, dual-sink hot paths, and ClickHouse-side window computation were rejected because they either violate correctness constraints or increase complexity without demonstrated latency benefits.
- **Primary evidence gap:** Although Iceberg on GCS and the two-day historical bootstrap (attempt f, 2026-12-13) are now **Cloud qualified**, the 120 s freshness SLO, Kafka throughput, multi-node scale-out, and stream-worker failure recovery all depend on running the **incremental streaming path on GKE**, which has not yet been executed (Tables 2.4 and 2.8).
