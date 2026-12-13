# Chapters 6 and 7 — Windowed Analytics, Burst Detection, and Performance & Scalability Experiments

> **Status:** Draft 1 (English, 2026-12-13), aligned with `00_outline_and_conventions.md` (Revision 2).
> **Evaluation rubric mapping (`problem.md` §9):** Chapter 6 directly serves *Analytics* (10%) and supports *Streaming processing correctness* through oracle agreement. Chapter 7 directly serves *Throughput and scalability experiments* (15%) and supports *Storage and data model* through supplementary volume scaling (E04).
> **Conventions:** Value-type labels: **[M]** directly measured · **[D]** derived · **[E]** estimate · **[H]** hypothesis · **[NM]** not measured · **[TBD]** pending experiment. Main results use only evidence dated **2026-12-12 or later** (including 2026-12-13 verification records cited with explicit date and path). All timestamps are UTC; windows are half-open `[T − W, T)`.

---

# Chapter 6. Windowed Analytics & Burst Detection

## 6.1 Mandatory Analytical Metric Catalogue

All seven mandatory analytical functions (`A01`–`A07`, `problem.md` §5; `docs/project/business_problem.md`) evaluate over a declared canonical Silver population, a half-open UTC interval `[T − W, T)`, and a pinned policy version. Records are filtered to `[T − W, T)` **before** taking distinct identities or unioning labels. `DISPUTED` and required-field-invalid rows are excluded with explicit exclusion counts; optional missing dimensions are retained in an `unknown` bucket rather than dropped; partial windows disclose coverage and never masquerade as complete zeros.

| Metric ID | Definition, Grain & Formula | Denominator & Edge-Case Handling |
|---|---|---|
| **A01** Event activity by country & time | $n_c = \lvert\{\text{event\_id} \text{ with ActionGeo\_CountryCode} = c\}\rvert$ in `events_feed_union_v1` using `DATEADDED`; total $E = \sum_c n_c + n_{\text{unknown}}$ | Counts sum exactly to $E$; `unknown` country retained explicitly. Actor affiliation and occurrence-date views are separate optional dimensions |
| **A02** Event-category distribution | Same eligible $E$, grouped separately by `EventRootCode`, `EventBaseCode`, or `EventCode`: $\text{share}_k = \frac{n_k}{E}$ | Denominator is $E$. Hierarchy levels are never mixed in one denominator. When $E = 0$, counts are `0` and shares are `unavailable` |
| **A03** Emerging themes & entities | For each theme, person, or organization label $d$ in `web_documents_v1` (base GKG lists, exact-label grammar): $x_d = \lvert\{\text{doc\_key} : d \in \text{labels}(\text{doc\_key})\}\rvert$, share $p_d = \frac{x_d}{N}$ | $N = \lvert\{\text{eligible WEB doc\_key}\}\rvert$, including documents with **zero** labels. Because one document carries multiple labels, $\sum_d x_d$ may exceed $N$. Reports label kind, source diversity (distinct `SourceCommonName`), and evidence identifiers |
| **A04** Media-attention trends | From WEB Mentions within `mention_observed_at`: per-event $m_e = \lvert\{(\text{event\_id}=e, \text{doc\_key})\}\rvert$, total pairs $M = \sum_e m_e$, distinct WEB documents $A = \lvert\{\text{doc\_key}\}\rvert$ | One article mentioning two events adds `2` to $M$ and `1` to $A$. Raw occurrence counts are diagnostics, not attention. Topic shares use A03's independent $N$, never $M$ or $A$ |
| **A05** Geographic concentration | From A01, known-country total $K = \sum_{c \neq \text{unknown}} n_c$, country share $s_c = \frac{n_c}{K}$, Herfindahl–Hirschman Index $\text{HHI} = \sum_{c \neq \text{unknown}} \left(\frac{n_c}{K}\right)^2$, coverage $\frac{K}{E}$ | When $K = 0$, shares and HHI are `unavailable`; when $E = 0$, coverage is `unavailable`. Valid action coordinates are mapped directly with coordinate coverage disclosed |
| **A06** Rolling views | Re-evaluate A01–A05 and A07 for $W \in \{15\text{ min}, 1\text{ h}, 24\text{ h}\}$ at every aligned 15-min UTC end $T$ | Exposes width, `[T − W, T)`, time basis, input cutoff, quality status, and revision. Tumbling 1 h or 24 h buckets do not satisfy A06 |
| **A07** Relative-attention burst ranking | Apply the 28-day baseline and burst score (§6.3) to A03's $(x_d, N)$ per label kind and width | Excludes incomplete/degraded current and historical windows. Answers *"Which topics increased most strongly?"* using eligible **theme** scores; person/org rankings are separate |

*Table 6.1. Authoritative specification of mandatory metrics A01–A07. Source: `docs/project/business_problem.md`; `problem.md` §5.*

To guard against shared-code bugs that an oracle sharing transformation code cannot catch (ADR-004 D3 V4), `docs/project/business_problem.md` defines a symbolic **hand-computed acceptance fixture** at `T = 01:00 UTC` (assuming complete intervals and empty prior 24 h history):
- *Events:* ID `1` at `00:00` (`US`, root `01`); ID `2` at `00:15` (`US`, root `14`); ID `3` at `00:45` (`unknown`, root `14`); an event at exactly `01:00` is excluded by the half-open `[T − W, T)` bound.
- *Mentions:* `(1, A)` at `00:00` and `00:15`; `(2, A)` at `00:15`; `(2, B)` at `00:45`.
- *GKG:* doc `A` at `00:00` and `00:15` (`theme X`, `person P`); doc `B` at `00:45` (`themes X, Y`, `person P`, `org O`); doc `C` at `00:45` (no labels).

| Metric Group | Expected `15m` (`[00:45, 01:00)`) | Expected `1h` (`[00:00, 01:00)`) | Expected `24h` (empty prior history) |
|---|---|---|---|
| **A01 / A02** Events | $E = 1$ (`unknown = 1`); root `14 = 1.0` | $E = 3$ (`US = 2`, `unknown = 1`); roots `01 = 1/3`, `14 = 2/3` | Same as `1h` |
| **A05** Concentration | $K = 0$; shares & HHI `unavailable`; coverage `0` | $K = 2$; coverage `2/3`; $\text{HHI} = (2/2)^2 = 1.0$ | Same as `1h` |
| **A04** Mentions | $M = 1$, $A = 1$ | $M = 3$, $A = 2$; $m_1 = 1$, $m_2 = 2$ (repeat `(1, A)` collapsed) | Same as `1h` |
| **A03** GKG Attention | $N = 2$ (docs `B, C`); `X = 1, Y = 1, P = 1, O = 1` | $N = 3$ (docs `A, B, C`); `X = 2, Y = 1, P = 2, O = 1` (doc `A` counted once) | Same as `1h` |

*Table 6.2. Hand-computed acceptance fixture verifying half-open boundaries, unknown/zero handling, and non-additive distinct counting (symbolic fixture, not sampled news). Source: `docs/project/business_problem.md`.*

## 6.2 Exact Distinct Counting via Quarter-Hour Cells and the Gap Algorithm

As Table 6.2 illustrates, doc `A` appears in both `[00:00, 00:15)` and `[00:15, 00:30)`. Summing per-quarter distinct counts would yield `X = 3` instead of `2`: **distinct counts are non-additive across time cells** (ADR-006 §3). Approximate sketches such as HyperLogLog were explicitly rejected under ADR-006 §4D and ADR-009 §Decision 1 because they introduce estimation error that alters published rankings and breaks exact oracle parity.

Instead, the Gold core computes **exact distinct counts** via **quarter-hour cells** and the **gap algorithm** (ADR-008 A9; `storage/gold_cells.py`):
1. For each quarter-hour bucket $q$, canonical Silver rows populate five intermediate tables: additive event counts (`cells_event_counts`, `cells_event_coords`), document evidence (`evidence`), and distinct-item occurrences (`occ`) across five distinct families (`gkg_label`, `gkg_total`, `mention_pair`, `mention_doc`, `mention_event`).
2. For every item $u$ occurring in quarter $q$, the gap algorithm records `prev_q(u)`, the immediately preceding quarter in which $u$ appeared. An occurrence of $u$ in quarter $q \in [T - W, T)$ is the **first occurrence of $u$ inside `[T − W, T)`** if and only if $\text{prev\_q}(u) < T - W$ (or $\text{prev\_q}(u)$ is null).
3. Summing the count of occurrences per quarter whose gap satisfies `prev_q < T − W` (`cells_distinct`) yields the **exact** distinct count over any window `[T − W, T)` in a single scan over the quarter cells—no per-window `COUNT(DISTINCT)` over raw Silver is required.

```mermaid
flowchart LR
    SIL["Canonical Silver<br/>(VALID rows only)"]
    OCC["Quarter-Hour Tables (96/day)<br/>occ · evidence · cells_event_counts<br/>cells_event_coords"]
    GAP["Gap Algorithm (cells_distinct)<br/>Count item u in q ∈ [T−W, T)<br/>iff prev_q(u) < T−W"]
    ASM["Endpoint Assembler<br/>15m · 1h · 24h windows<br/>(m05-v2 quality applied)"]
    BASE["28-Day Baseline<br/>T − k·24h (k = 1…28)<br/>support ≥ 7, N > 0"]
    BRST["Burst Score & Ranking<br/>score · excess · lift<br/>sparse m05-v3 outputs"]

    SIL --> OCC --> GAP --> ASM --> BASE --> BRST
    OCC --> ASM
```

*Fig. 6.1. Gold analytical pipeline from canonical Silver through quarter-hour cells and the gap algorithm to 28-day baselines and sparse burst rankings. Source: `docs/architecture/window_computation.md`; `docs/report/project_report.md` §6.*

## 6.3 Historical Baseline and Burst-Score Ranking

For a dimension $d$ in a complete, quality-passing window ending at $T$ with distinct-document count $x$, eligible document total $N > 0$, and coverage share $p = \frac{x}{N}$, the historical baseline gathers all valid same-width comparison windows ending at $T - k \cdot 24\text{h}$ for integer $k \in \{1, \dots, 28\}$ (`docs/project/business_problem.md`). Incomplete/degraded prior windows and windows with $N = 0$ are excluded; valid prior windows with $N > 0$ where $d$ did not appear are included with $p_k = 0$ (missing source files are never treated as zero observations).

From the $n$ eligible prior shares $\{p_k\}$, the pipeline computes sample mean $\mu$ and sample standard deviation $s$, and outputs:

$$\text{Expected count} = N \cdot \mu, \qquad \text{Excess} = x - N \cdot \mu$$

$$\text{Relative lift} = \frac{p + \varepsilon}{\mu + \varepsilon} - 1, \qquad \text{Burst score} = \frac{p - \mu}{\max(s, \sigma_{\text{floor}})}$$

Eligible themes (`RANKED`) are ordered by **descending burst score**, then **descending excess**, then **stable dimension identifier**, directly answering *"Which topics increased most strongly in the latest window relative to historical behavior?"* Topics lacking baseline support (`n < 7`) are labeled `INSUFFICIENT_HISTORY` (new-topic list); degraded or $N = 0$ windows are labeled `INCOMPLETE_OR_DEGRADED` / `unavailable`, never zero surprise.

| Parameter | Value | Role & Status |
|---|---:|---|
| Baseline lookback $k$ | `1…28` days (`T − k·24h`) | Same time-of-day comparison; no overlap with current window; no future leakage |
| Minimum support $n$ | `≥ 7` | Eligible prior windows with $N > 0$ (includes genuine zero-count windows for $d$) |
| Smoothing constant $\varepsilon$ | `1e-4` (`0.0001`) | Stabilizes relative lift when $\mu = 0$ |
| Standard-deviation floor $\sigma_{\text{floor}}$ | `1e-4` (`0.0001`) | Prevents division by zero or extreme scores when historical variance is near zero |
| Minimum current volume $x$ | `≥ 10` | Filters low-count noise |
| Minimum absolute excess | `≥ 5` | Ensures burst represents substantive article volume above expectation |

*Table 6.3. Baseline and burst-ranking parameters. All thresholds are explicitly documented as **tunable experimental hypotheses**, not calibrated statistical significance guarantees. Source: `docs/project/business_problem.md`.*

## 6.4 Window-Scoped Quality Policy

Under the legacy global quality policy (`m05-v1`), a single rejected or disputed row anywhere in the cumulative epoch marked *every* window incomplete, making `RANKED` bursts impossible in continuous operation. ADR-007 §7 replaced it with **window-scoped quality (`m05-v2`)**, where a window `(T, W)` is degraded (`INCOMPLETE_OR_DEGRADED`) only if a defect overlaps its own `[T − W, T)` interval:

```mermaid
flowchart TB
    W["Window (T, W) = [T−W, T)"]
    R1{"Rule (a): Any required source slot<br/>in [T−W, T) MISSING or<br/>not CONSUMED?"}
    R2{"Rule (b): Any PARSER_REJECT or<br/>TYPED_REJECT attributed to<br/>a slot in [T−W, T)?"}
    R3{"Rule (c): Any DISPUTED canonical row<br/>overlapping [T−W, T)<br/>(incl. disputed event's mentions)?"}
    DEG["Window Quality = INCOMPLETE_OR_DEGRADED<br/>Excluded from RANKED & future baselines"]
    OK{"Support n ≥ 7<br/>x ≥ 10, excess ≥ 5?"}
    RNK["Burst Status = RANKED"]
    INS["Burst Status = INSUFFICIENT_HISTORY<br/>(or below volume threshold)"]

    W --> R1
    R1 -- "Yes" --> DEG
    R1 -- "No" --> R2
    R2 -- "Yes" --> DEG
    R2 -- "No" --> R3
    R3 -- "Yes" --> DEG
    R3 -- "No" --> OK
    OK -- "Yes" --> RNK
    OK -- "No" --> INS
```

*Fig. 6.2. Window-scoped quality decision flow under policy `m05-v2` (rules a, b, and c). Source: ADR-007 §7.2–7.4.*

Once a defective slot rolls out of `[T − W, T)`, subsequent windows become `RANKED` again automatically. **Disclosed assumption (ADR-007 §7):** because a `PARSER_REJECT` row has no parsed `observed_at` timestamp, `m05-v2` attributes it to its source file's 15-minute slot boundary; this slot-proxy attribution is an explicit assumption, not a proven invariant.

## 6.5 Sparse Output Contract and Natural Bootstrap Cadence

Under the legacy dense contract, emitting zero-count rows for every historical label across every endpoint produced massive output tables (Chapter 1, Table 1.3). Two contracts eliminate redundant output rows without changing any analytical value:
- **Sparse output contract (`m05-v3`, ADR-008 A10/A13):** `baselines` and `bursts` omit rows with `count = 0` (which can never be `RANKED`). A deterministic **densifier** (`Gold.densify`) reconstructs the dense form for oracle equivalence checks.
- **Natural output cadence for historical bootstrap (ADR-012):** During bootstrap, `windows`, `baselines`, and `bursts` are emitted only when $T$ is a multiple of $W$ (`15m` every quarter, `1h` at `:00`, `24h` at `00:00` UTC—reducing bootstrap endpoints from `288` to `121/day`, `≈ 42%` `[D]`). Because every 28-day training end `T − k·24h` shares the exact time-of-day alignment of `T`, every on-cadence value is **mathematically identical** to full cadence. Crucially, all five quarter-hour tables are still persisted for all **96 quarters/day**, so the live incremental path—which remains on **full cadence**—can assemble any off-cadence endpoint and its 28-day baseline directly from `cells`.

```mermaid
flowchart LR
    Q["All 5 Quarter Tables<br/>ALWAYS 96 quarters/day<br/>(bootstrap & live)"]
    Q --> NAT["Bootstrap: Natural Cadence (ADR-012)<br/>15m @ :00,:15,:30,:45 (96/d)<br/>1h @ :00 (24/d) · 24h @ 00:00 (1/d)<br/>= 121 endpoints/day"]
    Q --> FULL["Live Streaming: Full Cadence<br/>15m + 1h + 24h @ every 15 min<br/>= 288 endpoints/day<br/>(off-cadence 28d baselines from cells)"]
```

*Fig. 6.3. Natural bootstrap cadence (121 endpoints/day) vs. full live streaming cadence (288 endpoints/day), both backed by complete 96/day quarter-hour cell tables. Source: ADR-012 §Decision.*

## 6.6 Real-Data Agreement and Verification Evidence

| Relation (`m05-v1` vs. Served Publication, Real P11 Data) | Rows on Each Side [M] (local) | Differences |
|---|---:|---:|
| `windows` | `211,116` | `0 / 0` |
| `baselines` | `251,160` | `0 / 0` |
| `bursts` | `251,160` | `0 / 0` |

*Table 6.4. Exact agreement of local `Gold.compute` (`m05-v1`) against the served publication (2026-12-12). Source: `docs/report/project_report.md` §6 (M1 R1).*

| `m05-v2` Quality Check (Real P11 Data, M1 R1) | Predicted (ADR-007 §4 SQL) | Measured [M] (local) | Agreement |
|---|---:|---:|---|
| Quality-complete window rows | `145,257` of `211,116` | **`145,257` of `211,116`** | Exact (`18 / 18` `(end, width, population)` groups equal, including GKG `60m`/`1440m` at `03:45 = 0`) |

*Table 6.5. Verification of window-scoped quality policy `m05-v2` on real P11 data (2026-12-12). Source: `docs/report/project_report.md` §6; `docs/verification/m1_qualification.md` §2.*

| Replay Gold vs. `Gold.compute` Oracle (Real 32 Slots, Local) | Endpoints Covered | Result [M] (local) |
|---|---|---|
| Compared endpoints (`1–16`, `24`, `32`) | `18` of `32` (`1,006,161` window rows for `1–16`) | Exact multiset match on every column (`0 / 0` differences); red check (perturbed denominator) detected |
| Uncompared endpoints (`17–23`, `25–31`) | `14` of `32` | Not compared (partial coverage) |

*Table 6.6. Gap-cell replay Gold vs. reference oracle on 32 real slots (2026-12-12). Source: `docs/report/project_report.md` §6.*

| R5 Per-Endpoint Sweep | Environment | Scope Executed | Measured Result [M] |
|---|---|---|---|
| M1 R5 (32-endpoint `m05-v2` sweep) | Local | Incomplete (stopped intentionally) | Partial; superseded by cloud bootstrap verification |
| Cloud bootstrap attempt f: Watermark oracle | GKE (2026-12-13) | `2026-12-12 00:00 UTC` (all 3 widths `15m`/`60m`/`1440m`) | `779,541` windows, `408,259` baselines/bursts each, **`0 / 0` differences** |
| Cloud bootstrap attempt f: R5 per-end sweep | GKE (2026-12-13) | `1` of `32` ends (`2026-12-10 01:30`, `15m`); `31` skipped by owner | `14,872` windows, `9,915` baselines/bursts, **`0 / 0` differences** (`1,983 s`/end; 32 ends ≈ `17.6 h` > `8 h` deadline) |

*Table 6.7. Status of the 32-endpoint R5 verification sweep and cloud watermark oracle. Source: `docs/verification/m1_qualification.md`; `docs/verification/m6_bootstrap_qualification.md` §14 (2026-12-13).*

| Rank | Theme Code | Window `(T, W)` | Count $x$ | Share $p$ | Expected $N\mu$ | Excess | Lift | Support $n$ | Burst Score |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| `1…k` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` (`≥ 7`) | `[TBD]` |

*Table 6.8. Top-$k$ `RANKED` bursting themes on real GDELT data (pending a `≥ 7`-day valid historical corpus; no real `RANKED` rows exist yet). Source: `docs/report/project_report.md` §6.*

## 6.7 Interpretive Limits

1. **Attention is not severity:** Elevated theme scores reflect reporting volume, not real-world casualty or geopolitical severity. Machine translation, syndication, outlet coverage changes, and geocoding/extraction noise can produce false bursts (`docs/project/business_problem.md`).
2. **No ground-truth detection accuracy:** The project has no labeled event-burst ground truth; verification establishes *numerical equivalence* against the reference oracle, not precision or recall.
3. **No real-data `RANKED` bursts yet:** Because evaluated windows so far span at most 2 days, no real window has yet satisfied `support ≥ 7`.

---

# Chapter 7. Performance, Scalability & Bottleneck Experiments

## 7.1 Fair-Benchmark Methodology and Protocol

To prevent misleading performance claims, every formal experiment in `docs/planning/experiment_plan.md` and `docs/planning/phase6/E01–E04` follows a strict **fair-benchmark protocol**:
- **Fixed, checksum-pinned real corpus:** Identical registered Bronze manifests across runs; no repeated single-file inflation and no synthetic timestamp shifting.
- **Warm-up and repetitions:** `≥ 5 min` warm-up followed by `≥ 30 min` measured load and **3 repetitions** per configuration (single-run `n = 1` local profiles are explicitly labeled as pre-experiment diagnostics).
- **Percentile reporting:** Latencies are reported as **P50, P95, P99, and maximum**—never arithmetic means alone, which mask tail spikes caused by GC pauses, compaction, or 24 h assembly.
- **Resource cost and keep-up criterion:** Every run records **worker-seconds** ($N \cdot T_N$), CPU/RSS/cgroup memory, shuffle/spill bytes, Kafka lag slope, and drain time, and must pass an **oracle correctness gate** (an optimization that breaks exact parity is disqualified).

| Experiment | Independent Variable | Primary Metrics | Workload | Repetitions |
|---|---|---|---|---:|
| **E01** Input throughput (`problem.md` §6.1) | Offered Kafka replay rate (`1×`, `2×`, `5×`, `10×` $r_{\text{ref}}$) | Offered/accepted/committed rate, Kafka lag slope, P95 latency, CPU/RSS/spill, drain time | Fixed B′ stream replay | `3` |
| **E02** Window size (`problem.md` §6.2) | Width (`15m`, `1h`, `24h`) × mode × cache | Processing latency, scan/shuffle/spill bytes, CPU/RSS, output rows | Same pinned corpus | `3` |
| **E03** Scale-out (`problem.md` §6.3) | Independent worker nodes (`1` vs. `2`; `4`/`8` `NOT_RUN`) | Throughput, P95 latency, Speedup $S(N)$, Efficiency $E(N)$, worker-seconds | Same stream workload | `3` |
| **E04** Data volume (supplementary, OD-7) | Genuine corpus span (`1×`/`2×`/`5×`/`10×`) | Wall time, memory/scratch peak, storage amplification | Progressive real spans | `3` |
| **FR** Failure & recovery (`problem.md` §6.4) | Killed component (worker, driver, publisher) | Lost/duplicate rows, checkpoint/offset behavior, recovery time | Active B′ stream (Ch 5 §5.14) | `3` |

*Table 7.1. Experimental design matrix across E01–E04 and FR. Source: `docs/planning/phase6/E01–E04`; `docs/planning/experiment_plan.md`.*

| Metric | Operational Definition |
|---|---|
| Offered / Accepted / Committed rate | Records/s and MB/s pushed by publisher / acknowledged by Kafka (`acks=all`) / committed to Iceberg Gold |
| Kafka lag & lag slope | Unconsumed offset delta per partition; positive sustained slope defines saturation above the knee |
| Keep-up criterion | Accepted and committed rates balance with zero persistent upward lag trend and P95 acknowledgement age `≤ 120 s` |
| Speedup $S(N)$ & Efficiency $E(N)$ | $S(N) = T_1 / T_N$ (or $\text{Throughput}_N / \text{Throughput}_1$); $E(N) = S(N) / N$; total compute cost = worker-seconds $N \cdot T_N$ |

*Table 7.2. Operational metric definitions for performance and scalability evaluation. Source: `docs/planning/experiment_plan.md`.*

| Hypothesis | Provisional Numerical Target *(hypothesis `[H]`, not measured result)* |
|---|---|
| **H1** Correctness | Zero unexplained canonical loss/excess; exact integer/string oracle agreement |
| **H2** Publication latency | P95 ready-to-Gold `≤ 90 s` and ready-to-query `≤ 120 s` at $r_{\text{ref}}$ (matches ADR-008 A19 SLO) |
| **H3** Replay capacity | Sustain `10×` $r_{\text{ref}}$ for `≥ 30 min` after `≥ 5 min` warm-up; P95 ack age `≤ 120 s` |
| **H4** End-to-end freshness | P95 live source-observation freshness `≤ 20 min` (includes GDELT 15-min cadence) |
| **H5** Recovery | Correct catch-up `≤ 300 s` after compute-worker termination at $r_{\text{ref}}$ |
| **H6** Serving latency | P95 standard Grafana dashboard query `≤ 3 s` |
| **H7** Late repair | P95 dirty-window repair `≤ 15 min` at $r_{\text{ref}}$ under injected late-data schedule |

*Table 7.3. Provisional numerical target hypotheses `H1`–`H7` (`[H]`). Source: `docs/planning/experiment_plan.md`.*

## 7.2 Experimental Environment and Workload

All distributed experiments target the GKE cluster `gdelt-trial` (`us-central1-a`, namespace `gdelt-a9`): `2 × e2-standard-4` nodes (`3.92 vCPU`, `13.0 GiB` allocatable each), Spark Standalone with **2 anti-affine workers** (`2 cores`, `3 GiB` executor heap, `8 GiB` container limit, `20 GiB` scratch `emptyDir` each), GCS Bronze and Lake buckets, and PostgreSQL JDBC catalog (Chapter 2, §2.6, Table 2.7). Trial quota caps the cluster at **2 worker nodes**, bounding E03 to `1` vs. `2` independent workers.

## 7.3 End-to-End Latency Protocol and Freshness Objective

Under ADR-008 A19 and `experiment_plan.md` §B′, the project freshness SLO is **source-ready-to-dashboard latency `t8 − t0` P95 `≤ 120 s`**, measured separately for `15m`, `1h`, and `24h` over `≥ 96` consecutive live slots (`≥ 300` samples for P99). **This SLO is currently not demonstrated `[NM]`** (the earlier 102 s engineering budget was withdrawn).

```mermaid
sequenceDiagram
    participant GDELT as "GDELT Portal"
    participant ING as "Ingest Service"
    participant GCS as "GCS Bronze"
    participant K as "Kafka + Ledger"
    participant SP as "Spark Streaming"
    participant ICE as "Iceberg GCS"
    participant CH as "ClickHouse"
    participant GR as "Grafana"

    GDELT->>ING: t0: last required file in lastupdate*.txt → t1: detected
    ING->>GCS: t2: Bronze object committed (create-only)
    ING->>K: t3: Kafka ack + PUBLISHED marker
    K->>SP: t4: Spark foreachBatch start (batchId)
    SP->>ICE: t5: Silver commit → t6: Gold commit
    SP->>CH: t7: ClickHouse release row inserted
    CH->>GR: t8: First Grafana query returns complete endpoint
```

*Fig. 7.1. End-to-end latency timestamps `t0`–`t8` across the live streaming pipeline (`t8 − t0` defines the A19 freshness SLO). Source: `docs/planning/experiment_plan.md` §B′.*

| Window Width | `t1 − t0` (Detect) | `t3 − t2` (Kafka) | `t6 − t4` (Spark S+G) | `t8 − t0` P50 | `t8 − t0` P95 (SLO `≤ 120 s`) | `t8 − t0` P99 |
|---|---|---|---|---|---|---|
| `15 min` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` |
| `1 h` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` |
| `24 h` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` |

*Table 7.4. End-to-end latency breakdown `t0`–`t8` per window width on GKE (pending live B′ execution). Source: `docs/planning/experiment_plan.md` §B′.*

## 7.4 Input Throughput Experiment (E01)

Each E01 rate tier follows a five-phase execution clock to separate steady-state throughput from startup JIT/cache warm-up and tail drain:

```mermaid
flowchart LR
    P1["1. Warm-up<br/>(≥ 5 min, excluded)"]
    P2["2. Measured Load<br/>(≥ 30 min at target rate)"]
    P3["3. Stop Producer<br/>(pin final offset)"]
    P4["4. Drain<br/>(measure catch-up time)"]
    P5["5. Verification<br/>(oracle parity & accounting)"]
    P1 --> P2 --> P3 --> P4 --> P5
```

*Fig. 7.2. Five-phase experiment clock for input throughput (E01). Source: `docs/planning/phase6/E01-input-throughput.md`.*

| Offered Rate Tier | Achieved / Ack / Committed Rate (`rec/s`) | Kafka Lag Slope | P95 `t8 − t3` | Peak CPU / RSS / Scratch | Drain Time | Limiting Stage |
|---|---|---|---|---|---|---|
| `1×` $r_{\text{ref}}$ | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` |
| `2×` $r_{\text{ref}}$ | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` |
| `5×` $r_{\text{ref}}$ | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` |
| `10×` $r_{\text{ref}}$ | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` |

*Table 7.5. Input throughput (E01) results by offered replay rate on GKE (pending). Source: `docs/planning/phase6/E01-input-throughput.md`.*

> **Fig. 7.3 `[TBD]` (Chart placeholder):** *Offered vs. committed throughput and Kafka lag over time across rate tiers, identifying the saturation knee. To be plotted after E01 executes on GKE.*

## 7.5 Window Size Experiment (E02)

E02 isolates the compute, memory, shuffle, and materialization cost of `15m`, `1h`, and `24h` windows on the same pinned input. **Design conflict disclosed (`E02-window-size.md`):** the current production pipeline has no CLI/configuration option to isolate a single window width; consequently, independent-width cells are marked **`NOT_READY`** until width isolation is added.

| Width × Mode × Cache | Wall Time (P50 / P95) | Peak CPU / RSS | Shuffle / Spill | Output Rows | Status |
|---|---|---|---|---|---|
| `15m` isolated | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` | `NOT_READY` (no width-isolation flag) |
| `1h` isolated | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` | `NOT_READY` (no width-isolation flag) |
| `24h` isolated | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` | `NOT_READY` (no width-isolation flag) |
| Combined (`15m + 1h + 24h`) | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` |

*Table 7.6. Window-size cost attribution (E02) on GKE (pending). Source: `docs/planning/phase6/E02-window-size.md`.*

## 7.6 Distributed Scale-Out Experiment (E03)

To satisfy `problem.md` §6.3, E03 scales across **genuinely independent GKE worker nodes** (anti-affine pods on separate `e2-standard-4` VMs). Scaling is evaluated using Speedup $S(N) = \frac{T_1}{T_N}$, Parallel Efficiency $E(N) = \frac{S(N)}{N}$, and total **worker-seconds** $N \cdot T_N$. Under **Amdahl's Law**, $S(N) \le \frac{1}{f_s + (1 - f_s)/N}$, where the serial fraction $f_s$ in this pipeline includes single-driver Iceberg CAS catalog commits (`p95 = 1.03 s` `[M]`), PostgreSQL ledger transactions, and Spark driver coordination, while inter-node shuffle over the network adds distributed overhead that further pulls $E(N)$ below `1.0`. Because GKE trial quota limits the cluster to 2 nodes, `4` and `8` workers are recorded as **`NOT_RUN`** rather than extrapolated.

| Independent Workers ($N$) | Total Executor Cores | Throughput (`rec/s`) | Wall Time $T_N$ (P50 / P95) | Speedup $S(N)$ | Efficiency $E(N)$ | Worker-Seconds ($N \cdot T_N$) | Status |
|---:|---:|---|---|---|---|---|---|
| `1` (1 VM) | `2` | `[TBD]` | `[TBD]` | `1.00×` | `100%` | `[TBD]` | `[TBD]` |
| `2` (2 VMs, anti-affine) | `4` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` |
| `4` | `8` | — | — | — | — | — | `NOT_RUN` (GKE 2-node trial quota) |
| `8` | `16` | — | — | — | — | — | `NOT_RUN` (GKE 2-node trial quota) |

*Table 7.7. Distributed scale-out (E03) across independent GKE nodes (pending). Source: `docs/planning/phase6/E03-scale-out.md`; `problem.md` §6.3.*

> **Fig. 7.4 `[TBD]` (Chart placeholder):** *Speedup $S(N)$ and parallel efficiency $E(N)$ vs. independent worker count $N$, plotted against ideal linear scaling and Amdahl's bound. To be plotted after E03 executes on GKE.*

## 7.7 Data Volume Experiment (E04, Supplementary)

| Genuine Volume Tier | Compressed / Uncompressed Input | Wall Time | Peak Memory / Scratch | Storage Amplification | Status |
|---|---|---|---|---|---|
| `1×` (baseline real span) | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` |
| `2×` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` |
| `5×` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` |
| `10×` (toward `20–100 GB`) | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` | `[TBD]` (or `NOT_RUN` if quota-bound) |

*Table 7.8. Supplementary genuine data-volume scaling (E04) on GKE (pending). Source: `docs/planning/phase6/E04-data-volume.md`.*

## 7.8 Pre-Experiment Measurements

The measurements below are real profiling and bootstrap runs dated `2026-12-12` and `2026-12-13`. **They do not substitute for E01–E04**, because they evaluate batch/replay paths rather than the live Kafka streaming path on GKE, but they quantify the system's concrete bottlenecks.

| Run (2026-12-12) | Environment | Workload | Measured Result / Estimate | Type |
|---|---|---|---|---|
| 96-slot GKE Silver build (`X3`) | GKE, `4` executor cores (legacy per-batch canonical rebuild) | `96` slots | `1,970.5 s`; shuffle **`82.87 GB`**; disk spill **`39.29 GB`**; **`5` worker evictions** (`8 Gi` scratch); bench executor OOM | `[M]` (GKE) |
| Silver bulk prototype | Laptop `local[4]` | `8` slots (`119.8 MB` comp.) | `16.8 s` median (`2.75 MB/s/core` comp.); shuffle **`7.4 MB` vs. `2,231 MB`** old (`4.6×` faster, identical output) | `[M]` (local) |
| Replay Silver | Laptop `local[4]` | `32` real slots (`407 MB`) | `89.0 s`, `296,609` rows | `[M]` (local) |
| Replay Gold (`r4`, gap cells, `full`) | Laptop `local[4]` | `32` endpoints | `171.6 s` / `168.8 s` (`−25.7%` vs. `230.9 s` baseline); RSS peak `≈ 4.6 GiB` | `[M]` (local) |
| 20 GB through bulk Silver on `4` cores | Extrapolated | `20 GB` compressed | `≈ 46 min` | `[E]` |
| Silver throughput for `20 / 50 / 100 GB` in `120 s` | Extrapolated | `20 / 50 / 100 GB` | `≈ 140 / 350 / 700 vCPU` | `[E]` |

*Table 7.9. Pre-experiment profiling dated 2026-12-12. Source: `docs/report/project_report.md` §8.2; `docs/verification/bulk_silver_assessment.md` §6 (2026-12-12).*

| Gold Persistence Mode (ADR-009 O1, Local `r4`, 32 Endpoints) | Run 1 [M] | Run 2 [M] | Speedup [D] | Oracle Parity |
|---|---:|---:|---:|---|
| `full` persistence (baseline) | `171.6 s` | `168.8 s` | — | Reference |
| `lean` persistence (ADR-009 O1) | `128.9 s` | `128.0 s` | **`−24.3%` to `−24.9%`** | Exact (`0 / 0` differences) |

*Table 7.10. Local before/after measurement of ADR-009 O1 (`lean` Gold persistence, experimental replay path). Source: ADR-009; `docs/report/project_report.md` §8.2 (2026-12-12).*

| Cloud Bootstrap Run (2-Day, 192 Slots, GKE) | Date | Stage Timings [M] (GKE) | Peak Resources [M] (GKE) | Outcome |
|---|---|---|---|---|
| **Attempt 1** (`8 Gi` scratch) | 2026-12-12 | Stopped in Silver (`~38 min`) | `6` evictions; `/work` peak `13.49 GB` | Failed (eviction); `0` commits |
| **Attempt 2** (`20 Gi` scratch) | 2026-12-12 | Stopped in Silver | `1` eviction (`worker-1` `/work` peak `20.53 GB`; `worker-0` `14.83 GB`) | Failed (eviction); `0` commits |
| **Attempt e** (full cadence, `lean`) | 2026-12-13 | Silver `1,172 s` · Gold **`4,600 s`** (`123.8 M` windows) · Validation **OOM ×2** | `0` evictions; scratch peak `8.5 / 20 GiB` | Failed in oracle validation |
| **Attempt f** (natural cadence, `lean`) | 2026-12-13 | Prepare `104 s` · Silver `1,206 s` · Gold **`1,351 s`** (`7.2 M` windows) · Validation **`3,615 s`** · Total **`6,305 s`** | `0` evictions, `0` OOMs; scratch peak **`5.5 / 20 GiB`**; worker anon `≤ 4.3 GiB`, cgroup `≤ 7.8 GiB` | **COMPLETE**; watermark oracle `0 / 0` |

*Table 7.11. Cloud bootstrap resource and timing progression across attempts 1–2 and e–f on GKE. Source: `docs/report/project_report.md` §8.3, §10 (2026-12-12); `docs/verification/m6_bootstrap_qualification.md` §13–14 (2026-12-13).*

| Optimization Scope | Metric | Before [M] | After [M] | Change [D] |
|---|---|---:|---:|---:|
| **ADR-010 Thin Silver** (local, 8 real slots, `n = 1`) | Bulk `Silver.apply` wall time / Task CPU | `79.5 s` / `96.0 s` | `44.5 s` / `32.2 s` | `−44.0%` / `−66.5%` |
| — same | Bulk shuffle written / Peak JVM heap | `3,031.6 MB` / `2,831.7 MB` | `303.0 MB` / `1,638.4 MB` | **`−90.0%`** / `−42.1%` |
| — same | Incremental 1-slot batch wall / shuffle | `42.95 s` / `959.4 MB` | `19.59 s` / `67.5 MB` | `−54.4%` / **`−93.0%`** |
| **ADR-010 Local M6 Bootstrap** (real 8-slot P11, `n = 1`) | End-to-end runtime (all 6 Gold digests identical) | `231.1 s` | `208.0 s` | `−10.0%` |
| **Cloud Attempt e → f** (2-day GKE, **confounded**) | Gold core runtime / Window rows / Scratch peak | `4,600 s` / `123.8 M` / `8.5 GiB` | `1,351 s` / `7.2 M` / `5.5 GiB` | `−70.6%` / `−94.2%` / `−35.3%` *(multi-change)* |

*Table 7.12. Measured local effects of ADR-010 (`n = 1`, 2026-12-13) and the confounded cloud attempt e → f comparison. Source: `docs/verification/silver_thin_index.md` §5, §5b (2026-12-13); `docs/verification/m6_bootstrap_qualification.md` §13–14 (2026-12-13).*

## 7.9 Evidence-Based Bottleneck Analysis

Applying the **Observe → Hypothesize → Intervene → Verify** discipline to the pre-experiment measurements exposes four distinct bottlenecks—every one rooted in redundant work rather than intrinsic Spark limitations:

1. **Silver Shuffle & Scratch Evictions:**
   - *Observe:* The 96-slot GKE Silver build shuffled `82.87 GB` and spilled `39.29 GB` (`5` evictions); cloud bootstrap attempts 1–2 hit `8 Gi` (`6` evictions) and `20 Gi` (`20.53 GB` `/work` peak) scratch evictions `[M]`.
   - *Hypothesize:* Shuffling full 35-column GKG rows during `groupBy(row_id)`, `dropDuplicates`, and full-table canonical recomputation created `≈ 60×` shuffle amplification `[H]`.
   - *Intervene:* Prototype narrow-key bulk canonicalization (`bulk_silver_assessment.md`) and adopt the 10-column thin observation index (ADR-010) plus selective GKG field retention (ADR-011).
   - *Verify:* Locally, bulk shuffle fell from `2,231 MB → 7.4 MB` (`−99.7%` `[D]`, prototype) and from `3,031.6 MB → 303.0 MB` (`−90.0%` `[D]`, production thin-Silver path) with `0` row differences `[M]`. Cloud verification of ADR-010/011 remains pending.
2. **Executor Heap OOM from Oversized Reader Partitions:**
   - *Observe:* Cloud attempt d threw `OutOfMemoryError: Java heap space` in `Silver._verify_repeats` while scratch stayed low (`2.9 / 20 GiB`) `[M]`.
   - *Hypothesize:* `Silver.ingest(partitions=16)` packed `1,152` archives into 16 unshuffled `~170 MB` partitions; evicting `MEMORY_AND_DISK` cache unrolled `0.4–1.7 GB` partitions back onto a `3 GiB` heap `[H]`.
   - *Intervene:* Bin-pack reader tasks to `≤ 16 MiB` compressed (`reader_groups`) and switch Silver caches to `DISK_ONLY` (`m6_bootstrap_qualification.md` §12).
   - *Verify:* Local reproduction cut unroll events from `55–60 → 0` and heap peak by `570–600 MiB` with identical Silver digests `[M]`; cloud attempts e and f completed Silver with `0` OOMs `[M]`.
3. **Redundant Gold Persistence Overhead:**
   - *Observe:* Local replay Gold (`full` protocol) took `168.8–171.6 s` for 32 endpoints `[M]`.
   - *Hypothesize:* Persisting intermediate/redundant columns dominated write time `[H]`.
   - *Intervene:* Adopt `lean` Gold persistence (ADR-009 O1).
   - *Verify:* Runtime dropped to `128.0–128.9 s` (`≈ −24.5%` `[D]`) with exact oracle parity `[M]` (local).
4. **Full-Cadence 24 h Output Explosion & Oracle OOM:**
   - *Observe:* Attempt e produced `123.8 M` window rows in `4,600 s` and hit executor heap OOM twice during oracle reconciliation (`evidence` Parquet row group, then memory-first `localCheckpoint`) `[M]`.
   - *Hypothesize:* Emitting 24 h windows at every 15-minute endpoint during bootstrap and caching oracle intermediates in JVM heap overwhelmed the `3 GiB` executor `[H]`.
   - *Intervene:* Deploy **multiple changes together** in attempt f: natural bootstrap cadence (ADR-012), `16 MiB` `evidence` Parquet row groups, `DISK_ONLY` oracle checkpoints, and exploded-row drill-down comparison.
   - *Verify:* Window rows dropped `123.8 M → 7.2 M`, Gold fell `4,600 s → 1,351 s`, scratch peak fell `8.5 → 5.5 GiB`, and validation completed cleanly (`0 / 0` oracle differences) `[M]`. **Attribution caveat:** because attempt e → f combined ADR-012, oracle memory safeguards, row-group sizing, and a new image in one step, attributing the runtime or memory gain to any single ADR remains a hypothesis `[H]`.

Finally, the 4-executor-core GKE cluster cannot meet the `20–100 GB` in `120 s` replay objective on any measured basis (`≈ 140 / 350 / 700 vCPU` required for Silver alone `[E]`, Table 7.9); meeting that objective would require horizontal cluster expansion beyond the trial quota.
