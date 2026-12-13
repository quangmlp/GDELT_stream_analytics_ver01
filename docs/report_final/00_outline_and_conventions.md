# IT4931 Final Report — Detailed Outline and Presentation Conventions

> **Status:** OUTLINE, revision 2 (2026-12-13), awaiting owner review. No chapter text is final.
> **Project:** Global News Event Stream Analytics with GDELT.
> **Scope of this file:** the 8-chapter structure and its mapping to the `problem.md` §9 weights; reporting
> conventions; the internal-identifier glossary; the inventory of figures and tables with evidence status; open
> decisions; and the reconciliation notes for rewriting Chapters 1–2.
> **Revision 2 changes:** translated into English; replaced the earlier chapter scheme with the single 8-chapter
> structure that matches `01_problem_and_architecture.md`; reduced the glossary to identifier → standard-term mappings;
> renumbered the inventory; checked the evidence status against the verification records dated 2026-12-13 (§4, §5).

---

## 0. Source authority and citation rules

| Priority | Source | Role in the report |
|---|---|---|
| 1 | `problem.md` | Coursework scope, minimum requirements and evaluation criteria (§9). Determines the chapter structure |
| 2 | ADR-001 … ADR-012 (`docs/architecture/adr/`) | Technical decisions. Where ADRs conflict, the later ADR governs **only** through an explicit *supersedes*/*amends* relation recorded in the ADR index |
| 3 | `docs/report/project_report.md` (interim draft, 2026-12-12; "the interim report" below) | Main source of measured results (evidence dated ≥ 2026-12-12) and of the qualification ladder. It does **not** cover ADR-010/011/012 or any evidence dated 2026-12-13 |
| 4 | `docs/project/business_problem.md` | Metric definitions A01–A07, baseline and burst specification, worked fixtures |
| 5 | `docs/planning/experiment_plan.md`, `docs/planning/phase6/E01–E04` | Experiment design, B′ latency protocol, result templates (`[TBD]`) |
| 6 | `GOALS.md` | Project objectives and definition of done (§2, §4). **Do not** cite §3 ("not yet implemented") or §5 ("Current boundary … local"): both are stale (interim report, Appendix C) |
| — | `docs/verification/*.md` | Primary evidence records that the interim report links to. Records dated 2026-12-12 that the interim report already cites are admissible as [M]. Records dated **2026-12-13** are marked ⚑ until **OD-1** is decided (§5) |
| — | `docs/README.md` (status table) | **Never cite its status rows** (stale) |

**ADR-008 status sentence.** ADR-008 is the authority for the architectural *decisions*: the A1–A20 decision register,
deployment principles, rejected alternatives, consequences and open gates. Its sentence "Implementation has not
started" (2026-12-11) is **not** current status. Milestones M1, X1 and M6 and the M3/M4 slice were committed later
(`16b4ae4`, `1c60b65`, `5aa3df3`, `6265935`; interim report §7 and Appendix C). Implementation and qualification
status follow the interim report, the ADR index and the verification records.

**Rules for ADR-010, ADR-011 and ADR-012 (all accepted 2026-12-13).**
- ADR index status for all three: **Accepted; implemented, not qualified.** ADR-010 and ADR-011 are implemented on
  branch `silver-thin-index`. Repository history was not inspected for this outline, so the commit state is not
  asserted.
- Their evidence is local and dated 2026-12-13: `docs/verification/silver_thin_index.md` (thin index and GKG
  retention; n = 1 benchmarks) and `docs/verification/m6_bootstrap_qualification.md` §13–14 (cloud attempts e and f,
  natural cadence). It may be cited only as ⚑ until OD-1 is decided.
- ADR-012's context figures ("123.8 M window rows", "executor heap OOM on GKE, attempt e") can be traced to
  `m6_bootstrap_qualification.md` §13. They are no longer unsourced, but they remain ⚑.

---

## 1. Presentation conventions

### 1.1 Value-type labels (mandatory for every number)

| Label | Meaning | Valid example |
|---|---|---|
| **[M]** | Directly measured; evidence path cited | Iceberg commit p95 = 1.03 s [M] |
| **[D]** | Derived from measurements by a stated calculation | 14.21 MB/slot = 2,728,659,131 B / 192 slots [D] |
| **[E]** | Estimate; assumptions stated | 20 GB ≈ 14.7 days of GDELT data [E] |
| **[H]** | Hypothesis, not yet tested | Shuffle/spill exceeds 8 Gi scratch per worker [H] |
| **[NM]** | Not measured | Uncompressed volume of the two-day set [NM] |
| **[TBD]** | Result cell intentionally empty, pending the experiment steps (see OD-4) | — |

A qualifier in parentheses records scope where it matters: [M] (local), [M] (GKE), [M] (n = 1).

### 1.2 Qualification ladder (for components)

Designed → Implemented → Tested → Locally qualified → Cloud qualified → Representative (20–100 GB) → Not verified.
The definitions are those of the interim report's *Evidence-status legend*, unchanged. A component is not promoted
up the ladder on the strength of a happy-path run (`problem.md` §11.5).

### 1.3 Evidence cut-off

- Main results use **only evidence dated 2026-12-12 or later** (interim-report rule, confirmed by the owner's
  instruction of 2026-12-13).
- Older evidence (legacy frozen-epoch attempts 8/9, the R03 audit of 2026-12-08/09, P10/P11 profiling) may be used
  only as **context or design motivation**. It is labeled inline as "(context, pre-2026-12-12)".
- Evidence dated 2026-12-13 satisfies the cut-off but is not yet in the interim report. It is marked ⚑ (OD-1).

### 1.4 Language and style

- Academic English, American spelling (consistent with the repository: *normalization*, *behavior*).
- Use the standard technical terms throughout: watermark, idempotent, snapshot, shuffle, spill, checkpoint, offset,
  micro-batch, exactly-once, at-least-once, merge-on-read, commit, receipt, oracle.
- **Chapter and section headings contain no internal identifiers.** An identifier may follow a term in parentheses
  where traceability needs it, for example "historical bootstrap (M6)". After that, use the standard term from §2.
- Number format: decimal point and comma thousands separator (1,970.5 s; 2,728,659,131 B). Vietnamese-formatted
  numbers in earlier drafts (2,73 GB; 1.152 files) must be converted.
- Units: SI decimal for data volumes (MB, GB) where the source uses them; binary units (MiB, GiB, Gi) only where the
  source or the Kubernetes configuration uses them.

### 1.5 Time and window notation

- All timestamps are UTC.
- Windows are half-open: **`[T − W, T)`**, with endpoint *T* and width *W* ∈ {15 min, 1 h, 24 h}, sliding every
  15 min. This notation follows `business_problem.md` (higher authority) and is already used in
  `01_problem_and_architecture.md`.
- ADR-008, ADR-012 and `window_computation.md` write the same quantity as `(E, w)`. That form appears only when quoting
  identifiers, for example the "(E, w) endpoint" of an output manifest.
- A baseline reference end is written `T − k·24h`, with k = 1…28.

### 1.6 Numbering and captions

- Figures and tables are numbered by chapter (Fig. 3.1, Table 4.2) in order of first appearance.
- Every caption ends with a "Source:" line that names the authority (§0) and, for [M]/[D] values, the evidence path.
- Mermaid diagrams use the types listed in §4. Check that `timeline`, `gantt` and `xychart-beta` render in the final
  typesetting toolchain. If they do not, use a `flowchart` fallback.

### 1.7 Status badges (used in §4)

| Badge | Meaning |
|---|---|
| ✅ | Contains real evidence dated ≥ 2026-12-12 ([M]/[D]) |
| 🟡 | Partial: context only, pre-2026-12-12 figures, local-only or n = 1 evidence, or estimates/hypotheses |
| ⬜ | Qualitative; contains no measured values |
| 🔲 | `[TBD]` template, pending the experiment steps |
| ⚑ | (Modifier) Depends on 2026-12-13 verification evidence not yet in the interim report; final status follows OD-1 |

---

## 2. Internal identifiers → standard report terms

Rule: the report text uses the standard term. The internal identifier appears only in parentheses, captions or
appendices where traceability needs it. Disambiguation notes are mandatory wherever an identifier collides with
another one (§2.5).

### 2.1 Architecture, milestones and modules

| Internal identifier | Standard term in the report | Note |
|---|---|---|
| Candidate A / "Spark hybrid" | Hybrid Spark batch + Structured Streaming architecture | ADR-001 |
| B′ | **Continuous slot-incremental Spark architecture** | ADR-008; the accepted target architecture |
| Frozen epoch; attempts 8, 9 | Legacy frozen-epoch processing path; legacy deployment attempts | ADR-003; context only |
| Slot | 15-minute source slot (GDELT publication unit) | 6 files per slot |
| M1 … M7 (single digit) | B′ migration milestones (`development_roadmap.md`): M1 analytical core · M2 storage qualification · M3 ingest and completion markers · M4 continuous Silver · M5 `m05-v3` serving · M6 historical bootstrap and handoff · M7 qualification and cutover | Not modules; see M0x |
| M3/M4 | **Incremental streaming path** (Kafka → long-running Structured Streaming) | Milestone slice, commit `6265935` |
| M6 | **Historical bootstrap** | Milestone; not module M06 |
| M01 … M10 (two digits) | Module responsibilities (`component_responsibilities.md`): M01 source discovery/download · M02 contracts/normalization · M03 broker publication · M04 Silver storage · M05 Gold analytics · M06 incremental processing · M07 serving publication · M08 dashboard · M09 observability/experiments · M10 deployment | Use the full module name in text |
| X1 … X7 | B′ design-review qualification gates (`b_prime_design_review.md`) | X1 = Iceberg on GCS with Workload Identity (commit p95 ≤ 2 s) |
| X1 | **Iceberg-on-GCS storage qualification** | Commit `1c60b65` |
| X3 | Two meanings; see §2.5 | |
| A1–A20 | ADR-008 decision register ("ADR-008 decision A12") | Always prefix "ADR-008" |
| A1–A6 (Stage A) | Stage A deployment tasks (e.g., A1 image qualification) | History appendix only |
| Stage A/B/C; C1, C3, C4 | Cloud deployment and hardening stages | History appendix only |
| O1–O4 (ADR-009) | ADR-009 optimization options; O1 = lean Gold persistence | Always prefix "ADR-009" |
| D1–D3 (ADR-004) | ADR-004 decisions: D1 source-row accounting · D2 GKG identity · D3 verification capabilities | Always prefix "ADR-004" |

### 2.2 Data, identity and policies

| Internal identifier | Standard term in the report |
|---|---|
| Bronze / Silver / Gold | Medallion layers: immutable raw / validated canonical / analytical |
| main / translingual | English-language feed / machine-translated feed |
| `file_version_id`; SRI `(file_version_id, row_number)` | Source-file version identity; source-row identity |
| `row_id` | Occurrence identity |
| `business_key` | Canonical business key |
| `payload_hash` | Payload fingerprint (index only; never proof of equality, ADR-010) |
| ACCEPTED / TYPED_REJECT / PARSER_REJECT | Accepted row / type-validation reject / parser reject |
| quarantine | Quarantine table |
| VALID / DISPUTED | Valid / disputed (same key, different payload) |
| `RECORD_ID_REUSED` | GKG record-ID reuse flag |
| m04-v1 / m04-v2; `gkg-v2` | Silver identity policy v1/v2; GKG key `(GKGRECORDID, collection, DocumentIdentifier)` |
| m05-v1 | Original Gold policy (global quality rule) |
| m05-v2 | **Window-scoped quality policy** (ADR-007) |
| m05-v3 | **Sparse output contract** (sparse baselines/bursts, per-endpoint revisions; ADR-008 A10) |
| thin observation index (ADR-010) | Thin Silver observation index; Bronze is the payload evidence |
| `GKG_RETAINED` (ADR-011) | Retained canonical GKG field set (14 of 27 positions) |
| natural / full cadence (ADR-012) | Natural / full output cadence |
| lean / full persistence (ADR-009 O1) | Lean / full Gold persistence mode |

### 2.3 Computation and analytics

| Internal identifier | Standard term in the report |
|---|---|
| A01 … A07 | Metric IDs of the analytical specification, kept as-is: A01 event activity by country and time … A07 burst ranking |
| endpoint `E`, width `w` | Window endpoint *T*, window width *W* (§1.5) |
| quarter cell; `cells_distinct`, `cells_event_counts`, `cells_event_coords` | Quarter-hour cells (per-quarter membership and count tables) |
| `occ`, `evidence` | Occurrence table; document-evidence (drill-down) table |
| gap algorithm | Gap algorithm for exact distinct counting over sliding windows |
| endpoint assembler | Endpoint assembler |
| 28-day baseline, support ≥ 7 | 28-day same-time-of-day historical baseline; minimum support of 7 valid windows |
| RANKED / INSUFFICIENT_HISTORY / INCOMPLETE_OR_DEGRADED | Ranked / insufficient history / incomplete or degraded |
| generation, revision, release | Gold generation; per-endpoint revision; serving release |
| densifier | Densifier (sparse → dense conversion for equivalence checks) |

### 2.4 Correctness, operations and experiments

| Internal identifier | Standard term in the report |
|---|---|
| Slot ledger: MISSING → ACQUIRED → PUBLISHED → CONSUMED; HISTORICAL_COMMITTED | Slot ledger and slot state machine |
| completion marker; publisher digest | Publication completion marker; publisher digest |
| Operation PENDING / RUNNING / UNRESOLVED / FAILED / COMPLETE | Write-operation state machine |
| `canonical` owner | Single canonical writer (write ownership) |
| receipt; `logical_digest` | Commit receipt; logical content digest |
| reconciliation (UNRESOLVED) | Reconciliation of operations with uncertain outcome |
| reference oracle; V1–V7 (ADR-004 D3) | Reference oracle; verification capabilities V1–V7 |
| R03 | Audit finding: archive/transport discrepancy in parser-rejected rows; also the audit's archive set |
| R1–R5 (M1 checks) | M1 acceptance checks: R1 `m05-v2` replay on real P11 data · R2 gap-algorithm property tests · R3 sparse-output tests · R5 per-endpoint comparison at 32 endpoints (incomplete) |
| r4, r7 | Replay profiling runs (laptop) |
| E01 / E02 / E03 / E04 | Experiments: input throughput / window size / scale-out / data volume (`phase6/`) |
| Legacy "Experiment 4" (`experiment_plan.md`) | **Failure-and-recovery experiment (FR)**, mandatory under `problem.md` §6.4 |
| H1–H7 | Provisional numerical target hypotheses H1–H7 (`experiment_plan.md`) |
| t0 … t8 | Latency timestamps along the pipeline |
| A19 SLO (p95 ≤ 120 s) | Source-ready-to-dashboard latency SLO |
| M6 cloud attempts 1–2; c, d, e, f, g | Cloud bootstrap runs (interim report §10; `m6_bootstrap_qualification.md` §12–14) |

### 2.5 Disambiguation register (identifier collisions)

| Collision | Resolution in the report |
|---|---|
| **M06** (module: incremental processing; legacy docs also say "M06 reference oracle" for `processing.batch.reference`) vs **M6** (milestone: historical bootstrap) | Never write either bare. Use "incremental processing module", "reference oracle" or "historical bootstrap" |
| **M01/M03/M04** (modules) vs **M1/M3/M4** (milestones) | As above: two digits = module, one digit = milestone. Text uses names only |
| **M09** (code, commits, dashboards: telemetry, `gdelt_ops`) vs **M09** (`development_roadmap.md`: Phase 6 experiments) | Write "telemetry" or "experiment programme" explicitly (conflict noted in `docs/operations/telemetry.md`) |
| **X3** = (a) the gap-cell correctness gate with exhaustive oracle tests (`x3_local_qualification.md`, local) and (b) the design-review performance gate (1-day replay, per-width timings), under which the **real 96-slot Silver build on GKE** was run | Always state which: "gap-algorithm oracle tests" or "96-slot GKE Silver build" |
| **A01–A07** (metrics) vs **A1–A20** (ADR-008 decisions) vs **A1–A6** (Stage A tasks) | Metrics keep the two-digit form. Decisions always carry the "ADR-008" prefix. Stage A tasks appear in the appendix only |
| **R03** (audit) vs **R3** (M1 check); **R5** (M1 check) vs **R5** (M6 per-end oracle job in attempt f) | Name the check. Whether the two R5s are the same procedure is open (OD-5) |
| Legacy **Experiment 4** (failure/recovery) vs **E04** (data volume) | Use "FR experiment" and "data-volume experiment (E04)". Also stated in `E04-data-volume.md` |
| **O1** (ADR-009 lean persistence) vs **O1** (`experiment_plan.md` Exp. 2A incremental-cell optimization) | Always prefix the source |
| **H1–H7** (target hypotheses) vs the **[H]** value label | Write "target hypothesis H2"; the bracketed [H] is reserved for the label |
| **D1–D3** (ADR-004) vs the **[D]** value label vs **OD-n** (open decisions in this file) | Always prefix "ADR-004"; open decisions use "OD-" |
| M6 cloud **attempts 1–2** (interim report) vs **attempts c–g** (verification record) | Cite both labels when referring to the 2026-12-12 runs, until their correspondence is confirmed (OD-5) |

---

## 3. Report structure: 8 chapters mapped to `problem.md` §9

**Principle.** One consistent 8-chapter structure is used throughout. Chapters 1–2 follow
`01_problem_and_architecture.md`. Each §9 criterion is assigned to exactly one place in the report, so a grader can
find every criterion. The architecture criterion is split between the requirement framing (Ch 1) and the design
(Ch 2). The two correctness criteria share Ch 5, in two separately headed parts. Front matter, conclusion and
appendices sit outside the weighting.

### 3.1 Chapter-to-criterion weights

| Ch | Title | Primary §9 criterion | Weight | Supporting criteria |
|---|---|---|---:|---|
| 1 | Problem, SLO Requirements & GDELT Dataset Characteristics | Architecture and streaming design (requirement and SLO framing) | 5% | Ingestion (dataset volume, provenance needs); Throughput (workload sizing) |
| 2 | System Architecture & Design Rationale | Architecture and streaming design (design and alternatives) | 10% | Storage; Correctness (design-level guarantees) |
| 3 | Ingestion Pipeline & Provenance | Ingestion pipeline | 15% | Correctness (source-row accounting) |
| 4 | Layered Storage & Data Model | Storage and data model | 10% | Correctness (identity, commit receipts) |
| 5 | Streaming Semantics, Correctness & Recovery | Part A: Streaming processing correctness (20%) · Part B: Fault tolerance and recovery analysis (10%) | 30% | — |
| 6 | Windowed Analytics & Burst Detection | Analytics | 10% | Correctness (oracle agreement) |
| 7 | Performance, Scalability & Bottleneck Experiments | Throughput and scalability experiments | 15% | Storage (amplification, E04) |
| 8 | Serving, Dashboard, Discussion & Conclusion | Dashboard, report, and presentation | 5% | All (rubric evidence matrix) |
| | **Total** | | **100%** | |

**Cross-check by criterion (column sums):** Architecture 15% = Ch 1 (5%) + Ch 2 (10%) · Ingestion 15% = Ch 3 ·
Storage 10% = Ch 4 · Correctness 20% = Ch 5 Part A · Fault tolerance 10% = Ch 5 Part B · Analytics 10% = Ch 6 ·
Throughput/scalability 15% = Ch 7 · Dashboard/report/presentation 5% = Ch 8. The 5% report-quality component also
applies to the whole document.

**Length guidance.** Chapter length should roughly follow the weight; Ch 5 is the longest. Three criteria, worth 45%
in total (correctness 20%, throughput 15%, fault tolerance 10%), depend on evidence from the **incremental path on
GKE**, which has not yet run. This gap must stay visible (Ch 2 §2.3, Ch 8 §8.5).

### 3.2 Front matter (unnumbered)

- Cover page, declaration, table of contents, lists of figures and tables (template: OD-6).
- **Abstract** (≤ 1 page): research question, architecture, and what has and has not been demonstrated, stated in
  terms of the qualification ladder.
- **How to read this report:** §1 of this file (value labels, qualification ladder, evidence cut-off, notation).

### Chapter 1. Problem, SLO Requirements & GDELT Dataset Characteristics — 5%

Section numbers match `01_problem_and_architecture.md`.

1.1 Context and business question: separating genuine attention shifts from normal publication-volume noise; the
central question "Which topics increased most strongly in the latest window relative to historical behavior?"
(`problem.md` §1, §5; `business_problem.md`); interpretive limits (attention ≠ severity; no ground-truth labels).
1.2 Requirements framework, stated before technology choices (`problem.md` §4 reference architecture is not
mandatory):
- 1.2.1 Axis 1, freshness: the source-ready-to-dashboard SLO, p95 ≤ 120 s (ADR-008 A19), **not demonstrated** [NM];
  t0–t8 boundaries; acceptance thresholds (≥ 96 live slots; ≥ 300 samples for p99).
- 1.2.2 Axis 2, historical baseline: 28-day same-time baseline; support ≥ 7; ≈ 29 days of input for a full 24 h
  baseline; no future leakage.
- 1.2.3 Axis 3, query and computation pattern: sliding `[T − W, T)` windows; non-additive distinct counts;
  per-endpoint output volume.
- 1.2.4 Axis 4, recovery and reprocessing: immutable Bronze, replay, the `problem.md` §6.4 experiment, no
  exactly-once claim from checkpointing alone, no silent watermark drops.
- 1.2.5 Overarching constraint: accuracy first; performance comes only from removing redundant work (ADR-009). The
  20–100 GB replay objective is a project objective, not an SLA.
1.3 GDELT 2.0 dataset characteristics:
- 1.3.1 Source structure: three datasets × two feeds; identities; observation time; rejection and record-ID-reuse
  characteristics (context, pre-2026-12-12 audit).
- 1.3.2 Measured volume of the two-day cloud set (1,152 files, 2,728,659,131 B [M]; 14.21 MB/slot [D]; GKG byte share,
  see OD-3); uncompressed volume [NM]; acquisition rate [M]/[D].
- 1.3.3 Why GKG dominates cost: byte share; label fan-out; Silver payload duplication before ADR-010/011; shuffle and
  spill.
1.4 Workload sizing and justification:
- 1.4.1 Conversion against the 20–100 GB coursework target [E].
- 1.4.2 Justification framework if the final corpus is < 20 GB; presentation rules (no duplicated files, no shifted
  timestamps, NOT_RUN instead of extrapolation).

### Chapter 2. System Architecture & Design Rationale — 10%

2.1 Target architecture: continuous slot-incremental Spark (ADR-008); the historical-bootstrap path and the
incremental streaming path; one shared transformation code base; a serialized canonical writer, with the bootstrap
completing before streaming starts (ADR-008 A17); component roles.
2.2 Trade-off analysis on the latency–cost–correctness triangle, with correctness as a hard constraint (ADR-009):
- 2.2.1 Why not pure Lambda; 2.2.2 why not pure Kappa through Kafka; 2.2.3 why Spark Structured Streaming rather
  than Flink; 2.2.4 why Gold logic is not placed in ClickHouse/Grafana.
2.3 The two processing paths: what each can and cannot demonstrate.
2.4 Architectural evolution from frozen epochs to the slot-incremental design (context, pre-2026-12-12 figures).
2.5 Architecture decision matrix, ADR-001 → ADR-012.
2.6 **Deployment environment** *(to be added in the rewrite)*: GKE 2 × e2-standard-4, Spark Standalone, worker
anti-affinity, Workload Identity, image pinned by digest (ADR-003 deployment facts still in force; interim report §7).
2.7 **Requirement traceability and component qualification status** *(to be added in the rewrite)*: `problem.md` §3
requirements → components → current qualification level.
2.8 Chapter summary.

### Chapter 3. Ingestion Pipeline & Provenance — 15%

3.1 Ingestion requirements and scope (`problem.md` §3.1). Dataset facts are referenced from Ch 1, not repeated.
3.2 Acquisition and provenance: coverage selection, download, Bronze registration; provenance checks [M]
(interim report §3.2).
3.3 Create-only Bronze on GCS (`if_generation_match=0`, verify-before-write, SHA-256, separate writer/reader IAM,
Workload Identity; ADR-005), contrasted with application-level append-only on SeaweedFS (ADR-002) and with the
`problem.md` §10 interpretation of "immutable".
3.4 Publication to Kafka: idempotent producer, `acks=all`, PUBLISHED marker written after flush, source-row identity
invariants (ADR-004 D1; interim report §3.3).
3.5 Source-row accounting: ACCEPTED + TYPED_REJECT + PARSER_REJECT = T; the rejected-row set kept in the publication;
re-derivation audit (ADR-004 D1).
3.6 Slot ledger as completeness evidence: the slot state machine and its boundaries (completeness, not analytical
truth).
3.7 Not yet implemented: `lastupdate` polling, `masterfilelist` gap recovery, the B′ publisher on GKE; ingestion
throughput [TBD].

### Chapter 4. Layered Storage & Data Model — 10%

4.1 Overview of the Bronze / Silver / Gold / serving / control layers: location, identity, lifecycle (interim
report §4).
4.2 Bronze: key layout, source and batch manifests, file versions.
4.3 Silver:
- 4.3.1 Identity and canonical keys; GKG record-ID reuse (ADR-004 D2; m04-v1 vs m04-v2).
- 4.3.2 **Thin observation index; Bronze as payload evidence** (ADR-010): retained columns and rationale; the hash
  indexes but never proves equality; re-derivation from Bronze. Status: *implemented, not qualified*.
- 4.3.3 **Selective GKG field retention** (ADR-011): 27 positions, 14 retained / 13 nulled, with reasons. Status:
  *implemented, not qualified*.
- 4.3.4 Iceberg merge-on-read, `days(observed_at)` partitioning, key-scoped canonicalization.
4.4 Gold: quarter-hour cell tables; sparse windows/baselines/bursts; generations and `logical_digest` receipts;
natural output cadence for the bootstrap (ADR-012).
4.5 Iceberg-on-GCS qualification (X1) [M]: 8/8 checks; commit latency.
4.6 PostgreSQL control plane: JDBC catalog, slot ledger, operations, write ownership.
4.7 Storage amplification: old layout [M] (local, 2026-12-12); thin layout and GKG retention [M] (local, n = 1) ⚑;
representative-scale amplification [TBD] (E04).

### Chapter 5. Streaming Semantics, Correctness & Recovery — 30%

**Part A — Streaming processing correctness (20%)**

5.1 Event-time semantics per dataset; ingestion time is never substituted for event time (interim report §5.1).
5.2 Sliding windows `[T − W, T)`, W ∈ {15, 60, 1440} min, 15-min step; widths are independent (ADR-008 A12).
5.3 Duplicates: transport duplicates collapse on `row_id`; business duplicates resolve by key; conflicts become
DISPUTED (ADR-004; ADR-010 §2–3).
5.4 Late data and corrections: no silent watermark drop; late data enters through Kafka as a correction; propagation
from cell to endpoint to dependent baselines (up to +28 days).
5.5 Offsets, checkpoints and the ledger: the CONSUMED condition; completion proof by Bronze re-derivation (ADR-010 §5).
5.6 Commit protocol: atomic per-table commits, receipts, UNRESOLVED, single canonical writer; ownership released only
on evidence that the old process has stopped.
5.7 Bootstrap-to-stream handoff and output cadence (ADR-008 A17; ADR-012).
5.8 Verification architecture: periodic reference oracle outside the freshness path (ADR-008 A3/A18); V1–V7 (ADR-004
D3 as amended by ADR-010 §6); hand-computed fixtures.
5.9 Correctness evidence (≥ 2026-12-12) and gaps: local qualification [M]; cloud bootstrap oracle ⚑; scenario E
(incremental vs rebuild) and GKE streaming correctness [TBD].

**Part B — Fault tolerance and recovery analysis (10%)**

5.10 Failure model and injection points: executor, driver, publisher, serving, Kafka/PostgreSQL/ClickHouse (legacy
Experiment 4; `experiment_plan.md` §B′ recovery tests).
5.11 Recovery mechanisms by design: checkpoint, ledger, receipts, UNRESOLVED reconciliation, proof of process
termination before ownership release.
5.12 Existing recovery evidence [M]: local kills (incremental path, 4 kill points; bootstrap, 4 kill points;
reconciliation 25/25); X1 interrupted commit and checkpoint restore on GKE.
5.13 Observed incidents, not experiments: worker evictions in cloud bootstrap attempts 1–2 [M]; Silver OOM (attempt d)
and oracle OOM (attempt e) ⚑. Fail-closed behavior (no partial commit) is the property under examination.
5.14 **FR experiment (`problem.md` §6.4):** kill a stream worker/consumer and the driver on GKE; report lost records,
duplicates, checkpoint restoration, offset behavior and recovery time — [TBD].
5.15 Processing-semantics statement: no end-to-end exactly-once claim; at-least-once delivery at Kafka; "exactly-once
observable analytical results" is the target, and its strength is bounded by the evidence. Per-boundary
classification (source publication, analytical state, Gold visibility, serving) — [TBD] after 5.14.

### Chapter 6. Windowed Analytics & Burst Detection — 10%

6.1 Metric catalogue A01–A07: definition, grain, denominator, treatment of missing and zero values
(`business_problem.md`; `problem.md` §5).
6.2 Exact distinct counting through quarter-hour cells and the gap algorithm; why distinct counts are non-additive;
HyperLogLog rejected (ADR-006 §3; ADR-008 A9; ADR-009).
6.3 28-day baseline and burst score: formula and thresholds (ε, σ_floor, x ≥ 10, excess ≥ 5, support ≥ 7); ranking
order; answering the central question by theme.
6.4 Window-scoped quality policy (ADR-007 §7): rules (a)(b)(c); baseline eligibility; when a window becomes RANKED
again; the slot-attribution assumption for rejected rows (not proven).
6.5 Sparse output contract and per-endpoint revisions (ADR-008 A10/A13); exactness of natural cadence (ADR-012 §2).
6.6 Fixtures and real-data agreement [M]: M1 check R1; `m05-v1` reproduction of the served publication; replay Gold vs
oracle; bootstrap watermark oracle on GKE ⚑.
6.7 Interpretive limits: attention ≠ severity; no ground-truth labels; no RANKED burst on real data yet.

### Chapter 7. Performance, Scalability & Bottleneck Experiments — 15%

7.1 Common methodology: independent, controlled and dependent variables; warm-up; repetitions; measurement
boundaries; the keep-up criterion (E01–E04; `experiment_plan.md`).
7.2 Environment and workload: actual GKE topology, frozen corpus, two-node quota limit.
7.3 Latency definitions t0–t8 and the SLO p95 ≤ 120 s (`experiment_plan.md` §B′): **not demonstrated**.
7.4 Input throughput (E01) — [TBD].
7.5 Window size (E02) — [TBD]. Design conflict: there is no width-isolation option yet; independent-width cells are
NOT_READY.
7.6 Scale-out (E03) — [TBD] for 1 and 2 workers on independent nodes; 4/8 workers NOT_RUN (quota).
7.7 Data volume (E04, supplementary; OD-7) — [TBD].
7.8 Pre-experiment measurements (do not replace E01–E04): 2026-12-12 [M] (96-slot GKE Silver build, Silver bulk
prototype, replay Silver/Gold, ADR-009 O1, cloud bootstrap attempts 1–2); 2026-12-13 ⚑ (attempts e/f stage times and
resource peaks; thin-layout benchmarks).
7.9 Bottleneck analysis: shuffle/spill against the scratch limit; vCPU estimate for the replay objective [E];
measured local effect of ADR-010/011 ⚑. The attempt e → f difference combines several changes (natural cadence,
oracle memory safeguards, a new image), so attribution to any single ADR is [H].

### Chapter 8. Serving, Dashboard, Discussion & Conclusion — 5%

8.1 ClickHouse serving: per-endpoint revisions, the `releases` table, `released_*` views, release-gated visibility
(`docs/modules/phase4.md` §B). Status: *designed* for `m05-v3`.
8.2 Grafana dashboards, analytical and operational. They present computed results and never redefine analytical logic
(`problem.md` §5). The legacy `m05-v1` dashboards are context only.
8.3 Demonstration: an emerging event becoming visible during replay (needs ≥ 7 days of history) — [TBD].
8.4 Discussion: which observed behaviors the evidence explains; the accuracy/performance trade-off.
8.5 Limitations (in the spirit of interim report §12), including the incremental-path evidence gap and the documented
inconsistencies between sources.
8.6 Conclusion and future work (`problem.md` §7 stretch goals: Spark vs Flink, watermarks, automated burst alerts).

### 3.3 Appendices

- A. Rubric evidence matrix (updated from interim report Appendix A, adding ADR-010/011/012).
- B. ADR catalogue and status (ADR-001 … ADR-012, with supersedes/amends relations).
- C. Reproduction guide and evidence locations (commands, revisions, dataset selections, checksums).
- D. Glossary (§2 of this file).
- E. Documentation status conflicts (proposed corrections, not applied).

---

## 4. Inventory of figures (Mermaid) and tables

Badges as defined in §1.7. "Source" names the authority. Evidence paths go in the final captions.

### Chapter 1

| ID | Type | Content | Status | Source |
|---|---|---|---|---|
| Fig. 1.1 | Mermaid `flowchart LR` | Four requirement axes → design consequences | ⬜ | ADR-008 Consequences; `business_problem.md`; `experiment_plan.md` §B′ |
| Table 1.1 | Table | Axis 1, freshness: SLO, t0–t8 boundaries, acceptance thresholds (achievement [NM]) | ⬜ | ADR-008 A19; `experiment_plan.md` §B′ |
| Table 1.2 | Table | Axis 2, historical baseline: 28-day reference ends, support ≥ 7, minimum data range, no leakage | ⬜ | `business_problem.md`; ADR-007 §7; E02 |
| Table 1.3 | Table | Axis 3, query and computation pattern; dense-output sizes per endpoint | 🟡 context, pre-12-12 | `business_problem.md`; ADR-006 §1; ADR-008 Context |
| Table 1.4 | Table | Axis 4, recovery and reprocessing | ⬜ | `problem.md` §6.4, §10; ADR-002/005/008 |
| Table 1.5 | Table | The three GDELT 2.0 datasets: content, columns, identity, observation time | ⬜ | Interim report §3.1, §5.1; ADR-004 D2 |
| Table 1.6 | Table | Files and compressed bytes per feed, two-day set | ✅ [M]/[D] | Interim report §3.1 |
| Table 1.7 | Table | Derived quantities: MB/slot, GKG share, translingual/main ratio | ✅ [D] (GKG share: OD-3) | Interim report §3.1 |
| Table 1.8 | Table | Volume conversion to the 20–100 GB target (slots, days) | 🟡 [E] | Interim report §3.1 |
| Table 1.9 | Table | Justification factors for a corpus < 20 GB | 🟡 [M]/[E] ⚑ (123.8 M window rows) | Interim report §7, §8.2–8.3, §10, §12; ADR-012; `m6_bootstrap_qualification.md` §13 |

### Chapter 2

| ID | Type | Content | Status | Source |
|---|---|---|---|---|
| Fig. 2.1 | Mermaid `flowchart TB` | End-to-end architecture: GDELT → Bronze (GCS) → Kafka → Structured Streaming / Spark batch → Iceberg → ClickHouse → Grafana, with PostgreSQL and the periodic oracle | ⬜ | ADR-008 §Decision; interim report §2.1; ADR-010 |
| Table 2.1 | Table | Component roles | ⬜ | ADR-008 Technology decisions |
| Fig. 2.2 | Mermaid `flowchart TB` | Latency–cost–correctness triangle and the chosen design | ⬜ | ADR-008; ADR-009 |
| Table 2.2 | Table | Alternatives compared (frozen epoch, Lambda, Kappa, Flink, dual-sink, ClickHouse windows, B′) | 🟡 context, pre-12-12 | ADR-008 Alternatives/Context; ADR-009 |
| Table 2.3 | Table | Spark Structured Streaming vs Flink rationale | ⬜ | ADR-001; ADR-008 A19/A20; `problem.md` §3, §7 |
| Table 2.4 | Table | What each processing path can and cannot demonstrate, with current evidence | 🟡 ⚑ (cloud bootstrap row) | Interim report §2.2, §5.2, §10; ADR-012; `m6_bootstrap_qualification.md` §14 |
| Table 2.5 | Table | Legacy frozen-epoch measurements motivating the change | 🟡 context, pre-12-12 | ADR-008 Context |
| Fig. 2.3 | Mermaid `timeline` | ADR-001 → ADR-012 decision timeline | ⬜ | ADR index |
| Table 2.6 | Table | Architecture decision matrix ADR-001 … ADR-012 | ✅ synthesis ⚑ (ADR-010/011/012 evidence column) | ADR-001 … 012; interim report |
| Fig. 2.4 | Mermaid `flowchart` | GKE deployment topology: 2 nodes, Spark master, 2 anti-affine workers, services, service accounts | ⬜ | Interim report §7 |
| Table 2.7 | Table | Deployment configuration (cluster, Spark, image, storage, identities) | ✅ [M] | Interim report §7 |
| Table 2.8 | Table | `problem.md` §3 requirements → components → qualification level | ✅ synthesis ⚑ | `problem.md` §3; interim report; ADR index |

### Chapter 3

| ID | Type | Content | Status | Source |
|---|---|---|---|---|
| Fig. 3.1 | Mermaid `sequenceDiagram` | Ingestion: discover → download → SHA-256 verify → create-only GCS write → manifest registration → Kafka publication → PUBLISHED marker | ⬜ | ADR-005; `data_flow.md` |
| Fig. 3.2 | Mermaid `stateDiagram-v2` | Slot state machine MISSING → ACQUIRED → PUBLISHED → CONSUMED (+ HISTORICAL_COMMITTED) | ⬜ | Interim report §2.1 |
| Fig. 3.3 | Mermaid `flowchart` | Source-row accounting: T = ACCEPTED + TYPED_REJECT + PARSER_REJECT | ⬜ | ADR-004 D1 |
| Table 3.1 | Table | Ingestion Jobs and results | ✅ [M] | Interim report §3.2 |
| Table 3.2 | Table | Provenance checks | ✅ [M] | Interim report §3.2 |
| Table 3.3 | Table | Bronze immutability: application-level (SeaweedFS) vs storage-level (GCS) | ⬜ | ADR-002; ADR-005; `problem.md` §10 |
| Table 3.4 | Table | Accounting checks at completion and audit; mutation tests m1–m6 | 🟡 audit figures pre-12-12 | ADR-004 |
| Table 3.5 | Table | Ingestion and Kafka publication throughput on GKE | 🔲 [TBD] | — |

### Chapter 4

| ID | Type | Content | Status | Source |
|---|---|---|---|---|
| Fig. 4.1 | Mermaid `flowchart` | Medallion layers Bronze/Silver/Gold/serving/control and lifecycle | ⬜ | Interim report §4 |
| Fig. 4.2 | Mermaid `erDiagram` | Silver tables (thin observations, quarantine, events, mentions, gkg) and Gold tables | ⬜ | ADR-010 §1; interim report §4 |
| Fig. 4.3 | Mermaid `flowchart` | Key-scoped canonicalization: Δ → K (+ GKG reuse closure) → MERGE; Bronze re-derivation branch | ⬜ | ADR-010 §4 |
| Fig. 4.4 | Mermaid `sequenceDiagram` | Iceberg commit with receipt and snapshot pinning | ⬜ | ADR-009 O1 protocol |
| Table 4.1 | Table | Layer, location, identity, lifecycle | ⬜ | Interim report §4 |
| Table 4.2 | Table | GKG identity cases: m04-v1 vs m04-v2 | ⬜ | ADR-004 D2 |
| Table 4.3 | Table | Thin observation-index columns and rationale | ⬜ | ADR-010 §1 |
| Table 4.4 | Table | 27 GKG positions: retained/nulled and why | ⬜ | ADR-011 |
| Table 4.5 | Table | Iceberg-on-GCS qualification: 8 checks; commit p50/p95/p99 | ✅ [M] | Interim report §4 (X1) |
| Table 4.6 | Table | Silver size, old layout (8 real slots, 119.8 MB compressed: observations 222.6 MB, canonical GKG 211.4 MB, ≈ 3.6× input) | ✅ [M] (local) | `bulk_silver_assessment.md` §6 (2026-12-12); interim report §8.2 |
| Table 4.7 | Table | Old vs thin layout on identical input (total Silver bytes; observations; canonical GKG); `source_fields` share 94.6%; GKG retention effect | 🟡 [M] (local, n = 1) ⚑ | `silver_thin_index.md` §5, §6, §9 |
| Table 4.8 | Table | Storage amplification per layer at representative scale (physical / source bytes) | 🔲 [TBD] | E04 |

### Chapter 5

| ID | Type | Content | Status | Source |
|---|---|---|---|---|
| Fig. 5.1 | Mermaid `gantt` or `flowchart` | Half-open 15m/1h/24h windows sliding every 15 min over quarter-hour cells | ⬜ | `business_problem.md` |
| Fig. 5.2 | Mermaid `sequenceDiagram` | One `foreachBatch` micro-batch: Kafka → Silver → Gold cells → endpoints → ledger → checkpoint | ⬜ | Interim report §2.1, §5.1 |
| Fig. 5.3 | Mermaid `flowchart` | Late-data/correction propagation: changed quarter → dirty endpoints → dependent baselines (+1…28 days) | ⬜ | ADR-006 §3, §5 |
| Fig. 5.4 | Mermaid `stateDiagram-v2` | Write operations PENDING/RUNNING/UNRESOLVED/FAILED/COMPLETE | ⬜ | Interim report §4 |
| Fig. 5.5 | Mermaid `sequenceDiagram` | Bootstrap-to-stream handoff | ⬜ | ADR-008 A17; `data_flow.md` §6 |
| Table 5.1 | Table | Semantic contract: event time, windows, duplicates, late data, offsets, commits | ⬜ | Interim report §5.1 |
| Table 5.2 | Table | Event time per dataset (extends Table 1.5 with fallbacks and rationale) | ⬜ | Interim report §5.1 |
| Table 5.3 | Table | Verification capabilities V1–V7 after the ADR-010 amendment | ⬜ | ADR-004 D3; ADR-010 §6 |
| Table 5.4 | Table | Correctness evidence 2026-12-12: incremental path 28/28; bootstrap synthetic 16/16; bootstrap real 8 slots at one endpoint; reconciliation 25/25; default test suite 629 run | ✅ [M] (local) | Interim report §5.2 |
| Table 5.5 | Table | Cloud bootstrap (attempt f) oracle at the watermark, widths 15/60/1440: windows 779,541 and baselines/bursts 408,259 rows each, 0/0 differences; evidence drill-down | ✅ [M] (GKE) ⚑ | `m6_bootstrap_qualification.md` §14 |
| Table 5.6 | Table | Incremental vs full rebuild (scenario E) | 🔲 [TBD] | — |
| Table 5.7 | Table | Streaming correctness on GKE (Kafka, checkpoint, offsets) | 🔲 [TBD] | — |
| Table 5.8 | Table | Thin-Silver layout qualification: local bootstrap on the new layout (Gold digests identical) done; B′ Kafka harness and reference oracle pending | 🟡 ⚑ | `silver_thin_index.md` §5b, §8; ADR-010 §Qualification |
| Fig. 5.6 | Mermaid `sequenceDiagram` | Fault-injection points: executor, driver, publisher, serving | ⬜ | `experiment_plan.md` legacy Exp. 4 |
| Fig. 5.7 | Mermaid `flowchart` | Recovery procedure: detect → prove termination → release ownership → reconcile UNRESOLVED → resume | ⬜ | Interim report §10 |
| Table 5.9 | Table | Failure evidence 2026-12-12 (local kills, X1 on GKE, eviction incidents) | ✅ [M] | Interim report §9.2 |
| Table 5.10 | Table | Cloud bootstrap incident and recovery log: attempts 1–2 step by step; attempts d–f (Silver OOM fix, oracle OOM, clean completion) | ✅ [M] (1–2); ⚑ (d–f) | Interim report §10; `m6_bootstrap_qualification.md` §12–14 |
| Table 5.11 | Table | FR experiment on GKE: kill stream worker/consumer and driver; loss, duplication, checkpoint, offsets, recovery time | 🔲 [TBD] | `problem.md` §6.4 |
| Table 5.12 | Table | Observed processing semantics per boundary | 🔲 [TBD] | — |

### Chapter 6

| ID | Type | Content | Status | Source |
|---|---|---|---|---|
| Fig. 6.1 | Mermaid `flowchart LR` | Gold pipeline: quarter cells → gap distinct → endpoint assembly → 28-day baseline → burst → ranking | ⬜ | `window_computation.md`; interim report §6 |
| Fig. 6.2 | Mermaid `flowchart` | Window-scoped quality assignment, rules (a)(b)(c) | ⬜ | ADR-007 §7.2 |
| Fig. 6.3 | Mermaid `flowchart` | Natural vs full cadence; quarter tables always 96/day | ⬜ | ADR-012 |
| Table 6.1 | Table | Metric catalogue A01–A07: definition, denominator, edge cases | ⬜ | `business_problem.md` |
| Table 6.2 | Table | Hand-computed fixture (expected 15m/1h/24h values) | ⬜ (symbolic, not real data) | `business_problem.md` |
| Table 6.3 | Table | Baseline/burst parameters (ε, σ_floor, thresholds), stated as tunable hypotheses | ⬜ | `business_problem.md` |
| Table 6.4 | Table | `m05-v1` vs the served publication: windows 211,116, baselines 251,160, bursts 251,160; 0/0 differences | ✅ [M] | Interim report §6 |
| Table 6.5 | Table | `m05-v2` (M1 check R1): 145,257 of 211,116 quality-complete rows; all 18 groups equal to the ADR-007 §4 prediction | ✅ [M] | Interim report §6; `m1_qualification.md` §2 |
| Table 6.6 | Table | Replay Gold vs oracle: endpoints compared (1–16, 24, 32) and not compared (17–23, 25–31) | ✅ [M] (partial) | Interim report §6 |
| Table 6.7 | Table | Per-endpoint comparison at 32 endpoints (R5): M1 R5 incomplete; attempt-f R5 ran 1 of 32 ends (0 differences) before the owner stopped it | 🟡 ⚑ | `m1_qualification.md`; `m6_bootstrap_qualification.md` §14 |
| Table 6.8 | Table | Top-k RANKED bursting themes on real data | 🔲 [TBD] (needs ≥ 7 days of history; OD-8) | — |

### Chapter 7

| ID | Type | Content | Status | Source |
|---|---|---|---|---|
| Fig. 7.1 | Mermaid `sequenceDiagram` | Latency timestamps t0–t8 along the pipeline | ⬜ | `experiment_plan.md` §B′ |
| Fig. 7.2 | Mermaid `flowchart` | Experiment phase clock: warm-up → measured load → producer stop → drain → verification | ⬜ | E01 |
| Fig. 7.3 | Chart (`xychart-beta` or plot) | Rate and Kafka lag over time; saturation knee | 🔲 [TBD] | — |
| Fig. 7.4 | Chart (`xychart-beta` or plot) | Speedup and efficiency vs worker count | 🔲 [TBD] | — |
| Table 7.1 | Table | Experiment design E01–E04 and FR: variables, metrics, workload, repetitions | ⬜ | E01–E04; `experiment_plan.md` |
| Table 7.2 | Table | Metric definitions (offered, accepted, processing rate, Kafka lag, …) | ⬜ | `experiment_plan.md` |
| Table 7.3 | Table | Target hypotheses H1–H7 (not results) | 🟡 [H] | `experiment_plan.md` |
| Table 7.4 | Table | Latency t8 − t0, p50/p95/p99 per width | 🔲 [TBD] | — |
| Table 7.5 | Table | E01 by offered rate: requested/achieved/acknowledged/committed rate, lag slope, p95, resources, drain, bottleneck | 🔲 [TBD] | E01 §Output |
| Table 7.6 | Table | E02 width × mode × cache: time, CPU/RSS, shuffle/spill, row counts | 🔲 [TBD] (independent-width cells NOT_READY) | E02 |
| Table 7.7 | Table | E03: 1 vs 2 workers on independent nodes; 4/8 workers NOT_RUN | 🔲 [TBD] | E03 |
| Table 7.8 | Table | E04: 1×/2×/5×/10× genuine volume | 🔲 [TBD] | E04 |
| Table 7.9 | Table | Pre-experiment measurements 2026-12-12 (96-slot GKE Silver build, Silver bulk prototype, replay Silver/Gold) | ✅ [M] (mostly local) + [E] | Interim report §8.2 |
| Table 7.10 | Table | ADR-009 O1 full vs lean Gold persistence: 168.8–171.6 s → 128.0–128.9 s (local, two runs) | ✅ [M] (local) | ADR-009; interim report §8.2 |
| Table 7.11 | Table | Cloud bootstrap resource observations: attempts 1–2 (evictions, `/work` peak) [M]; attempts e–f stage times and memory/scratch peaks ⚑ | ✅ [M] ⚑ | Interim report §8.3, §10; `m6_bootstrap_qualification.md` §13–14 |
| Table 7.12 | Table | Effect of ADR-010/011/012: local thin-layout benchmarks (n = 1) and the confounded cloud e → f comparison | 🟡 ⚑ | `silver_thin_index.md` §5, §5b; `m6_bootstrap_qualification.md` §13–14 |

### Chapter 8

| ID | Type | Content | Status | Source |
|---|---|---|---|---|
| Fig. 8.1 | Mermaid `flowchart` | Release-gated publication: revision → `releases` → `released_*` views → Grafana | ⬜ | `docs/modules/phase4.md` §B |
| Fig. 8.2 | Screenshot | Dashboard showing an emerging event during replay | 🔲 [TBD] | — |
| Table 8.1 | Table | Dashboard and serving status | ✅ (qualitative, with status) | Interim report §11 |
| Table 8.2 | Table | Dashboard query latency (target hypothesis H6: p95 ≤ 3 s) | 🔲 [TBD] | — |
| Table 8.3 | Table | Rubric evidence matrix | 🟡 (update after the experiments) | Interim report Appendix A |

### 4.9 Inventory summary

| Ch | Figures (⬜ / 🔲) | Tables ✅ | Tables 🟡 | Tables ⬜ | Tables 🔲 | Items ⚑ |
|---|---|---:|---:|---:|---:|---:|
| 1 | 1 (1 / 0) | 2 | 3 | 4 | 0 | 1 |
| 2 | 4 (4 / 0) | 3 | 3 | 2 | 0 | 3 |
| 3 | 3 (3 / 0) | 2 | 1 | 1 | 1 | 0 |
| 4 | 4 (4 / 0) | 2 | 1 | 4 | 1 | 1 |
| 5 | 7 (7 / 0) | 4 | 1 | 3 | 4 | 3 |
| 6 | 3 (3 / 0) | 3 | 1 | 3 | 1 | 1 |
| 7 | 4 (2 / 2) | 3 | 2 | 2 | 5 | 2 |
| 8 | 2 (1 / 1) | 1 | 1 | 0 | 1 | 0 |
| **Total** | **28 (25 / 3)** | **20** | **13** | **19** | **13** | **11** |

28 figures: 25 qualitative Mermaid diagrams, 2 [TBD] charts and 1 [TBD] screenshot. 65 tables.

**Changes from the Vietnamese revision 1:**
- The Chapter 1–2 items now match `01_problem_and_architecture.md`, including its previously unnumbered tables.
- The duplicate dataset tables in the ingestion chapter (old B2.1–B2.3) are merged into Tables 1.5–1.8.
- Old B1.1 and B1.6 are merged into Table 2.8. Old B1.2 is absorbed by Tables 2.2 and 2.6.
- New ⚑ items reflect the 2026-12-13 verification records (Tables 5.5, 7.12 and the attempt d–f rows).
- Old B3.6/B3.7 are split into Tables 4.6 (12-12, ✅), 4.7 (12-13, ⚑) and 4.8 ([TBD]).

---

## 5. Open decisions (owner input required before chapter writing)

| ID | Decision | Options | Recommendation |
|---|---|---|---|
| **OD-1** | Admit 2026-12-13 verification evidence that is not yet in the interim report: cloud bootstrap attempts d–f, **M6 cloud-qualified on the two-day dataset** (attempt f, natural cadence, lean; watermark oracle 0/0); the thin-layout benchmarks; GKG retention −77.9% | (a) cite as [M] with record path and date; (b) update the interim report first, then cite; (c) context only | **(a)** The records satisfy the ≥ 2026-12-12 cut-off and are the primary evidence the interim report links to. Every ⚑ item resolves accordingly. Whether attempts e/f ran the ADR-010/011 layout must be confirmed (repository history was not inspected) |
| **OD-2** | Chapter-1 weight attribution | (a) Ch 1 = 5% and Ch 2 = 10% of the architecture criterion (adopted here); (b) Ch 1 unweighted framing, Ch 2 = 15% | (a) Every chapter then maps to §9 explicitly, as requested |
| **OD-3** | GKG byte share: 97.9% (interim report §3.1) vs 97.78% recomputed from its own per-feed MB table | Check against `bronze-bytes.txt` | Use the value derived from exact bytes. Until checked, write "≈ 97.8–97.9% [D]" |
| **OD-4** | Which experiment steps the "Steps 6–7" placeholders in revision 1 refer to (e.g., Step 6 = E01–E04, Step 7 = FR) | — | All pending cells are currently labeled [TBD] without a step reference |
| **OD-5** | Identifier correspondence: (i) is attempt-f "R5" the same procedure as M1 check R5? (ii) do cloud attempts 1–2 (interim report §10) correspond to attempts a–b? | — | Confirm from the owner's run notes; the report cites both labels until then |
| **OD-6** | HUST report template (cover, declaration, page limit) and team information | — | Needed before the front matter is drafted |
| **OD-7** | Data-volume experiment E04 | (a) include in Ch 7 as supplementary; (b) drop and focus on the mandatory E01–E03 and FR | (a), if capacity permits; otherwise record NOT_RUN with the reason |
| **OD-8** | The 9-day cloud bootstrap (attempt g, 2026-12-03 → 2026-12-12) was running when this outline was written. Raw artifacts exist; there is no verification record | (a) include it if a verification record is produced before submission; (b) exclude it | (a). It could provide the first real-data RANKED bursts (≥ 7 days of history) for Table 6.8 and Fig. 8.2 |

**Resolved since revision 1:**
- Evidence cut-off: the ≥ 2026-12-12 rule is confirmed by the owner's instruction of 2026-12-13 (§1.3).
- Source of the ADR-012 "attempt e" details: `m6_bootstrap_qualification.md` §13. Its admission is now OD-1.
- Sources of the ADR-010/011 figures: 222.6 MB and 211.4 MB come from `bulk_silver_assessment.md` §6 (2026-12-12,
  local); 94.6% comes from `silver_thin_index.md` §6 (2026-12-13, local, ⚑).

---

## 6. Reconciliation notes for rewriting Chapters 1–2

These notes record differences between `01_problem_and_architecture.md` (Vietnamese draft 1) and this outline. They
are to be applied during the English rewrite; nothing has been changed in that file.

| # | Draft 1 location | Issue | Action in the rewrite |
|---|---|---|---|
| 1 | Header (criteria line) | Weights stated qualitatively | State Ch 1 = 5% and Ch 2 = 10% of *Architecture and streaming design* (§3.1) |
| 2 | Table and figure labels | Unnumbered tables; labels in the old scheme | Bảng 1.1 → Table 1.5 · Bảng 1.2 → Table 1.6 · Bảng 1.3 → Table 1.8 · Bảng 2.1 → Table 2.2 · Bảng 2.2 → Table 2.4 · Bảng 2.3 → Table 2.5 · Bảng 2.4 → Table 2.6. Axis tables §1.2.1–1.2.4 → Tables 1.1–1.4; derived quantities → Table 1.7; §1.4.2 factors → Table 1.9; component roles → Table 2.1; Spark vs Flink → Table 2.3. Figures 1.1, 2.1–2.3 keep their numbers |
| 3 | §1.3.2 ⚠ note; Table 1.7 | GKG share 97.8% vs 97.9% | Apply OD-3 |
| 4 | §1.3.3 item 3 | 222.6/211.4 MB marked as unsourced | Cite `bulk_silver_assessment.md` §6 (2026-12-12, local, 8 slots, 119.8 MB compressed) as [M] (local) |
| 5 | §1.4.2, ADR-012 row | "123.8 M window rows" label "?"; attempt-e record "not provided" | Cite `m6_bootstrap_qualification.md` §13 as [M] (GKE) ⚑; add natural cadence result 7.2 M windows (attempt f) ⚑ |
| 6 | Table 2.2 → 2.4, bootstrap column | "Cloud: attempts 1 and 2 stopped at Silver, no commit" is stale as of 2026-12-13 | Keep the 12-12 facts; add attempt f (COMPLETE, watermark oracle 0/0; cloud-qualified on the two-day set) as ⚑ pending OD-1. Live handoff and larger ranges remain unverified |
| 7 | Table 2.4 → 2.6, ADR-010/011/012 rows | Status phrasing "uncommitted local branch"; ADR-012 shown as "Accepted" only; benefits [NM] | Use the ADR index status "implemented, not qualified"; branch `silver-thin-index`; local measured effects ⚑ (Tables 4.7, 7.12); ADR-012 was exercised by attempt f ⚑ |
| 8 | Ch 2 structure | No deployment section; no requirement traceability | Add §2.6 (Fig. 2.4, Table 2.7) and §2.7 (Table 2.8); the summary becomes §2.8 |
| 9 | Throughout | Vietnamese number formatting | Convert per §1.4 |
| 10 | §1.2.3, §1.2.2 | Window notation | Already `[T − W, T)`; keep it, and write the baseline reference as `T − k·24h` (§1.5) |
| 11 | Table 2.6 (draft 2.4), ADR-003 row | — | Keep "superseded as the live processing model; deployment facts still in force" (ADR index wording) |
