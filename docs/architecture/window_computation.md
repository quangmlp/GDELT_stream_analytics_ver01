# Window computation: exact slot-incremental Gold (B′)

**Status:** target design, accepted under [ADR-008](adr/ADR-008-continuous-slot-incremental-spark.md) (A8–A14),
with quality policy `m05-v2` ([ADR-007 §7](adr/ADR-007-window-scoped-quality.md#7-accepted-policy-m05-v2-2026-12-11-normative)).
**Partly implemented, not deployed** (2026-12-12, [local X3 evidence](../verification/x3_local_qualification.md)):
`m05-v2` (`quality_policy`), the `m05-v3` sparse baselines and bursts with the densifier (`output_contract`; the
oracle `Gold.compute` and the legacy `dense-v1` path keep their arrays), the §4 occurrence, gap and cell functions (`storage/gold_cells.py`), and the §5
endpoint assembler (`storage/gold_assembly.py`, promoted 2026-12-12), and (2026-12-13, local only) the §3 tables
with `qrev`, `m05-v3` windows without arrays (A14) and the standalone Gold core for bulk and incremental
publication (`storage/gold_core.py`; [verification](../verification/gold_core.md)). M1 is **PARTIALLY QUALIFIED**
([M1 qualification](../verification/m1_qualification.md)): R1 passed on real data; R5 is incomplete. Not yet built:
serving and streaming integration. The M6 bootstrap publishes its Gold through the core (2026-12-13, `lean` by
default; local tests and a real-data smoke only, not rerun with services).
- Deployed code computes `m05-v1` by bounded full recomputation (`storage/gold.py`).
- The metric definitions and formulas in the [analytics specification](../project/business_problem.md) and in
  `Gold.compute` are **unchanged**.
- This document changes how they are computed and stored, not what they mean. The single exception is the
  ADR-007 quality attribution.
- The pre-B′ version of this document (bounded recomputation, the repeated-24h scan cost model, optional cells) is in
  Git at commit `2c4a751`. Older documents that cite the cost model refer to that version.

Evidence labels:

| Label | Meaning |
|---|---|
| **[P]** | Proven from code or by argument |
| **[A]** | Assumption |
| **[Q]** | Requires measurement |

## 1. Window contract (unchanged)

- Windows are UTC half-open `[E − w, E)`, with `w ∈ {15, 60, 1440}` minutes.
- Ends are aligned to quarter hours (`aligned()`).
- The quarter of a row is `q = floor15(observed_at)`.
- The window's quarters are `Q(E, w) = {E − w + i·15 min | i = 0 … w/15 − 1}`. They partition `[E − w, E)`
  exactly [P].
- Each width of each endpoint is computed, revised and published **independently** (A12). Each has its own
  completeness, quality status, revision, freshness and publication state. A finished 15 min result never waits for
  a 24 h computation.

## 2. Metric classes

These are the `m05-v1` metrics as computed by `Gold.compute`. The filters are kept exactly: canonical `VALID`;
collection 1 for documents; mentions excluded when their event is canonical `DISPUTED`.

| Metric | Value | Incremental class |
|---|---|---|
| A01 total and country, A02 root/base/action, A05 country, coordinate coverage | `count(DISTINCT event_id)` | **Additive.** One canonical row per `event_id`, so each event lies in exactly one quarter [P] |
| A05 concentration (`K`, squares, HHI) | Functions of window country counts | Derived from summed country counts (existing `m05_geo` expressions) |
| A05 coordinate rows | One row per event with coordinates | Union of disjoint per-quarter sets |
| A03 total `N` | `count(DISTINCT doc)` | Exact distinct (gap algorithm), family `gkg_total` |
| A03 theme/person/organization | `count(DISTINCT doc)` per label | Family `gkg_label` |
| A04 pairs `M` | `count(DISTINCT (event_id, doc))` | Family `mention_pair` |
| A04 documents `A` | `count(DISTINCT doc)` | Family `mention_doc` |
| A04 per event | `count(DISTINCT doc)` per `event_id` | Family `mention_event` |

`doc` is exactly `struct(collection_id, document_identifier)`, as in the existing Gold SQL.

**`source_name` is provenance only.** It is never part of a counting identity. The existing `sources` array is
`collect_set(source_name)` over the counted rows, and it is reproduced from the evidence table (§6).

## 3. Gold tables (Iceberg on GCS, Gold namespace)

| Table | Grain / key | Content | Retention |
|---|---|---|---|
| `occ` | `(q, family, kind, label, item)`, distinct by analytical identity | Occurrences of counted items. A pure function of canonical Silver | 48 h. Older corrections rebuild it from canonical |
| `evidence` | `(q, qrev, family, kind, label, collection_id, document_identifier, source_name)`, distinct | Provenance for drill-down, families `gkg_label` and `mention_event`. `qrev` is the quarter revision | As decided for serving |
| `cells_distinct` | `(q, family, kind, label, gap) → n` | Number of items with that gap | 29 days |
| `cells_events` | `(q, kind, dim) → n`; `(q, event_id, latitude, longitude)` | Additive event metrics; coordinates | 29 days |
| `windows` | `(window_end, width_minutes, metric, dimension_kind, dimension, revision)` | `m05-v3`: existing columns **without** the `sources` / `evidence` arrays | Existing |
| `baselines` | `(window_end, width_minutes, dimension_kind, dimension, revision)` | `m05-v3` sparse (§7) | Existing |
| `bursts` | Same key as `baselines` | `m05-v3` sparse (§7) | Existing |

All per-quarter tables are partitioned by `days(q)` and rewritten **per quarter** with an atomic overwrite. They are
recomputed, never incremented.

**Implementation notes (2026-12-13, owner instruction; `storage/gold_core.py`, `storage/gold_cells.py`):**
- `cells_events` is stored as two physical tables so each has one grain: `cells_event_counts` `(q, kind, dimension) → n`
  and `cells_event_coords` `(q, dimension = event_id, action_latitude, action_longitude)`.
- `qrev` is content-addressed: SHA-256 over `gold-evidence-qrev-v1`, the quarter (UTC microseconds) and the
  `multiset-sha256-sum-v2` lanes of that quarter's evidence rows (`gold_cells.qrev_value`). An unchanged rebuild keeps
  its `qrev`; an empty quarter has a defined one. Old revisions stay in `evidence` while a retained (pinned) release
  references them.
- Publication is manifest-based: per-table receipted Iceberg commits, verification of each committed snapshot
  (scope rows equal the computed candidate by count and v2 lanes; no duplicate keys; full-table count), a
  `gdelt-gold-core-v1` manifest with the exact snapshot id of every table, then one atomic head swap. Readers read
  every table at the manifest's snapshot. Writes use an explicit layout with `write.distribution-mode=none`: the q
  tables are partitioned by day, the outputs by (day, width); rows are clustered by partition inside each task, so
  one commit writes at most `files_per_day` files per partition.
- Row-level deletes are merge-on-read (position delete files; no data file is rewritten by a DELETE). A tagged,
  content-verified bin-pack compaction rewrites a day once one of its partitions holds more than
  `max_files_per_partition` (default 16, owner decision 2026-12-13) data plus delete files, so the files per partition stay bounded.
- Work tables (`<namespace>_work`) are purged once a publication is accepted, rejected or abandoned.
- Output cadence (ADR-012): `full` (default; live path) or `natural` (M6 bootstrap: 15m every quarter, 1h at :00, 24h
  at 00:00); the quarter tables are stored for every quarter either way.
- Persistence modes: `full` (default; candidate materialized and hashed before the write) and `lean` (ADR-009 O1,
  first publication of a namespace only, used by the M6 bootstrap).
- `occ` retention (48 h) and `cells` retention (29 days) are not implemented yet.

## 4. Exact distinct counting: the gap algorithm (A9)

### 4.1 Definitions

For each `(family, kind, label, item)` occurring in quarter `q`:

```
gap(q) = (q − q_prev) / 15 min    where q_prev is the latest earlier quarter containing the same
                                  (family, kind, label, item), searched within the 95 preceding quarters
gap(q) = 0                        if there is no such quarter
```

`cells_distinct(q, family, kind, label, gap) = number of items with that gap`.

### 4.2 Window count

For endpoint `E`, width `w`, and quarter `q_i = E − w + i·15 min`, an item occurrence in `q_i` is counted if and only
if `gap = 0 OR gap > i`. Therefore:

```
count(E, w, family, kind, label) = Σ_i Σ_{gap = 0 or gap > i} cells_distinct(q_i, family, kind, label, gap)
```

### 4.3 Proof of exact equivalence with `count(DISTINCT item)` over the window [P]

1. The occurrence sets are distinct per quarter, and the quarters partition the window. So the window's distinct
   items are exactly the items occurring in at least one `q_i`.
2. An item is counted at its earliest quarter in the window. At that `q_i`, every earlier occurrence lies before
   `E − w`, so either `gap = 0` or `q_i − gap·15 min < E − w`, which is equivalent to `gap > i`. At any later
   occurrence `q_j` in the window, its latest earlier occurrence is inside the window, so `gap ≤ j` and it is not
   counted.
3. **The 95-quarter cap is exact.** If the latest earlier occurrence is 96 or more quarters back, then
   `q_prev ≤ q_i − 24 h ≤ E − 15 min − 24 h < E − w` for every `w ≤ 24 h`. The verdict is the same as for `gap = 0`.
4. **Expiry needs no state.** A window reads only `Q(E, w)`.
5. **Duplicate records** collapse in canonical Silver before `occ`, and `occ` is distinct by identity. Multiple
   `source_name` values for one document cannot create extra occurrences, because `source_name` is not in the `occ`
   key.

Floating point is not involved; the counts are integers.

### 4.4 Maintenance for changed quarters `Q*`

`Q*` comes from Silver ([data flow §4.3](data_flow.md#43-changed-quarter-output)). For each `q* ∈ Q*`:

1. **Rebuild** `occ(q*)`, `evidence(q*)` (new `qrev`) and `cells_events(q*)` from canonical rows with
   `floor15(observed_at) = q*`, using the existing Gold filter expressions moved into one function.
2. **Find successors.** Let `D` be the items added to or removed from `occ(q*)`. Their next occurrence quarters within
   the 95 following quarters have changed gaps. Let `S = Q* ∪ successors`.
3. **Recompute gaps and cells** for each quarter in `S`, against `occ` of its 95 preceding quarters. Prefilter on the
   distinct items, so only repeated items reach the pair-level join. Overwrite `cells_distinct(q)`.
4. **Mark dirty endpoints** with the existing `affected_ends()`: `affected_ends(S, w)` for each width, plus baseline
   dependents `E + d·1 day` for d = 1…28 that are ≤ the current clock.

This covers:
- late additions;
- removals, such as a record turning DISPUTED, which removes its occurrences;
- disputed transitions of events, whose mentions' quarters are part of `Q*`;
- successor gap recalculation.

An in-order new quarter has no successors.

**Rebuild of older quarters.** If a quarter older than the 48 h `occ` retention needs a correction, `occ` for that
quarter and its 95 predecessors is first rebuilt from canonical with the same function.

## 5. Endpoint assembly (per width)

An endpoint `(E, w)` is computed when it is ready or dirty.

**Ready:** the quarter `E − 15 min` has all 6 source versions `CONSUMED` in the slot ledger, or the lateness deadline
has passed. In that case it is published with `source_complete = false` and recomputed when the versions arrive.

Steps:
1. Event metrics: sums over `Q(E, w)`, then the existing `m05_geo`, A05 and share expressions.
2. Distinct metrics: §4.2. Shares and denominators use the existing expressions.
3. `source_complete` and `missing_sources` from the ledger. These are the existing `coverage_rows` semantics.
4. `quality_complete` from `m05-v2` (ADR-007 §7.2).
5. Baselines and bursts: §7.
6. Commit the `windows`, `baselines` and `bursts` rows of the revision to Iceberg. The revision is bound to the Gold
   snapshot. Then publish to ClickHouse.

## 6. Document evidence (A14, D1)

Window rows no longer embed URL or source arrays. For an A03 label row or an A04 event row, the drill-down
reconstructs the evidence as the distinct `(collection_id, document_identifier)`, plus `source_name` provenance, from
`evidence` over exactly the quarter revisions pinned by the endpoint's release.

**Invariant:** the drill-down's distinct document count equals the released `count` [P from §4: both are distinct
`doc` over the same canonical rows of `Q(E, w)`].

## 7. Sparse baselines and bursts: output contract `m05-v3` (A10, D2)

### 7.1 Contract

- `windows` rows exist only for labels with positive current count. This is already true in `m05-v1`.
- `baselines` and `bursts` rows exist only for labels with `count_E(label) > 0` at `(E, w)`.
- The existing baseline and burst SQL (`gold.py`, the `baseline` and `bursts` queries) is reused unchanged, with two
  inputs parameterized:
  - the label set `L_E` (labels with positive current count);
  - the training windows, read from the **current revisions** of the stored past endpoints.

### 7.2 Zero semantics

- An absent window row for an **eligible** training endpoint `h` (`source_complete ∧ quality_complete ∧ N_h > 0`) means
  a true zero share. This is the existing `coalesce(d.count, 0)` inside the existing `samples` predicate.
- Ineligible, incomplete or missing training endpoints are excluded, never zero.
- For the current endpoint, consumers may read an absent label as zero only when the endpoint is
  `source_complete ∧ quality_complete`. Otherwise the endpoint's flags govern and the dashboard shows them.

### 7.3 Preserved without change

- the 28-day baseline;
- same-time-of-day sampling;
- `h ≤ E − w`;
- training eligibility;
- `support = count(eligible samples)`;
- `avg` and `stddev_samp`;
- support threshold 7, count threshold 10, excess threshold 5;
- epsilon and sigma floor 1e-4;
- the score and lift expressions;
- eligibility order;
- `rank` among RANKED rows per `(E, w, kind)`, ordered by `score DESC, excess DESC, dimension`.

### 7.4 Proof of equivalence with the dense implementation [P]

1. The dense label set is every A03 label of the generation's whole request set. The dense row set for `E` therefore
   depends on which other ends shared the generation; only row values are properties of `E`.
2. Every label with `count_E > 0` is in the dense label set of any generation that contains `E`. Its row is computed
   from the same inputs with the same expressions, so sparse rows equal the corresponding dense rows.
3. Omitted rows have `count = 0`, so they can never satisfy `count ≥ 10`. They are never RANKED.
4. Ranks are computed among RANKED rows only, so the RANKED set and ranks are identical.
5. Every omitted row is a deterministic function of stored window rows. The **densifier** (test and reconciliation
   tooling) regenerates it with the same SQL over the dense label set. Dense-oracle comparison always goes through the
   densifier.

### 7.5 Training revisions

A revised training endpoint `h` dirties every `E = h + d·1 day` (d = 1…28) that is already computed (§4.4). Baselines
always use current revisions.

## 8. Correctness invariants

| # | Invariant |
|---|---|
| G1 | `occ(q)` equals the distinct existing-Gold source-filtered occurrences of the canonical rows in `q` |
| G2 | `cells_distinct(q)` equals the exact gap aggregation over `occ` of `q` and its 95 preceding quarters |
| G3 | Released window counts equal the full distinct-count oracle (`Gold.compute`, `m05-v2`) over Silver at the release's snapshot |
| G4 | Sparse outputs, densified, equal the dense oracle |
| G5 | RANKED sets, eligibility and ranks equal the oracle's |
| G6 | `quality_complete` follows `m05-v2` exactly (ADR-007 §7.2) |
| G7 | Each endpoint's baseline uses the current revisions of its training endpoints |
| G8 | Grafana sees only released revisions, one per `(scope, E, w)`. Evidence is exactly the release's pinned quarter revisions |
| G9 | Evidence pinned by each release reproduces its released distinct-document counts |

## 9. Equivalence tolerance

| Comparison | Rule |
|---|---|
| Integers, strings, booleans, eligibility | Exact |
| Doubles | `\|a − b\| ≤ atol + rtol·\|b\|` with **atol 1e-10, rtol 1e-12** (owner-approved 2026-12-12) |
| Score ties | Compared as tie groups within the same tolerance. Ranking semantics are unchanged |
| Excess near 5 | Rows with \|excess − 5\| < 1e-9 are **reported** as boundary cases |

- Spark `avg` and `stddev_samp` are not summation-order deterministic, in `m05-v1` either.
- The absolute floor 1e-10 covers near-zero values (a score near 0 with the 1e-4 sigma floor carries about 1e-11 of
  rounding). Threshold and near-zero boundary cases are reported separately (`processing.comparison.B_PRIME_*`).
- Experiment campaigns keep their approved `atol 1e-10` / `rtol 1e-9`.

## 10. Required tests

| ID | Scope |
|---|---|
| R1 | `m05-v2` oracle: see ADR-007 §7.6, including the P11 replay (145,257 / 211,116) |
| R2 | Gap algorithm, property-based. Random items with repeats at gaps 0–120 quarters, duplicates, multiple `source_name` per document, late insertion mid-sequence, removals and dispute flips. Every `(E, w)` must equal the oracle `count(DISTINCT)`; evidence and source sets must equal `collect_set` |
| R3 | Sparse: labels absent at `E` but present in history; labels present only at `E`; ineligible training endpoints; support 6/7; count 9/10; excess ≈ 5; score ties; multi-end generations; densifier equals dense; cross-check with the existing `burst_values` scalar oracle |
| R4 | Serving: see the [serving contract](../modules/phase4.md#b-target-serving-contract-m05-v3) |
| R5 | Real-data equivalence: replay stored Silver heads (livea, q1) through the incremental path against the `m05-v2` oracle for every endpoint |

## 11. Performance gate (exact 24 h)

Exact 24 h Gold is a specific qualification gate [Q]. Measure:
- per-width endpoint compute time;
- rows and bytes per revision (per table and per width);
- the occurrence repeat rate;
- successor fan-out.

Estimates from the review (about 2M aggregated cell rows read per 24 h endpoint) are not measurements.

If the gate fails, the response is Spark-side tuning (layout, resources) or an explicit owner decision on the 24 h
target. Approximate counting and ClickHouse-side Gold logic are excluded (A20).

## 12. Implementation order

1. `m05-v2` in `Gold.compute` and `coverage_rows`. This produces the oracle.
2. Sparse baselines and bursts, plus the densifier.
3. `occ`, `evidence` and cells.
4. Endpoint assembler.
5. Serving.
6. Streaming integration.

Steps 1–5 can be built and tested against existing bounded Silver heads before continuous Silver exists. See the
[roadmap](../planning/development_roadmap.md#b-migration-plan).
