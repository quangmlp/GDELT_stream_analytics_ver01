# B′ Architecture — Final Design Challenge (Continuous Slot-Incremental Spark)

> **Status (2026-12-11): review record, not normative.** The decisions were consolidated into [ADR-008](adr/ADR-008-continuous-slot-incremental-spark.md) (A1–A20), [ADR-007 §7](adr/ADR-007-window-scoped-quality.md), the [data flow](data_flow.md), [window computation](window_computation.md) and the [B′ serving contract](../modules/phase4.md#b-target-serving-contract-m05-v3). Where this review differs, those documents govern. In particular:
> - Its D-numbered decisions map to the A-register.
> - Its exact-distinct design (a repeat ledger) was replaced by the gap algorithm.
> - Its occurrence identity no longer includes `source_name`.
> - Its ClickHouse `uniqExact` fallback is rejected (A20).
> - Its concurrent partition-disjoint historical writer is replaced by a serialized handoff (A17).
> - Its latency figures are estimates, not evidence.

- **Status:** Proposed design review. **Not approved.** No ADR is changed by this document.
- **Date:** 2026-12-11. Repository HEAD `2c4a751`.
- **Scope:** design review only. No code, configuration, test, deployment or cloud change was made. No experiment was run. Evidence came from code reading and read-only queries: `SELECT` on ClickHouse through the existing in-pod helper, and `kubectl get`.
- **Inputs:** the independent architecture review (same date), `storage/silver.py`, `storage/gold.py`, `storage/normalize.py`, `ingestion/parsers/*`, `ingestion/publisher/kafka.py`, `deployment/supervisor.py`, `processing/streaming/*`, and the live `gdelt_serving*` ClickHouse tables.

Evidence labels used throughout:

| Label | Meaning |
|---|---|
| **[M]** | Measured on the live system |
| **[C]** | Read in the code |
| **[E]** | Engineering estimate |
| **[A]** | Assumption |
| **[X]** | Needs a focused experiment before implementation is committed |

---

## 0. Findings that change B′

1. **The analytical output contract, not compute, is the first blocker.**

   One Gold generation of the livea domain (`d05f0af4…`, 2 window ends, about 2 h of data, 0 days of history) contains [M]:

   | Output | Rows | Notes |
   |---|---:|---|
   | `windows` | 358,616 (unique) | about 179k per endpoint |
   | `windows` evidence | 626 MiB of `evidence` strings over 717k physical rows | about 156 MiB per endpoint |
   | `baselines` | 142,532 per width | about 214k per endpoint across 3 widths |
   | `bursts` | 142,532 per width | about 214k per endpoint across 3 widths |

   - The `windows` table physically holds 717,232 rows: the generation was published twice (abandoned and active). The livea publications were `b31ace3c` ABANDONED and `8600b8cc` active.
   - About 600k served rows per endpoint, at about 2 h of data.
   - In `gdelt_serving_q1.bursts`, 29k–114k rows per width have `count=0` [M]. These come from the dense label universe.

   Two contract properties scale badly. Both come from `Gold.compute` [C]:

   - **Per-window evidence arrays.** `sort_array(collect_set(document_identifier))` stores every document URL of every label in every window. For 24h windows this grows with a full day of documents. Measured averages are 120 URLs per theme row, with a maximum of 31,287, at only about 2 h of data.
   - **Dense baselines and bursts over a 29-day label universe.** The `labels` CTE takes every label seen in any requested window across the current ends and 28 prior days, then cross-joins it with the current requests. With 28 days of history, rows per endpoint grow with the 28-day person and organization vocabulary [E: millions of rows per endpoint].

   **Conclusion.** No architecture (B′, dual-sink or Flink) can publish this representation every 15 minutes within 120 s. The previous B′ budget assumed "thousands of rows, 3 s" for ClickHouse. That assumption is **withdrawn**.

   B′ remains viable only with a semantics-preserving change of representation (§3.7, decisions D1–D2):
   - evidence served by reference from per-quarter pairs;
   - sparse baselines and bursts. Zero-count labels can never be RANKED, because ranking requires `count ≥ 10`.

2. **The global quality rule guarantees zero RANKED rows in continuous operation.** `compute()` marks every window of a population `quality_complete=false` if any DISPUTED or quarantined row exists anywhere in the Silver input. `run()` does the same for any parser rejection [C]. With one continuous Silver, this becomes permanently true after the first dispute. Preserving it literally makes the business objective unreachable (decision D3).

3. **The latency budget was not evidence.** Of the previous 102 s total, only about 7 s are measured:
   - Kafka publish: 0–4 s;
   - Spark trigger overheads: 1–3 s.

   The previous budget also omitted:
   - translingual lag;
   - queueing behind an in-flight micro-batch;
   - per-endpoint output size;
   - Grafana query time.

   §1 gives a corrected treatment.

4. **Exact distinct counts are cheaper than feared.** Every window is at most 24 h. A document's repeats therefore only matter within a 24-hour horizon. Additive per-quarter distinct counts plus a small "repeat ledger" are exact (§3.4) and avoid scanning 12M (label, document) pairs per slot.

5. **Kafka and ClickHouse capacity block continuous operation.**
   - Kafka PVC: 10 Gi [M], 4.34 GB already used [M]. Live ingestion adds about 7 GB/day uncompressed [E: 6.1 KB/record × about 1.2M records/day]. Retention is currently 720 h.
   - ClickHouse PVC: 10 Gi [M]. At about 600k rows per endpoint, 96 endpoints per day fill it within days [E].

---

## 1. Latency feasibility

### 1.1 Measured versus estimated

| Item | Value | Status |
|---|---|---|
| Kafka publish per source file | 0–4 s | [M] stage events |
| Spark trigger overheads (latestOffset, planning, WAL, commit) | about 1.5 / 0.7 / 0.1 / 0.3 s | [M] livea e2 progress |
| Grafana visibility after activation (60 s refresh) | 7 s, n=1 | [M] |
| GDELT translingual availability | about 5.5 min after slot reference, n=1 | [M] |
| Silver per micro-batch (current implementation) | 73–167 s (1 record: 110 s) | [M]. Not a B′ measurement |
| Gold, serving, reference (current) | 90–636 s | [M]. Full-generation work. Not a B′ measurement |
| Everything in the B′ budget for detection, download, Silver, cells, Gold, Iceberg-on-GCS commits, ClickHouse insert of a revision, Grafana query | — | **[E] or [A]. None measured** |

No component of B′ has been measured, so **no p95 can be claimed**. Summing per-stage p95s doesn't give an end-to-end p95: stages are correlated (GC, object-store latency, CPU contention) and queueing is nonlinear. The only valid evidence will be the measured t8 − t0 distribution (§8.7).

### 1.2 Stages and synchronization delays missing from the 102 s budget

1. **Two-feed completeness.** Coverage requires both the `main` and `translingual` versions of every slot in the window [C: `coverage_rows`, `feeds=('main','translingual')`].
   - Boundary A must start from the availability of the **last** of the 6 required files: export, mentions and GKG, times two feeds. Otherwise it would be measuring a provisional, `source_complete=false` result.
   - Measured from main-feed availability, translingual lag alone adds minutes.
2. **Queueing behind an in-flight batch.** The six files arrive seconds to minutes apart. If a micro-batch processing an earlier file is running when the last file lands, the last file waits for that batch to finish. Expected wait is up to one batch duration [E: 10–20 s].
3. **Per-endpoint output size** (§0.1): materialization, Iceberg write, ClickHouse insert, part merges.
4. **Baseline read.** 28 prior endpoints per width [E: 1–6M rows at full history].
5. **Iceberg commit retries.** These happen when another writer (correction, compaction, historical) commits to the same table [A].
6. **Grafana query execution** against release-gated tables. This is not just the refresh interval [E: 1–3 s].
7. **Download and validation of the largest file.** The main GKG zip is several MB [A], plus the MD5 check and the create-only GCS write.
8. **Clock alignment for measurement.** Node clocks must be NTP-synchronized. This adds error, not latency.

### 1.3 Assessment of the 18 s headroom

It is not headroom. Three items were budgeted at 3–25 s with no measurement: Gold, ClickHouse and Silver. Each of them is the subject of a known-unknown (§0.1, §2, §3). Any one of them reaching 2× budget consumes the whole margin.

### 1.4 Most likely to exceed budget (in order)

1. Gold endpoint materialization and ClickHouse insert, while the contract stays dense and evidence-bearing. This is near-certain [E from M].
2. Baseline read of 28 endpoints at full vocabulary [X].
3. Queueing behind in-flight batches [E].
4. Iceberg on GCS commit latency (several commits per batch) [X].
5. Silver canonical probe, if pruning fails (§2.3) [X].

### 1.5 Conditions under which p95 ≤ 120 s is a reasonable expectation

All of these are required:

| # | Condition |
|---|---|
| C1 | Contract representation changes D1 and D2 are approved: evidence by reference; sparse baselines and bursts |
| C2 | Release unit is `(window_end, width)`, so 15-min and 1-h results don't wait for the 24-h width (D4) |
| C3 | Boundary A is defined from the availability of the last required source file of the endpoint's newest quarter |
| C4 | Steady-state workload: real GDELT cadence, about 12.5k records per slot [M from 99,881 / 2 h], no concurrent historical commits to live partitions |
| C5 | Reserved streaming capacity: dedicated cores, no SeaweedFS-style memory limits on the path, no OOMs |
| C6 | Measured experiment gates pass (§8.8): X1 GCS commit p95 ≤ 2 s; X3 Gold endpoint p95 ≤ 30 s; X4 Silver p95 ≤ 15 s; X5 ClickHouse release p95 ≤ 5 s |
| C7 | Polling every 10 s (5 s optional) and Grafana refresh every 10 s |

If C1 is refused, the target is unattainable with any engine. The bottleneck is then the result volume per endpoint, not processing latency.

---

## 2. Incremental Silver

### 2.1 Equivalence of key-scoped canonicalization

From `canonical_sql` [C], for dataset `d`:

- `variants`: `count(*)` and `row_number()` **partitioned by `business_key`**, ordered by `(observed_at, feed, file_version_id, row_number)`. That order is deterministic and independent of arrival order.
- `conflicts`: `count(DISTINCT equality_payload)` grouped by `business_key`.
- GKG only, `reused`: the `gkg_record_id` values whose observations span more than one `(collection_id, document_identifier)`.
- Output row for key `k`: the `choice=1` row of `O_k`, its `status` from `conflicts(k)`, and its `quality_flags` from `reused(rec(k))`.

Define `O_k` as all observations with key `k`, and for GKG `R_r` as all observations with record id `r`. The canonical row of `k` is a function `F(O_k)` (events, mentions) or `F(O_k, R_rec(k))` (GKG).

Let a batch add observations Δ. Observations are insert-only, so no key ever disappears. Define:

```
K_Δ = keys(Δ) ∪ { k : dataset='gkg' and rec(k) ∈ records(Δ) }
```

For any key `k ∉ K_Δ`:
- `O_k` is unchanged;
- for GKG, `rec(k) ∉ records(Δ)`, so `R_rec(k)` is unchanged.

Hence its canonical row is unchanged. For `k ∈ K_Δ`, running `canonical_sql` over the observations restricted to `K_Δ` gives the same result as running it over all observations. Restricting to `K_Δ` keeps every row of every `O_k`. For GKG it also keeps every row of every `R_r` with `r ∈ records(Δ)`, because every key sharing such an `r` is in `K_Δ`.

Therefore replacing exactly the `K_Δ` rows produces the full recompute. ∎

This is a one-hop closure: `reused` is defined per record id, and a record id's keys are all included.

**Floating-point caveat:** none. Canonicalization is exact and integer/string only.

### 2.2 GKG record-ID reuse

- **Case 1.** A new row's `gkg_record_id` already exists with a different document. Both the old and the new keys enter `K_Δ` and are both re-flagged `RECORD_ID_REUSED`. This matches "later reuse flags both rows" in the docstring [C].
- **Case 2.** The same key arrives again with an identical payload (re-publication). `source_occurrences` is incremented and the status stays VALID.
- **Case 3.** The same key arrives with a different payload. The status becomes DISPUTED, and its observed quarter may change (see §3.8 for the Gold consequence).

The closure lookup needs the existing keys for `records(Δ)`. With record-id locator partitioning (§2.3), this lookup is confined to one partition.

### 2.3 Physical layout: making MERGE touch only the relevant files

**The problem.** Business keys are hashes [C: `identity(...)`]. Iceberg min/max statistics on a hash column can't prune files. A plain `MERGE … ON business_key` scans every file of the target to find matches. With copy-on-write it also rewrites every file containing a match.

Logical incrementality (recomputing only `K_Δ`) is therefore not physical incrementality.

**The design.** Partition by a **key-derived locator**, so that all rows of a key, and all keys of a GKG record id, live in one partition **by construction**:

| Dataset | What determines the key | Locator (partition) | Why it is exact |
|---|---|---|---|
| events | `str(event_id)` [C] | `truncate(event_id, 1_000_000)` [A: GLOBALEVENTID increases over time] | Every variant of an event id has the same id |
| mentions | `identity('mention-v1', equality)`; `observed_at = mention_observed_at` is a payload field [C] | `days(observed_at)` | Same key means same payload, which means same `observed_at`. Mention keys can't be DISPUTED (one payload per key) |
| gkg | `identity('gkg-v2', record_id, collection_id, document_identifier)` [C] | `record_day`: the date prefix of `GKGRECORDID` (`YYYYMMDDHHMMSS-…`) [A][X: confirm format and translingual suffix in data] | Every variant of a key and every key of a record id share the record id, and so the locator |

- Apply the same locator partitioning to `observations`, so that `O_k` is found in one partition.
- `quarantine` keeps `days(ingested_at)`. Quarantine never feeds canonicalization.

**Write path per micro-batch**, per dataset:

1. **Dedupe and append observations.**
   - `row_id` (`identity(version, row_number)`) is deterministic, so a re-published row has the same `row_id`.
   - Anti-join Δ against `observations` filtered by `file_version_id IN versions(Δ)` and `locator IN locators(Δ)`. Files are appended per batch, so `file_version_id` min/max statistics prune them almost exactly.
   - Append the remainder. This is physically incremental: new files only.
2. **Probe.** Find `K_Δ ∩ existing canonical keys`. Read only the `business_key` and `gkg_record_id` columns of `canonical` partitions in `locators(Δ)`. Spark column pruning applies. For GKG, also find existing keys with `gkg_record_id ∈ records(Δ)` in the same partitions.
3. **New keys (expected to be the vast majority) [X2: measure the share]:** compute `canonical_sql` over Δ only. This is exact, because `O_k = Δ_k`. Append.
4. **Existing keys (rare):** read `O_k` from `observations` (locator-pruned, then key-filtered), recompute `canonical_sql`, then `MERGE` with **merge-on-read** (`write.merge.mode=merge-on-read`). Matched rows produce position-delete files instead of data-file rewrites.

**Physical cost per slot [E]:**
- Writes: about 75 MB of observations and about 75 MB of canonical (6.27 KB/record [M] × about 12.5k).
- Reads: the key columns of 1–2 partitions per dataset, plus the rare matched `O_k`.

Nothing outside the slot's locators is read or rewritten. Delete files are folded in by compaction (§7.4).

**[X4] experiment:** per-slot Silver time on GCS, including the probe on a 28-day table.

### 2.4 Historical and streaming writer coordination

The canonical function is order-independent (§2.1), so correctness doesn't depend on which writer processes a key first. Only commit contention and simultaneous MERGEs on the same key matter.

- **Bootstrap (serialized handoff), recommended.**
  1. Record T0, the first live slot.
  2. The supervisor publishes live slots to Kafka from T0. The stream **is not started yet**.
  3. The historical batch application backfills `[T0−28d, T0)` from Bronze into the same Silver tables.
  4. The streaming query starts with `startingOffsets` at T0 and drains the backlog.

  **Constraint:** the backfill must finish within Kafka retention (72 h proposed) [X6: backfill throughput].
- **Steady state.** Later historical work (older extensions, reprocessing) writes only locators strictly older than `T0 − 2 d`, so it is partition-disjoint from live writes.
  - Iceberg optimistic concurrency retries metadata-only conflicts.
  - Historical jobs commit at most once every N minutes, to limit contention.
  - Any reprocessing that touches live locators runs **inside** the streaming application as a correction (§3.8), keeping a single writer.
- **Rejected alternative:** a separate historical namespace merged later. It needs a second canonicalization pass at the boundary.

### 2.5 Idempotent retry

- Each Iceberg commit carries snapshot summary properties `gdelt.stream`, `gdelt.batch` and `gdelt.step`. The existing `execute()` / `committed_step()` receipt mechanism [C] is reused for this.
- Before each step, the step checks for its own marker.
- Steps are **recomputations from committed upstream state**, never increments. Replaying a step after a crash converges to the same value, even if the marker check were bypassed. The `row_id` anti-join covers observations.

---

## 3. Incremental Gold

### 3.1 Cells keyed by event-time quarter

A cell's quarter is `q = floor15(observed_at)`. Window `(E, w)` covers the quarters `[E − w, E)` [C: `observed_at < window_end AND ≥ window_end − width`].

Every cell table is partitioned by `days(q)` and rewritten **per affected quarter**: an atomic dynamic partition-overwrite, or a MERGE scoped to `q`.

| Cell table | Grain | Source rows [C] | Additive across quarters? |
|---|---|---|---|
| `c_events` | (q, kind∈{total, country, root, base, action}, dim) → n distinct `event_id` | VALID canonical events | **Yes.** One canonical row per `event_id`, so each event lies in exactly one q |
| `c_coords` | (q, event_id, lat, lon) | VALID events with coordinates | Union of disjoint sets |
| `c_mention_pairs` | (q, event_id, doc, source_name, document_identifier) distinct | VALID, collection 1 mentions whose event is not DISPUTED | No |
| `c_gkg_docs` | (q, doc, source_name, document_identifier) distinct | VALID, collection 1 GKG | No |
| `c_gkg_label_pairs` | (q, kind∈{theme, person, organization}, label, doc) distinct | `explode` of themes, persons and organizations | No |
| `c_gkg_label_counts` | (q, kind, label) → distinct docs within q | Derived from `c_gkg_label_pairs` | Base for §3.4 |

Here `doc = struct(collection_id, document_identifier)`, kept exact (the string). No hash is used as an identity. A hash may be used as a prefilter and then verified against the string.

### 3.2 15-minute windows

The window is quarter `E−15`. All counts come directly from that single quarter's cells.

### 3.3 1-hour and 24-hour windows (events, A01/A02/A05)

- Counts: sum `c_events` over 4 or 96 quarters.
- `K`, `squares` and HHI: computed from the **summed** country counts, matching the `m05_geo` formula [C].
- Coordinate rows: the union of `c_coords`.

### 3.4 Exact distinct documents (A03 N and labels, A04 M, A and per-event docs)

| Approach | Read per new endpoint [E] | State | Exact? | Complexity |
|---|---|---|---|---|
| (a) Bounded union recompute over 96 quarters of pairs | about 12M (label, doc) pairs for 24h (about 125k per quarter [M-derived: livea 15m windows]) plus about 0.5M mention pairs | None | Yes | Low; cost is the risk [X3] |
| (b) Sliding-window reference counts (+new quarter, −expired quarter) | about 6 quarters × 125k | About 12M refcount entries, persisted consistently with outputs | Yes, if the delta discipline is perfect | High. Late corrections must subtract the old cell and add the new one. Drift on any bug |
| **(c) Additive counts + 24-h repeat ledger (recommended)** | about 96 × 14k label-count rows (about 1.3M small rows), plus the ledger | Ledger of identities seen in more than one quarter within 24 h | **Yes** | Low–medium |
| (d) ClickHouse `uniqExact` at query time | — | — | Yes | Splits analytic logic across two engines. Fallback only (D7) |

**(c) in detail.** For a label `ℓ` and window `W`:

```
distinct(ℓ, W) = Σ_{q∈W} c(ℓ, q) − Σ_{x ∈ L(ℓ)} max(0, n_x(W) − 1)
```

where `c(ℓ, q)` is the distinct docs with `ℓ` in `q`, `L(ℓ)` is the ledger of docs `x` that carry `ℓ` in at least two quarters, and `n_x(W)` is the number of quarters in `W` where `(ℓ, x)` occurs.

- **Exact by inclusion–exclusion over quarters:** each doc is counted once per quarter it appears in, minus its surplus.
- **Only repeats within 24 h matter.** No window is wider than 24 h, so two occurrences more than 24 h apart never meet in one window. The ledger only needs pairs whose occurrences fall within 24 h of each other.
- **Ledger maintenance per new quarter:**
  1. Join the quarter's docs (about 3.5k [E]) against the docs of the previous 96 + lateness quarters (`c_gkg_docs`, about 336k docs [E]). Prefilter on a 64-bit hash column, then verify on the string.
  2. Only repeated docs (expected: rare [X2]) expand into ledger pairs.
- The same scheme gives `N` (labels replaced by "all"), `A`, `M` (identity = `(event_id, doc)`) and per-event distinct docs.

Cost is proportional to repeats, not to window volume. If X2 shows repeats are common, (c) degrades gracefully towards (a).

### 3.5 Daily baseline cells

From `baseline` [C], for current endpoint `(E, w, ℓ)`, over training endpoints `h` with:
- `h = E − d·1day`, `d ∈ 1..28`;
- same time of day;
- `h ≤ E − w`;
- `h.source_complete ∧ h.quality_complete ∧ h.denominator > 0`.

The values are:

- `p_h = count_h(ℓ) / N_h`, where an absent label contributes 0;
- `support = |eligible h|`, which is label-independent;
- `mean_share = avg(p)`;
- `stddev_share = stddev_samp(p)`.

**Design.** The "daily baseline cells" are the stored A03 window rows of past endpoints plus their `N_h` and eligibility. Nothing new is stored. For the labels with `count_E(ℓ) > 0` (the only rankable ones, §3.7):

1. Read the ≤ 28 eligible past endpoints of the same width, partition-pruned by `(width, window_end)`.
2. Left-join with explicit zeros, so that the **same Spark aggregate functions run over the same multiset** of 28 values.

Running-sum add/subtract schemes are rejected: they are not bit-reproducible.

**Read per endpoint [E]:** at full history, 28 × (labels of past endpoints at that width). For the 24 h width that is roughly 1–6M narrow rows [X3].

**Floating point.** Spark `avg` and `stddev_samp` over doubles are not order-deterministic across partitions, even today [C/A]. Equivalence with current Gold is therefore defined as:
- integers and strings exact;
- doubles within 1e-9 relative;
- ranks exact, except for documented exact-tie reorderings.

### 3.6 Bursts

These are unchanged formulas [C, ADR-007 proposed policy]:

- `expected = N·mean`, `excess = count − expected`;
- `score = (share − mean) / max(std, 1e-4)`;
- `lift = (share + 1e-4) / (mean + 1e-4) − 1`;
- eligibility order: INCOMPLETE_OR_DEGRADED → NO_DOCUMENTS → INSUFFICIENT_HISTORY (`support < 7`) → RANKED (`count ≥ 10 ∧ excess ≥ 5`) → BELOW_THRESHOLD;
- `rank` among RANKED rows per `(E, w, kind)`, ordered by `score DESC, excess DESC, dimension`.

### 3.7 Sparse representation (semantics-preserving; decisions D1/D2)

- **Labels with `count_E = 0`.**
  - Fields: `share = 0`, `excess = −N·mean ≤ 0`, and eligibility is one of INCOMPLETE / NO_DOCUMENTS / INSUFFICIENT_HISTORY / BELOW_THRESHOLD.
  - They are **never RANKED**, so ranks are unaffected.
  - Their baseline and burst rows are pure functions of `(support, mean, std, N, flags)`.
  - Proposal: store and serve only `count_E > 0` rows, and expose zero-count rows through a densifying view (Iceberg/Spark) when a full row set is required.
- **Evidence and sources.**
  - Store `c_gkg_label_pairs` and `c_mention_pairs` (per quarter, with `source_name` and `document_identifier`).
  - A window's evidence is the set union over its quarters. In ClickHouse this is a projection (`SELECT DISTINCT … WHERE q IN window`), not analytical logic.
  - Window rows keep `count`, `share` and the rest, but not the URL arrays.

### 3.8 Late-slot and late-record corrections

A Silver batch emits the **changed-quarter set** `Q*`: the old and new quarters of every canonical row it inserted or changed. This includes:
- DISPUTED transitions, which can move a row between quarters (§2.2 case 3);
- for events turning DISPUTED, the quarters of their mentions. This needs a lookup of `c_mention_pairs` by `event_id` over the 24 h + lateness horizon.

Then:

1. **Recompute cells** for `Q*`.
2. **Dirty window endpoints** = `affected_ends(Q*, w)` for each width. The existing helper is reused [C]: for a 24 h width that is up to 96 ends per quarter, plus 4 and 1.
3. **Dirty baselines** = existing endpoints `E' = E + d·1day` (`d` = 1..28, `E' ≤ now`) that used a dirty `E` as training.
4. **Recompute and republish dirty endpoints as new revisions** (§6), oldest first, within a per-batch correction budget. Corrections run inside the streaming application, so it stays the single writer (§5).

The live endpoint has priority. Corrections never block the newest endpoint's release.

### 3.9 Data read and written per new slot (24 h width dominates) [E]

| Step | Read | Write |
|---|---|---|
| Cells for 1 quarter | Δ canonical (about 12.5k rows) | about 125k label pairs, about 14k label counts, about 5k mention pairs, about 3.5k docs, about 2k coordinates, small event cells |
| Repeat ledger | 3.5k docs vs about 336k docs (hash column) | Repeated pairs only |
| Windows 15m/1h/24h | 1/4/96 quarters of additive cells (about 1.3M small rows at 24 h) + ledger | Sparse window rows. Estimated 0.3–0.8M per endpoint at full 24 h, without evidence arrays [X3] |
| Baselines | ≤ 28 past endpoints × labels with count > 0 | Sparse baseline rows (= labels with count > 0) |
| Bursts | In-memory join | Sparse burst rows |

**Simplest approach that plausibly meets the Gold budget** (30 s at p95 [X3]):
- (c) additive cells plus the repeat ledger;
- baseline read of 28 sparse past endpoints;
- sparse outputs;
- releases per width, so that 15m and 1h are published while 24h is still computing.

---

## 4. Kafka and slot completeness

### 4.1 Unit of completeness

The source file version `v = (dataset, feed, slot, file_version_id)`. There are 6 per slot.

### 4.2 Marker protocol (publisher)

1. Produce all records of `v`. This is the existing idempotent producer with `acks=all` and cursor resume [C]. Delivery reports already return the partition and offset [C].
2. Flush. Any unresolved delivery fails closed [C].
3. From the delivery reports, build the per-partition `{first_offset, last_offset, count}` and the totals:
   - `expected_records`: lines in the validated file;
   - `produced_records`.
4. Write the marker in a **PostgreSQL slot-ledger row** keyed by `v`, with `state=PUBLISHED`. Optionally, also emit it on a single-partition control topic for telemetry.

   The ledger, not Kafka, is the source of truth. It doesn't depend on cross-topic ordering.

### 4.3 Consumer side

- The streaming application records, per `v`, the distinct `row_id` count landed in `observations` + `quarantine`, and the stream's committed per-partition offsets.
- `v` is **CONSUMED** when:
  - the landed distinct rows equal `expected_records`, and
  - the committed offsets are at or above `last_offset` on every partition listed in the marker.

### 4.4 Situations covered

| Situation | Handling |
|---|---|
| Cross-topic ordering | Irrelevant. Completeness is evaluated from the ledger, not from batch co-location. A marker seen before its data simply leaves `v` PUBLISHED until later batches land the rows |
| Duplicate publication (restart, re-send) | Same `row_id`, deduped in Silver (§2.3). Duplicate markers must be byte-identical; any difference raises an alarm and blocks the endpoint |
| Partial publication | No marker, so `v` is not complete. The endpoint either waits or is published `source_complete=false` (existing flag semantics) |
| Publisher restart | The cursor resumes and the marker is written only after a full flush. Re-sent records are deduped |
| Spark runs before all records arrive | Silver and cells for partial data are fine; they are recomputations. Endpoint finalization is gated on CONSUMED |
| Endpoint trigger | Compute `(E, w)` once all 6 versions of quarter `E−15` are CONSUMED, or at a lateness deadline. At the deadline, publish with `source_complete=false` and recompute when the missing versions arrive (§3.8) |

### 4.5 Missed-slot recovery

- **Every poll (10 s):** fetch `lastupdate.txt` and `lastupdate-translation.txt`. Each has 3 lines with size, MD5 and URL.
- **On a gap** (newest slot > last acquired slot + 15 min), on startup, and every N minutes: read `masterfilelist.txt` and `masterfilelist-translation.txt` through the existing incremental `index_cache` (range reads) [C]. Enumerate the missing slots within the lookback window (currently 2 h [C]) and acquire them oldest-first.
- **Slots genuinely absent at GDELT** are recorded as missing. This feeds the existing `missing_sources` and `source_complete` semantics.
- **Outages longer than the lookback** become a historical-path request.

---

## 5. Spark and sink recovery

### 5.1 Semantics

- **Spark checkpoint.** The offsets for batch `n` are written to the offset log (WAL) **before** execution. The commit log entry is written after `foreachBatch` returns.
- **On restart:** a batch that is logged but not committed re-runs with the **same offsets and the same `batchId`**.
- **This is at-least-once execution.** `batchId` makes replays identifiable. It doesn't make side effects exactly-once.
- **The design has no stateful Spark operators.** All state lives in Iceberg and PostgreSQL. The checkpoint therefore holds only driver-written metadata: offsets, commits and source metadata. It can live on a small RWO PVC mounted on the driver [A][X7: verify no executor-side checkpoint writes].
- **Exactly-once processing is not claimed.** The claim is **exactly-once observable results**:
  - every released revision equals the result of processing each source record once;
  - every visible endpoint has exactly one current released revision.

### 5.2 Step sequence inside `foreachBatch(batchId)`

Every Iceberg commit carries `gdelt.batch = <stream_id>:<batchId>` and `gdelt.step`.

| # | Step | Commit |
|---|---|---|
| 1 | Dedupe and append observations and quarantine | Iceberg ×2 |
| 2 | Canonical (new-key append and/or MoR MERGE) | Iceberg ×3 |
| 3 | Ledger update (consumed counts, changed quarters, dirty endpoints) | PostgreSQL, one transaction keyed by `(stream_id, batchId)` |
| 4 | Cells for changed quarters, repeat ledger | Iceberg, per-quarter overwrite |
| 5 | Endpoint Gold for ready and dirty `(E, w)` | Iceberg. Revision id = `(E, w, stream_id, batchId)` |
| 6 | ClickHouse data insert for each revision | ClickHouse |
| 7 | ClickHouse release row for each revision | ClickHouse |
| 8 | Return | Spark writes its commit log |

### 5.3 Crash after each boundary

| Crash point | On replay (same batchId and data) | Result |
|---|---|---|
| Before 1 | Run everything | Same |
| After 1 | Step 1 sees its marker and skips. The `row_id` anti-join would also dedupe | Same |
| Within 2 (some datasets committed) | Committed datasets skip by marker. The others are recomputed from the committed observations | Same (§2.1) |
| After 2, before 3 | Ledger transaction applied (idempotent on `(stream_id, batchId)`) | Same |
| After 3, before 4 | Cells recomputed from canonical for the changed quarters | Same (recompute, not increment) |
| After 4, before 5 | Endpoint computed | Same |
| After 5, before 6 | Step 5 skips. Step 6 reads the revision rows from the Iceberg snapshot recorded in the marker | Same |
| During 6 (partial insert) | Unreleased rows are invisible. Retry with a new attempt id `(…, attempt+1)`. Orphans are garbage-collected | Same visible state |
| After 6, before 7 | Count the rows of the revision. If complete, write the release; if not, new attempt | Same |
| After 7, before 8 | Release exists for the revision; skip | Same |
| Silver OK, Gold or ClickHouse failing persistently (bug, poison data) | `foreachBatch` raises and the query stops (fail-closed). The Deployment restarts it and the replay rule above applies. Silver stays committed and nothing partial becomes visible. A freshness alert fires | Visible staleness, no inconsistency |

**Upstream state that changes between crash and replay.** If a correction (in the same application) or compaction commits between a crash and its replay, recompute-style steps still produce the correct *current* value. Compaction doesn't change logical content.

The revision id embeds the `batchId`. The release step records the Iceberg snapshot ids it read (provenance). **Monotonicity rule:** a release only supersedes an existing one if its source snapshot is newer or equal.

---

## 6. ClickHouse publication

### 6.1 Tables

- **Data tables** `windows`, `baselines`, `bursts` (sparse), with columns `window_end`, `width_minutes`, …, `revision`.
- **`evidence_pairs`** (per quarter, `revision`).
- **`releases`** `(window_end, width_minutes, revision, source_snapshots, row_counts, released_at)`.

### 6.2 Semantics

| Concern | Rule |
|---|---|
| Complete replacement | A revision always contains the **full** result of `(E, w)`. Readers use the latest released revision per `(E, w)` (`argMax(revision, released_at)` from `releases`) |
| Removed or newly ineligible rows | They are simply absent from the new revision. **No tombstones are needed**, because there are no key-level upserts |
| Partial insert failure | Rows of an unreleased revision are never read. A new attempt gets a new revision id |
| Release ordering | Release is inserted only after every data INSERT has returned success: synchronous inserts, `async_insert=0`, verified row counts |
| Repeated publication | A re-inserted identical release row is harmless (argMax, or ReplacingMergeTree on `releases`) |
| Garbage collection | Superseded and orphaned revisions are deleted off-path: partition by `toDate(window_end)` and use lightweight deletes or a TTL policy. Retention is decision D8 |

### 6.3 What is atomic and what is only logically consistent

| Property | Status |
|---|---|
| **Atomic:** one INSERT block (one part) | Atomic |
| **Atomic:** the release row | Atomic. It is the single linearization point for `(E, w)` |
| A whole revision (multi-part) | Not atomic physically. Atomic for readers through release gating |
| Single-server snapshot | Data parts are committed before the release part. A query that sees the release therefore sees the data [A][X5: confirm under concurrent merges] |
| Panels spanning many endpoints | **Only logically consistent.** Each endpoint shows its own latest revision, possibly derived from different Silver snapshots (for example E−1 corrected while E is not yet) |
| Two panels or two queries of one dashboard | No snapshot guarantee: a release can land between them |

---

## 7. Storage and infrastructure

| Item | Finding | Status |
|---|---|---|
| Iceberg on GCS (FileIO) | Use `org.apache.iceberg.gcp.gcs.GCSFileIO` from the Iceberg GCP bundle, with Application Default Credentials. The current deployment uses S3FileIO against SeaweedFS [C]. The JDBC catalog stores only metadata pointers and is FileIO-agnostic | [A][X1]: table create, append, MoR MERGE, delete files, `rewrite_data_files`, `expire_snapshots`; commit p50/p95/p99 from GKE |
| Workload Identity | Already proven for the supervisor's create-only Bronze writes [M]. Spark pods need their own KSA→GSA binding with object read/write on a **separate lake bucket**, leaving Bronze create-only | [X1] |
| PostgreSQL | JDBC catalog (optimistic `metadata_location` swap), slot ledger, publisher cursor. One instance is sufficient. Receipts, contracts and publication state machines are retired | [C] |
| Kafka capacity | PVC 10 Gi [M], 4.34 GB used [M]. Live adds about 7 GB/day uncompressed [E]. **Required:** `retention.ms` about 72 h, a `retention.bytes` cap, `segment.ms` about 6 h (1 GiB default segments roll too slowly at this rate [E]), producer compression (zstd or lz4) [X6: ratio]. Without compression, a larger PVC is needed (D9) | [M]/[E] |
| ClickHouse capacity | PVC 10 Gi [M], 1.80 GiB used. Even sparse output is about 96 endpoints/day × several hundred thousand rows. Needs a retention policy (D8) and/or a larger PVC | [E][X5] |
| Iceberg snapshots | About 10 commits per batch → about 1k snapshots/day per table group [E]. Expire daily, keeping ≥ 48 h (covers republish-from-snapshot and debugging). Set `write.metadata.delete-after-commit.enabled=true` and `write.metadata.previous-versions-max` about 50 | [E] |
| Compaction | Daily `rewrite_data_files` and `rewrite_position_delete_files` on closed (yesterday's) partitions. Run as a separate Spark job that doesn't touch live locators. Its retries are then metadata-only | [A] |
| Checkpoint persistence | Driver-only metadata, so a small RWO PVC on the streaming driver is enough. Rescheduling adds a PD detach/attach, about 30–60 s [E], to recovery time | [X7] |
| Historical isolation | Spark standalone has 4 cores total [M] and can't pin applications to workers. Live gets the standalone cluster (reserved). Historical runs as **Spark-on-Kubernetes** applications in a separate, autoscaled node pool. That is the same engine, not a new technology | Decision D9 |
| Shared Silver writes vs serialized handoff | **Serialized handoff for the bootstrap backfill; partition-disjoint sharing afterwards** (§2.4) | [A][X6] |
| SeaweedFS | Removed from the path after X1 passes. Interim: none of the new path uses it | — |

---

## 8. Corrected B′ design

### 8.1 Architecture

```
                 ┌──────────────────────── live path (critical, always running) ────────────────────────┐
 GDELT  lastupdate*.txt (10 s) / masterfilelist* (gap repair)
   │
   ▼
 Ingest service (Deployment) ──► Bronze (GCS, create-only, WI)
   │  produce records (idempotent, acks=all, zstd)            slot ledger + cursor (PostgreSQL)
   ▼                                   ▲ markers                         ▲ consumed / dirty
 Kafka (1 broker; events/mentions/gkg; 72 h)                              │
   ▼                                                                      │
 Spark Structured Streaming app (standalone cluster, reserved cores, checkpoint on driver PVC)
   foreachBatch: Silver (locator-partitioned, MoR) → cells + repeat ledger → endpoint Gold (sparse)
                 → corrections (budgeted) → ClickHouse revision rows → release row
   │ Iceberg tables on GCS (JDBC catalog in PostgreSQL)
   ▼
 ClickHouse (revisions + releases + evidence_pairs) ◄── Grafana (10 s refresh, release-gated queries)

                 ┌──────────────────────── off the critical path ────────────────────────┐
 Historical Spark-on-K8s apps (separate node pool): Bronze → same Silver code (bootstrap handoff, then old locators only)
 Maintenance: compaction, snapshot expiry, ClickHouse revision GC (daily)
 Reconciliation (replaces in-line reference): periodic Bronze → Silver → Gold.compute (current code) vs released revisions
```

### 8.2 Data flow per slot

```
file v ready → Bronze object → Kafka records (k partitions) → marker(v) in ledger
→ micro-batch(es): obs append → canonical(K_Δ) → ledger: consumed(v), Q*
→ cells(Q*) → if quarter E−15 complete: (E,15),(E,60),(E,1440) revisions
→ CH rows → release(E,w) → Grafana
```

### 8.3 State and ownership (single writer per state)

| State | Writer | Store | Readers |
|---|---|---|---|
| Bronze objects | Ingest service | GCS bronze bucket | Historical app, reconciliation |
| Cursor, markers (PUBLISHED) | Ingest service | PostgreSQL | Streaming app |
| Consumed counts, changed quarters, dirty endpoints | Streaming app | PostgreSQL | Streaming app, telemetry |
| Kafka logs | Ingest service | Kafka PVC | Streaming app |
| Stream checkpoint | Streaming driver | Driver PVC | Streaming driver |
| Silver tables | Streaming app. Historical app only during bootstrap or on disjoint old locators | Iceberg / GCS | Gold, reconciliation |
| Cells, repeat ledger, endpoint Gold | Streaming app (including corrections) | Iceberg / GCS | Serving step, reconciliation |
| Revisions, releases, evidence pairs | Streaming app | ClickHouse | Grafana |
| Telemetry `stage_events` | All services (append-only) | ClickHouse `gdelt_ops` | Grafana ops |
| Iceberg catalog pointers | Iceberg commits | PostgreSQL | All Spark apps |

### 8.4 Commit and recovery model

As in §5:
- marker-guarded Iceberg steps;
- recompute-not-increment;
- a PostgreSQL ledger transaction keyed by `(stream_id, batchId)`;
- revision attempts plus release-after-data in ClickHouse;
- a Spark WAL replay with the same `batchId`;
- fail-closed on persistent errors.

### 8.5 Correctness invariants

| # | Invariant |
|---|---|
| I1 | Bronze objects are never overwritten (create-only) |
| I2 | For every CONSUMED `v`: the distinct `row_id`s in observations + quarantine equal `expected_records`. No loss, no duplicates |
| I3 | After every committed batch, `canonical(k) = canonical_sql` over all observations of `k` (with the GKG record-id closure) |
| I4 | After every committed batch, `cells(q) = f(canonical rows in q)` for all `q` (recomputed) |
| I5 | Every released revision of `(E, w)` equals the semantics of `Gold.compute` over Silver at its recorded snapshot. Integers exact, doubles within 1e-9, ranks exact except exact ties. Sparse rows are densified for the comparison |
| I6 | Readers only see revisions whose release row exists, and a release exists only after all its rows |
| I7 | `source_complete` and `quality_complete` are derived from the ledger per window (subject to D3) |
| I8 | Every release records its Iceberg snapshot ids (provenance) |
| I9 | Releases are monotonic in source snapshot per `(E, w)` |

### 8.6 Failure scenarios

| Failure | Expected behaviour | Detection | Verified by |
|---|---|---|---|
| Driver or pod killed mid-batch | Restart, WAL replay, same results (§5.3) | Freshness gap, stage events | W5 fault test |
| Executor lost | Spark task retry. The batch takes longer | Batch duration p99 | W5 |
| Kafka broker restart | Producer retries (cursor). Stream waits, then resumes | Kafka lag | W5 |
| PostgreSQL restart | Catalog and ledger unavailable: commits fail, the batch fails, the query restarts and replays | Errors, freshness | W5 |
| ClickHouse restart | Steps 6–7 fail, the batch replays, a new attempt revision is used | Freshness | W5 |
| GCS transient errors | FileIO retries. A failed commit leaves no snapshot, so the step replays | Commit latency p99 | X1, W5 |
| Duplicate or partial publication | Dedup, or `v` stays incomplete (§4) | Ledger mismatch alarm | Unit tests, W5 |
| GDELT gap or late slot | `missing_sources` reported; corrections when the slot arrives | Coverage panel | W1 |
| Poison record or bug | Query stops (fail-closed); Silver intact; nothing partial visible | Freshness alert | Unit tests |
| Historical commit contention | Metadata retries; live p95 shift measured | W4 delta | W4 |

### 8.7 Revised latency budget

These are design targets, not claims. Boundary A for `(E, w)` runs from the availability of the last required file of quarter `E−15` (t0) to the first successful Grafana datasource query returning the released revision, plus the refresh phase (t8).

| Stage | Budget | Critical path | Basis |
|---|---:|---|---|
| Detection (10 s poll) | 10 s | Yes | [A] |
| Download + MD5 + Bronze create | 10 s | Yes | [E][X] |
| Kafka produce + flush + marker | 5 s | Yes | [M] 0–4 s, plus a ledger write [E] |
| Wait for in-flight batch | 15 s | Yes | [E]: earlier files' Silver-and-cells batches |
| Trigger + planning | 3 s | Yes | [M] |
| Silver for the last file | 12 s | Yes | [E][X4] |
| Cells + repeat ledger for the quarter | 5 s | Yes | [E][X3] |
| Endpoint Gold for one width (24 h is the worst) + commit | 25 s | Yes | [E][X3] |
| ClickHouse rows + release | 5 s | Yes | [E][X5] |
| Grafana refresh (10 s) + query | 12 s | Yes | [A] |
| **Nominal sum** | **≈102 s** | | Not a p95 |

The nominal sum happens to match the old 102 s, but the composition changed, and the new budget is conditional on C1–C7. The 15 m and 1 h releases can land 10–20 s earlier than the 24 h release, because they are released per width [E]. **Expected outcome:** p95 for 15 m and 1 h plausibly under 120 s. For 24 h it is uncertain until X3 and X5 are measured.

**Acceptance (unchanged in intent):**
- p95 ≤ 120 s per width over ≥ 96 live slots;
- p99 reported (≥ 300 slots for an acceptance-grade p99, via compressed-cadence replay);
- zero I2–I6 violations.

### 8.8 Proven, assumed, or needing an experiment

| Design decision | Proven | Assumption | Experiment |
|---|---|---|---|
| Key-scoped canonical is exact | Yes (§2.1, from code) | — | Equivalence test |
| Locator partitioning gives exact pruning | Mentions and events by construction [C] | GKG record-id date prefix; GLOBALEVENTID monotonic | X2: data check of record-id format and event-id ranges |
| New keys dominate | — | Yes | X2: share of keys matched per slot |
| Additive event counts | Yes (one canonical row per `event_id`) [C] | — | — |
| Repeat-ledger distinct is exact | Yes (inclusion–exclusion) | Repeats rare (performance only) | X2: repeat rate of docs and pairs within 24 h |
| Sparse output preserves ranks | Yes (`count = 0` never RANKED) [C] | — | Densified equivalence |
| Baseline from 28 stored endpoints | Formula equivalence [C] | Read cost | X3 |
| Gold endpoint ≤ 30 s at full 24 h | — | Yes | **X3: 1-day replay, per-width timings and output sizes** |
| Silver ≤ 15 s per file | — | Yes | X4 |
| Iceberg on GCS + WI, commit p95 ≤ 2 s | — | Yes | **X1** |
| ClickHouse release ≤ 5 s; release gating visible-atomic | — | Yes | X5 |
| Kafka compression ratio, backfill within retention | — | Yes | X6 |
| Checkpoint on driver PVC is sufficient | — | Yes | X7 |
| Two-feed lag / boundary definition | n=1 [M] | Distribution | W1 telemetry |

### 8.9 Revised migration sequence

The old epoch path stays intact and runnable until M7. All new tables live in new namespaces and a new ClickHouse database.

| Step | Objective | Content | Gate / acceptance | Rollback |
|---|---|---|---|---|
| **M0** Contract decisions | Remove the output-volume blocker | Decide D1–D5 on paper. Amend or draft ADRs (ADR-005/006/007) | Approval | — |
| **M1** Focused experiments | Replace estimates with measurements | X1–X7 in scratch namespaces, buckets and database, using existing Bronze | X1 commit p95 ≤ 2 s; X3 24 h Gold ≤ 30 s and output size known; X5 release ≤ 5 s | Discard scratch |
| **M2** Ingest | Detection and markers | `lastupdate` polling, slot ledger, markers, Kafka retention and compression | 24 h of markers consistent with Bronze; detection p95 ≤ 10 s | Old supervisor configuration |
| **M3** Continuous Silver | Silver p95 ≤ 15 s | Streaming app, locator partitions, MoR, marker idempotency, on GCS | I2/I3 equality vs `canonical_sql` full recompute on the same data; kill/replay tests | Stop the app; epoch path untouched |
| **M4** Gold cells + endpoints | Exact incremental Gold | Cells, repeat ledger, sparse windows, baselines and bursts, corrections | I5 equivalence harness vs current `Gold.compute`; X3 timings | Full-generation Gold path |
| **M5** Serving | Release-gated revisions | ClickHouse schema, release step, evidence pairs, Grafana queries | I6 tests (partial insert, replay); query p95 | Old `gdelt_serving` and dashboards |
| **M6** Bootstrap history | Rankable output | Serialized handoff backfill (≥ 8 days; target 28) on Spark-on-K8s | First RANKED rows (subject to D3); backfill within retention | Pause the backfill |
| **M7** Qualification | Evidence | W1–W5 per the benchmark protocol and fault injection | p95 per width ≤ 120 s; zero invariant violations | — |

---

## 9. Decisions requiring approval

| ID | Decision | Recommendation |
|---|---|---|
| D1 | Evidence and sources by reference (per-quarter pairs) instead of per-window arrays | Approve; required for any 120 s design |
| D2 | Sparse baselines and bursts (only labels with `count_E > 0`), plus a densifying view | Approve; ranks are provably unchanged |
| D3 | Scope `quality_complete` to the window's slots instead of the global Silver-wide rule | Approve; otherwise no RANKED rows can ever exist in continuous operation |
| D4 | Release unit = `(window_end, width)` | Approve |
| D5 | Boundary A starts at the availability of the last required file; measured per width; p95 acceptance | Approve |
| D6 | Locator partitioning + merge-on-read for Silver | Approve after X2/X4 |
| D7 | Fallback if X3 fails: ClickHouse `uniqExact` for the 24 h width only, or a relaxed 24 h target | Decide after X3 |
| D8 | ClickHouse retention of superseded revisions and of old endpoints; PVC size | Needs sizing from X5 |
| D9 | Infrastructure: separate autoscaled node pool for Spark-on-K8s historical work; Kafka PVC/retention; lake bucket | Approve the cost |
| D10 | Serialized-handoff bootstrap, then partition-disjoint sharing | Approve |
| D11 | Reconciliation (current `Gold.compute` as reference) replaces the in-line reference | Approve |
