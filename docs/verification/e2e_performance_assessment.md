# End-to-end performance assessment for historical replay (2026-12-12)

**Scope:** analysis of existing code and evidence only. No code, image, cluster or cloud change was made for this
assessment. **Objective (owner, 2026-12-12):** replay 20–100 GB of compressed GDELT Bronze in about 120 s. This is an
aggressive project objective, **not** a coursework SLA, and separate from the live freshness objective (120 s per 15m/1h
endpoint), which is unchanged. Labels: **VERIFIED** (measured or read from code), **INFERRED** (derived from verified
data), **ESTIMATE** (extrapolation; not demonstrated).

Volume reference: 13.3–21.6 MB compressed per 15-minute slot ([bulk Silver §7](bulk_silver_assessment.md#7-20--50--100-gb-in-120-s)),
so **20 GB ≈ 930–1,500 slots (≈10–16 days)**; 100 GB ≈ 4,600–7,500 slots.

## 1. End-to-end baseline (what exists)

| # | Component | Best evidence | Measured cost | Scales with | Label |
|---|---|---|---|---|---|
| 1 | Acquisition, Bronze | Replay starts from registered Bronze (t0); downloads are off the replay path | — (not on the replay critical path) | — | VERIFIED (design, [bulk §8](bulk_silver_assessment.md#8-measurement-boundary-for-the-replay-objective)) |
| 2 | ZIP + parse | Local, identical 8 slots | 24.6 MB/s/core decompress; 7.33 MB/s/core decode+parse+normalize | input bytes | VERIFIED |
| 3 | Silver (current incremental) | X3 build, GKE, 96 slots | 1,970 s: ingest 12 × 27–46 s; canonical rebuilds H0 770 s / H1 273 s / H2 382 s; 82.9 GB shuffle, 39.3 GB spill (includes eviction recovery) | accumulated rows (rebuild per batch) | VERIFIED |
| 3b | Silver (bulk prototype) | Local, 8 slots, median of 3 | 16.8 s vs 77.0 s current; shuffle 7.4 MB vs 2,231 MB; identical tables | input bytes | VERIFIED (local only) |
| 4 | Gold occurrences/gaps/cells (M4) | Synthetic, local | 96 endpoints × 3 widths (4.6M rows) in 14.5 s; one endpoint 1.8 s | cells, endpoints | VERIFIED synthetic; **real data unmeasured** |
| 5 | Gold legacy `Gold.compute` (per endpoint, incl. baselines/bursts) | X3 bench log timestamps, GKE, 4 cores | oracle chunks of 8 endpoints started 02:07:31, 02:12:00, 02:16:47, 02:22:44, 02:30:08, then OOM → **≈4.5–7.4 min per 8 endpoints, ≈34–55 s per endpoint**, growing | rows × windows per row (~101) × labels | INFERRED (chunk = oracle + cells assembly + compare) |
| 5b | Legacy epoch Gold | smoc, 2 h data, 1 end | 114 s | — | VERIFIED |
| 6 | Iceberg commits on GCS | X1 | p50 0.82 s, p95 1.03 s | number of commits | VERIFIED |
| 7 | ClickHouse publication | Isolated qualification, 1,213,808 rows | publish 393.7 s (3,083 rows/s): source load 93.3, pass 1 134.7 (export 66.2, project/hash 68.5), pass 2 193.4 (export 70.9, **insert 51.7**), verify 65.3, activate 0.5 | **output rows** | VERIFIED |
| 7b | Gold output per endpoint (dense) | Same generation: 2 ends; windows 358,616, baselines 427,596, bursts 427,596 | **≈607k rows per endpoint** (≈179k windows + 214k + 214k) | labels per endpoint | INFERRED (2 ends) |
| 8 | Grafana | Reader `limit=1000000` truncates silently (open item) | latency not measured | — | VERIFIED defect; NOT TESTED latency |
| 9 | Orchestration/recovery | X3 build: 5 worker evictions; bench: executor OOM after 46 min | recovery time mixed into the build timings | — | VERIFIED |

Cost categories that cannot yet be separated (no event logs on the cluster runs): processing vs storage/network inside
Spark stages. Qualification/reference time is separable: the full DISTINCT oracle is the dominant cost of the X3 bench
and is not part of the production path.

## 2. Critical path for one 20 GB replay on the current cluster (4 executor cores)

| Stage (t0→t4) | Cost for 20 GB | Basis | Label |
|---|---|---|---|
| Bronze → Silver, bulk path | ≈46 min | 4 cores × 1.79 MB/s/core wall | ESTIMATE |
| Bronze → Silver, current path | many hours (canonical rebuild per batch grows with accumulated rows) | X3: 770 s rebuild at 96 slots | INFERRED |
| Gold, legacy `Gold.compute` for every endpoint | ≈9–23 h (930–1,500 endpoints × 34–55 s) | §1 row 5 | ESTIMATE |
| Gold, M4 cells | unknown | no real-data measurement | — |
| Serving, every endpoint, dense | 0.56–0.91 billion rows → **≈51–82 h** at 3,083 rows/s; the ClickHouse insert share alone ≈6.6–10.8 h (23.5k rows/s) | §1 rows 7, 7b | ESTIMATE |

**Critical path:** the serving publication and Gold endpoint assembly, both driven by the **number of materialized
endpoints × rows per endpoint**, dominate by one to two orders of magnitude over Silver. Silver bulk at ≈46 min is the
smallest of the three terms. No combination of parser or Silver work reaches 120 s while every 15-minute endpoint is
materialized with ≈600k rows and published row by row through Python.

## 3. Bottleneck ranking

1. **Gold output volume × publication path** (serving + Gold assembly). Spark export, Python projection/hashing,
   source load and verification take 87% of publish time; the ClickHouse insert is 13% (51.7 of 393.7 s). VERIFIED for 1.2M rows; scale ESTIMATE.
2. **Gold computation per endpoint.** The legacy plan cross-joins each row with every requested window (each row falls
   in ≈101 windows across the three widths, plus 29 days of baseline requests) and then explodes labels. Correct, but
   the work is proportional to rows × windows × labels and needed executor memory beyond 3 GiB (OOM). M4 cells avoid the
   per-window re-expansion but are unmeasured on real data. INFERRED.
3. **Silver.** The current path's full canonical rebuilds and copy-on-write MERGEs (VERIFIED); solved structurally by the
   bulk path (VERIFIED locally), remaining cost is CPU-bound parsing (≈46 min on 4 cores, ESTIMATE).
4. **Reliability limits:** worker scratch (8 GiB, evictions) and executor memory (3 GiB, OOM). They block measurement
   before they limit throughput.
5. **Iceberg commits, acquisition, Grafana:** below the 5–10% threshold or off the replay critical path (commits ≈1 s
   each; downloads before t0). Deferred.

## 4. Silver closure recommendation

| Question | Answer |
|---|---|
| Ready to become the historical path? | **Not yet.** The prototype has exact equivalence (296,609 rows real + 273 edge rows; 5 tables identical to the current path) but no operation records, receipts, Silver head, idempotent rerun guard, or recovery tests. These are the minimum productionization items |
| Remove the 2-task cap? | **Yes, in the bulk path.** `Silver.ingest` uses `parallelize(manifests, min(n, 2))` (storage/silver.py:194). The per-manifest decode is pure, so more partitions are safe for correctness; memory per task is one file. In the legacy `ingest()` raising the cap alone gains little because `apply()` keeps full-row shuffles. Keep the legacy cap unchanged |
| Full-row shuffles and repeated scans eliminated? | **Yes in the prototype**: one decode pass, appends instead of MERGE, canonical rules on narrow per-key aggregates (shuffle 2,231 MB → 7.4 MB) |
| Are unique source-file versions sufficient for reduced dedup? | **Yes, with a guard.** Row ids derive from the file version, so unique input versions cannot create duplicate observations. Production needs an explicit check that no input version already exists in the target (narrow anti-join on `file_version_id`), or a target that starts empty |
| Remaining significant Silver bottleneck? | Only CPU for parsing, which scales with cores. It is not the system bottleneck (§2). **Stop optimizing Silver** after productionization and the 1-vs-2-worker scaling measurement |

## 5. Gold recommendation

- Use the M4 cells path for historical replay. Keep `Gold.compute` as the correctness oracle only, on **sampled**
  endpoints, never on every endpoint.
- First measure it on real data (benchmark B1, §10). The missing facts are: real occurrence/cell counts and repeat
  rates; per-endpoint assembly time per width; baseline and burst cost (both rely on 29-day histories); and output rows
  and bytes per endpoint, dense vs `m05-v3` sparse.
- Make the harness resumable before any rerun:
  - Emit one JSON line per completed stage, and per endpoint for comparisons.
  - Compare 1–2 endpoints per batch and write the differences to a scratch table instead of persisting them in memory.
  - Skip stages already recorded.
  - Run the full-Silver oracle on a bounded sample of endpoints (for example 6 per width), not all 96.
- Do not optimize the gap algorithm before B1 shows that occurrences or gaps, rather than assembly or output, are
  significant.

## 6. Serving recommendation

- **Measure before changing anything.** At 3,083 rows/s, serving is the largest estimated cost (§2). Within it, Python
  export and projection are the dominant share, not ClickHouse.
- **Owner decision needed: replay output scope.** Which endpoints a replay materializes and serves sets serving cost
  directly:
  - every 15 minutes for all three widths;
  - or 15m every quarter, 1h hourly and 24h daily;
  - whether baselines and bursts are dense or `m05-v3` sparse.

  This doesn't change any formula, but it changes the served product, so it is the owner's decision (and an ADR if
  adopted).
- **Candidate change, only after B2 and a decision:** a bulk load in which ClickHouse reads the Gold Parquet/Iceberg
  files directly with `INSERT … SELECT`. This would keep the `m05-v3` contract, release markers and count/digest
  verification; Gold logic stays in Spark. It removes the Python per-row path, but it is an architecture change to
  M07 publication that needs an ADR and ClickHouse read access to GCS (new credentials). That makes it an
  infrastructure change.
- **Grafana:** fix the 1M-row truncation as a correctness item. Latency work is deferred until query latency is measured
  on replay-sized releases.

## 7. Acquisition and storage recommendation

- No action. Acquisition happens before t0. Commits take about 1 s each, and the bulk path makes a handful per replay.
  Copy-on-write rewrites disappear with bulk appends.
- **Measure in passing** during B3: GCS read throughput (20 GB at 167 MB/s required) and Silver write amplification
  (≈3.6× the compressed input, VERIFIED locally). Reconsider storage only if B3 shows I/O above about 10% of stage time.
  Keep the B′ storage decisions.

## 8. Effort versus improvement

| Item | Bottleneck addressed | Share of current e2e | Expected improvement | Impl. effort | Test effort | Correctness risk | Infra cost | Rollback | Priority |
|---|---|---|---|---|---|---|---|---|---|
| A. Replay output-scope decision | Gold output × serving | dominant (§2) | 1–2 orders of magnitude fewer served rows (ESTIMATE; depends on choice) | none (decision + ADR) | low | none to formulas; product scope change | none | trivial | **1** |
| B. Resumable real-data Gold bench (B1) | measurement gap for #1–2 | — (enables all Gold/serving work) | removes guesswork; avoids repeating 46-min failures | S: harness only (~1 day) | S | none (harness) | new image + one cluster run (approval) | trivial | **1** |
| C. M4 cells as historical Gold path (assembler M5 + persisted occ/cells) | Gold compute | ≈9–23 h legacy → unknown | large (legacy is ≈34–55 s per endpoint) | L (already planned, ADR-008) | M (oracle exists) | medium; covered by full oracle | none | keep legacy path | **2** |
| D. Serving bulk load (Parquet → ClickHouse) | serving | ≈51–82 h ESTIMATE | ClickHouse-native insert rates instead of 3,083 rows/s (to be measured) | M–L | M (count/digest verification exists) | medium (release protocol) | GCS read access for ClickHouse | keep current publisher | 3 (after A, B2) |
| E. Productionize bulk Silver (+ remove 2-task cap in bulk path) | Silver | ≈46 min (bulk) vs hours | 4.6× vs current (VERIFIED locally) | M (2–3 days) | M (equivalence tests reuse) | low; equivalence proven | none | separate path; legacy untouched | 4 |
| F. Executor memory/scratch sizing | reliability | blocks runs | enables B1/B3 | S (config) | S | none | approved scratch change already applied | revert patch | with B |
| G. Grafana 1M truncation | correctness | — | correctness | S | S | low | none | trivial | 5 (correctness) |
| H. Native Spark parser | Silver parse | <10% after E | negative (slower) | — | — | — | — | — | **rejected** |
| I. Iceberg commit / acquisition tuning | storage | <5% | small | — | — | — | — | — | deferred |

## 9. Recommended order

1. Owner decides the replay output scope (A).
2. Make the X3 harness resumable and bounded (B), then run B1 on the pinned `x3_real` Silver with no Silver rebuild.
3. From B1 output sizes, run B2 (serving measurement in the existing isolated ClickHouse database).
4. Implement C, and D only if B2 confirms serving dominates under the chosen scope.
5. Productionize bulk Silver (E), then run B3.
6. Size the cluster only after B3 shows how throughput scales per worker.

## 10. Minimal benchmark plan (each run needs approval; none was run)

| Run | Input | Measures | Bound |
|---|---|---|---|
| B1 Gold, real data | pinned `x3_real` H1 (96 slots), no Silver rebuild | per-stage time, shuffle, spill, peak memory: occurrences, gaps, distinct cells, event cells, assembly per width (1 and 96 endpoints), baselines, bursts; output rows/bytes per endpoint (dense vs sparse); oracle on ≈6 sampled endpoints per width | per-stage JSON lines; resumable; executor 3g with comparisons in batches of 1–2 endpoints |
| B2 Serving | B1 outputs for N endpoints into the isolated database `gdelt_serving_q1` | rows/bytes, insert rows/s, batch size, marker and verify cost, active parts, merges, memory, released-view and dashboard query latency | no production database writes |
| B3 Silver scale-out | same 96 slots, bulk path | 1 vs 2 workers: wall, CPU, GCS read/write MB/s, commits | after E |
| B4 Full t0→t4 | 96 slots | t2−t0, t3−t0, t4−t0 separately | after B1–B3 |

Not demonstrated: any part of the 20–100 GB / 120 s objective. The current 4-executor-core cluster is not capable of
it on any evidence above.

## 11. Measured local replay on real data (2026-12-12, stopped early on owner request)

**Harness:** `prototypes/replay/bench.py` (resumable; one JSON line per stage in `ledger.jsonl`; Spark REST stage metrics,
1 s machine CPU / process-tree RSS / disk samples), tests `tests/test_replay_bench.py`. **Input:** R03 real archives, 32
non-contiguous slots (17 days apart, hourly on 2026-12-07), 192 files, 407 MB compressed. **Environment:** laptop, `local[4]`,
3 GB Spark memory, 6.6 GiB RAM. **Endpoints:** the end of each input slot (32). Gold uses the production `Gold.compute`
in batches of 8 endpoints, followed by the same persistence checks as `Gold.run`. Evidence:
`.local-data/replay-20261212/` (`SUMMARY.txt`, `SHA256SUMS`). All rows below are VERIFIED single runs (no repetitions; cold JVM).

| Stage | Wall | Output | Notes |
|---|---:|---|---|
| Silver bulk (existing parser), 32 slots | 89.0 s | 296,609 rows; Silver tables 1.58 GB | shuffle 41 MB, no spill; 4.6 MB/s compressed on 4 cores |
| Gold, dense, endpoints 1–8 | 145.5 s | windows 585,637; baselines 1,536,408; bursts 1,536,408 | spill 1.66 GB |
| Gold, dense, endpoints 9–16 | 225.6 s | 420,524; 2,148,792; 2,148,792 | spill 4.44 GB, task skew 255× |
| Gold, dense, endpoints 17–24 | failed after 227.7 s | — | `OutOfMemoryError` during `toPythonIterator` (digest) |
| Gold, `m05-v3` sparse, endpoints 1–8 | 102.1 s | 585,637; 367,142; 367,142 | compute 47.8 s, persistence checks ≈51 s |
| Gold, `m05-v3` sparse, endpoints 9–16 | 132.9 s | 420,524; 278,013; 278,013 | compute 86.3 s; spill 4.40 GB |
| Gold, `m05-v3` sparse, endpoints 17–24 | failed after 233.9 s | — | same `OutOfMemoryError` |
| M4 cells + per-width assembly (2-slot smoke only) | 2.5 + 1.5 + 0.8 + 4.5 s | 93,059 window keys | **exactly equal** to `Gold.compute` keys for all 3 widths (0 / 0 differences) |

**Findings:**
- **Gold dominates.** Sixteen endpoints of Gold (235 s sparse) cost 2.6× the whole Silver build of all 32 slots, and
  the busiest endpoints (24-hour windows over the hourly December slots) exceed 3 GB. Per endpoint: 12.8–16.6 s sparse,
  18.2–28.2 s dense on 4 local cores.
- **The dense contract is unnecessary work for a replay.** It writes 4.2–7.7× as many baseline and burst rows (sparse removes 76–87% of them), because
  every endpoint gets a row for every label in its batch. `m05-v3` is the accepted B′ contract (ADR-008) and cuts batch
  time by 30–41% with identical windows. **No new decision is needed** to use it for replay.
- **About half of each Gold batch is persistence checks:** the duplicate check, two driver-side `logical_digest` passes
  (Python, rows sorted and streamed through the driver), and the insert. ~~The out-of-memory failures happen in that
  driver-side digest path.~~ **Corrected in §12.1:** the failures are in the Parquet reader (executor side of the
  local JVM) while the read-back check reads `windows` rows carrying the evidence arrays. The digest itself sends only
  64-character hashes to the driver.
- **Cells:** exact on real data (2 slots), at ≈10 s for all cell stages versus 28.3 s for `Gold.compute` with persistence. This is
  INFERRED and not like-for-like: cells don't yet produce baselines, bursts, A05 derived rows or persistence. Not
  measured at 32 slots, because the run was stopped.

**Not measured:** the cells path at 32 slots; endpoints 17–32; serving with real Gold rows (2,000-row smoke only:
9–14k rows/s for projection and hashing); multi-worker scaling; GCS. The laptop sample is non-contiguous, so it is not a
contiguous replay.

**Next optimization (highest measured impact, within accepted ADR-008):**
1. Replay Gold uses `m05-v3`.
2. Windows are assembled from M4 cells for all replay endpoints in one pass.
3. Sparse baselines and bursts reuse the existing `BASELINE_SQL`/`BURST_SQL` over those stored windows.
4. The legacy `Gold.compute` stays as the oracle on sampled endpoints.

Before implementing step 2, change the driver-side digest to stream sorted hashes in bounded partitions. Keep the
digest definition, so its value is unchanged.

## 12. Gold optimization cycle: bounded digest, gap-cell replay Gold, lean persistence (2026-12-12)

Same input as §11 (R03, 32 slots, 407 MB, `local[4]`, 3 GB). Silver is reused from r1, after `silver_check` verified
that every table's files, bytes and records equal the r1 build record. Evidence: `.local-data/replay-20261212/r2/` and
`.local-data/replay-20261212-r3/` (`SUMMARY.txt`, `SHA256SUMS`); the earlier `.local-data/replay-20261212/` is unchanged
(its checksums still verify). Code: `storage/gold.py` (digest, `Gold._qualify`), `prototypes/replay/` (`cells_gold.py`,
`persist.py`, `qualify.py`, `bench.py`). Status labels: **IT** = implemented and tested; **IQ** = implemented, not
fully qualified; **NI** = not implemented.

### 12.1 What the out-of-memory failures were (VERIFIED from stack traces and table metadata)

- They were not the driver accumulating rows. `logical_digest` sends only hex hashes to the driver.
- The failures are `OutOfMemoryError` in the Iceberg Parquet reader (`VectorIoBridge.readVectored`, heap buffers
  for a whole row group) while re-reading `windows` for 2026-12-07.
- Cause: in the implemented `m05-v3`, window rows still embed `sources`/`evidence` arrays. The `evidence` column is
  204 MB of the table's 230 MB, and one 24-hour label row holds 37,680 URLs. The accepted ADR-008 §3/§6 contract
  removes these arrays from `windows` and serves them from a per-quarter `evidence` table.

### 12.2 Bounded-memory digest (`storage/gold.py`; IT)

- **Old semantics, kept exactly.** Rows are serialized with `to_json(struct(columns sorted by name))` with nulls
  written, then hashed with SHA-256. The digest is SHA-256 over the sorted hex hashes, each followed by `\n`. Order-
  and partitioning-independent; duplicate rows count with multiplicity. Renamed, added or removed columns, and type
  changes that alter the JSON, change the value.
- **Old cost.** One global `orderBy`, which also evaluates the projection a second time for range sampling. The
  driver receives `count / shuffle partitions` hashes per partition, so driver memory grows with output.
- **New.** Hashes are computed once and kept on disk (64 B per row). They are range-partitioned into
  `ceil(count / 262,144)` sorted partitions. Executors join each partition's hashes, in order, into blocks of at most
  65,536 lines, and the driver feeds the blocks to SHA-256 in partition order.
- **Why the value is identical.** SHA-256 is a streaming hash, so `update(a); update(b)` equals `update(a + b)`.
  Partition *k* holds only hashes below those of partition *k+1*, and `toLocalIterator` yields partitions by index,
  so the byte stream is exactly the reference's.
- **Tests.** `tests/test_gold_digest.py` (8 tests plus one opt-in) compares old and new on empty output, duplicate
  rows, nulls, arrays, timestamps, `-0.0`, Unicode, missing, extra and changed rows, null versus value, array order,
  empty versus null array, renamed, extra and retyped columns, repartitioned, coalesced and reversed input, block sizes
  1/3/4/65,536, identical-row inputs with empty partitions, and three repeated runs.

| Measurement (VERIFIED) | Reference (old) | New |
|---|---|---|
| 5M rows, 512 MB driver, 1 shuffle partition (`prototypes/replay/digest_memory.py`) | `OutOfMemoryError: Java heap space` | completes, 27.1 s |
| 15 real Gold tables (12 from r1, 3 gap-cell tables from r2): value | — | **identical on all 15**; equal to the r1 receipts |
| Largest real table (gap-cell `windows`, 3,961,957 rows): wall / driver Python CPU | 41.8 s / 6.8 s | 28.6 s / 0.2 s |
| Bytes sent to the driver | count × 65 B (one Python object per row) | count × 65 B, in about 64 blocks (16 partitions × 4) |

The remaining digest time is Spark work: reading, serializing and hashing every row, plus one sort. The driver loop
no longer matters.

### 12.3 Gap-cell replay Gold (`prototypes/replay/cells_gold.py`; IQ)

- **Reused unchanged:** occurrences, gaps and cells from `storage/gold_cells`; coverage and quality through the new
  `Gold._qualify`; `BASELINE_SQL`/`BURST_SQL` with `SPARSE_LABELS`; output schemas. The m05-v3 projection and the
  window counts are recomputed in Spark from cells.
- **Assembly.** Each request is expanded to its quarters, then cells are joined to requests on quarter **equality**,
  instead of `gold_cells.window_counts`' range join.
- **Evidence by reference** (accepted A14). A03 label and A04 event rows carry empty arrays; a per-quarter
  `evidence` table (94 MB, about 6 s) holds the provenance.
- **Refactor check (IT).** `Gold.compute` emits byte-identical SQL statements in the same order before and after the
  `_qualify` extraction, for m05-v1/v2 × dense-v1/m05-v3 (13/13 and 16/16 statements;
  `.local-data/replay-20261212-r3/sql-identity-refactor.txt`). All 64 Gold tests pass, with the opt-in Spark suites
  (`RUN_M05_SPARK=1`).

**Correctness against current Gold (`Gold.compute`, m05-v3), VERIFIED, 0 differences both ways (multiset):**

| Comparison | Windows rows | Baselines | Bursts |
|---|---:|---:|---:|
| Endpoints 1–16 (r1 oracle generations) | 1,006,161 | 645,155 | 645,155 |
| Endpoint 24 (oracle recomputed alone) | 180,825 | 110,733 | 110,733 |
| Endpoint 32 (oracle recomputed alone; busiest) | 252,600 | 146,727 | 146,727 |

- **What was compared.** Every column of every row, except `sources`/`evidence` on A03 label and A04 event rows,
  which are by reference by contract. For endpoint 16, arrays rebuilt from the `evidence` table equal the oracle's
  for all 68,864 such rows; the drill-down document count equals the released count.
- **Red checks.** Changing the A04 event share denominator gives 23,358 differing rows, all of them in `share`,
  pinpointed by the comparison. Changing the gap rule (`gap > i` → `gap >= i`) and removing the gap filter do not
  change these real 2-slot outputs: no item repeats across those slots, so all gaps are 0. The gap rule itself is
  covered by the synthetic exhaustive oracle in `tests/test_gold_cells.py`.
- **Not compared:** endpoints 17–23 and 25–31 against the oracle (only 24 and 32 were sampled); the m05-v2 policy on
  this data.

### 12.4 Persistence and verification: every operation, classified

The baseline run (r2, Gold.run's sequence) was re-measured with each operation separated (r3 `full`). Times are
summed over windows, baselines and bursts.

| Operation | Guarantee it provides | Class | `full` (r3) | `lean` (r3, runs 3/4) |
|---|---|---|---:|---:|
| Materialize the cached output | none by itself (moves compute) | — | 18.5 s | folded into insert |
| Duplicate-key scan on the computed frame | unique logical keys | A, but redundant before the post-write scan | 5.4 s | removed |
| Pre-write `logical_digest` | receipt value computed from in-memory rows | **B**: equals the committed digest unless the writer altered values; offline `full` mode keeps it | 44.0 s | removed from hot path |
| Unreceipted-rows guard and receipted INSERT | atomic commit, no partial generation, retry safety | **A** | 18.4 s | 29.1 s / 29.1 s (includes the compute moved here) |
| Post-write read-back and `logical_digest` | content identity of the committed snapshot (receipt) | **A** (consumers re-verify reads against it) | 62.4 s | 62.3 s / 64.5 s |
| Duplicate-key scan on the committed snapshot (key columns only) | unique logical keys of what is stored | **A** | — | 11.4 s / 11.5 s |
| Rows = the commit's `added-records` | the generation filter sees exactly this commit; nothing partial left over | **A**, new and essentially free | — | <0.1 s |

- **Uniqueness by construction.** Request ends are a set, coverage rows are unique per (end, width, dataset), every
  label row comes from a `GROUP BY` of its key, and canonical events are unique per `event_id`. Uniqueness therefore
  holds by construction, but it is still checked on the committed data because Iceberg doesn't enforce keys.
- **Tests.** `tests/test_replay_persist.py` (opt-in `RUN_REPLAY_SPARK=1`, 5 tests) shows:
  - `lean` and `full` record the same receipt;
  - duplicate keys are refused;
  - leftover rows of a failed attempt block the write;
  - a snapshot whose generation contains rows beyond the commit is refused;
  - empty output gets the empty digest.
- **Rejected after measurement.** A first `lean` version checked uniqueness with `countDistinct` over SHA-256 key
  hashes in the digest pass. It cost 48 s for `windows` alone, against 5 s for a key-column `groupBy`, so it was
  replaced.
- **Decision status.** `lean` is a replay-path protocol (ADR-009 O1, **Proposed**). `Gold.run` is unchanged except
  for the digest implementation, whose value is identical.

### 12.5 Before and after: Gold for all 32 endpoints (VERIFIED single runs; cold JVM each)

| Run | Gold total | Cells (occ+gaps+events) | Assembly, coverage, quality | Persistence | Change vs 231 s |
|---|---:|---:|---:|---:|---:|
| r2 baseline (per-row digest, Gold.run sequence) | 230.9 s | 19.6 s | 36.7 s | 159.7 s | — |
| r3 `full` (block digest) | 207.9 s | 18.6 s | 23.3 s | 149.8 s | −10.0% |
| r3 `lean` v1 (key-hash uniqueness), runs 1/2 | 185.1 / 187.8 s | 15.7 / 15.4 s | 22.8 / 26.4 s | 127.6 / 127.2 s | −19.8% / −18.7% |
| **r3 `lean`, runs 3/4** | **164.0 / 166.5 s** | 14.9 / 15.1 s | 26.7 / 26.8 s | **104.1 / 106.4 s** | **−29.0% / −27.9%** |

- **Run-to-run spread.** Assembly varies 22.8–36.7 s between runs, and coincides with about 70 MB of spill in some
  runs. Totals of repeated runs agree within 2–3 s.
- **Memory.** Process-tree RSS peak 4.3–4.6 GB in every run (3 GB JVM heap plus Python workers); no out-of-memory
  error.
- **Driver CPU.** Driver Python CPU per Gold run is 33.5 s → 3.5 s.
- **Evidence table:** 5.6–6.6 s, not included in the totals above.
- **Identical outputs.** All runs produced identical receipts: windows `bf40fbba…`, baselines `c933a983…`, bursts
  `54a6a86e…`. The `lean` v1 run 1 output was also compared with the oracle (exact).

### 12.6 What remains, and what is not measured

- **Content hashing is now the largest Gold cost:** 62–64 s of about 165 s. Reading and serializing every row and
  one global sort are inherent to the receipt definition `sorted-row-sha256-v1`. An order-independent hash
  aggregated in Spark would remove the sort and the driver, but it changes the contract (ADR-009 O2, Proposed).
- **Then compute:** INSERT ≈29 s, which now includes evaluating the output plans (the bursts join and the current
  window filter); assembly ≈27 s; cells ≈15 s.
- **Not measured:**
  - Silver plus Gold end to end in one run (Silver 89 s from r1 plus Gold ≈165 s plus evidence ≈6 s ≈ 260 s,
    an INFERRED sum of separate runs);
  - serving with these outputs;
  - the cluster;
  - a contiguous replay;
  - anything beyond 32 slots.

## 13. Gold optimization cycle 2: profile-driven changes under the default `full` protocol (2026-12-12)

**Scope.** Reduce Gold runtime without changing any contract. The persistence protocol stays `full`, the same
sequence as `Gold.run`: duplicate scan, pre-write digest, guarded INSERT, read-back digest and equality. `lean` (O1)
and an order-independent hash (O2) remain **Proposed** (ADR-009) and were not used.

**Status.** Gap-cell replay Gold is still an **experimental, partially qualified** replay path. It is not promoted to
`Gold.run`. `Gold.compute`/`Gold.run` remain the production reference implementation.

Evidence: `.local-data/replay-20261212-r4/` (`SUMMARY.txt`, `SHA256SUMS`, profiles). The r1 and r3 checksums still
verify.

### 13.1 Deferred qualification (explicitly incomplete)

Deferred in this cycle, by owner instruction, because each needs expensive legacy `Gold.compute` runs:
- the real-data differential comparison for endpoints 17–23 and 25–31;
- full `m05-v2` qualification on the real dataset.

Existing real-data evidence is unchanged: exact on endpoints 1–16, 24 and 32 (§12.3). The cheaper checks below were
run instead. **Exhaustive qualification must be completed before any production adoption.**

### 13.2 What was consuming time (VERIFIED by profiling the saved r3 outputs; single runs)

**1. Output file layout.** `windows` was written as one file per day partition, and the 2026-12-07 file held
3,376,320 of 3,961,957 rows (85%, 28 MB, one row group). Reading the table used 2 tasks; wall time ≈ executor time,
so effectively one core. Every pass over committed output inherited this: the read-back digest, the duplicate scan
and any consumer export.

**2. Request-side join.** In the distinct-count join, Spark broadcast the cells (446,558 rows) and streamed the
request quarters (77,164 rows from one local partition), so a few tasks produced the whole join output (18 s executor
time over 10.5 s wall).

**3. Digest phases** (`windows`, 3.96M rows):

| Phase | Time |
|---|---:|
| Read | 12.3 s |
| Hash to disk | 16.0 s |
| Range sort | 4.8 s |
| Range sort plus Python block building | 13.6 s |

So Python block building costs ≈9 s per digest of `windows`.

### 13.3 Changes kept and changes rejected (each measured alone before the next)

| Change | Measurement | Result |
|---|---|---|
| Replay Gold tables `write.distribution-mode=none` (layout only; prototype tables, `prototypes/replay/persist.py`) | `windows`: write 11.0 → 3.0 s, read 4.1 → 1.3 s, `logical_digest` 30.0 → 16.4 s; 3 → 24 files; identical digest | **Kept** |
| Broadcast the request quarters in assembly (`prototypes/replay/cells_gold.py`) | Distinct-count join 10.5 → 6.0 s; raw union 19.8 → 12.9 s (spill 70 MB → 0); raw + coverage/quality 15.5 → 11.1 s | **Kept** |
| Do not write the occurrence table (one reader) | Cells 18.6 → 15.2 s | **Kept** (not a verification step) |
| Materialize the shared window counts once | 21.5 s vs 16.5 s (Spark already reuses the exchanges) | Rejected, reverted |
| 32 instead of 8 shuffle partitions in assembly | Raw + quality 15.5 → 16.0 s (spill removed, no gain) | Rejected |
| Same broadcast for A05 coordinate rows | 12.9 → 12.9 s | Rejected, reverted |
| Digest blocks built in the JVM by hex-prefix bucket, with exact value (`prototypes/replay/digest_buckets.py`) | With an unbounded final `orderBy`: 16–40% faster, but the driver holds about count/8 hashes. Bounded (one bucket per partition): no faster on real tables (32.1 / 17.5 / 18.4 s vs block version 28.6 / 14.8 / 14.9 s) | Rejected; `storage/gold.py` restored byte-identical to the block version |

The **digest contract is unchanged** (`sorted-row-sha256-v1`: same serialization, sort and value). Every receipt in
every run equals the r2 receipts.

### 13.4 Before and after: 32 endpoints, `full` protocol (VERIFIED; r4 is two repeated runs, cold JVM each)

| Measure | r2 (231 s baseline) | r3 `full` (block digest) | **r4 runs a / b** |
|---|---:|---:|---:|
| Gold total | 230.9 s | 207.9 s | **171.6 / 168.8 s** |
| Change vs r2 / vs r3 `full` | — | −10.0% / — | **−25.7% / −26.9%**; −17.5% / −18.8% |
| Cells (occurrences + gaps + events) | 19.6 s | 18.6 s | 15.2 / 15.2 s |
| Assembly, coverage, quality | 36.7 s | 23.3 s | 19.8 / 19.0 s |
| Persistence and checks | 159.7 s | 149.8 s | 121.8 / 116.4 s |
| — materialize output | (in dup check) | 18.5 s | 20.9 / 19.2 s |
| — duplicate-key scan | (in dup check) | 5.4 s | 5.5 / 5.6 s |
| — pre-write digest | 49.5 s | 44.0 s | 41.4 / 40.0 s |
| — INSERT | 18.0 s | 18.4 s | **8.0 / 8.2 s** |
| — read-back digest | 68.9 s | 62.4 s | **44.9 / 42.3 s** |
| Output files (windows / baselines / bursts) | 3 / 3 / 3 | 3 / 3 / 3 | 20 / 12 / 24 |
| Process-tree RSS peak | 4,198 MiB | 4,333 MiB | 4,572 / 4,601 MiB |
| JVM GC | 11.6 s | 7.9 s | 9.7 / 9.6 s |
| Driver Python CPU | 33.5 s | 4.5 s | 4.2 / 4.2 s |

**Correctness of r4a (VERIFIED).**
- Exact against `Gold.compute` on endpoints 1–16 (1,006,161 / 645,155 / 645,155 rows; 0/0).
- Evidence reconstruction for endpoint 16 exact (68,864 rows).
- Receipts identical to r2: windows `bf40fbba…`, baselines `c933a983…`, bursts `54a6a86e…`.

**Memory.** Peak RSS is about 240–270 MiB higher than r3. It is not attributed: plausibly more concurrent write tasks,
but the cause was not tested.

### 13.5 Affordable correctness tests run in this cycle (all pass)

- **New `tests/test_replay_cells_gold.py`** (opt-in `RUN_REPLAY_SPARK=1`):
  - gap-cell Gold equals `Gold.compute` (m05-v3) for both quality policies (m05-v1 and m05-v2);
  - 9 endpoints at window boundaries, all three widths, 130 synthetic quarters with gaps 1–120 around the lookback
    cap (non-contiguous occurrences);
  - duplicate records, DISPUTED events excluding mentions, null countries, codes and coordinates, collection-2
    documents;
  - missing and degraded coverage.

  **Red check:** `gap > i` → `gap >= i` fails both tests, in windows (81 rows), baselines and bursts. File restored.
- **Gold suites with opt-in Spark** (`RUN_M05_SPARK=1`): 67 tests OK, 4 skipped opt-ins. The two new replay tests
  were run separately.
- **Replay tests** (persistence, cells-vs-oracle, ledger): 10 OK.
- **Default suite:** 569 OK, 77 skipped. **Serving:** 50 OK. `compileall` OK.
- **Digest tests:** 8 OK plus the opt-in 5M-row / 512 MB memory test.

### 13.6 Remaining bottlenecks and limitations

- **The two content digests** (pre-write ≈40 s and read-back ≈43 s) are now 50% of Gold. Under `sorted-row-sha256-v1`
  each needs a full serialize-and-hash pass plus one global sort. Of the ≈9 s per `windows` digest spent building
  blocks in Python, no bounded JVM alternative measured faster (§13.3).
- **The largest further cut keeps the guarantee but needs an owner decision:** with O1, one committed-snapshot digest
  instead of two (−≈40 s, measured in §12.5). An order-independent hash (O2) would remove the sort and the driver
  from the remaining one.
- **Then compute:** materializing outputs ≈20 s (bursts join, current-window filter), assembly ≈19 s, cells ≈15 s.
  The gap computation (window over item histories, 517 MB shuffle) is exact-distinct work and was not changed.
- **More files:** `distribution-mode=none` writes one file per write task and partition (20–24 small files here).
  Larger replays need compaction or a sort order on the replay tables. Not measured.
- **Not measured:** cluster performance, contiguous replays, workloads beyond 32 slots, serving on these outputs.
  Nothing here demonstrates the 20–100 GB / 120 s objective.

## 14. ADR-009 O1 on the experimental replay path: lean persistence (2026-12-12)

**Approval and scope.** O1 was approved by the owner for the experimental gap-cell replay Gold path only
(ADR-009 §O1 status). `Gold.run`, the live path and serving are unchanged: `storage/gold.py` is byte-identical to its
r4 state. The receipt contract is unchanged (`sorted-row-sha256-v1`). Gap-cell replay Gold remains **partially
qualified**; the deferred items in §13.1 are still open. Protocol and usage: `prototypes/replay/README.md`.

Evidence: `.local-data/replay-20261212-r5/` (`SUMMARY.txt`, `SHA256SUMS`, published heads). The r1, r3 and r4
checksums still verify.

### 14.1 Protocol, and what each check guarantees

| Step (per table) | Guarantee | Where it runs |
|---|---|---|
| Expected count observed during the write (Spark `Observation` on the candidate rows) | Independent of commit metadata: what Spark produced | lean and full, no extra pass |
| Unreceipted generation rows refused before writing | No mixing with a failed attempt's leftovers | lean and full |
| Receipted INSERT; snapshot found by `m04.operation`/`m04.step` in the current lineage, then pinned | Exact commit identity; never "latest" | lean and full |
| expected = snapshot `added-records` | The commit added exactly the candidate's row count (catches lost or extra rows in the write) | lean and full |
| Duplicate-key scan of the pinned generation rows | Unique logical keys in what is stored | lean and full |
| `logical_digest` of the pinned generation rows; its count = expected | Content identity of the committed snapshot (receipt), and a third count | lean and full |
| Pre-write duplicate scan and pre-write digest = committed digest | Stored rows are byte-for-byte the computed rows | **full only (audit)** |
| Head replaced atomically after all three tables pass | Consumers see a generation only when every check passed; a failure keeps the previous head | lean and full |

- **What count reconciliation detects:** rows dropped or added between the candidate and the commit, and any
  generation-filter or snapshot mismatch.
- **What it does not detect:** values changed with the row count preserved. Under lean that is caught only by a
  `full` audit; consumers still verify the committed content against the receipt.
- **Accumulator semantics.** `Observation` counts with an accumulator that Spark applies once per successful task in
  the result stage. A miscount would fail the check (fail-closed); it cannot make a wrong output pass, unless it
  exactly cancels a real loss.

### 14.2 Fault-injection and correctness tests (`tests/test_replay_persist.py`, 16 tests, all pass)

- **Success and contract:**
  - the published receipt equals `logical_digest_reference` of the candidate;
  - the snapshot summary carries the generation and step, and `added-records` = 3;
  - `full` and `lean` receipts are identical.
- **Missing and extra records:** refused by count reconciliation (`expected 3 rows, the commit added 2` / `4`); not
  published.
- **Duplicate logical keys:** refused; not published.
- **Wrong snapshot, wrong generation, unknown snapshot:** refused.
- **Rows appended to the generation after the commit:** outside the pinned receipt; consumers read exactly the
  receipted rows.
- **Lost commit acknowledgement:** the run fails before publication. The retry finds the receipt, does not
  re-insert (one commit), verifies again and publishes with `recovered_commit = true`.
- **Retry after success:** same snapshot and receipt, no duplicate rows.
- **Leftover unreceipted rows:** the write is refused.
- **Failure before publication:** the previous head stays. **A failed check after a good generation:** the good head
  stays.
- **Tampered receipt:** detected by consumer verification (`read_published(verify=True)`).
- **Empty output:** zero rows, empty digest, expected 0.
- **Full audit:** catches a count-preserving value change. **Lean** documents that it doesn't
  (`test_lean_does_not_detect_a_count_preserving_value_change`).

Other suites, all passing:

| Suite | Result |
|---|---|
| Replay (21 incl. cells-vs-oracle) | 21 OK |
| Gold suites with opt-in Spark | 67 OK, 4 skipped opt-ins |
| Default | 580 OK, 88 skipped |
| Serving | 50 OK |
| `compileall` | OK |

### 14.3 Full vs lean, 32 endpoints, same r1 Silver (VERIFIED single runs; cold JVM each)

| Operation (summed over 3 tables) | r4 `full` (a / b) | r5 `full` | **r5 `lean` (1 / 2)** |
|---|---:|---:|---:|
| Materialize computed output | 20.9 / 19.2 s | 18.5 s | — (inside the write) |
| Pre-write duplicate scan | 5.5 / 5.6 s | 5.8 s | — |
| Pre-write digest | 41.4 / 40.0 s | 39.8 s | — |
| INSERT, including output computation for lean | 8.0 / 8.2 s | 8.0 s | 20.8 / 21.5 s |
| Expected-count observation | — | in the write | in the write (no pass) |
| Committed duplicate scan | — | 7.6 s | 7.7 / 7.9 s |
| Committed digest | 44.9 / 42.3 s | 46.6 s | 46.7 / 44.4 s |
| Receipt and publication | — | 0.01 s | 0.01 s |
| **Persistence total** | 121.8 / 116.4 s | 127.7 s | **76.6 / 75.3 s** |
| **Gold total** | 171.6 / 168.8 s | 176.9 s | **128.9 / 128.0 s** |
| Process-tree RSS peak | 4,572 / 4,601 MiB | 4,420 MiB | 4,542 / 4,496 MiB |
| JVM GC | 9.7 / 9.6 s | 9.6 s | 5.7 / 6.2 s |

- **The ≈40 s saving is achieved.** Lean is 39.9–43.6 s faster than r4 `full` and 48.0–48.9 s faster than r5
  `full`. Against the 231 s r2 baseline, Gold is −44%.
- **Why r5 `full` is slower than r4 `full`:** audit mode now also runs the committed duplicate scan and the count
  reconciliation.
- **Receipts:** identical in every run, `full` and `lean` alike: windows `bf40fbba…` (3,961,957 rows), baselines
  `c933a983…` (2,419,404), bursts `54a6a86e…` (2,419,404). They equal r2–r4. Expected = committed = `added-records`
  for every table. All three heads were published.
- **Correctness (lean run 1):** exact against `Gold.compute` on endpoints 1–16; evidence reconstruction for
  endpoint 16 exact.

### 14.4 Remaining costs and limitations

- **The committed digest** (≈45 s, 35% of lean Gold) is the dominant remaining cost: one full serialize-and-hash pass
  plus one global sort, inherent to `sorted-row-sha256-v1`. Reducing it needs O2 (Proposed).
- **Then:** writing including output computation (≈21 s), assembly (≈19 s), cells (≈14 s), duplicate scans (≈8 s).
- **Residual O1 risk:** count-preserving value corruption by the writer is caught only by `full` audits. Their
  cadence is not yet defined (ADR-009 O3, Proposed).
- **Publication** here is a head file in the run directory, a stand-in for the control-plane head of `Gold.run`.
  Wiring O1 into a production publication path would be a separate decision.
- **Not measured:** cluster performance, contiguous replays, more than 32 slots, serving with these outputs. Nothing
  here demonstrates the 20–100 GB / 120 s objective.

## 15. Gold optimization cycle 3: output generation, bursts, assembly, cells, digest (2026-12-12)

**Scope.**
- Changes are limited to `prototypes/replay/cells_gold.py`.
- `storage/gold.py` (`Gold.compute`/`Gold.run`), the shared SQL texts, O1 lean persistence and
  `sorted-row-sha256-v1` are unchanged.
- Gap-cell replay Gold remains **experimental and partially qualified**. The deferred items in §13.1 are still open:
  endpoints 17–23 and 25–31, and real-data `m05-v2`.

Evidence: `.local-data/replay-20261212-r6/` (profiles, `SUMMARY.txt`, `SHA256SUMS`). The r1, r3, r4 and r5
checksums still verify.

### 15.1 What the output step was doing (VERIFIED; profile of r5's saved cells, single runs)

| Output | Evaluate (noop) | Write | Evidence from the plan |
|---|---:|---:|---|
| windows | 6.5 s | 10.2 s | `SortMergeJoin` of all `all_windows` rows with the requests table: 208 MB shuffled to keep 96 current (end, width) pairs |
| baselines | 0.3 s | 1.3 s | Already materialized by the baseline checkpoint |
| bursts | 6.7 s | 8.6 s | Joins baselines to document totals and to the A03 rows of `all_windows` for **every** request (current and 28 training days), then a rank window: 298 MB shuffle |

- **Root cause for windows.** Requests and coverage are built from Python lists, so Spark has no size statistics for
  them and does not broadcast them.
- **Bursts read impossible rows.** Bursts only exist for current ends, so training-day rows can never match.

### 15.2 Changes kept and rejected (each measured alone)

| Change | Measurement | Result |
|---|---|---|
| Broadcast hint on the replay `m05_requests` and `m05_coverage` views (plan hint only) | windows output: evaluate 6.5 → 2.7 s, write 10.2 → 6.9 s, no shuffle; the step before outputs 36.9 → 36.2 s | **Kept** |
| Also broadcast `m05_document_totals` | Baseline checkpoint executor time 28 → 45 s; that step 36.9 → 40.6 s | Rejected |
| Run the unchanged `BURST_SQL` over current-end rows of `m05_all_windows`/`m05_document_totals` (after the baselines are checkpointed) | bursts shuffle 298 → 249 MB, executor 25.7 → 20.2 s, write 7.7 → 7.0 s | **Kept** (work removed; wall gain small) |
| Cells over narrow cached Silver projections (one scan per dataset) | Apparent 17.1 → 11.0 s, but reversed order gave 17.4 (cached, first) vs 9.1 s (plain, second); identical cells | Rejected: the difference was JVM warm-up |

- **Output writes (profile):** 20.1 → 15.2 s (−24%) with both kept changes.
- **Cold-JVM observation (INFERRED, single comparison).** The same cells work took ≈17 s as the first heavy job of
  a fresh JVM and ≈9 s on a warm one. Each benchmark run is a fresh JVM, so early stages include warm-up.

**Digest** (`sorted-row-sha256-v1`, unchanged): not optimized further this cycle. §12.2 and §13.3 already measured
the alternatives that keep the exact value, and none was faster while keeping driver memory bounded. The remaining cost
is reading, serializing and hashing every row plus one sort: ≈45–52 s over three tables. Reducing it needs O2
(Proposed).

### 15.3 Full 32-endpoint lean replay (VERIFIED; two cold-JVM runs; same r1 Silver)

| Measure | r5 `lean` (1 / 2) | **r6 `lean` (a / b)** |
|---|---:|---:|
| Gold total | 128.9 / 128.0 s | **123.0 / 131.8 s** |
| Cells (occurrences + gaps + events) | 15.5 / 15.9 s | 14.2 / 16.2 s |
| Assembly, coverage, quality | 19.2 / 19.0 s | 19.1 / 19.4 s |
| Output computation + INSERT | 20.8 / 21.5 s | **18.7 / 17.6 s** |
| Committed duplicate scans | 7.7 / 7.9 s | 7.9 / 7.7 s |
| Committed digests | 46.7 / 44.4 s | 47.7 / 52.2 s |
| Shuffle written | 2,392 MB | **2,131 MB** |
| Output files (windows / baselines / bursts) | — | 15 / 12 / 18 |
| Process-tree RSS peak | 4,542 / 4,496 MiB | 4,350 / 4,578 MiB |
| JVM GC | 5.7 / 6.2 s | 5.7 / 6.1 s |

- **Kept changes:** they reduce output computation and write by 2–4 s and shuffle by 11%.
- **Total time:** the change is **within run-to-run variance**. The two r6 runs differ by 8.8 s, mostly in the digest
  and cells.
- **Overall:** Gold for 32 endpoints is now 123–132 s, −43% to −47% against the r2 baseline of 230.9 s.
- **Receipts:** identical in all runs (windows `bf40fbba…`, baselines `c933a983…`, bursts `54a6a86e…`); expected =
  committed = `added-records`; all heads published.
- **Correctness (run a):** exact against `Gold.compute` on endpoints 1–16; evidence reconstruction for endpoint 16
  exact.

**Tests:** replay 21 OK; Gold suites with opt-in Spark 67 OK; default 580 OK; serving 50 OK; `compileall` OK.

### 15.4 Remaining costs (r6, ≈127 s)

| Component | Share |
|---|---:|
| Committed digests | ≈50 s (39%), contract-bound |
| Assembly, coverage, quality and baseline checkpoint | ≈19 s |
| Output computation and write | ≈18 s |
| Cells | ≈15 s, warm-up sensitive |
| Committed duplicate scans | ≈8 s |
| Coverage, evidence table (outside the total) | ≈6 s |

**Largest remaining reducible costs:**
- **Digest:** only reducible by O2 (contract change, owner decision).
- **Baseline checkpoint:** ≈7 s wall, 28 s executor. It runs the shared `BASELINE_SQL` and was not changed. A change
  there would alter shared Gold SQL, so it is a separate decision.
- **Assembly stage task skew:** one task of 17 runs ≈5 s against a 0.3 s median, because the busy 24-hour windows of
  2026-12-07 hash to few partitions. AQE skew handling and more shuffle partitions did not help (§13.3).

**Not measured:** cluster, contiguous replay, more than 32 slots, serving on these outputs. Nothing here
demonstrates the 20–100 GB / 120 s objective.

## 16. Replay baseline SQL: replay-only candidate vs the unchanged reference (2026-12-12)

**Scope.**
- `storage/gold.py` is unchanged: `BASELINE_SQL`, `SPARSE_LABELS` and `Gold.compute` remain the reference and the
  oracle.
- The candidate is a separate SQL text, `prototypes/replay/cells_gold.BASELINE_CANDIDATE_SQL`, selected by
  `cells_gold.compute(..., baseline_impl='candidate')`, the replay default. `baseline_impl='reference'` runs the
  unchanged reference on the same views.
- Gap-cell replay Gold remains **experimental and partially qualified**; §13.1 items are still deferred.

Evidence: `.local-data/replay-20261212-r7/` (`profile-baseline-*.json` with stage details and plans, `SUMMARY.txt`,
`SHA256SUMS`). The r1 and r3–r6 checksums still verify.

### 16.1 What the reference baseline SQL does (VERIFIED: plan and stage metrics on the real 32-endpoint `all_windows`)

- **Output:** 2,419,404 rows.
- **Standalone:** first run 18.5 s wall / 66 s executor; second run 13.4 s / 48 s (warm-up). Shuffle 351 MB, no spill.
- **Plan:**
  - 4 scans of `all_windows`;
  - 2 sort-merge and 3 broadcast-hash joins;
  - 6 hash aggregates and 2 `collect_set` aggregates;
  - 5 shuffles.
- **Redundant work:**
  - The `labels` CTE is referenced twice, so Spark expands it twice. Two stages each scan `all_windows` and shuffle
    113.4 MB to de-duplicate the A03 label rows of every requested window, including the 28 training days. Only
    current windows survive `WHERE r.current`.
  - The outer query joins requests and labels again, then left-joins the finished samples back on four keys.
- **Necessary work:** finding each current label's eligible training windows and its share in each; the
  aggregations; `collect_set`.

### 16.2 The candidate and why it is exact

**Change.** Labels are built once and only for current windows (`JOIN m05_requests … WHERE r.current`). Each label
then LEFT JOINs its eligible training totals `h` (same conditions as the reference) and their label rows `d` (same
keys), followed by the same aggregations and expressions.

**Equivalence argument:**
- Requests are unique per (end, width), so the reference's `r JOIN labels` over current requests is exactly the
  distinct current labels.
- Per label, the reference's samples are its qualifying `h` rows (unique per end and width), each LEFT JOINed to
  `d`; the candidate produces the same `(h, d)` rows.
- A label without `h` yields one NULL row, which `count`, `avg`, `stddev_samp` and `collect_set` ignore, exactly like
  the reference's LEFT JOIN to no samples.
- Duplicate `all_windows` rows propagate with the same multiplicity, which is tested.

**Exact differential evidence (VERIFIED, multiset equality both ways, all columns):**

| Test | Result |
|---|---|
| Real 32-endpoint `all_windows` (r6 cells): candidate vs reference | 2,419,404 = 2,419,404 rows; 0 / 0; identical schema |
| New `tests/test_replay_baseline_sql.py` (3 seeds plus duplicates): training ends at 1, 2, 5, 27, 28 and 29 days and a quarter off the time of day; all three widths; incomplete, degraded and zero-denominator training windows; labels absent in history; a current end without history (support 0); non-current requests; other metrics | 0 / 0 |
| `tests/test_replay_cells_gold.py` (whole replay Gold vs `Gold.compute`, m05-v1 and m05-v2) | 0 / 0 |
| Real replay r7a vs `Gold.compute`, endpoints 1–16 | Exact (1,006,161 / 645,155 / 645,155) |
| Receipts r7a/b | Identical to r2–r6: windows `bf40fbba…`, baselines `c933a983…`, bursts `54a6a86e…` |
| Red check: lookback 28 → 29 days in the candidate | Fails (39–63 rows each way) |

### 16.3 Cost (VERIFIED; standalone alternating reference/candidate/reference/candidate in one JVM)

| | Wall | Executor | Shuffle | Plan |
|---|---:|---:|---:|---|
| Reference (runs 1 and 3) | 10.3 / 11.0 s | 40.2 / 39.7 s | 351 MB | 4 scans, 2 SMJ, 6 hash aggregates |
| Candidate (runs 2 and 4) | 10.3 / 9.3 s | **33.5 / 29.4 s** | 329 MB | 3 scans, 1 SMJ, 4 hash aggregates |

**Full 32-endpoint lean replay** (cold JVM; the baseline is not yet its own substage in r6/r7):

| | r6 (reference baseline) | **r7 (candidate)** |
|---|---:|---:|
| Gold total | 123.0 / 131.8 s | **124.3 / 125.1 s** |
| Outside named substages (contains the baseline checkpoint) | 11.7 / 13.2 s | 12.3 / 13.1 s |
| Process-tree RSS peak | 4,350 / 4,578 MiB | 4,422 / 4,444 MiB |
| Shuffle written | 2,131 MB | 2,112 MB |

**Conclusion (honest):**
- The candidate removes real work: −17% to −26% executor time, one scan, one join and two aggregations. It is
  exact.
- On 4 local cores the **wall-time gain is within run-to-run noise**: about 1 s in isolation, none visible in the
  full replay.
- It is kept because it is simple, tested and exact, and it reduces CPU, which matters more as cores and data grow.
  Reverting is one argument (`baseline_impl='reference'`).
- Since r7 the replay ledger records `baseline_impl`, and the baseline has its own `baselines` substage timer. Both
  were added after the r7 runs and do not change the computation.

### 16.4 Remaining Gold cost (r7, ≈125 s) and next work

| Component | Time | Note |
|---|---:|---|
| Committed digests | ≈48 s | `sorted-row-sha256-v1`; contract-bound (O2 would be needed) |
| Assembly, coverage, quality | ≈19 s | One-task skew on the 2026-12-07 24-hour windows; shuffle-partition and skew settings did not help (§13.3) |
| Output computation and write | ≈18 s | Mostly bursts (shared `BURST_SQL` join and rank) |
| Cells | ≈13–16 s | Exact-distinct gap computation; sensitive to cold-JVM warm-up (§15.2) |
| Baseline checkpoint and other | ≈12–13 s | Now near its necessary work |
| Committed duplicate scans | ≈8 s | Required check (A) |

**No remaining no-contract-change local optimization is worth prioritizing.**
- Each candidate left is a few seconds on 4 cores, and two of the last three cycles produced changes within
  run-to-run noise.
- The next useful evidence is a **cluster run on contiguous data**, the planned B1/B3 benchmarks. That shows how
  these costs scale with cores, files and real repeat rates, and whether cold-JVM effects persist in long-lived
  executors.
- Beyond that, the digest (O2) is the only large cost left, and it needs your decision.

## 17. Kubernetes readiness and B′ status (2026-12-12)

A read-only cluster review found that the deployed pipeline is still the legacy frozen-epoch path, not B′. It also found these capacity limits:
- 4 executor cores in total;
- CPU requests at 91% and 81% per node;
- 3.7 GB free on SeaweedFS.

The ~20 GB contiguous replay is re-scoped to B′ step M6 on the GCS warehouse. See the [B′ deployment review](bprime_deployment_review.md).

**M1 update (2026-12-12).** The gap-cell assembler is promoted to `storage/gold_assembly.py`. Its receipts equal the r7
receipts above (windows `bf40fbba…`, baselines `c933a983…`, bursts `54a6a86e…`). M1 is **PARTIALLY QUALIFIED**: R5 was
stopped for runtime, with no failed comparison. The gap-cell path stays unqualified for `m05-v2` on real data. See
the [M1 qualification](m1_qualification.md).
