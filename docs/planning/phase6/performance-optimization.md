# Performance baseline and optimization experiments

> **Architecture status (2026-12-11).** These experiments optimize the **legacy frozen-epoch** Silver and serving path. The accepted B′ target ([ADR-008](../../architecture/adr/ADR-008-continuous-slot-incremental-spark.md)) removes cumulative epochs, per-batch full canonicalization and whole-generation serving from the live path, so planned items E-S5 to E-S7 apply only while the legacy path is in use. B′ qualification follows the [B′ protocol](../experiment_plan.md#b-latency-and-qualification-protocol).

Silver and Serving performance work: the baseline, finished experiments and the next ones. The general method (controls, repetitions, reporting) is in [methodology](methodology.md). What Silver does and where the time goes is in [Silver processing and performance](../../../storage/docs/silver-performance.md). Run commands are in the [cluster operations guide](../../operations/cluster_operations.md).

Status values: PLANNED, RUNNING, PASSED, FAILED, DEFERRED. Snapshot date: 2026-12-11.

## Recommended execution order

1. **E-S4 Spark event logging and task metrics:** measure before changing Silver.
2. **E-S5 decode once and merged count/validation queries** (low risk).
3. **E-S6 `Consumer.advance` verification optimization.**
4. **E-S7 canonicalize once per epoch:** only if epochs exceed the cap.
5. **Incremental canonicalization:** only after an explicit decision (currently ruled out).

E-S1, E-S2 and E-S3 are done (below).

## Baseline (VERIFIED)

Workload: 48 source versions, 99,881 records and offsets, artifact `a1ff2707`.

| Configuration | Driver | Silver op | Gold | Batches |
|---|---|---|---|---|
| Cap 50,000 (smoa) | 555.0 s | 271.2 s | 120.8 s | 2 |
| Cap 120,000, fixed planner (smoc) | 459.3 s | 232.1 s | 114.0 s | 1 |

Per-step data: [`logs/silver-performance/runs.jsonl`](../../../logs/silver-performance/README.md).

## E-S1: micro-batch cap 50k vs 120k (PASSED, with a defect found)

- **Hypothesis:** fewer micro-batches remove repeated accumulated Silver work.
- **Controls:** same 48 source versions, Bronze SHA-256s and window ([2026-12-10 14:00, 16:00)), image and artifact. Only the cap varies.
- **Procedure:** new domain, then `prepare --execute -- epoch --domain D --create-start 20261210140000 --cutoff 20261210160000 [--max-offsets N]`, then stage-contract, driver and reference only.
- **Result:**
  - smoa: 2 batches, as expected.
  - smob: the requested 120k was clamped to 99,881, so it ran 2 batches (99,880 + 1). The 1-record batch cost 109.9 s of Silver plus 29.3 s outside.
- **Content:** identical across livea, smoa and smob (§7).
- **Evidence:** `.local-data/a9-silver-maxoffsets-20261211/` (`LOG.md`).

## E-S2: planner cap defect (PASSED; fixed in `2c4a751`)

**Before:**
- `frozen_max_offsets` froze the smaller of the accepted record count and the cap: different units.
- Spark splits `maxOffsetsPerTrigger` across partitions as `floor(limit × size / total)`. A cap equal to the range leaves a remainder. smob lost 1 offset on `events:2`.
- A model of that split reproduces every recorded first-batch boundary (`compare/proration.txt`).

**After (VERIFIED in code and tests, `tests/test_planner.py`):**
- The requested cap is frozen as given. The default is 50,000. Values outside 1–200,000, or non-integers, are refused before admission or any Kafka write. Stage-contract validation refuses them too.
- The admitted offset range stays the only input boundary: exclusive range proof, `availableNow` from `initial_offsets`, publication limits.
- Any cap strictly above the offset distance gives one batch.

## E-S3: one-batch confirmation `smoc` (PASSED, 2026-12-11)

- **Gates (all passed):**
  - 48 sources and Bronze SHA-256s identical to livea epoch 2;
  - distance 99,881 = accepted, exclusive;
  - per-partition sizes identical;
  - frozen cap 120,000;
  - predicted remainder 0.
- **Result:**
  - 1 micro-batch;
  - driver 459.3 s (−17% against smoa);
  - Silver plus outside work 320.4 s against 409.3 s;
  - reference PASS 6/6;
  - workers 4.0 and 4.2 GiB, driver 2.1 GiB.
- **Content:** Silver equals smoa, smob and livea excluding `ingested_at`. Gold equals smoa and smob excluding `generation_id`.
- **Caveats:**
  - smoc's GKG step took 72.7 s, against 41.7 s for the same work in smob. The cause is NOT TESTED.
  - The driver failed to record executor placement (URLError). It was recovered afterwards from the worker pages.
- **Recovery trade-off (INFERRED):** a mid-batch failure replays the whole 99,881-offset range, about 320 s plus Gold. With 50k batches, the worst case is about 210 s.

## E-S4: Spark event logging and task metrics (PLANNED)

- **Objective:** per-action CPU time, executor run time, shuffle read and write, spill, peak execution memory, GC, task-duration distribution and skew. Also: which Spark jobs belong to which Silver step, and why GKG time varies.
- **Constraint (VERIFIED):** deployment `spark.json` is filtered by `storage/spark_config.py`, which rejects `spark.eventLog.*`. Changing that file changes the processing artifact. Driver Job injection needs a deployment code change.
- **Procedure:** use a separate replay pod whose Spark session enables `spark.eventLog.enabled=true` and `spark.eventLog.dir=file:///<scratch>`. Run the Silver statements against a **scratch namespace** seeded from smoa's snapshots, with no control-plane writes and existing domains untouched.
- **Analysis:** parse the event log JSON (`SparkListenerTaskEnd` metrics, `SparkListenerJobStart` descriptions); group by job description or call site.
- **Metrics:** per step, the list above plus input bytes and records, and Iceberg files read and written.
- **Acceptance:** none on content; scratch writes only, scratch namespace removed afterwards with approval.
- **Risk:** cluster CPU contention; run it when no epoch is running.

## E-S5: decode once and merged count/validation queries (PLANNED; needs a Silver code change and review)

- **Hypothesis:**
  - Persisting `incoming` before the first validation action removes one decode pass: about 50 s per 100k rows (INFERRED).
  - Merging the 7 count and duplicate actions and the observation scans saves part of the 24–51 s count time.
- **Correctness acceptance:**
  - Silver and Gold content equal to the baseline (§7);
  - operation counts and `canonical_counts` identical;
  - reference 6/6;
  - receipts and recovery tests unchanged;
  - fault-injection tests in `tests/` still pass.
- **Risk:** caching raises executor memory. Workers already peak at 4.0–4.3 GiB of an 8Gi limit with a 3g executor. The processing artifact changes, so this needs a **new domain**.

## E-S6: `Consumer.advance` verification optimization (PLANNED; design review first)

- **Hypothesis:** the completion proof re-parses all accumulated Silver each batch, bounded by 29.3 s at 99,881 rows.
- **Options:** restrict re-parsing to source versions touched by the batch, or compute the digest once per batch and persist it.
- **Risk:** the completion proof is a correctness control (ADR-004 source-row accounting). Any change must keep exact per-source count and digest equality and survive replay.

## E-S7: canonicalize once per frozen epoch (DEFERRED)

- **Design:**
  - Each micro-batch writes observations and quarantine only, with durable per-batch receipts.
  - After the last admitted batch, canonicalize accumulated Silver once, then run Gold once.
- **Benefit:** only when an epoch needs more than one batch. With E-S2 the measured workload already runs as one batch.
- **Recovery:** a new epoch-level step and receipt. A crash between the last batch and canonicalization must resume from receipts. The reference and verification gates must keep reading complete canonical Silver.
- **Risk:** high (Silver protocol, `Consumer.advance`, heads, reference expectations).

## Serving bounded-memory export (PASSED, live, 2026-12-11)

Commits `43c898e` and `464158f`, image 6 and later. Two-pass streaming publication, documented in the [phase 4 module](../../modules/phase4.md).

**Isolated qualification** (separate ClickHouse database, 1,213,808 rows):
- container peak 3,307 MiB including page cache, working set 2,722 MiB;
- JVM 2,417 MiB, Python 515 MiB;
- ClickHouse 984 MiB;
- publish 393.7 s (3,083 rows/s).

**Production livea epoch 2:** non-evictable peak 3,439 MiB against the 6Gi limit. Content was equal to the qualified copy.

**Evidence:** `.local-data/serving-live-qual/`, `.local-data/a9-e2-serving-20261211/`.

**Open item:** the Grafana reader's `limit=1000000` silently truncates results. Verification fails closed above 1M rows per table, but the fix isn't implemented.

## 7. Correct cross-domain content comparison

The comparison job is `.local-data/a9-silver-maxoffsets-20261211/checks/compare.py`, launched by `launch_cmp*.py`: a pod from the serving Job template with an `emptyDir` instead of the epoch PVC, so it makes no writes.

1. **Gold:** read through `Gold.read()`, pinned to each accepted generation's snapshot and `generation_id`. Exclude only `generation_id`.
2. **Silver:** read each final Silver operation's receipts (`versionAsOf`). Exclude only `ingested_at`.
3. **Compare:** `a.exceptAll(b)` and `b.exceptAll(a)` counts, which preserve duplicate multiplicity. A passing reference in each domain doesn't prove two domains are equal.
4. **When rows differ:** find the differing columns, then group the extra rows by `window_end` and compare contract `ends` and `as_of` before calling it a content mismatch. livea epoch 2 has an extra 15:00 window end; its extra Gold rows are exactly the 15:00 rows.
5. **Inputs:** compare source-version ids (contract `publications` **keys**; the values are per-epoch replay ids), Bronze SHA-256s, the exclusivity result and per-partition range sizes from `prepared/<key>/input.json`.
