# Silver processing path and performance

> **Architecture status (2026-12-11).** This describes the implemented legacy `Silver.apply` (frozen epochs, full canonical recomputation per batch). The accepted B′ target replaces it with key-scoped canonical updates on locator-partitioned tables ([data flow §4](../../docs/architecture/data_flow.md#4-incremental-silver), [ADR-008](../../docs/architecture/adr/ADR-008-continuous-slot-incremental-spark.md)).

What one frozen-epoch micro-batch does in Silver, where its time goes, and which optimizations address which cost. The design contracts live in [architecture](architecture.md), [data contracts](data-contracts.md) and [recovery and consistency](recovery-and-consistency.md). The experiment plan is in [performance optimization](../../docs/planning/phase6/performance-optimization.md).

Labels: **VERIFIED** (code, tests or measurement), **INFERRED** (interpretation, not measured directly), **NOT TESTED**. Code references are at commit `2c4a751`.

## 1. Execution path per micro-batch (VERIFIED from code)

The driver (`deployment/node.py:driver`) runs `processing/streaming/runtime.run(available_now=True, gold_mode='epoch')`. Spark reads Kafka from `contract.initial_offsets` with `maxOffsetsPerTrigger = contract.max_offsets` (`processing/streaming/job.py`). Each micro-batch calls `Pipeline.process` (`processing/streaming/pipeline.py`).

| # | Step | Code | What actually happens |
|---|---|---|---|
| 1 | Decode | `processing/streaming/envelopes.py:decode_partition` | Python per Kafka record: JSON envelope, full source-field re-parse, re-render of the expected publisher message, equality check, `normalize_parsed`. A malformed record writes transport-quarantine evidence and fails the batch; the checkpoint is held |
| 2 | Input conflict check | `storage/silver.py:Silver.apply` | `groupBy(row_id)` with a distinct payload count, then `.count()`. **Action 1 decodes everything.** Then `dropDuplicates(row_id).persist()` |
| 3 | Persisted-conflict check (not on the first batch) | same | Join of `incoming` with the **whole** observations table, then `limit(1).count()`. **Action 2 decodes again** (fills the cache). Runs **before** the operation record exists, so it isn't in the Silver operation's time |
| 4 | Counts | same | `groupBy(rejection_reason)` on the cached input |
| 5 | Observations and quarantine | `Silver._step` with `MERGE … WHEN NOT MATCHED THEN INSERT *` | Insert-only MERGE (joins the full target on `row_id`), then a desired-state check (anti-join against the full table). Commit receipt recorded in the operation |
| 6 | Canonical events, mentions, GKG | `canonical_sql` and `MERGE … ON business_key` | Recomputes each canonical relation from **all accumulated observations**: window `row_number`/`count` by `business_key`, a group-by for conflicting payloads, and for GKG a global record-ID-reuse group-by. Persisted, then MERGE (update if changed, else insert), then the desired-state check: **two full `exceptAll`** passes |
| 7 | Accounting | same | Per dataset: status counts (full canonical scan) and the duplicate query (observations scan); GKG adds the reuse count. 7 actions |
| 8 | Head | same | Operation COMPLETE; Silver head with receipts (snapshot vector), counts and source versions |
| 9 | Completion proof | `processing/streaming/control.py:Consumer.advance` | Reads **all** observations and quarantine, repartitions by `file_version_id`, and **re-parses every row in Python** (`source_digests`) to prove per-source counts and digests. Updates `m06:query:<epoch>` and `complete_source_versions` |
| 10 | Gold | `Pipeline._publish` | Runs **once**, in the batch that completes the frozen population (epoch mode) |

Iceberg tables (`storage/silver.py:initialize`):
- Format v2, partitioned by `days(observed_at)`.
- Table properties set only owner and zstd, so MERGE uses the default **copy-on-write** (VERIFIED from table metadata).

Duplicate semantics:
- Identical payloads under one `business_key` collapse to one row (`VALID`, `source_occurrences = n`).
- Different payloads are `DISPUTED`.
- GKG `RECORD_ID_REUSED` is recomputed globally.

## 2. Recovery interaction (VERIFIED from code)

- The micro-batch plan and Silver operation ids are deterministic. A COMPLETE operation is never re-applied.
- `_step` skips any step whose receipt exists. A commit without a receipt is detected through `committed_step` or marked UNRESOLVED.
- The checkpoint is bound to the full contract (`checkpoints.bind`). Replay re-reads the same offsets with the same cap.
- **Replay cost:** a failed batch re-runs decode, validation and every uncommitted step. With one batch per epoch, that's the whole epoch range (INFERRED; no fault was injected in the micro-batch experiments).

## 3. Measurements

**Workload (all runs):** 48 source versions, 99,881 accepted records = 99,881 offsets (3 topics × 3 partitions), slots 2026-12-10 14:00–16:00, processing artifact `a1ff2707`.

**Source:** Iceberg commit times and operation timestamps. Each step's time runs from the operation start, or the previous commit, to its commit, and includes the step's checks. "Outside" = `addBatch` − Silver operation − Gold.

Full data: [`logs/silver-performance/`](../../logs/silver-performance/README.md) (`runs.jsonl`). Originals: `.local-data/a9-silver-maxoffsets-20261211/`.

| Run (batches) | Ingest (observations + quarantine) | Events | Mentions | GKG | Counts | Silver operation | Outside | Gold | Driver |
|---|---|---|---|---|---|---|---|---|---|
| smoa b0 / b1 (50k cap) | 58.9 / 14.9 | 9.9 / 10.5 | 12.5 / 19.7 | 28.6 / 41.9 | 23.7 / 50.8 | 133.5 / 137.7 | 65.5 / 72.8 | 120.8 | 555.0 |
| smob b0 / b1 (99,880 + **1**) | 80.2 / 4.3 | 14.1 / 9.1 | 18.4 / 13.9 | 41.7 / 48.5 | 40.5 / 34.2 | 194.9 / 109.9 | 82.4 / 29.3 | 108.1 | 546.5 |
| smoc (**one batch**, 120k cap) | 82.9 | 14.3 | 15.9 | 72.7 | 46.3 | 232.1 | 88.3 | 114.0 | 459.3 |

All times are in seconds.

Copy-on-write evidence (VERIFIED, Iceberg snapshot summaries):
- In smob's 1-record batch, every canonical row was deleted and rewritten: events 19,584 → 19,585, mentions 41,879 (unchanged content), GKG 38,415 rows (285 MB out and in).
- Each table has only 1–2 data files: a 2-hour workload falls in one or two day partitions, so any match rewrites the whole table.
- Row size: observations about 3.1 KB, GKG about 7.4 KB.

Memory: Cloud Monitoring, non-evictable, 60 s samples.
- Driver pod: 2.0–2.3 GiB.
- Worker pods: 4.0–4.3 GiB each, including the 3g executor.

## 4. Bottlenecks, ranked

| Cost | Evidence | Scales with |
|---|---|---|
| Canonical recompute plus full copy-on-write rewrite of 3 tables | 71.5 s on a 1-record batch (VERIFIED); 103 s in smoc | Accumulated rows and bytes (GKG dominates) |
| Count and duplicate queries (7 actions, 3 more observation scans) | 24–51 s per batch (VERIFIED) | Accumulated rows |
| `Consumer.advance` Python re-parse of all accumulated Silver | Bounded by 29.3 s "outside" time on the 1-record batch (VERIFIED interval; attribution INFERRED) | Accumulated rows |
| Decode twice (steps 2 and 3, or 2 and 4) | About 0.5 ms per row per pass, so about 50 s per pass per 100k rows (INFERRED from intervals) | New rows |
| Observations scanned about 10 times per batch | Code (VERIFIED); per-scan cost NOT TESTED | Accumulated rows |
| GKG step variance: same work took 41.7 / 48.5 / 72.7 / 87.0 s | VERIFIED intervals; cause NOT TESTED | — |

A one-record micro-batch still cost 109.9 s of Silver plus 29.3 s outside, because steps 3 and 5–9 operate on everything accumulated.

Task-level CPU, shuffle, spill, GC and skew are **NOT TESTED**: the Spark UI is disabled and no event logs exist.

## 5. Optimization approaches (not interchangeable)

| Approach | What changes | Removes | Doesn't remove | Status |
|---|---|---|---|---|
| Larger micro-batch cap | Planner only: `--max-offsets` above the range | Repeated accumulated work of extra batches | Any cost inside a single batch | **Done:** `2c4a751`; smoc driver 459.3 s against 546.5–555.0 s (VERIFIED) |
| Decode once and fewer Spark actions | Persist before the first validation action; merge the count, duplicate and validation queries | One decode pass; several full scans | Full recompute and rewrite | Proposed, not implemented |
| Canonicalize once per frozen epoch | Batches write observations and quarantine with receipts; canonical tables and Gold run once after the last batch | Repeated canonicalization when an epoch needs several batches | First-time recompute; decode | Proposed. Changes the Silver operation and receipt protocol; needs review |
| Incremental canonicalization | Recompute only `business_key`s touched by the batch; merge or update only those files | Full recompute and rewrite per batch | — | **Out of scope:** the owner ruled out incremental Silver; needs an explicit decision |

## 6. Comparing Silver content across domains

Use multiset `exceptAll` in both directions with duplicates preserved, on pinned snapshots. Exclude only `ingested_at`, which is processing metadata: `Pipeline.process` sets it to the frozen batch's `created_at_utc`. On 2026-12-11, livea, smoa, smob and smoc were identical on that basis (VERIFIED). The procedure is in the [optimization guide §7](../../docs/planning/phase6/performance-optimization.md#7-correct-cross-domain-content-comparison).
