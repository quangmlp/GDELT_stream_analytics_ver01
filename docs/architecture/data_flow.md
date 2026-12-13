# End-to-end data flow, consistency and recovery (B′)

**Status:** target design, accepted under [ADR-008](adr/ADR-008-continuous-slot-incremental-spark.md) (2026-12-11).
**Not deployed.** Local implementations (2026-12-12): the §6 historical bootstrap (`storage/bootstrap.py`, [M6 record](../verification/m6_bootstrap_qualification.md)), which writes the §3 slot-ledger rows below `W` (`storage/sql/bprime-ledger.sql`); and the §3 ledger plus the §4 incremental Silver slice (`storage/ledger.py`, `storage/silver_incremental.py`, `processing/streaming/incremental.py`), which is **not qualified**: the incremental-versus-full-rebuild comparison has not run ([interim M3/M4 record](../verification/m3_local_incremental_qualification.md)). The handoff is not implemented.
- The running attempt-9 deployment uses the legacy frozen-epoch path described in §12.
- This is the single end-to-end data-flow document. Gold algorithms are specified in
  [window computation](window_computation.md); the serving contract in the
  [Phase 4 module](../modules/phase4.md#b-target-serving-contract-m05-v3).
- The pre-B′ version of this document is in Git at commit `2c4a751`. It covers the Phase 1–4 design, writer fencing,
  generation acceptance and the Candidate-B comparison.

Evidence labels:

| Label | Meaning |
|---|---|
| **[P]** | Proven from code or by argument |
| **[A]** | Assumption |
| **[Q]** | Requires a qualification measurement |

## 1. Overview

```text
 slot s ready at GDELT ──► detect (lastupdate*.txt) ──► download + MD5 + validate ──► Bronze object (GCS, create-only)
     ──► Kafka rows (3 topics × partitions) ──► completion marker in slot ledger (per file version)
     ──► Spark micro-batch(es):
           observations append → key-scoped canonical → ledger: consumed(v), changed quarters Q*
           → occ / cells for Q* (+ successor gaps) → dirty endpoints
           → endpoint Gold per width (15m, 1h, 24h independently) → Iceberg commit
           → ClickHouse revision rows → count check → release row
     ──► Grafana query over released views
```

- **Unit of completeness:** a source file version `v = (dataset, feed, slot, file_version_id)`. There are 6 per slot:
  export, mentions and GKG, each for `main` and `translingual`.
- **Unit of publication:** an endpoint `(scope, window_end, width_minutes)`.

## 2. Source acquisition and detection

- **Fast detection.**
  - Poll `lastupdate.txt` and `lastupdate-translation.txt` at a short interval. The target is 10 s; the deployed
    legacy supervisor uses a 30-minute delay and 900 s polling.
  - Each file lists 3 entries with size, MD5 and URL.
  - Acquire new versions at once: download, check MD5, validate the ZIP, create the Bronze object.
- **Gap recovery.** On startup, on a detected gap (newest slot later than the last acquired slot + 15 min) and
  periodically:
  - read `masterfilelist.txt` and `masterfilelist-translation.txt` through the existing incremental `index_cache`
    (range reads);
  - acquire the missing slots oldest-first within the lookback (currently 2 h).
- **Absent upstream slots** are recorded as missing. They feed `missing_sources` and `source_complete`; they are
  never treated as zero.
- **Outages longer than the lookback** become an explicit historical or recovery request (§6.4).

## 3. Slot ledger and Kafka completion markers

The PostgreSQL slot ledger is the durable source state. One row per source version `v` holds:

| Field | Meaning |
|---|---|
| Identity | `dataset`, `feed`, `slot`, `file_version_id`, Bronze URI, SHA-256 |
| `state` | `ACQUIRED → PUBLISHED → CONSUMED`, or `MISSING` / `HISTORICAL_COMMITTED` |
| `expected_records` | Validated lines published, plus counted parser rejects |
| Per-partition offsets | `{topic, partition, first_offset, last_offset, count}` from delivery reports |
| Consumption | Consumed counts, the stream batch that consumed it, reject and quarantine counts |

**Publisher (marker writer):**
1. Produce all rows of `v` (idempotent producer, `acks=all`, cursor resume).
2. Flush. Any unresolved delivery fails closed. These behaviours exist today.
3. Build the per-partition ranges from the delivery reports.
4. Write the marker (`PUBLISHED`) **after** the flush.

**Consumer (streaming application).** It sets `CONSUMED` only when both hold:
- the distinct `row_id`s landed in observations plus quarantine for `v` equal `expected_records`, with matching
  `file_version_id`;
- the stream's committed offsets are at or above `last_offset` on **every** partition in the marker.

Implementation note ([ADR-010](adr/ADR-010-thin-silver-observation-index.md)): beyond the count rule, the consumer
also proves content. Once a version's landed count equals the marker's accepted count, its Bronze archive is read
once; the publisher digest is recomputed over the landed row numbers and each landed row's `payload_hash`
(quarantine: source fields) must equal the Bronze re-derivation.

**Cross-topic and cross-partition ordering is not relied on [P].**
- A marker seen before its data leaves `v` `PUBLISHED` until later batches land the rows.
- A marker's arrival alone never finalizes an endpoint.

**Error cases:**

| Case | Handling |
|---|---|
| Duplicate publication (publisher restart, re-send) | Same deterministic `row_id` = `identity(version, row_number)`, deduplicated in Silver. A repeated marker must be identical; any difference raises an alarm and blocks the affected endpoints |
| Partial publication | No marker, so `v` is never `CONSUMED`. Endpoints needing `v` stay unfinalized, or are published at the lateness deadline with `source_complete = false` |

## 4. Incremental Silver

### 4.1 Logical design: key-scoped canonicalization [P]

`canonical_sql` (`storage/silver.py`) computes a key's canonical row from its observations only:
- `row_number` and `count` are partitioned by `business_key`;
- `conflicts` are grouped by `business_key`;
- for GKG, the `RECORD_ID_REUSED` flag comes from all observations sharing `gkg_record_id`.

Let Δ be a batch's new observations. Observations are insert-only. Define the touched set:

```
K_Δ = keys(Δ) ∪ { k : rec(k) ∈ records(Δ) }        (the second part is GKG only)
```

- Every key outside `K_Δ` has unchanged inputs, so its canonical row is unchanged.
- Recomputing `canonical_sql` over the observations of `K_Δ` therefore reproduces the full recomputation exactly.
- Restricting to `K_Δ` keeps all rows of every affected record ID, because every key sharing such a record ID is in
  `K_Δ`. That makes the GKG reuse closure one hop.

The full `canonical_sql` over all observations remains the independent oracle.

**Thin observation index ([ADR-010](adr/ADR-010-thin-silver-observation-index.md), 2026-12-13).** Observations hold no
payload: key, `payload_hash`, choice-order columns, `gkg_record_id` and the Bronze locator (`file_version_id`,
`row_number`). Per key of `K_Δ`, occurrences, distinct hashes and the first occurrence come from the index. The
chosen row's payload comes from Δ or the key's existing canonical row: the previous canonical row is the first of
the prior occurrences, so the new first is one of the two [P]. Bronze is read only to verify a key becoming
DISPUTED, to compare a repeated hash with a prior non-canonical representative (hashes never prove equality), or for
a chosen row held by neither. The same key-scoped step serves the historical/rebuild writer. The oracle
`canonical_sql` runs over Bronze-derived full rows (ADR-004 D3 V2 as amended).

### 4.2 Physical design: locator partitioning

Logical key scoping does not limit Iceberg file work. Business keys are hashes, so min/max statistics can't prune them,
and an unpartitioned `MERGE` scans every file. Observations and canonical tables are therefore partitioned by a
**key-derived locator**. All rows of a business key, and all keys of a GKG record ID, land in one partition **by
construction**:

| Dataset | Locator | Why every row of a key maps to it |
|---|---|---|
| events | `truncate(event_id, 1_000_000)` | The key is `str(event_id)`, so the locator is a function of the key [P]. Partition skew depends on GLOBALEVENTID growing over time [A] |
| mentions | `days(observed_at)` | The key is `identity('mention-v1', equality)` over the full typed field vector, which includes the mention time. Same key means same payload, so the same `observed_at` [P] |
| gkg | `record_day` = the date prefix of `GKGRECORDID` | The key includes `record_id`, so the locator is a function of the key, and all keys of one record ID share it [P]. The prefix format, including translingual IDs, must be confirmed in data [A][Q]. Unparseable IDs go to a fixed fallback partition, which is still deterministic |

`quarantine` is partitioned by ingestion day; it never feeds canonicalization.

**Write path per micro-batch and dataset:**
1. **Observations:**
   - anti-join Δ on `row_id` against observations, filtered by `file_version_id ∈ versions(Δ)` and
     `locator ∈ locators(Δ)`;
   - append the remainder (new files only).
2. **Probe:** read only the key and `gkg_record_id` columns of canonical partitions in `locators(Δ)`.
3. **New keys (expected to be the majority [Q]):** `canonical_sql` over Δ, then append.
4. **Existing keys (rare):** read their observations (locator-pruned), recompute, then `MERGE` with
   **merge-on-read**. Matched rows produce delete files, not data-file rewrites.

**Distinguishing logical from physical work.** Logical work is proportional to `K_Δ`. Physical work is:
- the files of the touched locator partitions that must be opened;
- delete files written;
- later compaction rewrites.

**[Q]: these must be measured during qualification** (scanned bytes and files, delete files, rewrite amplification).
Partition pruning is not assumed to be free.

### 4.3 Changed-quarter output

Every Silver batch records `Q*`: the old and new `floor15(observed_at)` of every canonical row it inserted or changed.
This includes status transitions (VALID ↔ DISPUTED). For events turning DISPUTED, it also includes the quarters of
their mentions (rule (c) and the mention filter). `Q*` drives Gold (see window computation).

## 5. State ownership

There is a single writer per state.

| State | Writer | Store |
|---|---|---|
| Bronze objects | Ingest service | GCS bronze bucket |
| Cursor and markers (`PUBLISHED`) | Ingest service | PostgreSQL |
| Consumed state, `Q*`, dirty endpoints, stage markers | Streaming application | PostgreSQL |
| Kafka logs | Ingest service (producer) | Kafka PVC |
| Spark checkpoint | Streaming driver | Persistent volume (GCS after qualification) |
| Silver tables | Streaming application. Historical batch only before handoff (§6) | Iceberg on GCS |
| Gold `occ` / `evidence` / cells / endpoints | Streaming application, including corrections | Iceberg on GCS |
| ClickHouse revisions and releases | Streaming application | ClickHouse |
| Telemetry `stage_events` | All services, append-only | ClickHouse `gdelt_ops` |

## 6. Historical bootstrap and live handoff

### 6.1 Cutover contract

| Element | Definition |
|---|---|
| Historical watermark **W** | A quarter-hour boundary fixed when the bootstrap starts. The bootstrap covers source slots `< W`. Preferred qualification workload: `[W − 28 days, W)`. Bronze bytes are measured at selection; the earlier ~40 GB figure is an estimate only |
| Committed through W | Every source version with `slot < W` is either `HISTORICAL_COMMITTED` in the ledger, with batch-application commit evidence (Iceberg snapshot ids and per-version counts), or `MISSING` |
| First live slot | **W.** During the bootstrap the ingest service keeps acquiring slots `≥ W` into **Bronze only**. At handoff it publishes them to Kafka in slot order (catch-up), then continues live. The streaming query starts at the per-partition end offsets recorded in the ledger at handoff, not at `earliest`, because the topics may hold legacy epoch data |
| Missed or late slots | After handoff, every newly found version, including a late slot `< W`, travels through Kafka and is processed by the streaming application as a correction. The `masterfilelist` gap recovery of §2 finds them |
| Duplicate publication | The publisher refuses versions already `HISTORICAL_COMMITTED` or `CONSUMED`. Any duplicate that still reaches Kafka is removed by `row_id` deduplication |

### 6.2 Serialized writer

- **Before handoff:** the historical batch application is the only Silver/Gold writer, and the streaming query is not
  running. It uses the same transformation code: `normalize`, `canonical_sql`, the cell builders, the endpoint
  assembler.
- **After handoff:** the streaming application is the only writer.
- **Later historical extensions** run either through Kafka (bounded replay) or with the streaming query stopped
  (stop → batch → restart from the checkpoint). Historical and live writers never run concurrently on one namespace.

### 6.3 Isolation

The bootstrap may use the whole Spark Standalone cluster, because live streaming has not started. A separate node pool
is not required and is not approved without measured contention.

### 6.4 Capacity during catch-up [Q]

Slots `≥ W` wait in Bronze, not Kafka, so the bootstrap duration does not stress Kafka retention. Catch-up publication
must fit the Kafka PVC (10 Gi). Retention is set to about 72 h, segments roll about every 6 h, and producer compression
is enabled once its ratio is measured.

## 7. Commit and recovery model

### 7.1 Semantics

- **Spark checkpoint.** Batch `n`'s offsets are written to the offset log before execution; the commit log after
  `foreachBatch` returns. On restart, an uncommitted batch re-runs with the **same offsets and `batchId`**. This is
  **at-least-once execution**. `foreachBatch` is not exactly-once by itself.
- **No stateful Spark operators.** All state is in Iceberg and PostgreSQL, so the checkpoint holds only offsets,
  commits and source metadata. It lives on a persistent volume, never ephemeral storage.
- **What is claimed: exactly-once observable analytical results.**
  - Every released revision equals the result of processing each source record once.
  - Each endpoint has exactly one visible released revision.
- **How the claim is met:**
  - deterministic identities;
  - per-source completion evidence;
  - stage-level commit markers;
  - durable checkpoints;
  - idempotent recomputation;
  - complete endpoint revisions;
  - periodic independent reconciliation.
- **Idempotent sink effects** come from the markers and recomputation below. Exactly-once processing is not claimed.

### 7.2 Steps inside `foreachBatch(batchId)`

Each Iceberg commit carries snapshot properties `gdelt.stream`, `gdelt.batch` and `gdelt.step`, reusing the existing
`execute()` / `committed_step()` receipt mechanism. Each step checks its own marker first. Every derived step
**recomputes from committed upstream state** and never increments.

| # | Step | Commit boundary |
|---|---|---|
| 1 | Observations and quarantine append (deduplicated) | Iceberg ×2 |
| 2 | Canonical: new-key append and/or merge-on-read MERGE | Iceberg ×3 |
| 3 | Ledger: consumed counts, `Q*`, dirty endpoints | One PostgreSQL transaction keyed by `(stream, batchId)` |
| 4 | `occ`, `evidence` and cells for affected quarters | Iceberg, per-quarter overwrite |
| 5 | Endpoint Gold for each ready or dirty `(E, w)`, independently per width | Iceberg. The revision is bound to the Gold snapshot |
| 6 | ClickHouse: missing evidence quarter revisions, then the revision's rows | ClickHouse INSERTs |
| 7 | Count verification, then the release row | ClickHouse |
| 8 | Return | Spark commit log |

### 7.3 Failure matrix

| Failure point | Recovery | Visible effect |
|---|---|---|
| Publisher interrupted | Cursor resume after the last acknowledged row. The marker is written only after a full flush | Delay only |
| Partial Kafka publication | No marker, so `v` is not `CONSUMED`. The endpoint waits, or publishes `source_complete = false` at the deadline | Labeled incompleteness |
| Duplicate Kafka publication | `row_id` dedup. Identical-marker check | None |
| Driver restart (any point) | Re-run the uncommitted batch with the same offsets. Steps with markers skip; others recompute | Delay |
| Silver committed, then driver failure | Steps 1–2 skip. Steps 3–7 recompute from committed Silver | Delay |
| Gold committed, then driver failure | Step 5 skips. Step 6 reads the revision from the Iceberg snapshot in the marker | Delay |
| ClickHouse partial insertion | The unreleased revision is invisible. Retry with the next deterministic attempt (see the serving contract). Orphans are cleaned off-path | None |
| Release-marker failure | Recount the revision. If complete, insert the release; otherwise start a new attempt. Duplicate release rows are harmless | Delay |
| PostgreSQL interruption | Catalog and ledger commits fail. The batch fails, the query restarts and replays | Delay |
| GCS commit interruption | No snapshot is created, so the step replays. FileIO retries transient errors [Q] | Delay |
| Late data or late slot | Changed quarters, successor gaps, dirty endpoints and baseline dependents, then new revisions | Corrected revisions |
| Persistent bug or poison data | The query stops (fail-closed). Silver stays intact and nothing partial becomes visible | Freshness alert |
| Kafka offsets expired or checkpoint lost | Alert. Restore from Bronze (§6.1 duplicate rules) | Explicit recovery |

## 8. Reconciliation (replaces in-line reference rebuilds)

Off the freshness path, a batch application periodically runs the full single-pass oracle: `Gold.compute`, policy
`m05-v2`, densified. It runs over Silver at a pinned snapshot for selected endpoints and compares with the released
revisions.

- Integers, strings and eligibility must match exactly. Doubles use the tolerance in window computation.
- Source-row accounting follows [ADR-004](adr/ADR-004-validation-and-identity-contracts.md): Bronze rows = Silver
  observations + quarantine.
- Mismatches raise an alarm and open a correction. They are never "fixed" by editing served rows.

## 9. Retention and maintenance

| Item | Rule |
|---|---|
| Kafka | About 72 h `retention.ms`, a `retention.bytes` cap, about 6 h `segment.ms`. Compression after measurement. Bronze is the archive |
| Iceberg snapshots | Daily expiry, keeping ≥ 48 h. `write.metadata.delete-after-commit.enabled=true` and a bounded number of previous metadata versions |
| Compaction | Daily data-file and position-delete compaction on closed partitions, as a batch job outside live locators |
| `occ` | 48 h. Older corrections rebuild it from canonical Silver |
| ClickHouse | Superseded or orphaned revision clean-up off the critical path. The retention period is decided after measuring bytes per day |
| Checkpoint | Persistent volume. Never deleted while a query identity is live |

## 10. Infrastructure validation required before cutover [Q]

- **Iceberg on GCS:** `GCSFileIO` with the Workload Identity binding of the Spark pods. Lake bucket separate from the
  create-only Bronze bucket. Covers create, append, merge-on-read, delete files, compaction, expiry, commit-latency
  percentiles and concurrent-commit behaviour.
- **PostgreSQL JDBC catalog** pointer swaps under retries.
- **Checkpoint persistence** across driver pod replacement.
- **Kafka disk sizing** with compression.

## 11. Relation to the coursework

- Historical and incremental ingestion through Kafka: incremental through Kafka; history reads Bronze directly (A4).
- Distributed batch and stream processing: Spark workers on separate nodes.
- Checkpointing and recovery: §7.
- Late data: §4.3 and window computation.

The requirement mapping is in [requirements](../project/requirements.md).

## 12. Legacy frozen-epoch path (migration and experiments only)

Each epoch:
- freezes a source range;
- publishes it to Kafka with an exclusive offset range;
- runs the `availableNow` driver into a fresh per-epoch Silver namespace, with Gold once per epoch (ADR-006 option A);
- runs the reference rebuild;
- runs whole-generation serving and verification as manual Jobs.

It stays runnable until B′ passes qualification (ADR-008 A2). Operations are in the
[cluster operations guide](../operations/cluster_operations.md). Older documents link here for the legacy writer-ownership/fencing and commit/publication protocol. Those sections are preserved verbatim in this file's pre-B′ version at Git commit `2c4a751`. Design history is in
[ADR-003](adr/ADR-003-frozen-epoch-kubernetes-deployment.md) and the [deployment design](deployment_design.md).
