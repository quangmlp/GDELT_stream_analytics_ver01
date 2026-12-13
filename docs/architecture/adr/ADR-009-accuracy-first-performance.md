# ADR-009: Accuracy first; performance comes from removing redundant work

- Status: **Accepted** for the principle (§Decision 1–3, 2026-12-12). O1 **Accepted for the experimental replay
  Gold path** (2026-12-12, see §O1 status) **and extended to the Gold core's bulk publication and the M6 bootstrap**
  (2026-12-13, see §O1 scope extension). O2 **Accepted for new B′ namespaces** (2026-12-13, see §O2
  status). O3 remains **Proposed**; O4 is resolved by ADR-010.
- Date: 2026-12-12.
- Decision owner: project owner/user.
- Approval evidence: owner, 2026-12-12: "yes i want to keep accuracy guarantees and continue removing redundant
  work". It answers the trade-off question "is this our trade-off to keep the accuracy rather than speed? or we have
  overcomplicated the work, made some redundant check?". The replay objective (Decision 3) restates the owner's
  instruction of the same day: "2 minutes to process a whole 20-100gb replay".
- Relates to: [ADR-008](ADR-008-continuous-slot-incremental-spark.md) (A9 exact distinct counting, A10 sparse
  `m05-v3`, A14 evidence by reference, A18 periodic reconciliation, A19 live latency SLO),
  [ADR-006](ADR-006-incremental-gold.md) (approximate distinct counts rejected),
  [ADR-004](ADR-004-validation-and-identity-contracts.md) (identities, source-row accounting). Amends none of them.

## Context

Silver and Gold take most of the measured runtime ([end-to-end assessment](../../verification/e2e_performance_assessment.md)).
Two kinds of cost were found:

1. **Cost that buys accuracy or provenance.** Exact distinct counts, canonical deduplication with conflict detection
   (`DISPUTED`), raw-line provenance in Silver, and a content hash of committed Gold.
2. **Redundant work.** Measured on real data:
   - Silver decoded files several times and shuffled full rows; bulk replay gives identical output 4.6× faster.
   - Gold re-expanded every row into every window; gap cells complete all 32 endpoints, where the old computation
     ran out of memory.
   - Gold wrote dense baselines and embedded evidence arrays, which the accepted contract already removes.
   - Gold hashed every output twice and streamed every hash through the driver.

## Decision

1. **Accuracy guarantees are not traded for speed.** Exact distinct counts (A9), canonical semantics, the sparse
   contract's exact projection (A10), identities and source-row accounting (ADR-004), late-data correction,
   idempotent retries and a verified content identity for every committed Gold output stay mandatory. Approximate
   counting, sampling instead of complete checks, and dropping duplicate-key or completeness checks are **not**
   acceptable optimizations.
2. **Performance work removes redundant work first.** Before an optimization is adopted, three things are required:
   - **Equivalence:** identical results against the existing implementation as oracle (exact multiset equality,
     B′ float profile only where an ADR already allows it).
   - **Guarantees:** a statement of which guarantee each removed check provided and what now enforces it.
   - **Measurement:** before and after timings on the same real input.

   Expensive differential checks (full oracle comparisons) belong in tests, qualification runs or periodic
   reconciliation (A18), not in every run.
3. **Historical replay throughput is a project objective, not an SLA.** The objective is to replay 20–100 GB of
   compressed Bronze end to end (Bronze through verified Gold and serving) in about 120 s. It is separate from the
   live latency SLO (A19), and neither is claimed until measured.

## Open decisions (each needs owner approval; O1 approved for the replay path, see below)

| # | Choice | Saves (measured locally, 32 slots) | Guarantee impact |
|---|---|---|---|
| O1 | Replay Gold persistence `lean`: one duplicate-key scan and one content hash of the **committed** snapshot, plus count = the commit's added records; the in-memory pre-write hash moves to offline audit (`full` mode) | Gold 231 s → 164–167 s with O1 (two repeated runs; assessment §12.5) | Receipt value unchanged; it no longer proves that the writer stored exactly the computed rows; offline `full` audit does |
| O2 | Receipt hash definition: an order-independent hash aggregated in Spark, with no global sort and no driver streaming | ≈58 s of hashing per 32-slot replay (estimate) | Contract change (`sorted-row-sha256-v1`); consumers, serving and existing receipts are affected |
| O3 | Full content verification on every replay vs a periodic audit | Up to the remaining hash cost (estimate) | Weaker per-run detection of storage corruption |
| O4 | Silver stores GKG content twice (observations and canonical GKG) | ≈12 s of writing and 755 MB per 32 slots (measured write) | Silver storage contract |

## Consequences

- Speedups that relax a guarantee are refused or brought here as an explicit decision.
- Every optimization carries its equivalence evidence and the guarantee mapping in the assessment document.
- The legacy paths (`Gold.compute`, `Gold.run`, the current Silver path) remain the reference implementations until
  the replacement is qualified.

## Alternatives considered

- **Approximate distinct counts (HyperLogLog):** cheaper, but changes the published metrics. Rejected, as in ADR-006.
- **Lambda architecture (batch plus speed layer):** two analytics implementations that must agree exactly. It does
  not reduce replay work. Not adopted (ADR-008 chose one continuous path).
- **Merging the Silver and Gold layers:** saves about 10 s per 32 slots at most (estimate) and breaks canonical
  pinning, late-data correction and the required layer contract. Not adopted.

## O2 status (2026-12-13): accepted for new B′ namespaces

- **Approval evidence.** Owner, 2026-12-13: "Adopt B as hash_policy_version v2 for new pipeline namespaces
  (B'/M6). We accept the integrity-only threat model and will record it in ADR-009 O2." The decision followed the
  measured comparison below and the owner's stated threshold ("we will only consider B if it saves >= 15s across
  32 endpoints").
- **Definition: `multiset-sha256-sum-v2`** (`storage.gold.multiset_digest`).
  - Row hash: exactly v1's per-row SHA-256 of the canonical JSON (`row_hash`).
  - The 256-bit hash is split into 8 unsigned 32-bit lanes; each lane is summed exactly (BIGINT, fewer than 2³¹
    rows; refused beyond).
  - Value: SHA-256 of `multiset-sha256-sum-v2\n<count>\n<s0>\n…<s7>\n`.
  - Order-, partitioning- and AQE-independent; duplicates add again (multiplicity kept; never XOR). The session must
    be UTC.
- **Threat model (accepted).** Integrity against accidental faults: writer bugs, storage corruption,
  non-deterministic computation. Additive multiset hashes admit **crafted** collisions (generalized birthday /
  k-sum), so v2 is not a defence against adversarially chosen rows; v1 is. The Gold writer is trusted and the
  receipt is an integrity check, not a security boundary.
- **Shared limits of v1 and v2** (the same row serialization): `to_json` writes timestamps to milliseconds, so a
  sub-millisecond change is invisible; INT and BIGINT serialize identically. Gold timestamps are quarter-aligned.
- **Scope and compatibility.**
  - New B′ namespaces (M6 bootstrap receipts, the Gold core manifest) record `hash_policy_version` and use v2.
  - The legacy `Gold.run` manifests keep `sorted-row-sha256-v1`. v1 stays implemented unchanged.
  - Readers dispatch on the recorded version (`storage.gold.content_digest`, `serving.source.verify_outputs`).
    A missing or unknown version is refused. M6 receipts written before this change carry no version field and
    were computed under v1.
- **Evidence** (`.local-data/gold-digest-20261213/`; measured locally, `local[4]`, 3 GB, saved r6b/r7a/r7b replay
  tables, 9 runs per table and variant, alternating order, one warm JVM):

  | Table | v1 (binary intermediates) median | v2 median | v1 shuffle / peak scratch | v2 shuffle / peak scratch |
  |---|---:|---:|---:|---:|
  | windows (3,961,957 rows) | 20.00 s | 12.64 s | 138.5 / 273.1 MB | 0 / ≈0 MB |
  | baselines (2,419,404) | 9.75 s | 5.20 s | 84.6 / 166.9 MB | 0 / ≈0 MB |
  | bursts (2,419,404) | 9.87 s | 5.35 s | 84.6 / 166.9 MB | 0 / ≈0 MB |

  Per 32-endpoint replay: 39.62 s → 23.19 s (−16.43 s). Executor CPU falls only 6–10%; the gain is the removed
  sort, persisted hashes and driver stream. Cluster behaviour is not measured. Correctness: 21 prototype checks
  and `tests/test_gold_digest_v2.py`.

## O4 status (2026-12-13): resolved by ADR-010

Owner instruction of 2026-12-13 ("Silver: Thin Observation Index"): `observations` becomes a thin identity/provenance
index and Bronze the payload evidence; canonical GKG keeps its canonical payload. Decision, guarantee mapping and
migration: [ADR-010](ADR-010-thin-silver-observation-index.md). The O4 row above is the original open question.

## O1 status (2026-12-12): accepted for the experimental replay Gold path only

- **Approval evidence.** Owner instruction of 2026-12-12: "Proceed with ADR-009 O1 for the experimental gap-cell
  replay Gold path … This approval is strictly scoped to the experimental replay path. Do not change production
  `Gold.run`, the live streaming path, or other consumers."
- **Scope.** `prototypes/replay/persist.py` (`--persistence lean` is the replay default; `full` stays available).
  `storage/gold.py` (`Gold.run`), the live path and serving are unchanged. The receipt definition is unchanged
  (`sorted-row-sha256-v1`).
- **Protocol per table:**
  1. **Expected count:** observed while the candidate rows are written (Spark `Observation`, no extra pass;
     independent of commit metadata).
  2. **Receipted INSERT,** with leftover unreceipted rows refused.
  3. **Pinned snapshot:** the receipted snapshot is pinned and its `m04.operation`/`m04.step` checked.
  4. **Count reconciliation:** expected = `added-records`.
  5. **Duplicate keys:** one duplicate-key scan of the pinned generation rows.
  6. **Content hash:** one `logical_digest` of the same rows, whose count must equal the expected count.

  The head is published atomically only after all three tables pass. On retry an existing receipt is verified
  again, never re-inserted.
- **Moved to `full` audit mode:** the pre-write digest of the computed rows. It was the only check proving that the
  committed rows are exactly the computed rows. **Residual risk:** a writer or storage fault that changes values
  without changing the row count is not caught per replay. It is caught by a `full` audit, and consumers still
  verify the committed content against the receipt. A test documents this behavior
  (`test_lean_does_not_detect_a_count_preserving_value_change`).
- **Evidence:** assessment §14; `.local-data/replay-20261212-r5/`.
  - Gold 168.8–171.6 s (r4 `full`) → 128.0–128.9 s (`lean`, two runs).
  - Receipts identical to `full` on every table.
  - 16 persistence and fault-injection tests pass.

## O1 scope extension (2026-12-13): Gold core bulk publication and M6 bootstrap

- **Approval evidence.** Owner, 2026-12-13, after the real-data Gold core smoke run (pre-write hash plus post-write
  verification ≈ 41% of Gold core time): "Approve ADR-009 O1 `lean` mode for GoldCore bulk / M6 bootstrap: Keep
  `full` as the audit mode, and add `lean` mode for bulk/M6 (write directly with Spark Observation count check, skip
  work-table + pre-write hash, keep post-write v2 digest, duplicate-key check, `added-records` reconciliation, and
  manifest atomic head swap). Record this O1 scope extension in ADR-009."
- **Scope.** `storage/gold_core.py` `GoldCore(mode='lean')`, accepted only for the **first publication of a
  namespace** (bulk); an incremental publication in `lean` is refused. `storage/bootstrap.py` uses it by default
  (spec `gold_mode`, `lean` | `full`). `full` stays the default of `GoldCore` and the audit mode. `Gold.run`, the
  live path and serving are unchanged. The receipt definition is the O2 v2 hash (`multiset-sha256-sum-v2`).
- **Protocol per table (`lean`):**
  1. **Expected count:** rows counted while the writer consumes them (Spark `Observation`, no extra pass).
  2. **Receipted INSERT** (tagged `m04.operation` / `m04.step`); a retry finds the commit and never re-inserts.
  3. **Count reconciliation:** expected = the INSERT snapshot's `added-records` = the committed scope count.
  4. **Duplicate keys:** one scan of the committed scope.
  5. **Content hash:** v2 lanes of the committed scope (the receipt); full-table count checked.
  6. **Publication:** `gdelt-gold-core-v1` manifest, then the atomic head swap; nothing is visible before.

  Crash between the commit and its count receipt: the retry recounts the same deterministic candidate.
- **Moved to `full` (audit) mode:** materializing the candidate in the work namespace and its pre-write v2 lanes,
  the only check proving that the stored values are exactly the computed values. **Residual risk:** a writer or
  storage fault that changes values without changing the row count is not caught by a `lean` bulk publication.
  It is caught by a `full` run of the same input (equal manifest hashes) and by the M6 oracle reconciliation at its
  sample ends. Tests: `test_lean_does_not_detect_a_count_preserving_value_change_full_does`,
  `test_lean_detects_rows_added_or_dropped_after_counting`.
- **Evidence:** [Gold core verification](../../verification/gold_core.md) §5 (lean = full manifests on real data,
  timings).
