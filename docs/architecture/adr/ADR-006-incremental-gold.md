# ADR-006: True incremental Gold computation (M05/M06)

**Status (2026-12-11):** **Option A accepted for the legacy frozen-epoch path only.** It is implemented as
"Gold once per epoch". **Options B, C and D are superseded** by
[ADR-008](ADR-008-continuous-slot-incremental-spark.md) (A8–A13).

B′ doesn't use option B's whole-generation copy-forward. Instead it uses:
- per-quarter cells;
- the exact gap algorithm for distinct counts;
- sparse `m05-v3` outputs;
- endpoint-level revisions.

That is close to option C, which §4 below had not recommended "now", because the M07 contract changes with it. ADR-008
accepts that change. The specification is in [window computation](../window_computation.md). The full single-pass oracle remains the acceptance gate. Its B′ equivalence tolerance is defined in window computation;
the experiment-campaign tolerance stays `atol 1e-10` / `rtol 1e-9`. The quality-policy decision of §7 item 2 is resolved by ADR-007 (`m05-v2`).

**Original status:** Proposed, 2026-12-10. Not approved; nothing is implemented. Requires separate review.
**Related:** ADR-003 (frozen epochs), ADR-004, the C3 change (`84b04d3`), P11 measurements in the
[hardening log](../../verification/stage_c_hardening_log.md#p11-bounded-multi-slot-two-epoch-verification-on-attempt-9-2026-12-10--stopped-at-the-epoch-2-serving-retry).

## 1. Context: what exists today

There is **one** Gold engine, `storage/gold.py` `Gold.run()` / `Gold.compute()` (policy `m05-v1`). It is called by:
- the M06 streaming path after every micro-batch (`processing/streaming/pipeline.py:65`);
- the B3 batch reference (`processing/batch/reference.py:141`);
- late-data repair (`storage/repairs.py:121`).

Every invocation:
1. reads the **entire current Silver head** (`Silver.read_head`);
2. expands the requested endpoints to `{T − k days | k = 0…28}` × widths {15, 60, 1440} min (`compute`, `m05_requests`);
3. recomputes all window cells from Silver with exact distinct counts (A01–A07);
4. builds baselines for the current endpoints from those history cells, then bursts and rankings;
5. writes a **complete new generation**, appended to the Iceberg Gold tables, verifies receipts and a manifest, and
   accepts it as the head.

It is "incremental" only in that it is triggered per micro-batch. The computation never uses deltas.

**Measured cost** (P11, attempt 9, GKE, 2 × e2-standard-4):

| Invocation | Ends | Requested cells | Silver observations read | Runtime |
|---|---|---|---|---|
| Epoch 1 (1 micro-batch) | 1 | 87 | 29,947 | 66.8 s |
| Epoch 2, batch 0 | 2 | 174 | 49,996 | 99.3 s |
| Epoch 2, batch 1 | 2 | 174 | 55,817 (all of it again) | 90.3 s |
| Batch reference, epoch 2 (one pass) | 2 | 174 | 55,817 | 117.6 s |

- **Epoch 2's streaming Gold** cost 189.6 s, against 117.6 s for a single pass.
- **Before C3** (2,000-offset batches): attempt 8's epoch 2 ran 22 invocations, and Gold time per batch grew from 45 s
  to 149 s as Silver accumulated. That is roughly quadratic growth.
- **Storage:** every generation is appended in full. P10's Gold tables hold 6 generations (235,806 window rows) for a
  56,910-row accepted generation.

**Global coupling observed in P11.** `gold.py:303–305` marks **every** window of the scope quality-incomplete if any
parser reject exists anywhere in the cumulative Silver. Three rejects in slots after epoch 1's cutoff flipped all
93,065 of epoch 1's 02:45 windows to `quality_complete = false`. It also turned 51,406 bursts into
`INCOMPLETE_OR_DEGRADED`, with all counts and shares unchanged.

## 2. Goals and non-goals

**Goals:**
- Cost per micro-batch proportional to the cells whose inputs changed, not to cumulative Silver.
- Results **identical** to the single-pass batch reference: the B3 oracle (atol 1e-10, rtol 1e-9; `generation_id`
  excluded) stays the acceptance gate.
- Unchanged idempotency, crash recovery and the M07 publication contract.

**Non-goals:**
- Changing analytical semantics (metric definitions, 28-day baselines, support ≥ 7, ranking rule, quality policy).
  Any semantic change, including localizing the global quality policy, needs its own decision.
- Approximate distinct counts.

## 3. Dependency analysis (what a change actually affects)

| Output | Depends on | Effect of a changed Silver row observed at time t |
|---|---|---|
| Window cell (T, W, metric, dimension) | Distinct events or documents with `observed_at ∈ [T−W, T)` | Cells with `t < T ≤ t+W`, i.e. `affected_ends(t, W)` (exists, `gold.py:54`): 1, 4 and 96 ends for W = 15, 60 and 1440. Old and new contributions both count for corrections |
| Coverage / `source_complete` | Source registration and completeness per slot | Every cell whose window contains the slot. Late registration changes them |
| `quality_complete` | **Global:** any parser reject or non-VALID status in the scope | **Every cell** when the first reject appears (the main obstacle to incrementality) |
| Baseline (T, W, dim) | A03 history cells at `T − k days`, k = 1…28, same time of day, eligible only | A changed history cell at H affects baselines at `H + k days`, up to 28 endpoints per width |
| Label universe | Every A03 label in the scope (zeros for absent labels) | A new label adds zero-support baseline and burst rows for every endpoint (P11: +48,471 rows) |
| Burst and rank | Baseline plus the current window for (T, W, kind) | Recompute the rank partition (T, W, kind) whenever any member changes; cheap relative to windows |

**Exactness constraint:** distinct counts are not additive, so incremental merging of partial aggregates is not
exact without storing membership. Exactness therefore requires **recomputing affected cells from Silver**, not
updating numbers.

## 4. Options

**A. Deferred single pass for frozen epochs.**
- Run Gold once, after the last micro-batch of a frozen epoch (C2/C3 path), instead of after every batch.
- Equals the B3 reference by construction.
- Expected effect: epoch 2 would go from 189.6 s to about 118 s, and generations from 2 to 1. Larger savings appear
  when an epoch has many batches (estimate).
- Cost: intermediate micro-batches no longer produce accepted hot generations. That is an M06 semantic change for
  frozen epochs only.
- Small change to `pipeline.py` and its gates.

**B. Cell-level recompute with copy-forward** (recommended direction for continuous domains).
- Per micro-batch, derive the affected cell set from the Silver change set, using Iceberg incremental reads between the
  pinned previous and current snapshot IDs. Copy-on-write MERGE needs a changelog (`create_changelog_view`, format v2)
  to see old contributions.
- Recompute only those cells, reading Silver with `observed_at` partition pruning.
- Recompute baselines only for endpoints whose history cells changed, reading history from the **accepted previous
  Gold generation** instead of Silver.
- Rebuild only the affected rank partitions.
- Materialize a **complete** new generation: recomputed cells plus unchanged cells copied from the accepted previous
  generation pinned in the plan (`expected_previous`). The generation and M07 contracts stay unchanged.

**C. Cell-versioned Gold tables (merge-on-read).**
- Store only changed cells per generation and resolve the latest version on read.
- Cheapest writes, but it changes the M07 inventory, the digests and every reader view. Not recommended now.

**D. Aggregate-state maintenance (sufficient statistics).** Rejected: it cannot keep exact distinct counts without
storing per-cell membership, which approaches option B's cost with more state.

**Recommendation:** approve A for frozen epochs (low risk, measurable now). Develop B as a design and prototype for
continuous domains, gated by the decisions in §7. Keep C and D out of scope.

## 5. Correctness requirements (option B)

- **Idempotency.** The generation ID is derived from the full plan: the previous generation, the Silver snapshot
  vector, the affected-cell set and the policy. A retry reproduces the same plan and reuses staged receipts (existing
  `committed_step` / receipt protocol). The copy-forward source is pinned by snapshot ID, never "latest".
- **Corrections and source revisions.** Affected cells come from both the old and new rows of changed keys (the
  changelog). Identity disputes (`DISPUTED`) and re-normalization changes propagate through the same set. A
  `requires_rebuild` marker still forces a full single pass.
- **Late data.**
  - A late row at t affects old window ends (`affected_ends`), which become `repair_ends` when older than 2 hours.
  - It also affects baselines at those ends + 1…28 days (fan-out up to 28 × 3 endpoints).
  - Fully late slots also change coverage for every overlapping cell.
  - All of this is bounded and computable; the plan must record it.
- **Baselines.** History is read from the accepted previous generation only if its cells are not themselves affected
  in this step. Otherwise those cells are recomputed first, in dependency order: windows, then baselines, then bursts.
- **Quality and coverage.** Under the current global policy the first reject or non-VALID row invalidates **every
  cell**, which falls back to a full pass. Correct, but it removes the benefit on real data, where P10 and P11 both
  had rejects. A decision is needed to localize quality to the windows that contain the rejected slot; that is a
  semantic change.
- **Label universe.** A new label forces zero rows for all endpoints. Implement it as a cheap append of zero-support
  rows, but verify it against the reference.
- **Bursts and ranking.** Recompute whole (T, W, kind) partitions whenever any member changes, so ranks never mix
  generations.
- **Recovery.** Use the same PLANNED → STAGED → ACCEPTED protocol, owner and claim. An interrupted generation is never
  accepted; a retry continues from receipts. A cold start, or a mismatch between the copy-forward source and
  `expected_previous`, forces a full pass.
- **Oracle.**
  - Every epoch still runs B3 (full single-pass reference): incremental = full, 0 mismatches.
  - Add property tests: random micro-batch sequences with late rows, revisions, rejects and new labels, comparing
    incremental against full after every step.

## 6. Expected benefit (estimates, not measurements)

- **Option A (frozen epochs):** Gold time per epoch ≈ one batch pass (P11 epoch 2: 117.6 s instead of 189.6 s). The
  saving grows with the number of micro-batches.
- **Option B (continuous domains):**
  - **Per micro-batch:** with one new slot of in-order data and no quality change, about 1 + 4 + 96 affected window
    ends instead of 29 × n endpoints × 3 widths. Plus baselines for the current endpoints only, from stored history.
  - **Silver read:** limited to the last 24 hours (the widest window), not the cumulative scope. For scopes under one
    day, which includes all runs so far, the read saving is small. The large gain is for multi-day domains and for
    baselines, which today rebuild 28 days of history from Silver.
  - **Storage:** generations stay complete in option B, so Iceberg growth per generation is unchanged. Only option C
    reduces it.
- **Risks to the benefit:** the global quality policy (§5) and new-label fan-out can make most steps full passes.
  The benefit must be measured on a multi-day replay before any claim.

## 7. Risks and decisions needed

- **Correctness risk:** a missed dependency produces silently wrong Gold. Mitigation: the B3 oracle on every epoch,
  property tests, and refusing to accept a generation without a complete dependency plan.
- **Complexity:** a changelog for copy-on-write Silver, dependency planning and copy-forward add state that must be
  covered by fault-injection tests (crash during copy-forward, retry with changed inputs).
- **Decisions requested:**
  1. Approve option A for frozen epochs (an M06 semantic change).
  2. Decide whether the quality policy stays global or becomes per-window (a semantic change; prerequisite for any
     benefit from B).
  3. Approve a design prototype of B, local only, with property tests and B3 parity, before any deployment.

No code, image or deployment change follows from this ADR until it is approved.
