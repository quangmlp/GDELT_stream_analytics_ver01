# ADR-010: Thin Silver observation index; Bronze is the payload evidence

- Status: **Accepted** (2026-12-13) as the Silver storage contract. Implementation exists on the local branch
  `silver-thin-index` (worktree `.local-data/silver-thin-20261213/wt`, uncommitted). It is **not qualified**: neither
  local nor cloud qualification of this layout has run (see §Qualification).
- Date: 2026-12-13.
- Decision owner: project owner/user.
- Approval evidence:
  - Owner instruction "Silver: Thin Observation Index" (2026-12-13): retain `observations` as a narrow
    identity/provenance index, use `payload_hash` on the normal path, retrieve full payloads from Bronze only when
    needed, preserve replay idempotency, `source_occurrences`, `DISPUTED`, `RECORD_ID_REUSED` and the canonical
    output semantics.
  - Owner answers of the same day to the four conflicts found during implementation:
    1. Streaming completion proof: **Bronze re-derivation**.
    2. Reference oracle V2: **rewire to Bronze**.
    3. Canonical tables: **drop `equality_payload` and `raw_b64`**.
    4. Branch from the reviewed local commits `1fa4e6f`.
- Resolves: [ADR-009](ADR-009-accuracy-first-performance.md) open decision **O4** ("Silver stores GKG content
  twice").
- Amends: [ADR-004](ADR-004-validation-and-identity-contracts.md) D3 **V2** (a) and (b) (they now re-derive full rows
  from Bronze, see §Decision 6). ADR-004 identities, source-row accounting and D2 rules are unchanged.
- Implements, does not change: [ADR-008](ADR-008-continuous-slot-incremental-spark.md) A6, A7 (key-scoped
  canonicalization), A18 (periodic reference). The data-flow completion rule (§3: landed row ids equal
  `expected_records`) is unchanged; its implementation gains Bronze as the content source (§Decision 5).

## Context

Before this decision every Silver table stored the complete normalized row (35 columns): `observations` held
`equality_payload` (the serialized typed vector, ≈ the whole GKG record), all `source_fields`, label arrays and
`raw_b64`; the canonical tables held the same columns again. Measured locally on 8 real slots
([bulk Silver assessment](../../verification/bulk_silver_assessment.md) §6): observations 222.6 MB and canonical GKG
211.4 MB, ≈3.6× the compressed input written. The write path then:

- compared occurrences by `groupBy(row_id)` over `to_json` of every column (a full-width shuffle);
- deduplicated with `dropDuplicates(row_id)` (a full-width shuffle) on every batch;
- MERGEd full rows into `observations`, and joined the batch against the **whole** prior table (rebuild path);
- recomputed canonical relations from full observation rows (`count(DISTINCT equality_payload)`), over **all**
  observations on the rebuild/M6 path and over the touched keys on the incremental path, and checked the result
  with two-way `exceptAll` of full rows.

Bronze already holds the immutable original evidence of every row (ADR-005), addressed by
(`file_version_id`, `row_number`). Two consumers read the observation payload and were found during implementation:
the streaming completion proof (re-parses `source_fields` to rebuild the publisher's per-version SHA-256) and the
reference oracle V2 (re-normalizes observations from their `source_fields`; recomputes canonical from full rows).

## Decision

1. **`observations` is a thin identity/provenance index.** Columns, in order, and why each is needed:

   | Column | Needed for |
   |---|---|
   | `row_id` | Occurrence identity (`identity('silver-occurrence-v1', file_version_id, row_number, policy)`); replay idempotency |
   | `dataset` | Per-dataset canonical scope; partition pruning by filter |
   | `feed` | Canonical choice order (`observed_at, feed, file_version_id, row_number`) |
   | `file_version_id`, `row_number` | Bronze locator of the source row; choice order; completion and accounting |
   | `observed_at` | Choice order; table partitioning `days(observed_at)` |
   | `business_key` | Canonical key; occurrence counting |
   | `payload_hash` | Normal-path payload fingerprint (variants per key) |
   | `gkg_record_id` | GKG `RECORD_ID_REUSED` closure and detection (null for events/mentions) |
   | `ingested_at` | Operational clock of the first ingestion, carried by the canonical row chosen from this occurrence |

   It holds no `equality_payload`, `source_fields`, label arrays, raw bytes or other payload columns. The starting list
   of the instruction is kept; `dataset`, `feed` and `observed_at` are added because the existing canonical choice
   order and partitioning need them. `collection_id`/`document_identifier` are not needed: the GKG `business_key`
   already encodes (record ID, collection, document), so "one record ID, several documents" is
   `count(DISTINCT business_key) > 1` per `gkg_record_id`.
2. **Definitions (unchanged meanings).**
   - `row_id`: deterministic from the immutable source version and row number; an occurrence lands once.
   - `business_key`: ADR-004 D2 (`str(event_id)`; `mention-v1`; `gkg-v2`).
   - `payload_hash = identity('payload-v1', serialize({policy, typed values}))`: definition unchanged; the serialized
     payload is no longer stored.
   - `source_occurrences`: number of distinct occurrences (`row_id`) with the key, from the index. A replayed source
     row adds no occurrence.
   - `DISPUTED`: more than one distinct payload under the key. `VALID` otherwise.
   - `RECORD_ID_REUSED` (GKG): the record ID maps to more than one key; every affected canonical row is flagged,
     including rows written before the reuse arrived.
   - Canonical row: the first occurrence in (`observed_at`, `feed`, `file_version_id`, `row_number`) order.
3. **Hashes index equality; they never prove it.** (Data contracts: "collisions require comparing complete typed
   values".)
   - A key that **becomes** DISPUTED (distinct hashes) is verified: one representative row per hash is re-derived
     from Bronze; its re-derived hash must equal the indexed one and the typed vectors must actually differ.
     Otherwise the operation fails closed. Keys already DISPUTED are not re-verified.
   - A **new occurrence sharing a hash** with another occurrence of its key is compared on complete typed source
     values with that group (the new rows and the key's canonical row are in hand; a prior non-canonical
     representative is re-derived from Bronze). Unequal values under one hash fail closed.
   - Because the hash is a function of the typed vector, different hashes alone already prove different payloads;
     the Bronze check guards the index itself (corruption, a wrong writer), not the hash function.
4. **Key-scoped canonicalization on every write path** (`Silver.canonical_step`, shared by the rebuild/M6 `apply` and
   the B′ incremental `apply_batch`):
   - Δ = accepted batch rows that were not observations at the operation's base snapshot (a retry recomputes the
     same Δ). K = keys(Δ); for GKG, every key sharing a `gkg_record_id` with Δ (the reuse closure).
   - From the index only (narrow): per key of K, occurrences, distinct hashes and the first occurrence.
   - The chosen row's payload comes from Δ (new rows) or from the key's existing canonical row (unchanged choice):
     the previous canonical row is the first of the prior occurrences, so the new first is one of the two. Only
     multi-occurrence keys are joined, broadcast; single-occurrence keys pass through. A chosen row held by neither
     is re-derived from Bronze.
   - MERGE on `business_key` (unchanged condition); desired-state check on the narrow canonical columns (`row_id`
     fixes the payload).
   - Occurrence conflicts: only row ids are shuffled; full rows are compared for duplicated row ids only; persisted
     occurrences are looked up within the batch's own source versions (row ids embed the version).
5. **Streaming completion proof re-derives content from Bronze.** For a version whose landed count equals the
   marker's accepted count, the archive is read once: the publisher digest is recomputed over the landed row
   numbers and each landed row's `payload_hash` (quarantine: `source_fields`) must equal the re-derivation.
   Smaller counts stay PENDING and larger ones are contradictions, as before, without a Bronze read.
6. **Reference oracle (ADR-004 D3 V2, amended).** (a) Every index row must equal the Bronze re-normalization of its
   source row on the thin columns (except `ingested_at`); quarantine rows still re-normalize from their own stored
   source. (b) `canonical_sql` (kept as the full-recompute oracle, now over full rows with `payload_hash`) runs over
   the Bronze-derived full rows of the indexed occurrences and must equal the canonical tables, all columns.
7. **Canonical schema change.** `events`/`mentions`/`gkg` drop `equality_payload` and `raw_b64` (no Gold, serving
   or quality consumer reads them; `raw_b64` is always null on accepted rows). All other canonical columns and their
   meanings are unchanged. `quarantine` drops `equality_payload` (always null on rejected rows).
8. **Migration.** No in-place migration. Writers refuse a namespace whose `observations` table has the old layout
   (`Silver.require_thin`). Existing namespaces stay readable by the old artifact; new data goes to new namespaces
   written by the new artifact (a code change changes `artifact()`, so frozen batches must be re-frozen anyway).
   Rollback: keep using the previous artifact and its namespaces; nothing is rewritten or deleted.

## Alternatives considered

| Alternative | Why not |
|---|---|
| Keep `source_fields` in observations for the completion proof | Keeps most of the duplicated payload |
| Completion by row count and row-number coverage only (data flow §3 text) | Weaker than the implemented proof: no content check |
| Order-independent per-row digest in the publisher marker | Changes the Kafka publication contract (ingestion), out of scope |
| Treat equal hashes as equal payloads | Contradicts the data contract on collisions and the owner instruction |
| Migrate old namespaces in place | Destructive; no need while namespaces are per bootstrap/domain and re-creatable from Bronze |

## Consequences

- Silver no longer stores a second copy of source payloads; canonical GKG keeps its full canonical payload (GKG
  column pruning is a separate, unapproved question; see the Silver performance evaluation).
- New work: Bronze reads for newly DISPUTED keys, for prior representatives of repeated hashes, for completion of a
  stream version (one archive read when the version completes) and for the periodic oracle.
- The rebuild/M6 path keeps its batch input cached through the canonical steps (it is now the source of canonical
  rows); the earlier "release before canonical" optimization (C3) no longer applies.
- The historical lookup still scans the thin index of the dataset (semi-join on keys/record ids): locator
  partitioning (data flow §4.2) remains unimplemented, unchanged by this decision.
- A collision or index/Bronze contradiction is detected at the canonical step, after the observation append of
  that batch: the operation fails closed with canonical tables unchanged.

## Qualification

Required before use: the local B′ qualification (`processing.bprime_local`, Kafka), an M6 bootstrap on the new
layout with the reference oracle, and measured scan/rewrite amplification. Evidence of this change so far:
`docs/verification/silver_thin_index.md`.
