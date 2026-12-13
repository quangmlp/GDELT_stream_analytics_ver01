# ADR-004: Source-row accounting, GKG identity and bounded reference validation

- Status: **Accepted (direction); implemented** in `9ae3ffe` (2026-12-09) and executed live
  in Stage B attempt 8 ([record](../../verification/stage_a_foundation.md#attempts-78-adr-004-implementation-and-b1b4--2026-12-09)).
- Amended by [ADR-008](ADR-008-continuous-slot-incremental-spark.md) (2026-12-11).
  - Source-row accounting and the GKG identity (`gkg-v2`: record ID, collection, document) are **unchanged**. B′
    depends on them.
  - The bounded B3 reference leaves the freshness path. It becomes a periodic, off-path reconciliation oracle
    (ADR-008 A3/A18) with the same accounting checks.
- Amended by [ADR-010](ADR-010-thin-silver-observation-index.md) (2026-12-13), D3 **V2** only. `observations` no longer
  stores `source_fields`/`equality_payload`, so V2 (a) compares every index row with the Bronze re-normalization of its
  source row (quarantine rows still re-normalize from their own stored source) and V2 (b) recomputes canonical
  relations over Bronze-derived full rows. The V2 text in D3 below is the original decision, kept unchanged.
- Date: 2026-12-09.
- Decision owner: project owner/user.
- Approval evidence: owner message of 2026-12-09: "I approve the direction of all three
  decisions in ADR-004". The owner also required that this ADR be finalized, that the
  roadmap be updated, and that no implementation, rebuild, redeployment or cloud
  deletion happen before review.
- Scope: data contracts and validation architecture. ADR-001, ADR-002 and ADR-003
  remain authoritative for everything not changed here.

## Context

**R03 in the first live B3 run.** The run (`processing/batch/reference.py`) stopped
with `Canonical mismatch: quarantine`: the stream had 0 quarantine rows and the archive
reference had 14 `INVALID_UTF8` GKG rows. This is the documented, unresolved
archive/transport difference **R03**: the B1 publisher keeps parser rejects out of
Kafka and records only counts (`storage/publication.py:87–95`). The roadmap already
warns: *"Never remove dirty rows after observing a mismatch merely to obtain PASS."*

**GKG identity.** The canonical key is `GKGRECORDID` alone
(`storage/normalize.py:98`).
- GDELT's translingual GKG serials **restart after roughly 2,870 records**. In a
  32-slot audit, every translingual file with at least 2,884 rows restarted, and none
  with at most 2,747 rows did.
- The reused IDs point to **different documents**. Each pair becomes one DISPUTED
  canonical row shown with an arbitrary payload (the lowest `row_id` hash,
  `storage/silver.py:246–256`).
- Gold uses only VALID rows (`storage/gold.py:152–154`). In the sample, 8,682 of
  104,580 GKG records (8.3%) were removed from theme and entity analytics.
- B3 cannot detect this, because both paths share the rule.

**B3's independence.** B3 shares the parser, normalization, canonical collapse and
Gold code with the live pipeline. Its unique value is checking that incremental M06
orchestration preserves batch Gold semantics. Its per-epoch Bronze re-ingest of Silver
largely duplicates guarantees that are already implemented and verified live (see
Evidence).

**Requirements.**
- a correctness reference (`GOALS.md` §4, `AGENTS.md` §7);
- loss and duplication analysis (`problem.md` §6.4);
- from `docs/planning/experiment_plan.md`: a bounded batch reference, a hand-calculated
  fixture against shared-code bugs, and accounting of the form raw rows = accepted +
  quarantined + rejected.

## Decision

### D1: Source-row disposition contract (resolves R03)

1. **Source-row identity (SRI): `(file_version_id, row_number)`.**
   - `file_version_id` pins dataset, feed, slot, filename and SHA-256.
   - `row_number` is the 1-based ordinal from `enumerate(member_lines, 1)` over the
     frozen Bronze zip member. This is the enumeration both production paths already
     use.
   - The SRI already exists as the Silver `row_id` and the Kafka `record_id`.
2. **Dispositions.** Every SRI of every selected source has **exactly one**:
   - `ACCEPTED`: a Silver observation;
   - `TYPED_REJECT`: a Silver quarantine row (`INVALID_TYPED_FIELD…`);
   - `PARSER_REJECT`.

   There is no ingestion-level filtering. If a filter is ever introduced, it must
   become a fourth recorded disposition with identities. Gold's `collection_id` and
   `status` conditions are analytical eligibility, reported by Gold as exclusion
   counts. They are not dispositions.
3. **Persisted parser rejects.** The publisher adds
   `rejected: [[row_number, reason_code], …]` to the publication's `bound` object.
   - That object is already covered by the publication identity and the
     "Parser output changed" guard.
   - Raw bytes stay authoritative in Bronze, and are never copied into Kafka or
     control.
4. **Completion-time accounting**, cheap and run by M06 for each selected source, on
   top of the existing completion digest:
   - no duplicate SRI in Silver (observations plus quarantine);
   - `S ∩ R = ∅`;
   - every row number within `1…T`;
   - `|S| + |R| = T`, using the publication's `total`;
   - `R` equals the persisted reject set.

   A failure keeps the source incomplete. That is fail-closed, as completion works
   today.
5. **Audit-time accounting**, run by B3 and by experiments:
   - the completion checks above;
   - `T` **recounted independently** from the Bronze bytes;
   - **every** persisted reject re-parsed from Bronze, which must give the same
     `reason_code`.

   The re-derivation is mandatory. Count-only or gap-only accounting would pass a lost
   accepted row disguised as a reject (harness mutation m1).
6. **Archive/transport parity.**
   - Parser rejects are compared as identity sets: persisted
     `(row_number, reason_code)` against the archive path's quarantine
     `(row_number, rejection_reason)`.
   - Typed rejects keep the R03 representation rule: all fields equal except
     `raw_b64`, which is null on the transport path.
   - Nothing is excluded from any comparison.
7. **Canonical occurrence invariant.** For each dataset, `Σ source_occurrences` over
   canonical rows equals the observation count, and every observation key appears in
   canonical.

### D2: GKG canonical identity and conflict semantics

1. **The key.** `business_key(gkg) = identity('gkg-v2', GKGRECORDID, collection_id,
   DocumentIdentifier)`. It is a hashed tuple: no delimiter collisions, and the exact
   strings are compared without case-folding or URL normalization.
2. **The flag.** `RECORD_ID_REUSED` is appended to `quality_flags` on every canonical
   GKG row whose `GKGRECORDID` occurs with more than one `(collection_id,
   DocumentIdentifier)` among the namespace's observations. Canonical rows are
   recomputed globally on every apply (existing behavior), so the flag updates when a
   later batch introduces reuse. Gold reports the flagged row count.
3. **Conflicts, decided deterministically by the full typed payload:**
   - **Identical repeats:** same key, equal `equality_payload` (the full typed
     27-field vector). They collapse into one VALID row, with
     `source_occurrences = n`.
   - **Conflict:** same key, two or more distinct `equality_payload` values. The row
     is DISPUTED and excluded from strict analytics. All variants stay in
     observations.
   - **Displayed variant of a DISPUTED key:** the first row by
     `(observed_at, feed, file_version_id, row_number)`, replacing the `row_id` hash
     order. The status does not depend on which variant is shown.
4. **Events and Mentions are unchanged:**
   - Events: `GLOBALEVENTID`;
   - Mentions: the full typed-field fingerprint.

   The audit found 0 Event collisions in 61,274 records, and only exact Mention
   duplicates (6 in 130,621), which collapse correctly.
5. **Identity policy versioning: `m04-v1` → `m04-v2`,** for both the normalization
   and identity policies. The output schema stays `m04-silver-v1`: no new columns, and
   the flag lives in the existing `quality_flags`.
   - Because `row_id` derives from the policy, every SRI-derived `row_id` changes.
   - The three hard-coded literals (`storage/normalize.py:10`,
     `storage/bronze/remote.py:159–160`, `processing/streaming/pipeline.py:22`) become
     the single `POLICY` constant.
   - The existing `artifact_digest` and `identity_policy_version` guards
     (`storage/silver.py:157,176`) refuse to mix `m04-v1` batches or namespaces with
     `m04-v2`.
   - There is **no in-place migration**. New epochs re-ingest from unchanged Bronze,
     in line with ADR-002's reprocess-from-Bronze principle. Data and evidence under
     `m04-v1` stay as historical records.
6. **Disclosed limitation: URL correction.**
   - If GDELT re-emits a record ID with a corrected `DocumentIdentifier` (A → A′),
     the record becomes two VALID documents, both flagged `RECORD_ID_REUSED`, and can
     double count.
   - Under `m04-v1` the same case gave one DISPUTED row, excluding both.
   - The flag count bounds the effect. No such case was observed in the audit: every
     reuse was a different document within one file. Distinguishing corrections from
     reuse would need evidence GDELT doesn't provide, so it stays deferred.

| Case | `m04-v1` | `m04-v2` |
|---|---|---|
| Serial restart: `…-T0` used for article A and article B | 1 DISPUTED row, arbitrary payload; A and B excluded | 2 VALID rows, both flagged; both counted |
| Identical row in a republished file version | VALID, 2 occurrences | Same |
| Same ID and document, content differs | DISPUTED, excluded | Same; deterministic displayed variant |
| Same ID, URL corrected (A → A′) | DISPUTED, excluded | 2 VALID rows, flagged: possible double count (disclosed) |

### D3: Validation architecture (B3 redesign)

**Retained**, so that every correctness capability survives:

| Capability | Purpose |
|---|---|
| **V1: bounded batch Gold reference.** `Gold.run(scope_ends, as_of, silver_head=<pinned accepted stream Silver head>)` into an isolated Gold namespace, compared with the accepted generation on windows, baselines and bursts, using the approved `processing/comparison.py` tolerances (only `generation_id` excluded), with `pending_correction = false` required. The result is keyed by the Silver snapshot vector, scope ends, as-of time and artifact, and reused across experiment repetitions on identical inputs | Incremental M06 Gold (micro-batches, late data, repairs, baselines) equals batch Gold over the same canonical input |
| **V2: canonical self-consistency audits**, on pinned snapshots: (a) every observation re-normalizes from its `source_fields` to the stored row, all columns except `ingested_at` and `raw_b64`; (b) each canonical relation equals the canonical rule recomputed over observations; (c) the D1 occurrence invariant | Transport decoding, normalization and canonical materialization, without a Bronze re-ingest |
| **V3: D1 audit-time accounting** (Bronze recount plus reject re-derivation) for every selected source | Loss, duplication and hidden missing rows from Bronze to Silver |
| **V4: hand-calculated fixtures**, kept and extended: the existing local E2E scalar checks (X support 7 and rank 1 at all widths; corrected 24h population 21), Phase 3 hand checks, and the D2 Gold count fixtures | Shared-code analytical bugs, which no reference sharing the code can detect |
| **V5: archive/transport Silver parity as a local qualification**: the existing local E2E path, extended with parser-reject, typed-reject, serial-restart and duplicate fixtures, using D1 parity rule 6. Optional cloud diagnostic | Equivalence of the two ingestion paths, without a per-epoch cloud cost |
| **V6: full comparison reporting.** Comparisons cover every relation in an explicit, documented order, and report **all** differences before failing (not stopping at the first; not in JSONB key order) | Complete diagnosis; no accidentally skipped relation |
| **V7: M07 serving checks, unchanged** (export equals the accepted generation, persisted authorization and activation, fresh-process reader digest) | Publication correctness |

**Removed as a per-epoch cloud gate:** the Bronze-to-Silver archive re-ingest into
`p3_ref_*` and its cross-path `exceptAll` over every relation. Its correctness role is
covered by the completion digest, exclusivity, V2, V3 and V5. Its cost (a second Silver
ingestion per epoch, duplicated storage, and the R03 exemption problem) is avoided.

## Required fixtures and tests, written with the implementation

1. **GKG identity fixtures** (D2), each asserting canonical rows, status, flags,
   `source_occurrences`, the displayed variant, and the Gold `N` and theme counts:
   - (a) serial restart, with two IDs each mapping to two documents;
   - (b) an identical republish across file versions;
   - (c) a true conflict, with the same key and a different payload;
   - (d) a URL correction;
   - (e) reuse appearing only in a later batch, so the flag is applied when
     canonical rows are recomputed.
2. **Accounting** (D1), positive on clean and reject-bearing sources, with negative
   mutations that must fail:
   - m1: a lost row disguised as a reject;
   - m2: a duplicated accepted row;
   - m3: overlap;
   - m4: a total mismatch;
   - m5: a hidden reject;
   - m6: a recorded reject whose reason changed.
3. **The occurrence invariant** (D1.7): pass, and fail on an injected missing
   canonical key.
4. **Publication:** persisted rejects are bound into the publication identity, and a
   changed reject set raises "Parser output changed".
5. **Policy versioning:** mixing `m04-v1` and `m04-v2` is refused at Silver apply and
   at the M06 batch check.
6. **The V1 Gold reference:** pass on an equal generation; fail, reporting every
   difference, on a perturbed window, baseline or burst; refuse
   `pending_correction`.
7. **V2 audits:** pass; fail on a tampered observation field and on a tampered
   canonical row.
8. **V5 local parity:** an archive/transport run on the dirty fixture set using the
   D1 parity rule.
9. **Regression:** the existing Events and Mentions identity and dispute tests are
   unchanged and pass; the existing local E2E hand checks still pass.

## Alternatives

| Area | Alternative | Why not chosen |
|---|---|---|
| R03 | Strict cross-path `exceptAll` over all relations | Fails on every real slot with parser rejects (8 of 32 translingual GKG files) |
| R03 | Publish parser rejects into Kafka | Changes the transport contract and moves invalid bytes into Kafka |
| R03 | Count-only accounting | Misses a lost row disguised as a reject (m1) |
| R03 | Exclude quarantine from the comparison | Hides rejection drift; contradicts the roadmap rule |
| GKG | Keep `GKGRECORDID` and treat reuse as a dispute | Systematically removes distinct documents (8.3% of sampled GKG) |
| GKG | `(file_version_id, GKGRECORDID)` | Breaks the collapse of identical republished rows |
| GKG | Keep the key and only flag reuse | The second document still has no canonical row |
| B3 | Keep B3 as designed | Needs the R03 rule; doubles Silver compute and storage per epoch for little marginal value |
| B3 | Audits and tests only | Leaves incremental-versus-batch Gold covered only by small fixtures |

## Consequences and limits

- **Code impact.** Processing code changes (`storage/`, `processing/`), so there is a
  new processing artifact, image and configuration, then a fresh namespace and
  re-execution of B1 → B3 under the existing guarded procedure. See the roadmap for the
  module list and deployment plan.
- **Evidence compatibility.** `m04-v1` evidence (local E2E, the cloud canaries) stays
  valid for what it measured, but is not comparable row-for-row with `m04-v2`.
  Comparisons happen within one policy version.
- **V1 shares Silver with the stream.** It cannot detect canonical errors. That is
  covered by V2, V3 and V5.
- **Shared-code bugs** are covered only by V4 and by real-data contract audits like
  this one.
- **Unchanged risks:**
  - F03 (a cross-batch conflict) has no native reproduction;
  - worker kill and node loss are not verified;
  - the typed-reject path has never been seen in real data;
  - the D2 URL-correction double count (bounded by the flag);
  - whether the serial restart is stable upstream behavior, which flag counts would
    reveal.

## Evidence

Raw evidence and scripts are local and git-ignored, under
`.local-data/audits/r03-identity-audit-20261208/`, with checksums.

- **Live B1 and B2** (attempt 6, canary run 3):
  - completion digest 6 of 6 sources;
  - exclusivity 11,192 = 11,192 across 3 runs;
  - canonical events, mentions and GKG exactly equal on both paths;
  - quarantine 0 against 14.
- **Live accounting check** (`live-check.json`, read-only):
  - all 6 sources pass;
  - 11,206 rows;
  - the 14 gaps (rows 85, 102, 118, 143, 158, 179, 237, 282, 318, 343, 384, 388, 422
    and 2,527) re-derive from cluster Bronze as `INVALID_UTF8`;
  - the occurrence invariant passes for every dataset;
  - `m04-v1`: 3,848 rows, 481 disputed, N = 3,367;
  - `m04-v2` (modelled): 4,329 rows, 0 disputed, N = 4,329.
- **Wider real-data audit** (`audit-wide.json`, `harness-wide.json`, `boundary.py`,
  `colcount.py`): 32 slots, 192 archives, 296,609 rows.
  - **Parser rejects:** only in translingual GKG, 8 of 32 files: 44 `INVALID_UTF8`,
    plus 90 `INVALID_COLUMN_COUNT` from one isolated block of blank or separator
    lines in a single file. There are no typed rejects.
  - **Serial restarts:** 10 of 32 translingual files, starting at rows 2,834–2,948,
    exactly in files with at least 2,884 rows.
  - **Reused IDs:** 4,341, each pointing to 2 distinct documents within one file.
  - **`m04-v1`:** 8,682 records excluded, N = 95,898.
  - **`m04-v2`** (modelled): 0 disputed, N = 104,580.
  - **Events and Mentions:** as stated in D2.4.
  - **Accounting:** 192 of 192 sources pass; mutations m1 to m4 caught in 192 of 192
    sources and m5 in 8 of 8.
- **Local audit and harness** (`audit-local.json`, `harness-local.json`): consistent
  with the above on 26 archives (44,384 rows).
- **Modelling note:** the `m04-v2` figures come from a Python model that mirrors
  `storage/silver.py:246–256` and `storage/gold.py:152–161`. They are design evidence,
  not production execution. The required tests above verify the implementation.
