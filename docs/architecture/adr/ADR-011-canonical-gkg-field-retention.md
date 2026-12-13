# ADR-011: Canonical GKG field retention

- Status: **Accepted** (2026-12-13). Implemented on branch `silver-thin-index`; **not qualified** (local tests only).
- Date: 2026-12-13.
- Decision owner: project owner/user.
- Approval evidence: owner instruction of 2026-12-13, Step 2A: "Complete pruning of GKG columns that are not required
  by Gold, serving, quality checks, validation, or supported downstream use cases … Preserve all required enhanced
  GKG fields and their semantics. Keep Bronze immutable and complete … Do not remove fields merely because current
  dashboard queries do not use them. Document exactly which fields were removed and why."
- Amends: the data model statement "All enhanced locations/offsets, tone, GCAM, translation and XML fields remain in
  `source_fields` … Entire original source fields remain strings in every accepted projection"
  ([preliminary data model](../../data/preliminary_data_model.md)), for **canonical GKG only**. Events, Mentions,
  quarantine and Bronze are unchanged.
- Builds on: [ADR-010](ADR-010-thin-silver-observation-index.md) (Bronze is the payload evidence; targeted retrieval).

## Context

Measured on real Bronze (ADR-010 evidence §6): `source_fields` was 94.6 % of canonical GKG bytes (79.16 MB of a
20,743-row table). Consumers traced across the repository (Gold, serving, dashboard, quality, validation, tests):

- Gold reads `themes`, `persons`, `organizations`, `document_identifier`, `collection_id`, `source_name`,
  `observed_at`, `status`; serving reads `status`, `themes`. None reads `source_fields`.
- Validation: the reference oracle compares canonical rows with `canonical_sql` over Bronze-derived rows; DISPUTED and
  repeated-hash verification use the full typed vector, which Bronze provides (ADR-010).
- Approved requirements that name GKG fields beyond the projected columns
  ([business problem](../../project/business_problem.md)): "all countries mentioned in a document are separate
  dimensions" (GKG locations); "Enhanced offset lists do not create extra label observations; proximity-only
  enrichment and entity aliases are optional later policies" (enhanced offsets, all names); A03/A07 use the base
  Themes/Persons/Organizations lists with the frozen grammar (raw strings keep order and repeats).
- No requirement, contract or plan uses tone, GCAM, counts, amounts, quotations, image/embed lists, enhanced dates,
  translation info or extras XML.

## Decision

Canonical `gkg.source_fields` keeps its 27 positions (GKG 2.1 order, so indexing is stable); pruned positions are
null, which distinguishes "pruned" from an empty source field (`""`). `storage.silver.GKG_RETAINED`,
`GKG_PROJECTION`; the write path and the `canonical_sql` oracle apply the same projection.

| Pos. | GKG 2.1 field | Canonical | Reason |
|---:|---|---|---|
| 0 | GKGRECORDID | kept | identity, reuse detection |
| 1 | V2.1DATE | kept | observation time |
| 2 | V2SOURCECOLLECTIONIDENTIFIER | kept | document identity (typed) |
| 3 | V2SOURCECOMMONNAME | kept | source name (Gold evidence) |
| 4 | V2DOCUMENTIDENTIFIER | kept | document identity |
| 5 | V1COUNTS | **pruned** | no requirement |
| 6 | V2.1COUNTS | **pruned** | no requirement |
| 7 | V1THEMES | kept | A03/A07 base list (raw grammar) |
| 8 | V2ENHANCEDTHEMES | kept | offsets: documented proximity policy |
| 9 | V1LOCATIONS | kept | countries-mentioned dimension |
| 10 | V2ENHANCEDLOCATIONS | kept | countries-mentioned dimension |
| 11 | V1PERSONS | kept | A03/A07 base list |
| 12 | V2ENHANCEDPERSONS | kept | offsets: documented proximity policy |
| 13 | V1ORGANIZATIONS | kept | A03/A07 base list |
| 14 | V2ENHANCEDORGANIZATIONS | kept | offsets: documented proximity policy |
| 15 | V1.5TONE | **pruned** | no requirement |
| 16 | V2.1ENHANCEDDATES | **pruned** | no requirement |
| 17 | V2GCAM | **pruned** | no requirement |
| 18 | V2.1SHARINGIMAGE | **pruned** | no requirement |
| 19 | V2.1RELATEDIMAGES | **pruned** | no requirement |
| 20 | V2.1SOCIALIMAGEEMBEDS | **pruned** | no requirement |
| 21 | V2.1SOCIALVIDEOEMBEDS | **pruned** | no requirement |
| 22 | V2.1QUOTATIONS | **pruned** | no requirement |
| 23 | V2.1ALLNAMES | kept | documented entity-alias policy |
| 24 | V2.1AMOUNTS | **pruned** | no requirement |
| 25 | V2.1TRANSLATIONINFO | **pruned** | no requirement (the feed column keeps translingual provenance) |
| 26 | V2EXTRASXML | **pruned** | no requirement |

Unchanged: the canonical column set and types; projected columns; identities; `payload_hash` and
`business_key` (computed from the complete typed vector before projection, so DISPUTED semantics still cover every
field); provenance (`file_version_id`, `row_number`, `source_uri`, `source_sha256`, `member`), from which the
complete original record is reconstructed from Bronze.

A pruned field becomes available again by widening `GKG_RETAINED` and rebuilding the namespace from Bronze (new
namespace, ADR-010 §8); no Bronze data is lost.

## Consequences

- A repeated GKG hash is confirmed against a prior occurrence re-derived from Bronze (the canonical row no longer
  holds the full vector); rare, one archive read per affected version.
- Analytics that need a pruned field must widen the retention set and rebuild; they cannot read it from Silver.
- Storage effect: measured in the Thin Silver verification record (§9).

## Alternatives considered

| Alternative | Why not |
|---|---|
| Drop `source_fields` entirely from canonical GKG | Removes fields named by approved (optional) dimensions and policies |
| Explicit named columns for retained fields | A canonical schema change for all three datasets' shared layout; positions in one array keep indexing and the schema unchanged |
| Keep everything | 94.6 % of canonical GKG bytes for fields with no requirement; Bronze already preserves them |
