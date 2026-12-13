# Storage data contracts

> **Architecture status (2026-12-11).** These are the implemented `m05-v1` storage contracts. Under the accepted B′ target, Gold generation manifests and whole-generation acceptance are replaced by endpoint revisions. Silver partitioning follows the key-derived locators. See [B′ layer contracts](../../docs/data/preliminary_data_model.md#b-layer-contracts-target) and [ADR-008](../../docs/architecture/adr/ADR-008-continuous-slot-incremental-spark.md).

**Prototype guarantee, 2026-11-21:** [ADR-002](../../docs/architecture/adr/ADR-002-prototype-bronze-append-only.md) defines Bronze as application-level append-only. Content/version identities and frozen manifest bytes below remain binding; storage-enforced immutability, anti-deletion policies, versioning and retention are not required. Matching retries reuse objects; different bytes at an existing key are an error. Checksum validation remains required.

**Status: approved design baseline; bounded M04/M05 implemented with partial contract coverage. See the [final verification](phase2-final-verification.md) for actual evidence and missing fields/behaviors; Required below remains a requirement, not a claim of implementation.** [Architecture](architecture.md) defines components and [recovery](recovery-and-consistency.md) defines state changes. [Validation](validation.md) distinguishes code from service evidence. Existing [record identities and timestamps](../../docs/data/preliminary_data_model.md) and [metric definitions](../../docs/project/business_problem.md) remain authoritative for source/analytical meanings.

## Contract notation and serialization

**Implemented prerequisite contracts, 2026-11-22:** [Durable coverage and bounded repair](phase2-prerequisites.md#responsibilities-and-durable-contracts) specifies the physical selections/coverage/repairs payloads, producer-only dispositions, independent revision bindings and conservative whole-range dependency scope. These augment existing sources/batches/publications and preserve historical records. Other Required fields below remain subject to their original acceptance evidence.

Tables mark **Required**, **Conditional** (required when applicable) and **Proposed** (representation/tuning pending validation). Field names below define logical contracts; physical SQL/JSON schemas must be pinned with fixtures before implementation consumers use them. Use explicit UTF-8 JSON manifest schemas, UTC timestamps and lossless integer/string identifiers. Reject unknown incompatible schema versions rather than guessing.

Hash exact stored manifest bytes with SHA-256; store that digest in its reference/registration, outside the bytes being hashed. Pin deterministic serialization rules in the schema version: sorted object keys, ordered arrays and stable timestamp/number encoding. Exclude no fields implicitly. Repeated logical creation reuses the original immutable manifest and timestamps. New retrieval/verification events belong to attempt/control evidence, not rewrites of an existing manifest. Two different byte payloads cannot share a manifest identity. No credentials or signed expiring URLs belong in manifests.

## Identity and versioning

| Identity | Meaning and invariants |
| --- | --- |
| `file_id` | Logical dataset/feed/UTC slot/filename identity; retain Phase 1's domain-tagged hash definition |
| `file_version_id` | Logical file plus SHA-256 of original ZIP; independent of parser version |
| `object_uri` | Storage location, not content or business identity; migration uses explicit new location evidence without rewriting historical manifests |
| Source manifest identity | Immutable manifest registration and digest for one source version/location; repeated registration must reuse it or reject conflicting content |
| `batch_id` | Frozen parsing input selection and pinned transformation contract; retries reuse it; changed selection/policy requires a new batch |
| `attempt_id` | One execution/retrieval/upload attempt; never used to deduplicate business facts |
| Transport `record_id` | Existing source-version/row occurrence identity; run/topic independent; not an event/document uniqueness constraint |
| `operation_id` / `table_step_id` | Logical canonical operation and table-specific action; stable across retries with the same input digest |
| `generation_id` | Immutable complete analytical result plan/output identity; changed input/revisions requires a new generation |

Preserve existing [Phase 1 identity algorithms](../../ingestion/DESIGN.md). A URI move does not alter `file_version_id`. Reusing any identity with a different bound payload/input digest is an error. Original source variants and resolution history remain available; arrival order does not authorize overwriting them.

## Authoritative Bronze

Bronze comprises original GDELT ZIP bytes, immutable source-version manifests and immutable parsing-batch manifests. There is no approved Bronze Parquet/Iceberg table. Parsed JSONL/Parquet staging is reproducible and disposable, retaining source/version/row and parser provenance.

Archives retain their exact downloaded bytes. Validate provider size/MD5 when available, calculate SHA-256 and validate ZIP integrity/member layout before acceptance. Valid empty CSV members differ from zero-byte/corrupt downloads. Quarantined partial/invalid bytes are evidence, never registered valid sources. Changed content under one logical source creates another version and a dispute; it does not silently supersede the selected version.

### Empty-input interpretation

GDELT v2 source files are headerless TSV, as recorded by the repository's [real source observations](../../docs/data/gdelt_dataset_analysis.md) and the [official codebook](https://data.gdeltproject.org/documentation/GDELT-Event_Codebook-V2.0.pdf). M04 preserves Phase 1's explicit zero-row member policy; it does not claim the retained real sample contains upstream empty archives.

| Input | M04 interpretation |
| --- | --- |
| Generic valid CSV header with zero data rows | Not a GDELT headerless source; recognized GDELT header is `UNSUPPORTED_HEADER`; other header text is rejected as malformed rows, never silently skipped |
| Valid ZIP with one root-level zero-byte CSV member | Explicit valid empty source under `m04-archive-v1`; successful completion has zero counts and no offsets |
| Missing expected member / no member / unexpected layout | Invalid archive; never registered as available |
| Corrupt ZIP or member CRC | Invalid archive; retain error/evidence |
| Zero-byte/incomplete source archive | Invalid, not an empty source |
| Nonempty member whose rows all fail parsing | Source available with rejection evidence and degraded quality; not valid-empty |

Deterministic serializer fixture: `{"a":1,"b":"x"}` followed by one LF, UTF-8, SHA-256 `2ab52f950a71d1e5f94d20b173018ba634a1eea2e9ea6803af994a20158fc247`. `tests/test_storage.py` verifies exact bytes/hash, key order independence and nonfinite-number rejection.

M04's typed equality maps Events numeric positions 0,2,3,4,25,29–35,40,41,43,48,49,51,56,57; Mentions 0,3,6–13; GKG collection position 2. Other source fields remain exact strings (including nested grammars) until a versioned consumer requires more typing. Events action country/latitude/longitude use positions 53/56/57, preserving upstream country codes. Optional blanks remain null; bad typed fields are quarantined. IsRootEvent/InRawText are 0/1, QuadClass is 1–4, coverage counters are nonnegative and supplied confidence is 0–100. Base GKG label arrays deduplicate membership for projection while raw encoding stays in equality/source evidence. No ISO crosswalk or semantic entity resolution is invented.

### Source-version manifest

| Field | Requirement | Meaning |
| --- | --- | --- |
| `manifest_schema_version`, `source_manifest_id` | Required | Versioned manifest contract and immutable identity |
| `file_id`, `file_version_id` | Required | Existing source and content-version identities |
| `dataset`, `feed`, `source_filename`, `source_url` | Required | Events/Mentions/GKG and main/translingual source provenance |
| `source_slot_utc`, `interval_start_utc`, `interval_end_utc` | Required | Source quarter-hour and half-open expected interval |
| `sha256`, `compressed_size_bytes` | Required | Exact ZIP content hash and byte length |
| `provider_md5`, `provider_size_bytes` | Conditional | Advertised values and verification outcome when supplied |
| `object_uri` | Required | Non-expiring S3 URI of the verified archive |
| `zip_member`, `expanded_size_bytes`, `valid_empty` | Required | Validated member and whether its content has zero rows/bytes |
| `archive_validation` | Required | Versioned validation rule, result and ZIP integrity evidence |
| `retrieved_at_utc`, `remote_verified_at_utc`, `verification_method` | Required | Initial registration evidence; later audits are separate events |
| `retrieval_transport`, `retrieval_attempt_id` | Required | HTTP/fixture distinction and original attempt provenance |
| `discovery_evidence` | Required | Discovery snapshot URI/hash or explicit legacy-import evidence |
| `conflict_refs`, `resolution_ref` | Conditional | Other retained variants and versioned reviewed resolution |
| `provider_object_version_id`, `etag` | Proposed | Optional diagnostics; neither replaces SHA-256 or stable source identity |

Parser version is deliberately absent. Registration status/progress is mutable application control state, not a field repeatedly rewritten into this manifest. A source manifest's existence alone does not confer `REGISTERED` status.

### Parsing-batch manifest

| Field | Requirement | Meaning |
| --- | --- | --- |
| `manifest_schema_version`, `batch_id`, `created_at_utc` | Required | Immutable input-plan contract and original creation time |
| `sources[]` | Required | Deterministically ordered entries: source manifest URI/digest, `file_id`, `file_version_id`, archive SHA-256 and selected object URI |
| `selection` | Required | UTC half-open range, selected datasets/feeds and explicit expected slots |
| `coverage` | Required | Selected, missing, unavailable, conflicting and excluded slots; empty differs from missing |
| `parser_version`, `code_revision`, `artifact_digest` | Required | Exact parser/source revision and checksum of the executable artifact/environment lock evidence; no unspecified “latest” |
| `output_schema_version`, `normalization_policy_version`, `identity_policy_version` | Required | Versioned transformations/equality policy; explicit pass-through policy if no normalization applies |
| `parsing_settings` | Required | Encoding, delimiter, ZIP member handling, row numbering and timestamp/null rules, or immutable versioned references covering them |
| `reference_versions` | Conditional | Country/taxonomy/label mapping versions used by the batch |
| `execution_clock` | Conditional | Explicit replay/evaluation clock when relevant, never inferred from future-dated source rows |
| `staging_layout` | Proposed | Physical cache layout; not part of authoritative raw identity |

Execution attempts reference `batch_id` in application control; do not mutate the manifest to add attempt status. Parsing result receipts record `total = accepted + rejected`, output hashes and source-row references. An incomplete selection can be processed as explicitly partial, but cannot become evidence of complete coverage.

## Silver canonical responsibilities

Silver uses explicit schemas and Parquet-backed Iceberg. Refine field positions/types against codebook and fixture evidence as M04c adds geography, numeric domains and complete typed equality. Phase 1 projections are not a complete analytical schema.

| Logical dataset | Grain and required behavior |
| --- | --- |
| Events | One canonical event ID; preserve occurrence date, first-observation UTC time, codes, action geography, quality and provenance |
| GKG observations | One GKG record ID; document key is collection plus exact identifier; keep observation time and label/location evidence |
| Mentions | Exact occurrence fingerprint over the complete versioned typed vector; retain event/document and mention observation time |
| Provenance/variants | Source-version/row relations to canonical facts, all disputed variants and versioned resolutions |
| Quarantine | Raw-byte reference or recoverable bytes, source/version/row, validation rule, parser and resolution status |
| Analytical membership projections | Exact document/label and event/document identities with observation evidence; first/last timestamps alone cannot reconstruct intervening attention |

Equal keys and equal typed values collapse with provenance. Equal event/GKG keys with unequal typed content remain disputed and excluded from strict analytics until explicit resolution. Late discovery of a conflict retracts earlier eligible contributions. Do not choose the last arrival, normalize URLs aggressively or deduplicate real-world incidents implicitly. Hashes index typed equality; collisions require comparing complete typed values.

### Silver tables ([ADR-010](../../docs/architecture/adr/ADR-010-thin-silver-observation-index.md), 2026-12-13)

| Table | Schema | Role |
| --- | --- | --- |
| `observations` | `row_id, dataset, feed, file_version_id, row_number, observed_at, business_key, payload_hash, gkg_record_id, ingested_at` (`storage.silver.OBSERVATION_SCHEMA`) | Thin identity/provenance index: one row per accepted source occurrence; no payload. The original evidence is the Bronze row at (`file_version_id`, `row_number`) |
| `quarantine` | Complete normalized row (`storage.silver.SCHEMA`), raw bytes where the archive path has them | Rejected rows and their reasons |
| `events`, `mentions`, `gkg` | Normalized row without `raw_b64`, plus `status`, `source_occurrences` (`CANONICAL_SCHEMA`) | Canonical facts; the chosen occurrence's payload |
| `gkg` `source_fields` | 27 positions; only the [ADR-011](../../docs/architecture/adr/ADR-011-canonical-gkg-field-retention.md) retained fields are non-null (`storage.silver.GKG_RETAINED`) | Reduced canonical GKG; Bronze keeps every field |

- `payload_hash` = `identity('payload-v1', serialized typed vector)` is the normal-path payload fingerprint. It indexes
  typed equality and never proves it: a key becoming DISPUTED is verified against Bronze, and a new occurrence sharing
  a hash with its key's occurrences is compared on complete typed values; a contradiction fails closed.
- `source_occurrences` counts distinct occurrences (`row_id`) of the key in the index; a replayed source row adds none.
- Full payload retrieval is a targeted exception: verifying a new DISPUTED key, a prior representative of a repeated
  hash, a canonical row held by neither the batch nor the canonical table, the stream completion proof of a completed
  source version, and the periodic reference oracle.
- Canonicalization is key-scoped on every write path: keys of the batch's new occurrences, and for GKG every key
  sharing a record ID with them (the `RECORD_ID_REUSED` closure, which also updates earlier canonical rows).
- Compatibility: namespaces written before ADR-010 (wide `observations`, `equality_payload` columns) are refused by the
  writers, never migrated in place; new data goes to new namespaces. The previous artifact still reads old namespaces.

Global deduplication covers all canonical partitions, including records whose corrected timestamps move dates. The incoming date is not the deduplication boundary. Deduplicate MERGE source actions per target key and test canonical key uniqueness; Iceberg is not a primary-key constraint service. Every actual change produces old/new contribution evidence and coverage/quality revisions for invalidation. A transport duplicate with no canonical change produces no new analytical contribution.

## Gold generation manifest

A generation is a complete result for an explicit publication scope: one metric/window or a declared coherent multi-metric/window release. Its immutable manifest is required even when all outputs are empty. Per-window publication IDs in existing architecture may be members of a multi-table generation; they do not authorize mixing unrelated generations.

| Field | Requirement | Meaning |
| --- | --- | --- |
| `manifest_schema_version`, `generation_id`, `publication_scope` | Required | Immutable identity; metric/population/time basis/window keys or exact release members |
| `plan_id`, `operation_id`, `created_at_utc` | Required | Reproducible plan and original execution lineage |
| `silver_inputs[]` | Required | Complete table UUID/identifier, snapshot ID and schema references; one explicit snapshot vector |
| `input_revision`, `completeness_revision` | Required | Revisions frozen before computation; include quality/dispute revision references |
| `metric_versions`, `identity_policy_version`, `schema_versions`, `population` | Required | Metric/equality/schema/feed-selection meanings |
| `baseline_ref`, `baseline_cutoff_utc` | Conditional | Required for scores: immutable baseline table UUID/snapshot/version and exclusive training cutoff; explicitly not applicable for unscored outputs |
| `reference_versions`, `evaluation_clock_utc` | Required | Mapping policies and fixed analytical/replay clock |
| `required_outputs[]` | Required | Complete table inventory; omission is an error, not an empty table |
| Output `table_uuid`, `table_identifier`, `snapshot_id`, `generation_filter` | Required | Exact physical read reference and row selection, including scope where needed |
| Output `row_count`, `content_hash`, `hash_policy_version`, `empty_result` | Required | Validated logical payload count/hash; explicit zero result and empty marker. `hash_policy_version` is `sorted-row-sha256-v1` (legacy `Gold.run`) or `multiset-sha256-sum-v2` (B′ namespaces, ADR-009 O2); readers verify with the recorded version and refuse a missing or unknown one |
| `source_complete`, `quality_complete`, `coverage`, `exclusion_counts` | Required | Expected/observed source slots and quality accounting per required population |
| `expected_previous_head`, `authority_epoch` | Required | Expected acceptance state; not evidence that acceptance occurred |

For a no-row output, initialize/read an empty table snapshot if necessary; never invent a snapshot ID. Define a deterministic logical-row hash policy (ordering, types, nulls and float handling) before implementing validators; physical Parquet byte hashes are not an equivalent cross-run correctness reference. Exact numerical tolerances must be declared in fixtures rather than asserted after a mismatch.

The manifest's URI/digest and accepted pointer live in application control. Acceptance status is not patched into immutable manifest bytes. Readers resolve that pointer once and use every recorded snapshot/filter. [Publication protocol](recovery-and-consistency.md#gold-generation-publication) owns visibility.

## Partitioning and schema evolution

### Correctness clarifications — 2026-11-29

Source parsers retain positive signed-64-bit collection IDs. Silver's existing
physical `collection_id INT` limits accepted normalized facts to 1..2147483647;
larger parser-accepted IDs are typed rejects, with the projected collection left
null so quarantine itself remains representable. No table schema migration occurs.

The owner approved a diagnostic-only source-name rule on 2026-11-29: null, empty
and whitespace-only names count as missing; meaningful strings count as present.
M05 uses Python Unicode whitespace classification (`str.strip`) for this diagnostic
and preserves every stored source-name string exactly. Only VALID WEB rows count.

### M06 normalized-input extension — 2026-11-22

`Silver.ingest()` retains the archive interface. `Silver.apply()` accepts the same
bounded schema with an immutable input plan: query epoch/batch, planned Kafka offset
ranges, frozen source batch and artifact. Identical occurrence duplicates collapse
before MERGE; unequal payloads under one occurrence ID fail. `normalize_parsed()` and
the source-field parsers preserve existing equality/timestamp policies. Streaming
typed rejects retain exact source fields and recoverable Bronze provenance rather
than inventing raw row bytes; transport failures write separate create-only evidence
and hold the checkpoint.

Occurrence validation now uses the same comparison within/across batches: every
normalized field except operational `ingested_at` must agree, with `raw_b64`
compared separately when both inputs provide bytes. An absent transport byte copy
does not conflict with archive evidence; source fields, rejection and Bronze
provenance must still agree. Conflicting known byte copies reject. Canonical-lock
validation against both observations and quarantine precedes owner/operation
allocation and completed-operation retry return, and the lock remains held through
commit. A definite input rejection leaves the old head/data/owner state unchanged.
An externally held owner retains the caller's existing fail-closed lifecycle;
validation never releases another caller's owner.
Business-key typed equality/dispute rules are unchanged.

New streaming heads carry `input_kind=stream`, `complete_source_versions`,
`parser_rejections` and `consumer_binding`. `Gold.run()` still resolves the source batch
but does not certify stream completeness from inventory membership or observation
presence. Consumer qualification additionally checks registered source, complete
producer fingerprint/count/digest, unique reconstructed parser output and covered
offset bounds. Parser-rejection quality remains conservatively excluded.

Existing heads/dirty/operations/repairs hold M06 state; no SQL migration or owner RLS
change was added. Query/scope/claim records use distinct kinds and keys; long-lived
query state is not an unfinished canonical operation. `Control.put()` is not CAS:
locks, rereads and revision checks precede state changes. `storage.control.canonical()`
permits an internal call to reuse only ownership held by that same Control instance.
The independent bounded entry points still acquire their normal canonical owner.

Gold plans optionally bind an M06 claim with authority epoch, scope, input revision,
lease and expected previous pointer. The claim is checked before computation and
acceptance. Entire declared scopes replace coherently, including empty outputs;
no per-endpoint namespace was introduced. See [processing contracts and evidence](../../docs/modules/phase3.md)
for exact implementation/qualification status. Older logical-requirement inventories
below remain the original M04/M05 baseline, not a claim that every field was implemented.

### Implemented representation versus logical requirements

The inventories above retain the original logical requirements; they are not literal
JSON examples. Current representation is defined by `bronze/remote.py`, `coverage.py`,
`silver.py` and `gold.py`:

| Contract | Current representation and limit |
| --- | --- |
| Batch selection/coverage | With `--selection-id`, the batch binds the frozen `gdelt-selection-v1` inventory and coverage snapshot/revision. Legacy explicit-version batches retain selection-only coverage; do not infer a complete range |
| Silver files/tables | `observations`, `quarantine`, `events`, `mentions`, `gkg`. Logical event-document/dimension memberships are computed in Gold, not additional materialized Silver tables |
| Gold input/scope | `manifest.plan.silver_input.snapshot_vector`, `silver_head`, `namespace`, `ends`, `as_of`, `policy`, `source_versions` and `artifact_digest` |
| Gold revisions/dependencies | `plan.revision_bindings` holds Silver/source-quality/optional coverage fingerprints; `plan.repair` identifies a bounded repair revision; `plan.dependencies` records endpoints/training dependencies. No selection means SOURCE_ONLY qualification; old manifests remain LEGACY_UNBOUND |
| Gold outputs/acceptance | `required_outputs` and `outputs` hold native receipts/counts/hashes; `baseline_policy` records formula parameters. SQL operation disposition and `heads['gold:<namespace>']` confer acceptance, not a patched manifest |
| Authority/quality requirement | Existing canonical owner tokens serialize writers; there is no implemented general per-window authority-epoch field. Per-slot coverage revisions and conservative pinned-input quality exist, but broader authority/fault/restore qualification remains incomplete |

See [prerequisite contracts](phase2-prerequisites.md) for physical SQL payloads and
[M05 operations](m05-operations.md) for output columns and reader behavior. Field-name
differences must not be hidden by labeling every original logical requirement complete.

All physical layouts below are **initial hypotheses**, not measured optimizations.

| Data | Starting layout | Evidence before changing |
| --- | --- | --- |
| Bronze archives | `bronze/<dataset>/<feed>/date=YYYY-MM-DD/slot=<UTC-slot>/<sha256>.zip` | Listing/request behavior, retained bytes and upload patterns |
| Bronze manifests | Separate immutable source-version and parsing-batch prefixes keyed by identity/digest | Collision/retry behavior and lookup cost |
| Staging/quarantine | Isolated namespaces with batch/attempt provenance; never under canonical table paths | Cleanup safety and scratch growth |
| Silver facts | Separate fact tables, Iceberg day transform on the relevant analytical observation timestamp | Pruning, global-key lookup, shuffle, skew and MERGE rewrite cost |
| Small provenance/control data | Unpartitioned when small; PostgreSQL control rows are not Iceberg partitions | Cardinality and lookup patterns |
| Gold windows | Day transform of `window_end`; width/generation stay columns initially | File counts, pruning and complete-generation reads |
| Baselines | Current implementation uses a separate table partitioned by `days(window_end)`, like the other Gold tables | Actual dimensions/versions/support volume; no measured partition optimum |

No high-cardinality entity or per-15-minute partitioning is assumed. Retain source provenance by feed without putting feed into canonical business keys. Determine compression, file targets, sorting, optional key bucketing and compaction frequency from measurements; earlier 128–256 MiB figures remain hypotheses. Raw ZIPs are not compacted or rewritten.

Use explicit versioned schemas; prefer additive nullable fields initially. Validate old/new snapshot reads and null/default behavior. Iceberg field/partition evolution does not authorize changing identity, timestamp meaning or normalization silently: incompatible semantic changes need a reviewed new policy and replay/rebuild. [Iceberg evolution](https://iceberg.apache.org/docs/latest/evolution/).

## Retention and data protection

Retain all prototype snapshots initially. No duration is approved by this design. Before enabling cleanup, inventory references from accepted generations/baselines, active readers/rebuilds/repairs, unresolved commit evidence and retained experiments. Protect the referenced snapshots and reachable files using supported Iceberg references/retention plus the application's dependency inventory. A PostgreSQL reference alone does not stop Iceberg expiry.

Keep original Bronze and manifests for the agreed reproducibility horizon; define raw retention separately from Kafka and disposable staging. Kafka retention must cover measured outage plus catch-up needs; historical rebuild must remain possible after offsets expire. Keep catalog/control backups and their referenced objects coherent through the recovery horizon.

Use supported Iceberg compaction, snapshot-expiry and orphan-cleanup procedures through the canonical owner. Grace periods must exceed active write/recovery uncertainty. Do not apply generic object lifecycle deletion to active Iceberg files. Measure retained versions, backup size, scratch and compaction overlap before setting durations. [Iceberg maintenance](https://iceberg.apache.org/docs/latest/maintenance/).

Rebuilds pin their Bronze selection and old/new table snapshot vectors, write isolated candidates and preserve the previous accepted generation until validated cutover and retention release. Never delete evidence needed to reconcile an unknown commit.
