# Preliminary data model and contracts

Status: working data contracts for Candidate A under [accepted ADR-001](../architecture/adr/ADR-001-spark-hybrid-baseline.md). Implement and refine the fields needed by each module against actual source files/tests. Canonical Silver and bounded Gold are implemented; [Phase 2 contracts](../../storage/docs/data-contracts.md) and the [overview](../modules/phase2.md) describe their physical tables and current qualification. The logical table inventory below is a design model, not a claim that each projection is materialized. The [roadmap](../planning/development_roadmap.md#first-task--m02-offline-events-row-parser) scopes the first Events parser; no complete mapping is required before starting it.

## Source population and file identity

The working scope is all three GDELT 2.0 datasets from **both main and translingual feeds**: six dataset/feed streams, retaining feed provenance rather than adding feed totals blindly. Raw profiling and Bronze cover delivered records. Initial article-based Gold metrics use `MentionType=1` and GKG collection `=1` (WEB); event activity uses valid canonical Events in the selected files because Events do not supply the same document-collection field. Keep separate versioned populations (`events_feed_union_v1`, `web_documents_v1`); their denominators are not interchangeable. Preserve other collections without silently counting them as web articles. Validate these working rules as the corresponding datasets are implemented; they do not require building all six streams in the first parser task.

Freeze the two upstream historical manifests, selected UTC interval, source URLs, advertised byte lengths/MD5 values and retrieval timestamps. The [profiling procedure](../planning/gdelt_workload_profiling.md) defines exact selection and gap accounting. Historical bulk reads and Kafka replay must refer to the same active file-version set.

| Identity | Proposed definition | Consequence |
| --- | --- | --- |
| Logical file | `(dataset,feed,update_slot_utc,upstream_basename)` | Scheme changes/retries do not invent a new file; suffix/feed/timestamp must agree |
| File version | Logical file + SHA-256 of exact downloaded ZIP bytes | Provider MD5/size check transfer integrity when supplied; SHA-256 records actual content, not provider authenticity |
| Source row occurrence | File version + 1-based row number in the expected data member | Stable across retries of the same bytes; canonical business deduplication remains separate |
| Active input selection | One explicitly selected version per logical file, in a checksummed run manifest | Do not union conflicting versions or pick the latest silently |

Expected archives have one data member, no header, and LF-separated tab-delimited records; preserve a final non-newline-terminated row and trailing empty fields. Unexpected member layout, schema width or checksum goes to file/row investigation rather than concatenating arbitrary ZIP members. Retain original bytes. If a logical file changes hash, keep both versions, mark it disputed, withhold complete-window eligibility, and request a recorded version resolution. A previously accepted result remains an as-of result pending correction; it is not proof that the new file is equivalent.

Encode hashed identity tuples as compact UTF-8 JSON arrays in the documented field order, without optional whitespace or locale-dependent formatting; timestamps use fixed UTC strings, checksums lowercase hex, row number a positive decimal integer. Include a domain/schema tag in each hash. Transport `record_id` hashes `['gdelt-row-v1',dataset,feed,update_slot_utc,upstream_basename,source_file_sha256,row_number]`. Do not concatenate unseparated fields. Transport/file identity is implemented with ingestion; a pure row parser receives caller-supplied provenance.

Use `file_id=SHA256(JSON(['gdelt-file-v1',dataset,feed,update_slot_utc,upstream_basename]))` and `file_version_id=SHA256(JSON(['gdelt-file-version-v1',file_id,source_file_sha256]))` under that same encoding. Store original identity fields alongside hashes so equality/conflicts are auditable.

## Implemented local Phase 1 ingestion

The coordinator in `ingestion.coordinator` connects `ingestion.downloader`, `validator`, `publisher` and `replay` with the retained pure parsers and `storage.bronze`; discovery snapshots the official main/translingual master lists, validates their entries, and constructs an expected quarter-hour grid for an explicit UTC range. Incremental mode selects a bounded recent range against those lists, not a shared latest timestamp. Historical download stops at validated Bronze. Incremental ingestion publishes accepted records to Kafka; historical replay is a separate operation over registered archives. Run reports retain selected entries and index SHA-256 hashes. A run may be missing/incomplete even when other feeds processed successfully.

Local metadata is atomic JSON, not a database. Completed `manifests/sources/<dataset>/<feed>/<slot>/source.json` registers the original ZIP SHA-256, MD5, compressed size, dataset/feed/URL/filename/update slot, logical quarter-hour interval, member, validation status and download time. Content is validated before registration. Changed versions retain both ZIPs and conflict metadata while keeping the original selection; all conflicted sources remain blocked from automatic processing. Local file locking serializes writers. Interrupted HTTP requests restart the file; interrupted processing resumes from Bronze. A frozen run keeps missing entries missing until fresh discovery. CLI and layout are authoritative in [ingestion operations](../../ingestion/OPERATIONS.md).

Parsers live in `ingestion.parsers.events`, `.mentions` and `.gkg`, with unchanged record fields and parser version. Runtime configuration is in `ingestion.config`; CLI is `python3 -m ingestion`. Raw ZIPs, intermediate JSONL, registrations/reports and runtime logs have independently configurable directories. Run summaries include artifact paths/hashes, per-dataset/file counts, execution history/duration and transport; fixture mode is explicitly labeled. The existing Events implementation was moved, not replaced. Archive validation returns structured diagnostics and explicitly distinguishes a valid empty CSV from an invalid ZIP. Nonempty invalid/partial transfers are retained under `bronze/_invalid` with diagnostic metadata and no valid registration. Publisher/replay operations generate the intermediate files; historical download alone does not parse them.

The additional pure APIs are `parse_mention_row` and `parse_gkg_row`, returning immutable typed projections or the same `RejectedRow` type. Positional projections follow the [Events/Mentions codebook](https://data.gdeltproject.org/documentation/GDELT-Event_Codebook-V2.0.pdf) and [GKG 2.1 codebook](https://data.gdeltproject.org/documentation/GDELT-Global_Knowledge_Graph_Codebook-V2.1.pdf):

| Dataset | Zero-based projected fields | Semantics |
| --- | --- | --- |
| Mentions, 16 fields | 0 event ID; 1 first-event observation; 2 mention observation; 3 collection; 4 source; 5 document identifier | Positive integer ID/collection, strict UTC timestamps; source strings preserved; other fields remain untouched |
| GKG, 27 fields | 0 record ID; 1 observation/publication proxy; 2 collection; 3 source; 4 document identifier; 7 themes; 11 persons; 13 organizations | Timestamp-serial or timestamp-Tserial ID, strict UTC proxy and positive collection; nonempty document identifier; base lists split on semicolons |

GKG label arrays preserve order/repeats/interior empty entries and remove only the optional terminal delimiter. Commas inside base names are retained. All enhanced locations/offsets, tone, GCAM, translation and XML fields remain in `source_fields`; there is no lossy advanced normalization. *(Amended 2026-12-13 by [ADR-011](../architecture/adr/ADR-011-canonical-gkg-field-retention.md) for canonical GKG only: identity, base and enhanced label lists, locations and all names are kept; counts, tone, enhanced dates, GCAM, images/embeds, quotations, amounts, translation info and extras XML are null in canonical `gkg.source_fields`. Bronze and quarantine keep every field.)* Entire original source fields remain strings in every accepted projection. Invalid UTF-8, row structure, widths or required fields are explicit rejections. GKG special-collection DATE=0 is currently rejected for an unusable observation timestamp, with raw bytes retained, never replaced by arrival time. Document identifiers may be citations/DOIs, not just URLs.

Additional stable reasons are `INVALID_EVENT_TIME_DATE`, `INVALID_MENTION_TIME_DATE`, `INVALID_COLLECTION_ID`, `INVALID_DOCUMENT_IDENTIFIER`, `INVALID_RECORD_ID` and `INVALID_GKG_DATE`. Version `local-v1` JSONL envelopes include dataset/feed, file/version identity, URL, ZIP hash and row provenance. Rejection bytes use base64. Per-file and per-run totals reconcile accepted+rejected=total. Outputs are deterministic and published as complete directories; byte-different reruns under the same version fail. They are rebuildable intermediates, **not canonical Silver or globally deduplicated facts**.

Prior implementation notes record live smoke verification (not rerun by the Kafka/structure changes) against both latest manifests/historical-index prefixes and six archives at 2026-11-06 00:00 UTC passed: Events main/translingual 2,591/859 accepted; Mentions 3,804/964; GKG 1,308/1,439, with one translingual UTF-8 rejection out of 1,440 rows. These are sample observations, not a volume/performance benchmark. Metadata and smoke reports are generated outside Git; regular tests use synthetic fixed fixtures offline.

## Implemented Phase 1 Kafka envelope

Each valid Kafka message represents one parsed source row, never a ZIP. Envelope `gdelt-kafka-v1` contains the existing intermediate fields (`schema_version=local-v1`, dataset/feed, file/version IDs, URL, `source_sha256`, parsed `record`) plus `source_filename`, `file_update_time_utc` (timezone-aware UTC ISO string), `row_number`, deterministic transport `record_id` and `run_id`. The parsed record contains all source-field strings, provenance and the minimal typed projections above. `record_id` uses the exact domain-tagged tuple defined in [file identity](#source-population-and-file-identity), independent of run/topic.

Occurrence date, event/mention observation time and GKG observation/publication proxy keep their existing meanings; no arrival timestamp substitutes for source time. Kafka adds its transport timestamp, partition and offset. Download/arrival time is in source registration/logs, not a fabricated source timestamp. Accepted-row raw bytes are recoverable from immutable Bronze using file version and row; Kafka carries the lossless decoded field vector. Rejected rows are retained locally as original base64 bytes plus reason/provenance and are not sent to valid-record topics.

Events/Mentions message keys are decimal event IDs; GKG keys are compact JSON `[collection_id, exact_document_identifier]`. Three dataset topics preserve feed in each envelope. Live defaults to `gdelt.*`; replay defaults to isolated `gdelt-replay.*`, with configurable prefix. Keys route related records and do not impose uniqueness. Broker/client size limits must be checked against measured rows; oversize messages fail explicitly rather than being truncated.

Only fully acknowledged publication batches advance a contiguous accepted-row checkpoint. The incremental ledger is shared per configured destination/file/parser version; replay has a separate run namespace. Producer idempotence handles retries within a producer session, while restarts, partially failed batches and new replay runs may duplicate delivery. No end-to-end exactly-once or global business deduplication is claimed. [Module documentation](../modules/ingestion.md) defines receipt/counter meanings; [operations](../operations/ingestion.md) defines paths and recovery commands.

## Logical tables and grains

This table records the Candidate A / legacy logical model. Rows for control window ownership, control publications and future 15m cells describe the legacy frozen-epoch design. The B′ target tables are in [B′ layer contracts](#b-layer-contracts-target).

| Layer / table | Grain and proposed identity | Principal attributes |
| --- | --- | --- |
| Bronze source objects | Original compressed file, keyed by dataset/feed/date/name/checksum | Original bytes, source URL, checksum, byte length, discovery/download times |
| Control ingestion ledger | Dataset/feed/source URL/content checksum | Expected size/MD5 when available, SHA-256, state, attempts, error, row count, published progress |
| Silver events | One canonical `GLOBALEVENTID`; feed retained as provenance | Reported day, first-observed timestamp, actors, CAMEO codes, action country/coordinates, quality flags |
| Silver mentions | One source mention occurrence, using a fingerprint of typed fields | Event ID, first-event-observed timestamp, mention update timestamp, source/document, sentence/offsets, confidence, tone |
| Silver documents | One `(GKGRECORDID, collection, exact DocumentIdentifier)` (identity policy `m04-v2`, [ADR-004](../architecture/adr/ADR-004-validation-and-identity-contracts.md) D2); `RECORD_ID_REUSED` flags a record ID shared by several documents | Observation timestamp, source, distinct theme/person/org arrays, locations, tone, translation metadata |
| Silver event_document | Distinct `(event_id, document_key)` for event-article attention | First/last observation, mention occurrences and quality, optional GKG match |
| Silver document_dimension | Distinct `(document_key, observation_time, dimension_type, dimension_value)` | Theme/person/org membership, raw and normalized labels |
| Silver quarantine | Source row `(file_version_id, row_number)` + validation rule; typed rejects on both paths, parser rejects on the archive path (the stream path persists their identity in the publication binding, ADR-004 D1) | Original byte reference, reason, parser version, resolution status |
| Control canonical operations | Stable query-epoch/batch or batch-run/manifest operation ID | Intent, old/new dirty keys, per-table commit receipts, input snapshot vector, unresolved-commit status |
| Gold window metrics | `(metric, dimensions, time_basis, window_start, window_end, publication_id)` | Absolute value, source population, input cutoff, completeness, writer, generation |
| Gold baselines | `(dimension, width, UTC comparison slot, baseline_version)` | Training interval, support, mean/stddev share, denominator policy, cutoff |
| Gold topic bursts | `(topic/entity, width, window_end, baseline_version, publication_id)` | Counts/share, expectation, excess, lift, score, support, eligibility |
| Control window ownership | `(metric_id,metric_version,identity_policy_version,population,time_basis,width,window_end)` | Owner, lease, authority epoch, input/completeness revisions, accepted and serving heads |
| Control publications | One candidate/accepted complete metric/window generation | Expected row count/hash, input snapshot vector/offsets, baseline, epoch/revisions, state, activation sequence |
| Future Gold 15m cells | Bucket + population/policy + metric/dimension, with coherent cell manifest | Additive counts/sums or exact document/pair memberships; proposed optimization only |

Events/Mentions field semantics follow the [Event codebook](https://data.gdeltproject.org/documentation/GDELT-Event_Codebook-V2.0.pdf); GKG naming follows the [GKG 2.1 codebook](https://data.gdeltproject.org/documentation/GDELT-Global_Knowledge_Graph_Codebook-V2.1.pdf). Proposed derived identities and tables above are our design.

## Schema and equality rules

### Implemented M02 Events projection

`ingestion.parsers.parse_event_row(raw_row: bytes, *, source_id: str, row_number: int)` returns immutable `ParsedEvent` or `RejectedRow` without I/O. The [official Events codebook](https://data.gdeltproject.org/documentation/GDELT-Event_Codebook-V2.0.pdf) defines the source order and time/code meanings. Only these zero-based positions are projected:

| Position | Source | Output / validation |
| --- | --- | --- |
| 0 | GLOBALEVENTID | `event_id`: 1–19 ASCII digits, positive signed 64-bit integer |
| 1 | SQLDATE / Day | `occurrence_date`: valid eight-digit YYYYMMDD, Python `date`, no invented time/zone |
| 26 / 27 / 28 | EventCode / EventBaseCode / EventRootCode | Corresponding string attributes: nonempty ASCII digits; no stripping or loss of leading zeros |
| 59 | DATEADDED | `first_observed_at`: valid 14-digit YYYYMMDDHHMMSS, timezone-aware UTC `datetime` |

`source_fields` is an immutable tuple of all 61 decoded strings, including optional/trailing blanks and untouched unprojected values. Remove exactly one terminal LF or CRLF; remaining CR/LF is rejected as a multiple/malformed row. Strict UTF-8 decoding and exact field count precede projected-field validation. No occurrence/observation ordering, quarter-hour alignment, taxonomy membership or code-hierarchy/length validation is imposed.

Rejections include `raw_row`, `source_id`, `row_number`, `reason_code` and `diagnostic`. Stable first-error precedence is `INVALID_UTF8`, `INVALID_ROW_STRUCTURE`, `INVALID_COLUMN_COUNT`, `INVALID_EVENT_ID`, `INVALID_SQLDATE`, `INVALID_DATEADDED`, `INVALID_EVENT_CODE`, `INVALID_EVENT_BASE_CODE`, then `INVALID_EVENT_ROOT_CODE`. Caller argument type errors raise `TypeError`; a nonpositive row number raises `ValueError`. These are API misuse, separate from source-data rejection. No global deduplication is performed.

Verification: `python3 -m unittest discover -s tests -v` passed 11 tests with synthetic edge fixtures on Python 3.14.4; `python3 -m compileall -q ingestion storage tests` passed. No downloaded real-row fixture or broader integration is claimed by these tests.

Build the positional mapping incrementally for the sampled 61/16/27-field layouts as consumers need typed fields; preserve original source fields/bytes. Start with the Events ID, date/time and code projection in the roadmap, retaining the remaining columns as strings. For each implemented field record position, type, nullability and validation in code/tests and synchronize this contract. Working types: lossless signed 64-bit event IDs; string GKG/document/CAMEO/country identifiers; UTC timestamps parsed from `YYYYMMDDHHMMSS`; occurrence date from `YYYYMMDD`; nullable coordinates with range checks; distinct label arrays. Missing optional geography/labels are null/empty, not failures or zero coordinates. A complete typed mapping is not a Phase 1 entry requirement.

For canonical record equality, compare all versioned typed source fields, excluding ingestion envelope/feed provenance. Preserve exact decoded string case and Unicode content initially; do not apply case folding, URL rewriting or entity linking. Numeric/timestamp equivalence must follow the mapping, with null distinct from zero/empty string. Serialize typed ordered values under a schema tag for the fingerprint; verify full typed values when a hash is used as an index. Field-by-field conflict reports distinguish identity/action/time/geography changes from changes to ancillary counters/metadata. Initially any unequal typed payload under the same event/GKG ID remains disputed; relaxing this policy requires reviewed field precedence and retraction rules, not arrival-order selection.

GKG nested membership deduplication is an analytical projection, not a claim that two raw records with differently encoded fields are identical. The Mentions occurrence fingerprint covers its complete typed source-field vector; event-document attention applies its separate distinct-pair grain. Invalid UTF-8/required keys/times remain quarantined with raw-byte references. No alternative encoding or confidence threshold is inferred from the small sample. Optional confidence filtering and entity alias normalization are deferred metric-policy versions.

The initial label projection uses the base GKG Themes/Persons/Organizations fields; enhanced-offset fields remain provenance/optional enrichment and do not add memberships. Freeze the nested field grammar in the mapping attachment. The [analytics catalogue](../project/business_problem.md#mandatory-analytics-catalogue) owns its document denominator, hierarchy levels and output meanings rather than another formula copy here.

Implement full typed equality/fingerprinting with the canonical-storage/deduplication consumer, not in the first single-row parser. Width validation alone does not establish analytical correctness; extend fixtures as projected fields and real-source edge cases are added. Routine mapping clarifications update the module/tests and this document. Significant changes to architecture or metric meaning use ADRs; there is no per-field approval gate.

## Identity, deduplication and joins

**Implemented contract (ADR-004, identity policy `m04-v2`).**

- **Source-row identity** `(file_version_id, row_number)` is distinct from canonical
  business identity. Every row of a selected source has exactly one disposition:
  ACCEPTED (observation), TYPED_REJECT (quarantine) or PARSER_REJECT. Parser rejects
  are persisted as `[row_number, reason]` and re-derivable from Bronze.
- **GKG canonical identity** is `identity('gkg-v2', GKGRECORDID, collection_id,
  DocumentIdentifier)`. Translingual GKG serials restart after roughly 2,870 records,
  so a record ID can name two different documents. Each document stays a separate
  canonical row, flagged `RECORD_ID_REUSED`.
- **Conflict rule:** identical payloads collapse; a conflicting full payload under the
  same key is DISPUTED, shown by the explicit order
  `(observed_at, feed, file_version_id, row_number)`.
- **Known limit:** a corrected URL under the same record ID counts as a second, flagged
  document.

Store event IDs as 64-bit integers or lossless strings; CAMEO codes and GKG IDs as strings. Proposed canonical event identity is `GLOBALEVENTID`, matching the upstream globally unique record concept, subject to a cross-feed audit. Preserve every raw source/feed reference. Equal IDs with equal typed content collapse to one fact; equal IDs with conflicting content become a disputed identity, retaining all variants and excluding that identity from strict analytical counts until a versioned resolution. A later discovered conflict retracts prior contributions through dirty-window repair. Different IDs are different GDELT records even if they appear to describe one real incident; no semantic incident deduplication is claimed.

Mentions have no assumed universal single-column primary key. Initially fingerprint all typed source fields to remove exact repeated occurrences; preserve provenance separately. Also materialize distinct event-document pairs so repeated mentions do not inflate article attention. The exact-document policy below intentionally treats a reused URL as one document within each window; distinguishing publisher content revisions requires additional evidence and remains deferred.

The article-count policy is distinct exact `document_key=(collection,document_identifier)` within a window, **without feed in that key**. Retain GKG record counts separately. Equal GKG IDs/content collapse with provenance; conflicting content for the same record ID follows the disputed-record rule. Distinct GKG record IDs for the same document remain observation records, not additional articles. Union theme/entity memberships over that document's eligible observations **inside the window**, including both selected feeds; do not import labels observed only outside it. Repeated enhanced offsets contribute one membership. N counts all distinct eligible documents, including documents with no themes. A document observed in multiple windows may appear once in each; do not globally assign all its attention to its earliest observation.

Exact same typed Mentions occurrences across feeds collapse under the occurrence fingerprint; variants with different offsets/metadata can remain occurrences, while attention still deduplicates `(event_id,document_key)` within the filtered window. Event references to disputed identities are excluded from strict event-attention metrics with exclusion counts; unmatched non-disputed IDs can remain unenriched attention facts. Missing GKG matches do not erase Mentions.

Feed-specific provenance is always retained and the population version records whether one or both feeds are selected. Exact URLs are compared conservatively; alternate URLs, translated copies and syndicated articles are not automatically the same document. A changed URL can therefore overstate unique stories. Reused URLs/content revisions cannot be fully distinguished from GDELT metadata alone: the baseline policy counts one exact identifier within a window and discloses this limitation. Cross-feed overlap, entity label variation and collision/conflict rates must be profiled; changing identity policy requires reviewed versioning/replay, not silent merging.

Events → Mentions joins by event ID. Mentions → GKG joins by compatible collection + exact document identifier, then optionally a separately versioned URL-normalization map. Keep original identifiers; aggressive query-string removal can merge unrelated articles. These are many-to-many relationships. Aggregate at the intended grain before joining; do not count expanded theme × entity × location Cartesian products as events or articles. Unmatched references remain valid facts and are reconciled later. Mandatory GKG trends need no streaming three-table join.

The global `event_document` bridge supports lookup and first/last coverage; its first/last timestamps alone cannot reconstruct attention in every intervening window. Compute windowed event-document attention from Mentions observations filtered to that window, then deduplicate pairs. Do not infer continuous attention between first and last mention.

## Timestamp contract

| Dataset / field | Meaning retained | Initial monitoring time basis |
| --- | --- | --- |
| Events `SQLDATE` / codebook Day | Reported occurrence date with day precision; it can predate discovery by years | Separate daily occurrence-date exploration only; never invent sub-day time |
| Events `DATEADDED` | First GDELT observation/update timestamp for the coded event record | `event_first_observed_at`; new-event 15m/1h/24h counts |
| Mentions `EventTimeDate` | First observation of the referenced event, not time of this mention | Event vintage/enrichment; not the current attention clock |
| Mentions `MentionTimeDate` | Timestamp of this upstream mention update | `mention_observed_at`; attention windows over occurrences then distinct pairs |
| GKG `DATE` | Codebook describes document publication time but also common file-level timing; retain the actual upstream value | `document_observation_proxy_at`; themes/entity attention, explicitly not independently verified publisher time |
| Any source filename timestamp | Update slot identified by the source archive | Completeness/provenance and delay audit; not a replacement for an invalid timed field |
| Local arrival / Gold / serving times | Retrieval, Kafka acknowledgement, analytical commit and query activation | Processing/freshness measurements only, not analytical event-time substitution |

The [Event/Mentions codebook](https://data.gdeltproject.org/documentation/GDELT-Event_Codebook-V2.0.pdf) and [GKG codebook](https://data.gdeltproject.org/documentation/GDELT-Global_Knowledge_Graph_Codebook-V2.1.pdf) support upstream meanings; the monitoring column names and metric choices are proposed project semantics. "Event-time processing" here means grouping by the chosen record observation clock, not asserting physical occurrence time. Preserve UTC precision and original values; retain a separately verified publisher timestamp only if a future data source supplies one.

Unknown/invalid timestamps are quarantined or explicitly excluded from timed metrics; never silently substitute ingestion time or advance a clock from the maximum future-dated record. File-slot/field disagreements are surfaced as quality anomalies with a reviewed parser rule. Window ends follow the [explicit observation/replay clock](../architecture/window_computation.md), while retrieval/publication times allow latency to be measured independently.

## Late data, gaps and validation

Persist all valid late observations in canonical Silver, regardless of hot-window eligibility. Dirty-key enumeration includes each changed fact's old/new times and dimensions; historical correction, conflict resolution and source completeness changes use the same mechanism. The proposed hot horizon is two hours of **window-end age**, not record age. Beyond-hot keys remain queued until repair and dependent baselines/scores are versioned; previously published results retain their as-of cutoff and pending-correction status.

Track expected dataset/feed/quarter-hour intervals independently of row counts. A slot is source-complete only after every required file is verified/published and its acknowledged offset barriers have been consumed, or after equivalent bounded-input validation. A verified zero-row file is empty; 404, download failure, missing feed or unconsumed offsets are unknown/incomplete. Quarantined/disputed exclusions are a separate quality status. Partial exploratory results may be served with coverage metadata, but strict complete-window burst rankings exclude incomplete/degraded intervals; baseline support excludes them rather than adding zeroes.

Represent `source_complete`, `quality_complete`, expected/observed slots per feed, excluded/conflicting rows, input cutoff and pending dirty revision alongside every publication. Later recovered files trigger recomputation rather than appending another total to a visible result. Completeness is determined for the metric's required datasets, not by a global pipeline heartbeat.

Initial checks: expected field count, strict decoding, identifier/timestamp validity, coordinate range, known numeric domains, and nonempty required keys. Preserve optional missing values as null and count them. Keep unknown theme codes as values; taxonomy growth is not automatically a malformed record.

Action location, actor affiliation and document-mentioned countries must have different column names. Retain original geographic code system and a versioned crosswalk to the dashboard's ISO codes; do not equate actor three-character codes with two-character geographic codes. Retain unmatched codes as unknown. Country concentration proposes `HHI=sum(country_share^2)` over valid action countries, alongside valid/unknown denominators. A document containing multiple countries contributes once to each country's document-presence measure, which is explicitly non-additive across countries.

## Storage and publication

Candidate A uses Parquet-backed Iceberg for Silver and Gold. The approved Phase 2 [layout hypotheses and schema/retention contracts](../../storage/docs/data-contracts.md#partitioning-and-schema-evolution) refine the initial direction: Silver by relevant observation day, Gold by window-end day, and small baselines initially unpartitioned with width/slot retained as columns. Implementation and layout measurements remain pending. Candidate B uses immutable Parquet generations and explicit committed manifests. Do not partition by high-cardinality entities or by every 15-minute window. File-size targets such as 128–256 MiB are tuning hypotheses; sparse partitions need not reach them.

**Legacy `m05-v1` publication (superseded by endpoint revisions under `m05-v3`, see [B′ layer contracts](#b-layer-contracts-target)):** publish complete metric/window generations of absolute values, including zero/empty-window metadata, not additive retries. A publication chooses one authority for that whole window, so removing a dimension in a corrected generation cannot leave a stale row visible. Only the canonical commit owner may accept a staged candidate after epoch/revision checks; Gold object existence is insufficient. The serving reader selects the highest authorized activation sequence, then one publication's rows. It must not take the maximum count, mix generations, or sum every stored version. The [commit protocol](../architecture/data_flow.md#12-legacy-frozen-epoch-path-migration-and-experiments-only) defines retry and incomplete/stale-generation rejection.

Under B′, exact rolling distinct counts use the per-quarter occurrence and gap algorithm in [window computation](../architecture/window_computation.md#4-exact-distinct-counting-the-gap-algorithm-a9). Scalar sums are used only for metrics proven additive (distinct `event_id`).

Version envelopes, parsers, taxonomy/country maps, metric definitions and baseline rules. Preserve additive compatibility where possible; incompatible changes create a new generation with replay and explicit review. See [data flow](../architecture/data_flow.md) for recovery and authority transitions.

## B′ layer contracts (target)

These contracts are accepted under [ADR-008](../architecture/adr/ADR-008-continuous-slot-incremental-spark.md) and are
**not implemented**. Identities and parsing rules above (ADR-004) are unchanged.

| Layer | Table | Grain / identity | Partitioning | Notes |
| --- | --- | --- | --- | --- |
| Bronze | Source objects + manifests | Original ZIP per source version (`file_version_id`) | GCS create-only objects | [ADR-005](../architecture/adr/ADR-005-bronze-on-gcs.md); immutable |
| Control | Slot ledger | Source version `v = (dataset, feed, slot, file_version_id)` | PostgreSQL | State, `expected_records`, per-topic/partition offset ranges, consumed counts ([data flow §3](../architecture/data_flow.md#3-slot-ledger-and-kafka-completion-markers)) |
| Silver | `observations` | `row_id` (deterministic occurrence) | Key-derived locator | Insert-only; deduplicated on `row_id`. Thin identity/provenance index, no payload; Bronze row (`file_version_id`, `row_number`) is the evidence ([ADR-010](../architecture/adr/ADR-010-thin-silver-observation-index.md)) |
| Silver | `quarantine` | `row_id` + reason | Ingestion day | Feeds reject accounting and `m05-v2` rule (a) |
| Silver | Canonical `events` / `mentions` / `gkg` | `business_key` (events `str(event_id)`; mentions `identity('mention-v1', equality)`; GKG `identity('gkg-v2', record_id, collection_id, document_identifier)`) | Locator: `truncate(event_id, 1e6)` / `days(observed_at)` / GKG record-ID date prefix | Key-scoped canonical with merge-on-read ([data flow §4](../architecture/data_flow.md#4-incremental-silver)) |
| Gold | `occ` | `(q, family, kind, label, item)`; `doc = struct(collection_id, document_identifier)` | `days(q)` | Counting identity only; 48 h retention |
| Gold | `evidence` | `(q, qrev, family, kind, label, collection_id, document_identifier, source_name)` | `days(q)` | Provenance for drill-down; `source_name` is never a counting identity |
| Gold | `cells_distinct` / `cells_events` | `(q, family, kind, label, gap)` / `(q, kind, dim)` and coordinates | `days(q)` | Recomputed per quarter |
| Gold | `windows` | `(window_end, width_minutes, metric, dimension_kind, dimension, revision)` | `days(window_end)` | `m05-v3`: no `sources` / `evidence` arrays; positive counts only |
| Gold | `baselines` / `bursts` | `(window_end, width_minutes, dimension_kind, dimension, revision)` | `days(window_end)` | `m05-v3` sparse: labels with `count_E > 0` only ([window computation §7](../architecture/window_computation.md#7-sparse-baselines-and-bursts-output-contract-m05-v3-a10-d2)) |
| Serving | ClickHouse revisions, `evidence`, `releases`, `released_*` views | `(scope, window_end, width_minutes, revision)` | `toYYYYMMDD(window_end)` | [Serving contract](../modules/phase4.md#b-target-serving-contract-m05-v3) |

Policy versions:
- `m05-v1`: formulas, unchanged;
- `m05-v2`: window-scoped quality ([ADR-007 §7](../architecture/adr/ADR-007-window-scoped-quality.md#7-accepted-policy-m05-v2-2026-12-11-normative));
- `m05-v3`: output and serving contract.
