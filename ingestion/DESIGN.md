# Ingestion technical design

> **Architecture status (2026-12-11).** Under the accepted B′ target ([ADR-008](../docs/architecture/adr/ADR-008-continuous-slot-incremental-spark.md)), live acquisition polls `lastupdate*.txt` at a short interval. Missed slots are recovered through the `masterfilelist` cache. After a full flush, the publisher writes per-source completion markers carrying per-topic and per-partition offset ranges into the PostgreSQL slot ledger ([data flow §2–§3](../docs/architecture/data_flow.md#2-source-acquisition-and-detection)). Historical bulk processing reads Bronze directly. The content below describes the implemented Phase 1 behaviour.

M04 adds a separate [durable storage/publication entry point](../storage/docs/operations.md). This document describes standalone Phase 1 local behavior. Loading `M04_REQUIRE_DURABLE=1` makes the local archive publisher refuse publication; durable work must use registered remote Bronze through `python -m storage publish`. M04 service acceptance is tracked separately and is not implied by the Phase 1 evidence below.

The accepted baseline remains [ADR-001](../docs/architecture/adr/ADR-001-spark-hybrid-baseline.md). This module implements source ingestion and Kafka transport/replay only. Start with the [module overview](README.md). The [data contract](../docs/data/preliminary_data_model.md) owns record identity, field positions and source timestamp semantics; [operations](OPERATIONS.md) owns commands and troubleshooting.

| Module | Interface and responsibility |
| --- | --- |
| `ingestion.downloader` | `Client.download/lines` provides timeout/retry and mockable HTTP. `sources.discover` snapshots official main/translingual master lists and returns an expected quarter-hour grid, including explicit missing intervals. Historical and incremental retrieval use the same six-stream discovery. |
| `ingestion.validator` | `inspect_archive(path, source) -> ValidationResult` returns validity/reason, SHA-256/MD5, compressed/expanded size, CSV member and empty-data flag. `validate_zip` retains the existing raising/member-name API for processing. Neither modifies bytes; filesystem errors while opening/hashing an unreadable path can raise rather than return a validation result. |
| `ingestion.publisher` | `KafkaPublisher(KafkaSettings)` publishes bounded batches and returns delivery receipts. `parsing.process_archive` uses the existing pure Events/Mentions/GKG parsers and writes deterministic intermediate JSONL. `archives.publish_archive` reads valid JSONL and checkpoints fully acknowledged batches. |
| `ingestion.replay` | `archived_selection` selects registered Bronze versions by explicit range and dataset/feed, reports gaps, and orders by UTC slot/dataset/feed. `RateLimiter` applies a shared monotonic pacing clock to accepted records across files; zero means maximum speed. The coordinator passes those archives through the same publisher used by incremental ingestion. |

`ingestion.coordinator.run` connects these boundaries, serializes local writers with a manifest-root filesystem lock, persists run state and closes the producer. `config.RuntimePaths` separates raw archives, intermediates, manifests and logs. `storage.bronze.archive_source` retains the existing checksum-addressed immutable archive boundary and atomic registration/conflict policy. Pure `ingestion.parsers` APIs retain their existing typed projections, all original source-field strings, rejection bytes and `local-v1` version.

## Workflows

```mermaid
flowchart LR
    S[GDELT manifests / fixed fixtures] --> D[downloader]
    D --> V[validator]
    V --> B[Immutable Bronze + registrations]
    V --> Q[Invalid / partial archive evidence]
    B --> R[replay: selection + rate]
    B --> I[incremental: destination progress]
    R --> P[publisher: parsers + acknowledged batches]
    I --> P
    P --> K[Kafka dataset topics]
    P --> J[Valid / rejected JSONL]
    P --> C[Progress + delivery receipts]
```

Discovery tolerates bare GDELT directory URLs (`http://data.gdeltproject.org/gdeltv2/` or the HTTPS equivalent) found in real master lists: these identify no source file and are counted in a warning per feed. Snapshots remain unchanged. Other malformed entries still fail discovery with the feed and line number; no unknown file entry is silently discarded.

`historical` stops at validated Bronze; it neither parses nor publishes. `reprocess` is the retained offline parsing command. `incremental` discovers a recent range or explicit recovery range, reuses registered archives, parses and publishes through a destination-specific ledger. `replay` has an independent run namespace and never invokes the downloader. A fresh replay intentionally republishes; `resume` continues the same frozen selection/rate/destination. A manifest-missing interval is not success and remains missing in that frozen run; a fresh incremental scan can discover delayed files. Only one-time scans are implemented; callers must schedule repeated commands for polling. A recent scan includes the current quarter-hour slot, which may not yet be available. Explicit ranges support older gap recovery.

## Kafka transport and progress

Three live topics default to `gdelt.events`, `gdelt.mentions`, `gdelt.gkg`; replay defaults to `gdelt-replay.*`. Each JSON message carries the parsed projection/source strings plus dataset/feed, URL/basename, source ZIP hash, file/version IDs, source slot in UTC, row number, run ID and deterministic transport `record_id`. Invalid rows are retained locally with raw bytes and are not sent to valid-record topics. No Silver normalization or global deduplication occurs.

Events/Mentions keys are decimal event IDs; GKG keys are compact JSON `[collection_id, exact_document_identifier]`. Related records route consistently; a key is not a uniqueness constraint. `record_id` follows the existing domain-tagged source-row identity hash, independent of the run and topic. Source observation timestamps remain distinct from occurrence dates; Kafka's transport timestamp does not replace either.

The producer explicitly uses `acks=all`, idempotence, at most five in-flight requests per connection, 10ms linger, a 64KiB batch target, bounded delivery timeout and a bounded application batch (default 500 records). See [official producer callback/flush behavior](https://docs.confluent.io/kafka-clients/python/current/index.html) and [librdkafka idempotence configuration](https://github.com/confluentinc/librdkafka/blob/master/INTRODUCTION.md#idempotent-producer). Delivery callbacks, not successful enqueue calls, determine success. `flush` drains callbacks before checkpointing and on shutdown. Oversized records and other errors produce source/row delivery receipts and leave progress incomplete.

Publication checkpoints store a contiguous count of acknowledged **accepted JSONL rows**, not source row numbers; rejections do not shift provenance. An entire batch advances only when every record is acknowledged. On partial failure, retain every receipt and retry the batch on resume, including any previously acknowledged members. Receipts store topic/partition/offset or an error, source and row. A crash between Kafka acknowledgement and atomic checkpoint persistence can duplicate messages. Delivery is at-least-once under successful resume/retry, not end-to-end exactly-once. No transaction spans Kafka and the local filesystem.

Incremental checkpoint namespaces hash the configured bootstrap-server string and topic prefix; input keys also include parser and file versions. Changing destination spelling/prefix or deleting progress may republish records. Keep one local owner per shared manifest/archive set and retain progress. Resume freezes Kafka settings. Replay order describes enqueue order; independent Kafka partitions/topics do not have global consumption ordering.

## Evidence and metrics

Each file reconciles `total = accepted + rejected`. Parsed counts describe selected file contents (including previously completed files); historical download reports zero parsed rows. Publication counts distinguish acknowledgements/failures in this execution from cumulative committed progress. Receipts may exceed distinct records after retries. Run history records execution timestamps, duration and metrics; interrupted acknowledged checkpoints are reusable.

Download bytes/rate count completed HTTP responses, including manifest snapshots; incomplete response bytes remain diagnostic evidence and are not counted as completed throughput. Publication seconds cover the publisher/checkpoint phase, including pacing and acknowledgement wait; full run duration also includes discovery, validation and parsing. `published_records_per_second = acknowledged_this_execution / publication_seconds`. Replay rate controls enqueue spacing, not a guarantee of broker/consumer arrival rate; the first record is immediate and slow processing reduces achieved throughput. These metrics are measurements from a particular run, not scalability claims.

Validation accepts a single unencrypted root-level CSV member with readable CRC and matching advertised size/MD5 when present. SHA-256 records exact downloaded content. A valid zero-row CSV is `VALID_EMPTY`; a zero-byte download, missing member, corrupt ZIP, unexpected member layout or checksum mismatch is invalid. Nonempty invalid/partial bytes go to `bronze/_invalid`, with diagnostics in `manifests/invalid`, and no valid registration. Original valid archives and conflicting versions remain unchanged.

## Record contract

The pure row interfaces are `parse_event_row`, `parse_mention_row` and `parse_gkg_row`, each taking `raw_row: bytes`, keyword-only `source_id: str` and `row_number: int`. They return a frozen typed projection or `RejectedRow`. Events require 61 fields, Mentions 16 and GKG 27. Strict UTF-8, LF/CRLF handling, trailing blanks and leading-zero codes are preserved. Rejections contain original bytes, source ID, row number, stable reason code and diagnostic; invalid caller arguments raise exceptions.

Events project ID, occurrence **date**, first-observation UTC timestamp and event/base/root code strings. Mentions project event ID, first-event and mention observation timestamps, collection/source/document. GKG projects record ID, observation/publication proxy, collection/source/document and base theme/person/organization lists; other nested fields remain intact in `source_fields`. No entity resolution or advanced normalization occurs. GKG DATE=0 is rejected rather than replaced with arrival time. Exact field positions and rejection rules remain in the [project data contract](../docs/data/preliminary_data_model.md).

Intermediate envelopes contain `schema_version=local-v1`, `dataset`, `feed`, `file_id`, `file_version_id`, `source_url`, `source_sha256` and `record`. Kafka adds `envelope_version=gdelt-kafka-v1`, `record_id`, `run_id`, top-level `row_number`, `source_filename` and `file_update_time_utc` (ISO UTC). The parsed `record` preserves all decoded source strings and row provenance. Accepted original bytes remain recoverable from Bronze; rejected bytes are base64 in local JSONL and never published to the valid-record topics.

`file_id` hashes compact JSON `['gdelt-file-v1',dataset,feed,slot,filename]`. `file_version_id` hashes `['gdelt-file-version-v1',file_id,zip_sha256]`. Transport `record_id` hashes `['gdelt-row-v1',dataset,feed,slot,filename,zip_sha256,row_number]`. All use SHA-256; slot is `YYYYMMDDHHMMSS`. These identify delivered source occurrences, not canonical real-world events/documents.

## Runtime layout and publication boundaries

Default CLI paths (all configurable; see [operations](OPERATIONS.md)):

```text
.local-data/
  bronze/<dataset>/<feed>/<slot>/<sha256>.zip
  bronze/_invalid/<dataset>/<feed>/<slot>/<sha256>.zip
  intermediate/local-v1/<dataset>/<feed>/<slot>/<file-version-id>/
    valid.jsonl  rejected.jsonl  summary.json
  manifests/
    sources/<dataset>/<feed>/<slot>/source.json
    invalid/<dataset>/<feed>/<slot>/<sha256>.json
    runs/<run-id>/
      main-index.txt  translingual-index.txt  report.json  summary.txt
    publication/<namespace>/local-v1/<file-version-id>/
      progress.json  deliveries-<attempt>.jsonl
logs/ingestion/
  ingestion.log
  runs/<run-id>.log
```

Source CSV members are read directly from ZIPs without persistent extraction. Historical download alone creates no intermediate parsing files; `reprocess`, replay and incremental parsing write JSONL, not CSV.

Downloads use temporary files before validation, content-addressed archive moves and atomic JSON registration. Conflict metadata is retained alongside the source registration. Parsing publishes a complete temporary output directory atomically; a rerun with different output under the same parser/file version fails instead of replacing it. This is local process-crash recovery, not a distributed transaction or a power-loss durability guarantee. Legacy Bronze registrations and root `runs/` metadata remain readable; reuse/resume can copy metadata to the current layout without modifying ZIP bytes.

`RuntimePaths.create` resolves relative paths against the repository root. CLI defaults logs to repository `logs/ingestion`; library root-based configuration instead defaults logs under that root. One filesystem lock serializes writers sharing a manifest root. Processes sharing Bronze must also share that manifest root.

Run state distinguishes `complete`, `incomplete`, `discovery_failed` and `interrupted`; item states include `missing`, `unavailable`, `failed`, `conflict`, `archived`, `processed` and `published`. Discovery errors are persisted; file failures are logged and processing continues with other files. Interrupted exceptions propagate after progress/report cleanup. `resume` uses the original operation, selection, Kafka settings and replay rate; completed publications skip sending but currently still revalidate/reparse their inputs. An unacknowledged or partly acknowledged batch never advances the cursor. Checkpoints, rather than only run reports, are authoritative for publication progress.

Logging uses UTC timestamps, severity, run ID and component name, with console stderr, a shared file and a per-run file. It records HTTP attempts, validation, paths, parsing progress every 10,000 rows, rejection source/row/reason, delivery failures and final counts. It avoids full raw-row payloads. Resume appends to the same run log; report execution history retains previous durations/metrics while top-level execution counters describe the latest invocation.

## Current limits

The implementation is sequential and local, with no background polling, distributed locking, automatic conflict resolution, TLS/SASL CLI configuration or retention manager. Kafka and filesystem progress do not commit atomically. Broker retention/deletion is not reconciled with the publication ledger: a completed checkpoint does not prove that Kafka still retains those records. The Compose service is one broker with replication factor one, not the final distributed platform. Spark, Silver/Gold, analytics, global deduplication and Kubernetes are not implemented here.
