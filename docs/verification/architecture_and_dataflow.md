# Audited architecture and data flow

Inspected 2026-11-29 against [responsibilities](../architecture/component_responsibilities.md),
[data flow](../architecture/data_flow.md), accepted ADRs and actual code. See
[execution evidence](test_execution_evidence.md) for what ran versus what was inspected.

```mermaid
flowchart LR
  A[GDELT manifests and ZIPs] --> B[M01 acquisition and validation]
  B --> C[Local landing and registered remote Bronze]
  C --> D[M02 parsed accepted rows]
  D --> E[M03 Kafka and producer barriers]
  E --> F[M06 bounded micro-batches and completion proof]
  C --> G[Independent archive Silver build]
  F --> H[M04 canonical Silver snapshot vector]
  H --> I[M05 exact windows and baselines]
  G --> J[M05 bounded reference]
  I --> K[M06 accepted complete Gold head]
  K --> L[M07 verified staging and SQL authorization]
  L --> M[ClickHouse activation and release views]
  M --> N[M08 Grafana read-only panels]
```

The bounded M05 path can accept Gold without M06. The independent reference reads
Bronze directly into a **different** Silver namespace; it does not copy streaming
Silver. Canonical facts are not Kafka messages, and accepted Gold is not automatically
query-visible. M09 evidence and M10 placement remain distinct from those authorities.

| Module / actual entry point | Contract and persistence boundary |
| --- | --- |
| M01: `python -m ingestion historical/incremental`; `ingestion/coordinator.py:run`, `downloader/sources.py:discover`, `downloader/http.py:Client.download` | Official main/translation master-list size/MD5/URL entries; explicit expected UTC quarter-hour slots and gaps; fsynced downloads, size/MD5/SHA-256/ZIP/member checks; original local ZIP and registration preserved |
| M02: `ingestion/publisher/parsing.py:process_archive`; `ingestion/parsers/{events,mentions,gkg}.py`; `storage/normalize.py` | Headerless strict UTF-8 TSV with 61/16/27 fields; parser `local-v1`; typed policy `m04-v1`; rejected raw bytes or recoverable Bronze provenance. Original source fields retained |
| M03: ingestion incremental/replay, durable `python -m storage publish`; `ingestion/publisher/kafka.py`, `storage/publication.py:publish` | `gdelt-kafka-v1` JSON including schema/file/version/hash/row/run/fields; topics `<prefix>.events/.mentions/.gkg`. Events/Mentions key by event ID, GKG by exact collection/document. Separate topics do not promise cross-topic ordering. Delivery callbacks, durable cursor/output digest and first/end offset barriers |
| M04: `python -m storage promote/freeze/ingest/rebuild`; `storage/bronze/remote.py:Bronze`, `storage/silver.py:Silver` | Remote original archives/source/batch manifests; application SQL `m04.sources/batches/publications`; native Iceberg `observations/quarantine/events/mentions/gkg`. Completed SQL head pins table UUID/snapshot/schema receipts; never mix latest table states |
| M05: bounded Gold commands; `storage/gold.py:Gold.compute/run/read` | Observation-time `[T-W,T)` at quarter-hour ends, W=15/60/1440; A01–A07 sole metric authority. Three immutable output families and checksummed manifest, with policy/training/input/revision provenance |
| M06: `python -m processing run`; `processing/streaming/{job,runtime,pipeline,control}.py` | Frozen query epoch, source inventory, initial/exclusive offset ranges, artifact, batch IDs; one dispatcher and canonical owner; durable claims/dirty/repairs in existing SQL. Persistent host checkpoint owns Spark transport restart; SQL/receipts own canonical and analytical visibility |
| M07: `python -m serving publish/watch/resume/refresh`; `serving/source.py`, `publisher.py` | Reads only accepted pinned Gold; verifies full source content; UTC export and typed RowBinary. Plan bound to target URL/database, namespace, source generation/manifest and serving artifact. PostgreSQL sequence authorization precedes activation marker |
| M08: provisioned `serving/dashboard/gdelt.json`, builder and datasource | Read-only `m08_reader`, ClickHouse `released_*` pinned by scope/publication; `active_releases` supplies current selection. UTC endpoints/width/population labels, exact upstream metrics; no access to internal M06 control or analytical recomputation |

## Identity and grain

- Logical file ID hashes dataset/feed/slot/filename; file version additionally binds
  archive SHA-256. A changed version requires explicit resolution and rebuild semantics.
- Transport `record_id` hashes source coordinates/checksum/row. Silver `row_id` hashes
  source version, one-based row and policy. These identify **occurrences**, not events.
- Event business key: event ID. GKG: exact record ID. Mentions: hash of full typed
  source vector. Event/GKG differing equality payloads become DISPUTED; exact equal
  facts retain source occurrence counts. Source names/document identifiers are not
  silently normalized into domains or aliases.
- A03 documents: `(collection_id, document_identifier)`, WEB collection 1, distinct
  within the selected interval; A04 pairs also include event ID. Labels can overlap.
- Gold dimensional keys include generation/end/width/kind/dimension and metric for
  windows. Serving row keys retain that grain; publication identifies the full bundle.

## Ownership and lifecycle

[Control.owner/canonical](../../storage/control.py) combine advisory locks with durable
RUNNING/STOPPED markers. Lost connection releases a PostgreSQL lock but does not prove
tasks stopped; automatic takeover is forbidden. Independent staging workers do not
own canonical acceptance. `Control.put()` is an upsert, not compare-and-set.

[Silver.apply](../../storage/silver.py) binds immutable input/operation, commits each
native table, resolves uncertain responses from lineage metadata and records receipts.
Only the completed vector becomes a head. Rebuild uses an isolated namespace and
expected-previous activation. Application append-only Bronze follows ADR-002, not
storage-enforced WORM or a claim of full backup/restore qualification.

[Gold.run](../../storage/gold.py) progresses PLANNED→STAGED→VALIDATED→ACCEPTED or
REJECTED. All three relations, row hashes and manifest must exist before short fenced
revision/previous-head checks and transactional SQL head advancement. Dirty work and
repair revisions prevent old computations from certifying changed input. M06 uses
this existing path, conservatively replacing its whole declared endpoint scope and
28-day baseline dependencies. No per-endpoint namespace or independent metric engine.

[Publisher](../../serving/publisher.py) progresses PLANNED→VALIDATED→AUTHORIZED→ACTIVE.
It holds the serving-writer scope, rereads accepted/owner/correction state under existing
fences, authorizes a monotonically increasing sequence in SQL, then mirrors the marker
into ClickHouse. Partial staging is hidden; `FINAL` views and row keys make retries
safe. Highest sequence wins; old dimensions disappear under full replacement, including
an empty generation. Recovery of an **already authorized** marker is distinct from
new authorization and does not allocate new authority.

Stable serving URL/database identity is an operational requirement; alias/rebinding
does not acquire a new identity system here. Checkpoint and artifact bindings likewise
must not be edited to bypass incompatibility. See [findings](module_findings.md).
