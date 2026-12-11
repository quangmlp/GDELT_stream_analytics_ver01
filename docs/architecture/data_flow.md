# End-to-end data flow, consistency and recovery

**Architecture baseline:** accepted [ADR-001: Spark hybrid](adr/ADR-001-spark-hybrid-baseline.md). **Implementation status refreshed: 2026-11-22; design contracts retained.** This is the single end-to-end data-flow document. It combines the system overview with the detailed consistency and recovery design; target diagrams and protocols do not assert an operational pipeline.

**Both historical and incremental data can pass through Kafka.** Both originate in source archives, and both can be registered in durable Bronze. Historical bulk processing also has a direct Bronze-to-Spark batch path. Bronze is the authoritative raw reconstruction source; Kafka is transport, buffering and controlled replay within retention.

## Overall architecture

Diagram labels distinguish evidence from design:

- `[I]` Implemented Phase 1 behavior with local test/run evidence; no claim that services are currently running.
- `[D]` Implemented bounded Phase 2 path with local service evidence and remaining full acceptance gaps; see [final verification/addendum](../../storage/docs/phase2-final-verification.md) and the [Phase 2 reading map](../modules/phase2.md).
- `[P]` Target capability outside the implemented bounded path. M05, durable coverage and bounded correction revisions have local evidence; full qualification remains incomplete. Consult the status table rather than interpreting target blocks as implemented.
- Solid arrows move data. Dotted arrows exchange catalog references or application control state.

```text
+----------------------------------+       +----------------------------------+
| Historical GDELT selection [I]   |       | Incremental GDELT selection [I]  |
| Events / Mentions / GKG          |       | Events / Mentions / GKG          |
| main + translingual              |       | main + translingual              |
+----------------------------------+       +----------------------------------+
                  |                                          |
                  +--------------------+---------------------+
                                       v
                 +------------------------------------------+
                 | Downloader and validator [I]             |
                 | Discovery, gaps, hashes, ZIP             |
                 +------------------------------------------+
                                       |
                 +------------------------------------------+
                 | Local landing / staging [I]              |
                 | ZIPs, manifests, parsed cache            |
                 +------------------------------------------+
                                       | promote / verify / register [D]
                 +------------------------------------------+
                 | Durable Bronze: SeaweedFS/S3 [D]         |
                 | Original ZIPs and manifests              |
                 | Application append-only prototype       |
                 +------------------------------------------+
                                       |
                  +--------------------+---------------------+
                  | direct bounded read                      | either source age
                  v                                          v
+----------------------------------+       +----------------------------------+
| Spark batch [D]                  |       | Registered-source publisher [D]  |
| Parse, normalize, stage facts    |       | Parse, acknowledge, rate-limit   |
| History / backfill / rebuild     |       | Historical replay OR new data    |
+----------------------------------+       +----------------------------------+
                  |                                          v
                  |                        +----------------------------------+
                  |                        | Kafka dataset topics [I]         |
                  |                        | Transport, buffer, replay        |
                  |                        | Live / isolated replay topics    |
                  |                        +----------------------------------+
                  |                                          v
                  |                        +----------------------------------+
                  |                        | Spark Structured Streaming [P]   |
                  |                        | M06 micro-batches and recovery   |
                  |                        +----------------------------------+
                  |                                          |
                  +--------------------+---------------------+
                                       | shared canonical contract
                  +--------------------+
                  v
+----------------------------------+       +----------------------------------+
| Canonical commit owner [D]       |       | PostgreSQL JDBC catalog [D]      |
| Serializes authoritative         | <...> | Table registration / metadata    |
| Silver publication               |       | references through Iceberg       |
+----------------------------------+       +----------------------------------+
                  |                        +----------------------------------+
                  |                        | PostgreSQL app control [D/P]     |
                  +.......................>| Progress, receipts, input and    |
                  |                        | accepted-generation pointers     |
                  |                        +----------------------------------+
                  v
+----------------------------------+
| Canonical Silver [D]             |
| Iceberg tables / Parquet files   |
| Facts, provenance, quarantine    |
+----------------------------------+
                  |
                  v
+----------------------------------+
| M05 bounded Spark analytics [D]  |
| 15m / 1h / 24h, baselines        |
+----------------------------------+
                  |
                  v
+----------------------------------+
| Gold: Iceberg / Parquet [D]      |
| Complete accepted generations    |
+----------------------------------+
                  |
                  v
+----------------------------------+
| ClickHouse serving [P]           |
| Rebuildable query projection     |
+----------------------------------+
                  |
                  v
+----------------------------------+
| Dashboard / analyst views [P]    |
| Results, evidence, freshness     |
+----------------------------------+
```

Silver and Gold data files and Iceberg metadata files also reside in S3-compatible object storage. They are separate curated datasets, not additions to the original Bronze ZIPs. Spark computes transformations; Iceberg defines table state over those files. PostgreSQL does not store the news payload as the analytical warehouse.

Application control accompanies acquisition, producer publication, expected coverage, bounded repairs and accepted analytical generations; those exchanges carry progress and references, not news payloads. Serving acceptance remains a separate target.

The catalog and application-control boxes are two logical responsibilities. The local implementation shares one PostgreSQL server, with separate control/catalog databases and credentials. The catalog supports Silver and Gold table access; app control accompanies the workflow rather than acting as another data-processing stage.

## Historical acquisition, bulk processing and replay

Historical acquisition selects a fixed range of upstream archives. The following diagram shows target paths; current implemented/target boundaries are stated below. After common validation and registration, choose the processing path appropriate to the task:

```text
+---------------------------+
| Historical source range   |
+-------------+-------------+
              v
+---------------------------+
| Download / validate       |
| Local landing             |
+-------------+-------------+
              | promote / verify / register
              v
+---------------------------+
| Durable Bronze selection  |
| Pinned archive versions   |
+-------------+-------------+
              |
              +--> +------------------------+
              |    | Spark batch            |
              |    | Bulk load or rebuild   |
              |    +-----------+------------+
              |                v
              |    +------------------------+
              |    | Canonical owner/Silver |
              |    | Then bounded Gold      |
              |    +------------------------+
              |
              +--> +------------------------+
                   | Publication / replay   |
                   | Explicit rate and epoch|
                   +-----------+------------+
                               v
                   +------------------------+
                   | Kafka dataset topics   |
                   | Then downstream reader |
                   +------------------------+
```

**Direct batch path:** use for historical bulk ingestion, reproducible Silver rebuilds and bounded reference processing. Freeze exact archive versions and transformation policies, read Bronze directly, stage facts and publish through the canonical owner. A rebuild uses isolated candidate tables and a reviewed cutover; it does not overwrite live history blindly. Kafka replay is not a prerequisite.

**Kafka path:** use for paced historical replay, transport testing, downstream processing and recovery scenarios that require a replayed log. Replaying old data does not turn it into newly observed news: preserve its source observation timestamps and provenance. Keep intentional replay isolated from live traffic using the configured topic/epoch policy. Cross-partition consumption has no global file ordering.

**Current boundary:** the implemented Phase 1 `historical` command stops at validated **local** archives. Its `replay` command publishes registered local archives to Kafka without downloading them again. M04 promotes local archives and publishes remotely registered sources; those paths and an isolated Spark rebuild have dated local service evidence in the [verification report](../../storage/docs/phase2-final-verification.md). Full restore and broader failure qualification remain incomplete. The generic M04 publisher accepts registered source versions regardless of historical/incremental origin; the existing Phase 1 range-selection replay interface is still local-backed.

## Incremental acquisition and continuous processing

The following is the accepted durable path. M06 implements the frozen-inventory local streaming workflow; Phase 4 adds asynchronous M07 accepted-Gold publication and the M08 Grafana read path. See [Phase 3 execution evidence](../modules/phase3-verification.md) and [Phase 4 evidence](../modules/phase4-verification.md).

```text
+-----------------------------+
| Recent or delayed slots     |
+--------------+--------------+
               v
+-----------------------------+
| Download / validate         |
| Local landing               |
+--------------+--------------+
               | promote / verify / register
               v
+-----------------------------+
| Registered durable Bronze   |
+--------------+--------------+
               | parse and publish accepted records
               v
+-----------------------------+
| Kafka dataset topics        |
+--------------+--------------+
               v
+-----------------------------+
| M06 Structured Streaming    |
| Normalize micro-batches     |
+--------------+--------------+
               v
+-----------------------------+
| Same canonical owner/Silver |
+--------------+--------------+
               v
+-----------------------------+
| Bounded Gold recomputation  |
| SQL accepted head/manifest  |
+--------------+--------------+
               | asynchronous pinned export; verified SQL authorization
               v
+-----------------------------+
| M07 typed ClickHouse stage  |
| Ordered activation marker   |
+--------------+--------------+
               v
+-----------------------------+
| ClickHouse release views    |
| M08 Grafana read-only panels|
+-----------------------------+
```

This is the **accepted durable incremental path**. Phase 3 exercises its processing portion with explicitly frozen inventories and isolated replay topics; it does not add continuous source acquisition. Remote verification and registration must precede durable-mode publication. An upload request or object listing alone cannot establish registration. Missing, corrupt and unresolved sources cannot be treated as valid empty intervals.

Kafka carries accepted row envelopes referencing source identity, source version and row provenance. Rejected source rows remain recoverable from Bronze and quality records. Kafka buffers independently progressing consumers; it does not replace the raw archive. A retained ZIP can be reprocessed after Kafka offsets expire.

Historical and streaming transformations must converge on the **same canonical Silver tables and identity/conflict rules**. They must not create competing batch/stream truth tables or add overlapping results together. The canonical owner controls commits from both paths; independent staging workers do not publish canonical changes.

**Current boundary:** Phase 1 incremental ingestion is a one-shot local acquisition/publication workflow; repeated polling requires scheduling. The M04 durable-mode entry point uses verified remote registration and SQL-authoritative producer progress, while Phase 3 adds M06 consumption, consumer processing barriers, checkpoint recovery and serialized conservative repairs for a declared bounded demonstration range. See its [implementation guide](../modules/phase3.md) for supported execution and limitations. Neither a successful producer acknowledgement nor a saved producer offset proves downstream processing completion.

## Component responsibilities and correctness boundaries

| Component | Owns | Does not establish |
| --- | --- | --- |
| Downloader/validator | Expected source slots, retrieval, archive integrity, explicit gaps and rejection evidence | Remote durability or analytical completeness |
| Local landing/staging | Downloaded archives and reproducible intermediate work | Durability across loss of that machine |
| SeaweedFS / portable S3 | Original ZIPs/manifests and curated object files; SeaweedFS is the retained prototype backend | Business deduplication, table commits or accepted analytical generations |
| PostgreSQL JDBC catalog | Iceberg table registration and current metadata references, accessed through Iceberg APIs | Source/publication progress or analytical policy |
| PostgreSQL application control | Registrations, expected selections/coverage, publication progress, ownership, receipts, revision-bound repairs and accepted Silver/Gold vectors | A transaction spanning SQL, Kafka, objects and multiple Iceberg tables |
| Kafka | Acknowledged transport and replay within retention, for historical and incremental data | Long-term raw truth, canonical uniqueness or consumer processing completion |
| Spark batch / Structured Streaming | Shared parsing/normalization and distributed computation; historical bounded work / future micro-batches | An independent authority to bypass canonical ownership |
| Iceberg / Parquet | Table snapshots and individual-table commits / columnar file representation | Primary-key enforcement or automatic multi-table publication |
| Gold analytics | Counts, distinct-document/pair attention, geography, baselines and scores from pinned Silver inputs | Correctness from summing every stored result revision |
| ClickHouse / dashboard | Rebuildable query projection / analyst presentation, drill-down and freshness | Ownership of canonical facts or correction logic |

Bronze preserves original bytes and source-version/parsing-batch manifests under the application-level append-only convention in [ADR-002](adr/ADR-002-prototype-bronze-append-only.md). This is not backend-enforced retention or deletion protection. Source identity is parser-independent; derived work pins the parser and policies. Transport retries may duplicate rows, so Silver performs global identity resolution, retains provenance and exposes invalid/disputed outcomes instead of inflating counts.

Gold uses exact bounded recomputation for UTC half-open 15-minute, 1-hour and 24-hour windows advancing every 15 minutes. Late facts, corrections and recovered source gaps invalidate affected results and potentially baselines/scores. Future live processing schedules bounded recomputation/repair; it does not discard valid history merely because it is late.

Multiple Gold tables are published through a complete generation manifest and an application accepted-generation pointer. Readers resolve that generation once and use its recorded snapshots. Serving then exports and verifies the accepted payload before activation; dashboard freshness reflects the serving-active generation, which may lag accepted Gold.

Iceberg table commits, PostgreSQL receipts and Kafka acknowledgements are separate boundaries. Unknown commits require evidence-based reconciliation. The initial canonical owner must be confirmed stopped before replacement; a SQL lease alone does not fence an old writer. End-to-end exactly-once behavior and distributed readiness are not claimed.

## Phase ownership and implementation status

| Stage | Responsibility | Repository status at this review |
| --- | --- | --- |
| Phase 1 / M01-M03 | Historical/incremental acquisition, local Bronze, pure parsers, Kafka publication and historical replay | Implemented locally; existing test/run evidence. Local registrations/progress are filesystem-based. |
| Phase 2 / M04a | S3/runtime compatibility, PostgreSQL JDBC integration and permission validation | Runtime/JDBC/native operation checks pass; full restart/restore, role qualification and resource evidence remain incomplete. |
| Phase 2 / M04b | Durable Bronze promotion, immutable manifests, registration and producer handoff | Verified application-append-only S3/SQL handoff, durable expected-slot/disposition reconstruction after disposable local loss and historical producer barriers; full database restore/broker-lifecycle qualification incomplete. |
| Phase 2 / M04c | Canonical Silver, provenance/quality, historical ingestion/rebuild and commit reconciliation | Real ingestion, pinned reads, isolated rebuild parity and native lost-receipt recovery verified; full fault/restore/maintenance evidence incomplete. |
| M05 | Bounded Gold analytics, baselines and coherent generations | Bounded outputs, coherent generations and durable whole-range correction/dependency/revision contracts verified locally. Representative real historical baseline support and full restore/maintenance remain unqualified. |
| M06 | Structured Streaming, processing barriers, late repair scheduling and checkpoint recovery | Implemented for frozen source inventories and complete declared ranges; local execution status and failure evidence in the [Phase 3 report](../modules/phase3-verification.md). Multi-node deployment remains unverified. |
| M07/M08 | Accepted-Gold export, ClickHouse visibility and Grafana dashboard | Implemented under `serving/`; actual local gates and limitations in the [Phase 4 report](../modules/phase4-verification.md). M09/M10 are not included. |
| Later deployment/experiments | Multi-node storage/execution, scale and fault evidence | Still required; local tests do not satisfy distributed acceptance. |

Phase 2's broader plan includes M05, but storage foundation M04 and Gold analytics M05 are separate implementation scopes. Adding a component to a target diagram does not make it part of the completed ingestion module.

## Gaps and documentation clarifications

1. **Local versus durable Bronze:** Phase 1 lands local ZIPs; M04 verifies/registers remote archives/manifests. SQL selections and coverage reconstruct expected and observed slot outcomes without landing files. This is an explicit CLI/reconciliation workflow, not automatic mirroring of every Phase 1 change.
2. **Publication boundaries:** Phase 1 stores local receipts; M04 records durable producer completion/barriers. Maximum offsets alone do not prove completion, and producer proof is not consumer processing proof.
3. **Storage guarantee:** SeaweedFS is retained under ADR-002. Application checks reuse matching bytes and reject conflicts, but direct credential-holder mutation/deletion remains possible. Historical C06 remains FAIL / INCOMPLETE.
4. **Analytical precision:** M05 persists repair revisions and conservatively recomputes all published endpoints plus their training/score dependencies. Independent coverage/quality/input revisions reject stale candidates; continuous scheduling is not part of this implemented bounded contract.
5. **Evidence limits:** Synthetic nonzero baseline/correction parity and the approved S3/JDBC test namespace are not representative real historical training, full backup restore, protected maintenance or distributed fault qualification. The [dated report/addendum](../../storage/docs/phase2-final-verification.md) owns those distinctions.

No architectural incompatibility is resolved or new system component introduced by this overview. Operational acceptance gaps remain explicit rather than being hidden behind the target diagram.

## Detailed consistency and recovery design

The following sections preserve the accepted coordination, publication and recovery requirements. They describe the target behavior of M04/M05/M06 and serving; current implementation and evidence are listed above. Gold acceptance is implemented in M05 and coupled to M06 checkpoint completion in Phase 3; serving activation is implemented in Phase 4 with its separate local verification record. The [storage contracts](../../storage/docs/data-contracts.md) and [storage recovery specification](../../storage/docs/recovery-and-consistency.md) refine M04's state machines, permissions and commit evidence without assuming cross-system atomicity.

## Ingestion state and completeness

Source acquisition states are `DISCOVERED → DOWNLOADING → LOCAL_VERIFIED → UPLOADING → REMOTE_PRESENT → REMOTE_VERIFIED → REGISTERED`. Publication has a separate `PENDING → PUBLISHING → COMPLETE` state machine per source/parser/destination/replay epoch. Preserve retryable failure, quarantine and unresolved-gap outcomes. Write Bronze under content-addressed names. Verify provider size/MD5 when available, calculate SHA-256, validate ZIP integrity, verify the remote object and persist its immutable manifest before completing PostgreSQL registration. Retry download errors with bounded concurrency/backoff; do not mark 404 as an empty file.

A latest-file cursor cannot recover skipped updates after downtime. Reconcile the selected date range using archived manifests and a durable expected-slot ledger. Maintain status for each dataset/feed/quarter-hour. Preserve missing status instead of inventing a zero count. An unchanged file rerun reuses identity; changed content under one URL is retained as a new raw version and flagged.

Publish rows only after Bronze durability. A crash after Kafka acknowledges rows but before ledger progress persists may republish them. Transport/business keys and canonical upserts must absorb this. A file-complete entry contains exclusive per-partition producer barriers only after every relevant send is acknowledged and no earlier attempt remains unresolved; a maximum acknowledged offset alone is insufficient. Producer completion is separate from consumer processing: analytics can claim that file is consumed only when its processed offsets cover those barriers. A single completion message alone cannot order all Kafka partitions globally.

Process counts distinguish valid rows, quarantine rows, duplicates/conflicts and unconsumed rows. Publish source completeness by metric: topic rankings need the selected GKG feeds; category metrics need Events; event-attention needs Mentions, plus Events only if enriched. Do not let a missing unrelated dataset falsely label every metric complete or incomplete. `source_complete` and `quality_complete` are distinct: a downloaded file with quarantined required rows is source-available but analytically degraded. Strict complete-window burst rankings withhold degraded windows until resolution; exploratory partial results disclose exclusions.

## Writer ownership and fencing

**One canonical commit owner initially.** This is a logical role of one managed Spark driver/control loop, not a new orchestration product. It alone has canonical catalog/control write permissions and serializes Silver mutations, Gold commits and acceptance. Workers have read access plus write access to isolated staging namespaces. Historical and repair jobs cannot bypass this role with direct canonical MERGE, compaction or publication-marker writes. Physical tasks/executors still run distributed; serialization concerns authoritative commits and their dependencies.

Initially stage immutable Parquet payloads/manifests outside canonical table prefixes. Worker database roles can read canonical catalog metadata but cannot update its tables or authoritative control heads; object credentials permit canonical reads and staging-prefix writes only. An Iceberg namespace name by itself is not an access-control/fencing boundary. A future staging catalog would need separate permissions, not shared canonical writer credentials. The storage prototype verifies these negative permission cases.

Here “workers” means independent staging jobs. Owner-managed Spark write executors require scoped canonical data-file write access for the owner's Iceberg write; they have no independent canonical commit/acceptance authority. The [Phase 2 permission matrix](../../storage/docs/recovery-and-consistency.md#canonical-ownership-and-permissions) makes that distinction explicit.

| Actor | Allowed work | Coordination rule |
| --- | --- | --- |
| Live query | Read Kafka, normalize and submit fact changes; compute assigned hot windows | Commit owner applies one micro-batch plan at a time; checkpoint success waits for its hot publications or an accepted covering replacement |
| Historical batch | Read frozen Bronze manifests, stage facts and closed-window/baseline candidates | Commit owner deduplicates/merges facts, then assigns snapshot-pinned windows; overlap with live/repair is queued, never overwritten blindly |
| Late-data repair | Read durable dirty-window queue; stage recomputation from current approved inputs | Claim each affected window explicitly; live work for that key waits or is superseded; unrelated staging may continue |
| Maintenance | Stage compaction/retention proposals | Canonical commits use the same owner; respect protected snapshot/plan references |
| Serving publisher | Read accepted Gold, stage rows, verify and publish authorized activations | Cannot accept a candidate or change canonical facts; uses an ordered activation protocol below |

Use a whole-window ownership key `K=(metric_id,metric_version,identity_policy_version,population,time_basis,width,window_end)`. Dimensions belong to the generation payload, not separate ownership keys; otherwise a partial dimension replacement could leak stale rows. Historical bootstrap assigns a closed range, live computation owns eligible unsealed ends, and repair takes a specifically registered key/range. Old windows normally remain batch-authoritative; release to live is explicit and only permitted while the window is hot. There is no automatic "stream wins" or "batch wins" rule based on finishing time.

PostgreSQL control rows record owner job, `authority_epoch`, lease expiry, `input_revision`, baseline/completeness revisions and accepted publication head. Claim/renew/transfer uses short row-lock transactions with database time; acquiring multiple keys uses deterministic order. A takeover increments the epoch. A candidate carries its key, epoch, job and exact expected revisions. Acceptance is a compare-and-set transaction: owner/epoch/lease, revisions, validation status and expected previous head must still match. A stale token or changed input is rejected and the key is requeued from a new plan; a valid unchanged retry retains its publication ID. These are proposed application rules using [PostgreSQL row locks](https://www.postgresql.org/docs/current/explicit-locking.html).

Every canonical change records dirty keys for old and new contributions. A source-coverage correction can invalidate a window even without new fact rows. A live batch initially keeps canonical mutation and hot-window acceptance serialized before the next Silver mutation; long historical/repair calculations can stage outside this critical sequence and must pass revision validation when they return. Chunk repairs and prioritize live work with a bounded repair budget; both queue age and starvation require measurement.

**A lease alone is insufficient fencing for Iceberg.** [Iceberg optimistic concurrency](https://iceberg.apache.org/docs/latest/reliability/) protects table commits, not this application's window epochs. It does not automatically consult PostgreSQL ownership tokens. Expiring a worker lease fences its candidate at acceptance, but must not authorize a second canonical writer while an old driver might still commit. Commit-owner replacement requires confirming the old process is stopped and resolving in-flight/unknown catalog commits before activating the new owner. If termination cannot be confirmed, pause canonical writes and publication; prefer a visible outage over split-brain mutation. Automated takeover with stronger catalog-enforced fencing is future work, not a claimed property of JDBC catalog.

## Event-time windows and baseline flow

Candidate A reads canonical Silver snapshots in bounded mode after each micro-batch that changes eligible inputs or scheduled boundaries. The exact 15m/1h/24h algorithm, endpoint enumeration, scan-cost model and intermediate-cell optimization are specified in [window computation](window_computation.md). Full-window replacement also handles disappearing dimensions; copying only changed positive rows is insufficient.

A scheduler advances eligible window ends every 15 minutes, including valid empty-source windows. Lack of Kafka rows alone does not prove an empty news window. It may indicate a missing file or failed publisher. Skip data scans on empty micro-batches unless a scheduled window/publication transition is due. Mark partial coverage visibly and withhold complete-window burst eligibility when required slots are absent.

The proposed hot correction horizon is two hours of window-end age, to be calibrated from observed delays. It is separate from the 24-hour window width. Late facts inside it trigger recomputation; older facts enter canonical Silver and a durable repair queue. Scheduled bounded repair processes affected windows of all widths, not just the fact's day. Reopening an old window also identifies dependent baseline/score generations for versioned recomputation; never mutate their provenance silently.

Apply that cutoff to affected window ends, not blindly to fact age: a fact arriving three hours late can still change a current 24-hour window while its old 15-minute window needs repair. Completeness gates and correction queues must account for both outcomes.

Baselines read pinned canonical inputs strictly earlier than the scored interval. Write and validate a full baseline version before activation. Live scoring references a fixed compatible version; historical evaluation reconstructs an as-of baseline schedule. Current counts and denominator must have the same source population and completeness policy.

## Commit and publication protocol

Generation states are `PLANNED → STAGED → VALIDATED → ACCEPTED → EXPORTED → SERVING_ACTIVE`, with `REJECTED/SUPERSEDED` outcomes. The accepted Gold head and serving-active head are separate pointers: serving may lag accepted analytical output, but must expose its actual cutoff. Iceberg table files/snapshots alone do not confer acceptance. Consumers use registered heads/manifests, not all rows under a Gold prefix.

1. Persist an operation intent **before** canonical mutation. For live input its ID includes query epoch/batch ID and Kafka offset ranges; historical/repair input uses run/manifest identity. Include parser/identity policy, candidate old/new dirty keys and source evidence. A fresh checkpoint creates a new query epoch.
2. The canonical owner deduplicates and applies deterministic Silver changes, preserving conflict/quarantine outcomes. Record per-table operation receipts/snapshot IDs and a full input vector; mark dependent keys dirty and advance their revisions. A pending or uncertain mutation blocks acceptance of dependent windows until reconciled. No cross-table/ledger transaction is presumed. On a crash after an Iceberg commit but before its receipt, inspect operation metadata/current canonical content and resolve the outcome; never blindly repeat an append after a timeout. The [compatibility prototype](../planning/storage_compatibility_prototype.md) must prove this recovery path.
3. Claim affected keys and persist plans with authority epoch, input/completeness revisions, baseline version, clock F and stable publication IDs. Compute from the pinned input vector in staging. Do not silently recalculate a retry using a newer baseline/current clock. If a plan is invalidated, explicitly supersede it and create a new revision.
4. Validate complete payloads, exact dimensional-key uniqueness, expected counts/hash, denominator and source/quality status. The owner commits Gold candidate data and registers the manifest/snapshot references. Then atomically validate the expected control state and advance the accepted head in PostgreSQL. Lost-lease/changed-revision candidates remain invisible even if their Gold objects exist. Per-table commits need not all succeed simultaneously; acceptance requires all referenced outputs to exist.
5. A lost acknowledgement after acceptance is resolved by querying the same publication/operation ID. Return live micro-batch success only when its planned hot outputs are accepted or covered by an accepted replacement with the required input revision; beyond-hot work must have a durable dirty/repair entry. Source re-execution is allowed, but must not increase canonical counts. Serving export is asynchronous and does not hold the Kafka checkpoint open.
6. Export accepted full-window payloads to ClickHouse under immutable publication identity; deduplicate repeated staging rows by publication/dimension. Verify exact unique-key count/hash and an explicit empty-window marker before activation. For cross-metric panels requiring one coherent release, use a release manifest listing all required window publications; individual table writes do not provide that coherence automatically.
7. An activation request rechecks that its publication is the currently authorized accepted head. PostgreSQL allocates a monotonic per-key activation sequence only after verification; rejected/superseded candidates cannot allocate one. The ordered serving publisher mirrors the authorized marker. Serving views choose the greatest valid activation sequence, then exactly its publication rows, including the empty-result case. A delayed retry with an older sequence cannot displace a newer visible generation. A publication authorized before a correction may remain the last good as-of result until the replacement is exported; display backlog/pending correction rather than implying it is current.

The serving publisher has sole marker-write permissions and initially operates as one ordered writer. On restart it resumes authorized activations and reconciles existing markers; it does not invent visibility from staged payloads. Activations authorized just before a control-head change can arrive later in ClickHouse: this is bounded serving lag, not permission for an unaccepted candidate to appear. Ordering and read routing must be tested under the fault schedule. Exactly-once end-to-end processing is **not** claimed by this protocol.

ClickHouse background replacement alone is not a correctness boundary. Use an explicitly tested `FINAL` or equivalent version-selection view. Multi-table data/marker insertion is not assumed transactional. Initially route verification and reads to one consistent serving node; adding replicas requires a tested publication/read-consistency policy so markers cannot become visible before their data on a lagging replica. Gold remains the source of truth throughout.

Phase 4 implements this protocol for one consistent local ClickHouse node and complete Gold namespace generations. `serving/source.py` verifies the existing accepted manifest/pinned relations; `publisher.py` stages and verifies typed payloads, authorizes a monotonic sequence through locked SQL rereads, and mirrors/reconciles activations. `active_*` views use explicit `FINAL` and maximum sequence selection; Grafana pins every panel to one authorized publication through `released_*` views. Correction/backlog status and check age are mirrored by M07 rather than read from M06 by the dashboard. See [Phase 4 contracts and limits](../modules/phase4.md) and [actual fault evidence](../modules/phase4-verification.md). Kafka's [external-sink semantics](https://kafka.apache.org/41/design/design/), Spark's [`foreachBatch` guarantees](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html), and ClickHouse's [replacement behavior](https://clickhouse.com/docs/concepts/features/operations/update/replacing-merge-tree) explain why component-level guarantees alone are insufficient.

## Failure matrix

| Failure | Expected recovery design | Evidence needed |
| --- | --- | --- |
| Downloader before/after object upload | Retry; orphan unregistered uploads remain invisible; reconcile by checksum | Same verified objects, visible gaps and attempt history |
| Publisher after partial acknowledgements | Resume/replay stable row envelopes; canonical deduplication absorbs duplicates | Producer counts, source IDs, Kafka offsets and unchanged canonical totals |
| Spark executor loss | Retry distributed task; shared checkpoints/facts persist | Task retry timeline, identical final window reference |
| Spark driver after Silver but before Gold | Relaunch same query/checkpoint; reuse recorded plan or safely finish interrupted batch | Snapshot IDs, batch IDs, offset ranges and no visible half-publication |
| Gold committed but serving unavailable | Keep Gold; export backlog catches up using stable publication IDs | Backlog age, query freshness and no additive duplicate totals |
| Crash during serving staging | Incomplete publication stays hidden; repeat rows then verify before marker | Correct old publication visible until complete new one |
| Kafka offsets expire or checkpoint is lost | Alert; restore retained checkpoint when valid, otherwise replay Bronze into isolated epoch and reconcile | Explicit replay manifest and generation switch; no silent skip-to-latest |
| Catalog/ledger unavailable | Stop authoritative commits; buffer within broker retention; restore metadata backup | Outage behavior and recovery point; object files alone do not restore catalog pointers |
| Object-store node loss | Storage replication/repair maintains access within configured fault tolerance | Placement, replica health and read/write/recovery evidence |
| Schema/encoding anomaly | Preserve bytes, quarantine and count; repair only with versioned parsing policy | Accounted input totals and reproducible corrected outputs |

## Candidate B differences

Historical alternative only, not the accepted implementation path.

Flink checkpoints source offsets and keyed state, emitting result revisions through its transactional Kafka sink; an external ClickHouse materializer still follows the retry-safe publication rules. Spark writes Parquet generations and registers complete manifests instead of Iceberg snapshots. Baseline distribution and activation are explicit additional interfaces. Batch authority covers whole sealed windows; provisional/history views never overlap additively. See [Flink checkpoints](https://nightlies.apache.org/flink/flink-docs-stable/docs/concepts/stateful-stream-processing/) and [Kafka connector](https://nightlies.apache.org/flink/flink-docs-stable/docs/connectors/datastream/kafka/).

## Retention and operational boundaries

Kafka retention must exceed expected outages plus catch-up time and experiment needs; proposed local short retention and final multi-day retention require measured disk sizing. Keep checkpoint namespaces per job/epoch, durable storage and a documented restart command. Back up catalog/control metadata and record restore steps. Retain baseline/input versions through the reproducibility horizon. Compaction and snapshot expiry must respect active readers, repair plans and experiment snapshots.

All endpoints, bucket names, paths, secrets and worker settings are supplied by environment configuration. A local file checkpoint is sufficient only for local tests; driver/node recovery tests require storage surviving that failure. Pod restarts without durable state do not establish correct recovery.

## Further detail

- [Phase 1 workflows and delivery semantics](../../ingestion/DESIGN.md).
- [Storage contracts](../../storage/docs/data-contracts.md), [recovery boundaries](../../storage/docs/recovery-and-consistency.md) and [current evidence](../../storage/docs/validation.md).
- [Analytical definitions](../project/business_problem.md) and [window/recomputation semantics](window_computation.md).
- [module ownership](component_responsibilities.md) and [development sequence](../planning/development_roadmap.md).
