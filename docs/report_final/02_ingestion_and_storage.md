# Chapters 3 and 4 — Ingestion Pipeline, Provenance, Layered Storage, and Data Model

> **Status:** Draft 1 (English, 2026-12-13), aligned with `00_outline_and_conventions.md` (Revision 2).
> **Evaluation rubric mapping (`problem.md` §9):** Chapter 3 directly serves *Ingestion pipeline* (15%) and supports *Streaming processing correctness* through source-row accounting. Chapter 4 directly serves *Storage and data model* (10%) and supports *Streaming processing correctness* through identity contracts and receipted commits.
> **Conventions:** Value-type labels: **[M]** directly measured · **[D]** derived · **[E]** estimate · **[H]** hypothesis · **[NM]** not measured · **[TBD]** pending experiment. Main results use only evidence dated **2026-12-12 or later** (including 2026-12-13 verification records cited with explicit date and path). Earlier audit figures are labeled *(context, pre-2026-12-12)*. All timestamps are UTC; windows are half-open `[T − W, T)`.

---

# Chapter 3. Ingestion Pipeline & Provenance

## 3.1 Ingestion Requirements and Scope

The coursework mandates automated retrieval of GDELT source files and publication of their records into Kafka or an equivalent distributed messaging system (`problem.md` §3.1). Dataset schema, feed structure (6 feeds × 15-minute slots), and two-day volume measurements (`1,152` files, `2,728,659,131 B` compressed `[M]`, `14.21 MB/slot` `[D]`, GKG `≈ 97.8–97.9%` `[D]`) are established in Chapter 1 (§1.3, Tables 1.5–1.8) and are not duplicated here.

Within the continuous slot-incremental architecture (Chapter 2, §2.1), ingestion splits cleanly into two responsibilities:
1. **Acquisition and Bronze registration:** discovering source files, verifying integrity (MD5/ZIP/SHA-256), writing immutable raw archives into Google Cloud Storage (GCS) Bronze, and recording source manifests and slot-ledger state in PostgreSQL.
2. **Broker publication:** publishing newly acquired or replayed Bronze archives into Kafka topics (`events`, `mentions`, `gkg`) with idempotent delivery and durable completion markers (`PUBLISHED`). Historical bootstrap bypasses Kafka and reads registered Bronze directly (ADR-008 A4).

## 3.2 Source Acquisition and Provenance Verification

For the two-day cloud window (`2026-12-10 00:00` → `2026-12-12 00:00 UTC`, 192 slots), acquisition was executed on GKE using the deployed ingestion and preparation Jobs (`application@sha256:bb7b8c25…`, commit `2c4a751`) to fill 576 missing files alongside 582 previously registered sources (`docs/report/project_report.md` §3.2).

```mermaid
sequenceDiagram
    autonumber
    participant GDELT as "GDELT 2.0 Portal"
    participant ING as "Ingestion Job<br/>(SA: gdelt-ingestion)"
    participant GCS as "GCS Bronze Bucket<br/>(create-only)"
    participant PG as "PostgreSQL<br/>(Control & Slot Ledger)"
    participant K as "Kafka Broker<br/>(events · mentions · gkg)"

    ING->>GDELT: Discover files (coverage plan / lastupdate*.txt)
    GDELT-->>ING: File URLs, sizes, upstream MD5
    ING->>GDELT: Download ZIP archive
    ING->>ING: Verify MD5, ZIP structure, compute SHA-256
    ING->>GCS: Upload ZIP (if_generation_match=0, SHA-256 metadata)
    alt Precondition lost (object exists)
        GCS-->>ING: 412 Precondition Failed
        ING->>GCS: Read & verify existing SHA-256 (reuse if identical, fail if mismatch)
    else Created
        GCS-->>ING: 200 OK (generation pinned)
    end
    ING->>GCS: Write source manifest (manifests/sources/<version>.json)
    ING->>PG: Register file_version_id & set slot ledger = ACQUIRED
    opt Incremental / Replay Path (M3)
        ING->>K: Produce rows (idempotent producer, acks=all)
        ING->>K: flush() — fail closed on any unresolved delivery
        ING->>PG: Write completion marker (per-partition ranges, digest, rejects) & set PUBLISHED
    end
```

*Fig. 3.1. End-to-end acquisition, create-only Bronze registration, and Kafka publication sequence. Source: ADR-005; `docs/architecture/data_flow.md` §2–3; `docs/report/project_report.md` §3.2–3.3.*

| Step | Job Command | Measured Result [M] | Evidence Path |
|---|---|---|---|
| Coverage selection | `prepare coverage-plan m6_2d_20261210` | `FROZEN` at `14:40:16Z`; `1,152` expected sources | `acquisition/01-*` |
| Historical download (slot range 1) | `ingestion historical` (`12-10 00:00–01:45`) | `42` archived; `351,086,436 B` in `8.97 s` (`39.1 MB/s` [D]) | `acquisition/02-*` |
| Historical download (slot range 2) | `ingestion historical` (`12-11 01:45` → `12-12 00:00`) | `534` archived; `1,521,402,637 B` in `69.86 s` (`21.8 MB/s` [D]) | `acquisition/03-*` |
| Bronze promotion & registration | `prepare promote --selection-id` | `14:44:40`–`15:00:08Z`; `1,152 / 1,152` `REGISTERED` | `acquisition/04-*` |

*Table 3.1. Cloud acquisition Jobs executed on 2026-12-12 for the two-day window. Download byte counts include GDELT master file lists. Paths are relative to `.local-data/m6-cloud-20261212/`. Source: `docs/report/project_report.md` §3.2.*

| Provenance Check | Outcome [M] | Significance |
|---|---|---|
| Previously registered sources (`582` files) | Zero updates; original creation timestamps preserved | Confirms non-destructive, idempotent re-acquisition |
| Newly acquired objects (`576` files) | Created at `2026-12-12T14:xxZ` | Clean provenance separation between prior and new runs |
| Uniqueness per `(dataset, feed, slot)` | Exactly `1` bound version per slot (`0` duplicates across `1,152` sources) | Satisfies deterministic batch freeze precondition |
| Manifest linkage | Every source carries a SHA-256-addressed manifest linking Silver/Gold to raw files, ingestion run, and code revision | Enables reproducible rebuilds and audit re-derivation |

*Table 3.2. Provenance verification results on the two-day cloud window (2026-12-12). Source: `docs/report/project_report.md` §3.2.*

## 3.3 Create-Only Bronze on Google Cloud Storage

`problem.md` §10 clarifies that "immutable raw storage" describes a **data-management lifecycle**—preserving original ingested bytes, never editing raw files in place to fix parsing bugs, and reprocessing from Bronze into versioned derived layers—rather than mandating WORM hardware or per-worker ACLs.

The project evolved from application-level append-only Bronze on SeaweedFS (ADR-002, used through legacy attempt 8) to storage-enforced create-only Bronze on GCS (ADR-005, accepted via ADR-008 and operational on GKE):

- **Storage precondition:** The native `google-cloud-storage` client verifies bytes before upload and writes with `if_generation_match=0`, enforcing create-only semantics at the GCS API layer. On a precondition race (`412`), identical SHA-256 content is reused and mismatched bytes fail closed.
- **Least-privilege IAM via Workload Identity:** No static service-account keys exist in images or Kubernetes Secrets. `gdelt-ingestion` (and `prepare promote` in GCS mode) maps to `gdelt-bronze-writer` (`roles/storage.objectCreator` + `roles/storage.objectViewer`—without delete permission, overwrites are refused by IAM). Spark drivers, workers, and oracle Jobs map to `gdelt-bronze-reader` (`roles/storage.objectViewer` on Bronze).
- **Network scoping:** `NetworkPolicy` `gdelt-google-apis` permits pod egress solely to the GKE metadata endpoint and TCP 443 to Google APIs (ADR-005 §Decision 6).

| Dimension | Legacy SeaweedFS Bronze (ADR-002) | Target GCS Bronze (ADR-005) | Alignment with `problem.md` §10 |
|---|---|---|---|
| Immutability enforcement | Application-level only; any S3 credential holder could overwrite or delete | Storage-level create-only (`if_generation_match=0`) + IAM without delete permission | Exceeds minimum lifecycle rule without irreversible WORM lock |
| Integrity verification | Application SHA-256 check | Verify-before-write, upload MD5 checksum, SHA-256 stored in object metadata | Preserves verifiable raw evidence |
| Credential model | Static S3 credentials in cluster Secrets | GKE Workload Identity (ADC); separate writer and reader service accounts | Eliminates static keys; enforces read-only consumers |
| Durability & capacity | Single-zone Kubernetes PVC shared with Iceberg | Regional, provider-managed GCS bucket; decoupled from cluster PVC quota | Supports 29-day+ baseline archive without PVC pressure |
| Retention policy lock | Not applicable | Unlocked (no irreversible bucket lock during coursework) | Allows controlled administrative lifecycle cleanup |

*Table 3.3. Comparison of Bronze immutability mechanisms against `problem.md` §10. Source: ADR-002; ADR-005; `problem.md` §10.*

## 3.4 Kafka Publication and Producer Idempotence

On the incremental and replay path (`storage/ledger.py`, `processing/streaming/incremental.py`), a publisher reads registered Bronze archives and emits typed records into three Kafka topics (`events`, `mentions`, `gkg`) with three safeguards (`docs/architecture/data_flow.md` §3; `docs/report/project_report.md` §3.3):

1. **Idempotent producer with `acks=all`:** Every produce batch waits for full in-sync-replica acknowledgment, and the broker tracks `(ProducerID, SequenceNumber)` per partition.
2. **Flush-before-marker ordering:** The publisher calls `flush()` and fails closed on any unresolved delivery report. Only after all rows of a source version `v` are acknowledged does it record per-partition offset ranges `{topic, partition, first_offset, last_offset, count}`, the publisher digest, and the `PUBLISHED` marker in PostgreSQL.
3. **Deterministic source-row identity (SRI):** Every Kafka message carries `record_id = row_id`, derived deterministically from `(file_version_id, row_number)` and the identity policy (ADR-004 D1).

**Scope of Kafka producer idempotence (critical distinction).** Enabling Kafka's idempotent producer (`enable.idempotence=true`, `acks=all`) eliminates **transport-level network-retry duplicates** within a single producer session: if a broker commits a batch but the acknowledgment is lost on the network, the producer's retry carries the same `(ProducerID, SequenceNumber)` and the broker discards the duplicate. However, producer idempotence does **not** prevent **application- or business-level duplicates**, which still arise in three real scenarios:
- **Publisher crash and restart:** A restarted publisher receives a new `ProducerID`; any rows resent after cursor resume are treated as new messages by Kafka.
- **Explicit replay or catch-up overlap:** Re-publishing a file version writes a second copy of its records into the topic.
- **Upstream GDELT republication:** A source record appearing in two distinct GDELT file versions has different `(file_version_id, row_number)` identities and is published twice.

Because Kafka cannot prevent these duplicates, end-to-end duplicate elimination is enforced downstream: the publisher refuses versions already marked `HISTORICAL_COMMITTED` or `CONSUMED`, any repeated marker is verified for byte-level identity (raising an alarm on mismatch), transport/restart duplicates collapse on `row_id` in Silver `observations`, and upstream business duplicates collapse on `business_key` during canonicalization (Chapter 4, §4.3.1).

```mermaid
stateDiagram-v2
    [*] --> MISSING : Upstream slot absent
    [*] --> ACQUIRED : Bronze object + manifest registered
    ACQUIRED --> HISTORICAL_COMMITTED : Bootstrap batch commit (slot < W)
    ACQUIRED --> PUBLISHED : Kafka flush + completion marker (slot ≥ W or replay)
    PUBLISHED --> CONSUMED : Landed row_ids = expected_records<br/>AND committed offsets ≥ last_offset<br/>AND Bronze digest verified (ADR-010)
    MISSING --> ACQUIRED : Late slot recovered via masterfilelist
```

*Fig. 3.2. Slot-ledger state machine governing source completeness from acquisition to consumption. Source: `docs/architecture/data_flow.md` §3, §6; `docs/report/project_report.md` §2.1; ADR-010 §Decision 5.*

## 3.5 Source-Row Accounting Contract

An early live reference run *(context, pre-2026-12-12, finding R03)* revealed a structural mismatch between archive ingestion and Kafka transport: 14 `INVALID_UTF8` rows in a translingual GKG file were quarantined by the archive path, whereas the Kafka publisher skipped parser-rejected rows and recorded only counts (ADR-004 §Context). Rather than publishing malformed raw bytes into Kafka or silently exempting quarantine from verification, ADR-004 D1 established an exact **source-row accounting contract**.

```mermaid
flowchart LR
    RAW["Bronze ZIP Archive<br/>T total lines<br/>SRI = (file_version_id, row_number), 1…T"]
    RAW --> PARSE["Line Decode & TSV Parse"]
    PARSE -- "UTF-8 / column-count error" --> PR["PARSER_REJECT (R)<br/>[row_number, reason_code] persisted<br/>in publication metadata; raw bytes stay in Bronze"]
    PARSE -- "Valid TSV" --> TYPE["Typed Normalization"]
    TYPE -- "Schema / type error" --> TR["TYPED_REJECT<br/>Written to Silver quarantine"]
    TYPE -- "Valid typed row" --> ACC["ACCEPTED<br/>Written to Silver observations"]
    TR --> S["Landed Silver Set (S)"]
    ACC --> S
    S --> INV{"Exact Partition Invariant<br/>S ∩ R = ∅<br/>row_number ∈ [1..T]<br/>|S| + |R| = T"}
    PR --> INV
```

*Fig. 3.3. Source-row disposition partition (`T = ACCEPTED + TYPED_REJECT + PARSER_REJECT`). Source: ADR-004 D1.*

Every source-row identity `SRI = (file_version_id, row_number)` in a selected Bronze file has **exactly one** disposition: `ACCEPTED` (Silver `observations`), `TYPED_REJECT` (Silver `quarantine`), or `PARSER_REJECT` (recorded as `[row_number, reason_code]` in the publication's bound metadata, with original bytes retained exclusively in Bronze). There is no silent ingestion-level filtering.

| Verification Stage | Checks Enforced | Mutation / Audit Evidence *(context, pre-2026-12-12)* |
|---|---|---|
| Completion-time accounting (cheap, per source) | No duplicate SRI in `observations ∪ quarantine`; `S ∩ R = ∅`; every `row_number ∈ [1..T]`; `|S| + |R| = T`; `R` equals persisted reject set; fail-closed if violated | Enforced in code; live canary check passed `6 / 6` sources (`11,206` rows; `14` `INVALID_UTF8` gaps matched) |
| Audit-time accounting (reference oracle V3 & experiments) | All completion checks **plus** independent recount of `T` from Bronze bytes and re-parsing of every persisted reject to confirm identical `reason_code` | Wider 32-slot audit (`192` archives, `296,609` rows): `192 / 192` passed; `134` parser rejects (`44` `INVALID_UTF8`, `90` `INVALID_COLUMN_COUNT`) exclusively in translingual GKG |
| Negative mutation tests (`m1`–`m6`) | `m1` lost row disguised as reject; `m2` duplicated accepted row; `m3` `S ∩ R` overlap; `m4` total mismatch; `m5` hidden reject; `m6` altered reject reason | `m1`–`m4` caught in `192 / 192` sources; `m5` caught in `8 / 8` reject-bearing files (ADR-004 §Evidence) |
| Canonical occurrence invariant (D1.7) | Per dataset, `∑ source_occurrences` over canonical rows equals observation count, and every observation key appears in canonical | Verified on all 3 datasets in audit and local tests |

*Table 3.4. Source-row accounting checks and mutation test coverage. Audit figures are context from the 2026-12-08/09 audit (`ADR-004 §Evidence`, pre-2026-12-12); completion-time accounting on the two-day cloud bootstrap passed for all `1,152 / 1,152` versions in attempt f `[M]` (GKE, 2026-12-13, `docs/verification/m6_bootstrap_qualification.md` §14).*

## 3.6 Slot Ledger as Completeness Evidence

The PostgreSQL **slot ledger** tracks one durable row per source version `v = (dataset, feed, slot, file_version_id)` with its Bronze URI, SHA-256, state (`MISSING`, `ACQUIRED`, `PUBLISHED`, `CONSUMED`, `HISTORICAL_COMMITTED`; Fig. 3.2), `expected_records`, per-partition Kafka offset ranges, and consumption counts (`docs/architecture/data_flow.md` §3).

Two architectural invariants govern the ledger:
1. **No reliance on cross-topic or cross-partition ordering:** Seeing a `PUBLISHED` marker before all its Kafka records arrive leaves `v` in `PUBLISHED` until subsequent micro-batches land the remaining rows. A marker never finalizes a Gold endpoint by itself.
2. **Content-verified consumption (ADR-010 §Decision 5):** The streaming consumer promotes `v` to `CONSUMED` only when (a) distinct landed `row_id`s in `observations ∪ quarantine` equal `expected_records`, (b) committed Spark offsets are `≥ last_offset` on every partition listed in the marker, and (c) a single read of the Bronze archive reproduces the marker's publisher digest and every landed row's `payload_hash` (or `source_fields` for quarantine).

Crucially, the slot ledger is **completeness evidence, not analytical truth** (`docs/architecture/component_responsibilities.md`): it determines whether a window is `source_complete`, whereas analytical values derive strictly from committed canonical Silver tables.

## 3.7 Unimplemented Gaps and Pending Ingestion Measurements

While cloud acquisition and Bronze registration on GCS are operational (`1,152 / 1,152` files registered `[M]`, Table 3.1) and the incremental Kafka publisher/ledger path passes `28 / 28` local synthetic checks (`M3 run4` `[M]` local, `docs/report/project_report.md` §3.3, §5.2), three ingestion components remain unimplemented for production live operation:
- **Short-interval `lastupdate*.txt` polling** (target 10 s interval vs. the legacy supervisor's 30-minute delay and 900 s poll).
- **Automated `masterfilelist*` gap recovery** via incremental range-read `index_cache` for missed or late slots.
- **Deployment of the incremental B′ Kafka publisher on GKE** (no B′ Kafka ingestion run has executed on GKE).

| Metric | Target / Scope | Measured Value (GKE) | Notes |
|---|---|---|---|
| Sustained ingestion & Kafka publish rate (`records/s`, `MB/s`) | 1×, 2×, 5×, 10× replay rates | `[TBD]` | Pending E01 execution on GKE |
| Publisher flush & marker commit latency (`p50` / `p95`) | Per source file version | `[TBD]` | Pending B′ publisher deployment on GKE |
| Discovery-to-Bronze latency (`t0` → `t2`) | Live 15-min slots (`≥ 96` slots) | `[TBD]` | Requires `lastupdate*.txt` polling |
| Kafka topic storage & compression ratio | 72 h retention within 10 Gi PVC | `[TBD]` | `data_flow.md` §6.4 gate [Q] |

*Table 3.5. Ingestion and Kafka publication throughput on GKE (pending). Source: `docs/architecture/data_flow.md` §2, §6.4; `docs/report/project_report.md` §3.3.*

---

# Chapter 4. Layered Storage & Data Model

## 4.1 Layered Storage Overview: File Format vs. Table Format

A core engineering distinction in the lakehouse storage stack is the separation between **file format** (Apache Parquet) and **table format** (Apache Iceberg):

- **File Format — Apache Parquet:** Parquet governs the byte layout *inside* an individual immutable data file. It stores columns contiguously with `zstd` compression, enabling **columnar projection** (reading only `themes`, `observed_at`, and `status` during Gold computation without touching unused columns) and **row-group-level min/max statistics**. Row-group sizing directly controls executor memory pressure: in cloud bootstrap attempt e, reading wide `evidence` arrays hit an executor heap OOM, which was resolved by capping Parquet row groups at **16 MiB** (`write.parquet.row-group-size-bytes`, `docs/verification/m6_bootstrap_qualification.md` §13, 2026-12-13). However, Parquet alone provides no atomic multi-file commits, no snapshot isolation, and no row-level updates or deletes.
- **Table Format — Apache Iceberg:** Iceberg sits above Parquet and organizes tables as a versioned metadata tree: **`metadata.json` → Snapshot → Manifest List → Manifest Files → Data / Delete Parquet Files**. Commits use **atomic compare-and-swap (CAS)** on the current metadata pointer stored in the PostgreSQL JDBC catalog (`iceberg_bprime`), guaranteeing readers see either the complete previous snapshot or the complete new snapshot—never partial writes. Iceberg separates **partition pruning** (skipping entire manifest entries via partition bounds such as `days(observed_at)`) from **row filtering** (scanning surviving files using Parquet statistics and position-delete files). This introduces a classic lakehouse trade-off: frequent micro-batch commits create **small files** and **position-delete files** under merge-on-read (MoR), trading lower write amplification on the hot path for higher read overhead until off-path daily compaction and snapshot expiry reclaim them (`docs/architecture/data_flow.md` §9).

```mermaid
flowchart LR
    BR[("Bronze Layer<br/>GCS: create-only ZIPs<br/>+ JSON manifests<br/>Immutable raw evidence")]
    SI[("Silver Layer<br/>Iceberg (Parquet/MoR) on GCS<br/>Thin observations · quarantine (DLQ)<br/>Canonical: events · mentions · gkg")]
    GO[("Gold Layer<br/>Iceberg (Parquet) on GCS<br/>Quarter cells · occ · evidence<br/>Sparse windows · baselines · bursts")]
    SV[("Serving Layer<br/>ClickHouse (m05-v3 Designed)<br/>Per-endpoint revisions<br/>releases · released_* views")]
    CT[("Control Plane<br/>PostgreSQL<br/>Iceberg JDBC catalog · slot ledger<br/>operations · single canonical owner")]

    BR -- "normalize & account" --> SI
    SI -- "quarter cells & gap assembly" --> GO
    GO -- "revision export & release row" --> SV
    CT -. "CAS snapshots · ledger · receipts" .-> SI
    CT -. "generations · logical_digest" .-> GO
    CT -. "source manifests · ACQUIRED/PUBLISHED" .-> BR
```

*Fig. 4.1. Medallion storage layers (Bronze, Silver, Gold), serving projection, and PostgreSQL control plane. Source: `docs/report/project_report.md` §4; `docs/architecture/data_flow.md` §5.*

| Layer | Storage Location | Content & Identity | Lifecycle & Commit Semantics |
|---|---|---|---|
| **Bronze** | `gs://gdelt-a9-bronze-aed0ab65/bronze/<dataset>/<feed>/<slot>/…`; manifests under `manifests/{sources,batches}/` | Original ZIP archives; `file_version_id = identity(file_id, sha256)`; one bound version per source | Create-only (`if_generation_match=0`); corrections create a new version and never overwrite |
| **Silver** | Iceberg on `gs://gdelt-a9-lake-ebef9616/warehouse`, JDBC catalog `iceberg_bprime`: `observations`, `quarantine`, `events`, `mentions`, `gkg` | `row_id` from `(file_version_id, row_number, policy)` (ADR-004); unique canonical `business_key`; `quarantine` DLQ for invalid rows | Merge-on-read (MoR), partitioned by `days(observed_at)`; receipted commits (operation/step in snapshot properties) |
| **Gold** | Iceberg Gold namespace: `occ`, `evidence`, `cells_distinct`, `cells_event_counts`, `cells_event_coords`, `windows`, `baselines`, `bursts` | Per-quarter memberships/counts; sparse `(end, width, metric, dimension)` outputs (`m05-v3`); natural cadence for bootstrap (ADR-012) | Versioned generations pinned by `logical_digest` receipts and Iceberg snapshot IDs |
| **Serving** | ClickHouse (`gdelt_serving`): per-endpoint revision tables, `releases`, `released_*` views | One complete revision per `(scope, end, width)` | Release-gated visibility; Grafana reads `released_*` views only (*Designed*) |
| **Control** | PostgreSQL (`control.m04.*` and slot ledger): sources, batches, operations, heads, owners, selections | Operation state machine (`PENDING`/`RUNNING`/`UNRESOLVED`/`FAILED`/`COMPLETE`); persistent `canonical` owner | Single canonical writer per domain; transactional CAS catalog pointers |

*Table 4.1. Summary of storage layers, locations, identities, and lifecycles. Source: `docs/report/project_report.md` §4; ADR-010; ADR-012.*

## 4.2 Bronze Layer: Immutable Raw Archives and Manifests

Bronze is the permanent ground truth for reprocessing, auditing, and targeted payload recovery. Objects follow a deterministic hierarchical key layout (`bronze/<dataset>/<feed>/<slot>/<filename>.zip`) paired with two JSON manifest families:
- **Source manifests** (`manifests/sources/<file_version_id>.json`): bind `(dataset, feed, slot, filename, sha256, byte_size, gs:// URI, ingestion_run_id)`.
- **Batch manifests** (`manifests/batches/<batch_id>.json`): freeze an immutable set of `file_version_id`s for a historical bootstrap or experiment run, ensuring any rerun operates on the exact same input set.

## 4.3 Silver Layer: Canonicalization, Thin Index, and Quarantine

### 4.3.1 Identity Contracts and Canonical Keys

Silver enforces a two-tier identity model (ADR-004 D1–D2):
- **Occurrence identity (`row_id`):** deterministic hash of `(file_version_id, row_number, policy)`. Identical replays of the same file version collapse automatically without inflating `source_occurrences`.
- **Canonical business key (`business_key`):** `GLOBALEVENTID` for Events, full typed-field fingerprint (`mention-v1`) for Mentions, and `(GKGRECORDID, collection_id, DocumentIdentifier)` (`gkg-v2`) for GKG.

Because translingual GKG serials reset after ≈ 2,870 rows (§1.3.1), upgrading from `m04-v1` to `m04-v2` prevents distinct documents from colliding into `DISPUTED` rows while surfacing reuse via the `RECORD_ID_REUSED` quality flag:

| Scenario | Legacy Policy (`m04-v1`: `GKGRECORDID` only) | Accepted Policy (`m04-v2`: `gkg-v2`) |
|---|---|---|
| Serial restart: `…-T0` assigned to article A and article B | `1` `DISPUTED` row with arbitrary payload; both A and B excluded from Gold | `2` `VALID` rows, both flagged `RECORD_ID_REUSED`; both counted |
| Identical row in a republished file version | `VALID`, `source_occurrences = 2` | `VALID`, `source_occurrences = 2` |
| Same ID and document, differing content | `DISPUTED`, excluded from strict analytics | `DISPUTED`, excluded; deterministic displayed variant ordered by `(observed_at, feed, file_version_id, row_number)` |
| Same ID, URL corrected (`A → A′`) | `DISPUTED`, excluded | `2` `VALID` rows, flagged `RECORD_ID_REUSED` (disclosed double-count risk, bounded by flag count) |

*Table 4.2. GKG canonical identity resolution under `m04-v1` vs. `m04-v2`. Source: ADR-004 D2.*

### 4.3.2 Thin Observation Index with Bronze as Payload Evidence

Before ADR-010, both `observations` and the canonical tables stored the full 35-column normalized row—including `equality_payload`, `source_fields`, label arrays, and `raw_b64`—causing ≈ 3.6× write amplification (§4.7). ADR-010 (*Accepted, 2026-12-13; implemented on branch `silver-thin-index`, not yet qualified*) restructures `observations` into a **10-column thin identity/provenance index** and drops `equality_payload` and `raw_b64` from canonical tables, establishing Bronze as the sole authoritative payload store:

| Column | Purpose |
|---|---|
| `row_id` | Deterministic occurrence identity; replay idempotency |
| `dataset` | Per-dataset canonical scope; partition/filter pruning |
| `feed` | Canonical choice tie-breaker (`observed_at, feed, file_version_id, row_number`) |
| `file_version_id`, `row_number` | Exact Bronze locator for targeted re-derivation; completion accounting |
| `observed_at` | Canonical choice order; Iceberg partitioning `days(observed_at)` |
| `business_key` | Canonical grouping key; `source_occurrences` count |
| `payload_hash` | Normal-path fingerprint (`identity('payload-v1', serialize(typed_values))`) |
| `gkg_record_id` | One-hop `RECORD_ID_REUSED` closure (null for Events/Mentions) |
| `ingested_at` | First-ingestion operational clock carried by the chosen canonical row |

*Table 4.3. Columns retained in the thin Silver `observations` index and their justification. Source: ADR-010 §Decision 1.*

**Hash discipline (ADR-010 §Decision 3):** `payload_hash` indexes variants on the hot path but **never proves equality**. Whenever a key transitions to `DISPUTED` (distinct hashes), one representative per hash is re-derived from Bronze to confirm the typed vectors genuinely differ; whenever a new occurrence shares a hash with a prior occurrence, complete typed values are compared (re-deriving from Bronze if needed) and any hash collision or Bronze contradiction fails closed.

```mermaid
erDiagram
    OBSERVATIONS_THIN {
        string row_id PK
        string dataset
        string feed
        string file_version_id
        int row_number
        timestamp observed_at
        string business_key FK
        string payload_hash
        string gkg_record_id
        timestamp ingested_at
    }
    QUARANTINE {
        string row_id PK
        string dataset
        string file_version_id
        int row_number
        string rejection_reason
        string source_fields
        date ingested_day
    }
    CANONICAL_TABLES {
        string business_key PK
        string row_id FK
        timestamp observed_at
        string status "VALID or DISPUTED"
        int source_occurrences
        array quality_flags "e.g. RECORD_ID_REUSED"
        array source_fields "GKG: 14 of 27 kept"
    }
    GOLD_CELLS {
        timestamp quarter_start PK
        string metric_id PK
        string dimension_key PK
        long count_or_membership
    }
    GOLD_ENDPOINTS {
        timestamp window_end PK
        int width_minutes PK
        string metric_id PK
        string dimension_key PK
        double value_or_burst_score
        string quality_status
    }

    OBSERVATIONS_THIN }o--|| CANONICAL_TABLES : "collapses by business_key"
    CANONICAL_TABLES ||--o{ GOLD_CELLS : "aggregates into 15m cells"
    GOLD_CELLS ||--o{ GOLD_ENDPOINTS : "assembles via gap algorithm"
```

*Fig. 4.2. Entity-relationship model of the Silver thin observation index, quarantine DLQ, canonical tables (`events`, `mentions`, `gkg`), and Gold cell/endpoint tables. Source: ADR-010 §Decision 1; `docs/report/project_report.md` §4.*

### 4.3.3 Selective GKG Field Retention

Even after thinning `observations`, `source_fields` accounted for `94.6%` of canonical GKG bytes (`79.16 MB → 4.25 MB` without `source_fields`, `[M]` local, n = 1, 2026-12-13, `docs/verification/silver_thin_index.md` §6). ADR-011 (*Accepted, 2026-12-13; implemented on branch `silver-thin-index`, not yet qualified*) retains all 27 array positions in `gkg.source_fields` for index stability, keeping **14 positions** required by approved analytics or documented optional policies and setting **13 unused positions to `null`** (distinguishing pruned fields from empty strings `""`). `payload_hash` and `business_key` are still computed over all 27 typed fields before projection, and Bronze retains the complete raw record.

| Pos. | GKG 2.1 Field | Canonical Status | Rationale |
|---:|---|---|---|
| 0 | `GKGRECORDID` | **Kept** | Identity and reuse detection |
| 1 | `V2.1DATE` | **Kept** | Observation-time proxy |
| 2 | `V2SOURCECOLLECTIONIDENTIFIER` | **Kept** | Typed document identity (`gkg-v2`) |
| 3 | `V2SOURCECOMMONNAME` | **Kept** | Source name for Gold evidence drill-down |
| 4 | `V2DOCUMENTIDENTIFIER` | **Kept** | Document identity (`gkg-v2`) |
| 5 | `V1COUNTS` | Pruned (`null`) | No analytical or validation requirement |
| 6 | `V2.1COUNTS` | Pruned (`null`) | No analytical or validation requirement |
| 7 | `V1THEMES` | **Kept** | A03/A07 base theme list (raw grammar) |
| 8 | `V2ENHANCEDTHEMES` | **Kept** | Documented proximity-enrichment policy |
| 9 | `V1LOCATIONS` | **Kept** | Countries-mentioned dimension |
| 10 | `V2ENHANCEDLOCATIONS` | **Kept** | Countries-mentioned dimension |
| 11 | `V1PERSONS` | **Kept** | A03/A07 base person list |
| 12 | `V2ENHANCEDPERSONS` | **Kept** | Documented proximity-enrichment policy |
| 13 | `V1ORGANIZATIONS` | **Kept** | A03/A07 base organization list |
| 14 | `V2ENHANCEDORGANIZATIONS` | **Kept** | Documented proximity-enrichment policy |
| 15 | `V1.5TONE` | Pruned (`null`) | No analytical or validation requirement |
| 16 | `V2.1ENHANCEDDATES` | Pruned (`null`) | No analytical or validation requirement |
| 17 | `V2GCAM` | Pruned (`null`) | No analytical or validation requirement |
| 18 | `V2.1SHARINGIMAGE` | Pruned (`null`) | No analytical or validation requirement |
| 19 | `V2.1RELATEDIMAGES` | Pruned (`null`) | No analytical or validation requirement |
| 20 | `V2.1SOCIALIMAGEEMBEDS` | Pruned (`null`) | No analytical or validation requirement |
| 21 | `V2.1SOCIALVIDEOEMBEDS` | Pruned (`null`) | No analytical or validation requirement |
| 22 | `V2.1QUOTATIONS` | Pruned (`null`) | No analytical or validation requirement |
| 23 | `V2.1ALLNAMES` | **Kept** | Documented entity-alias policy |
| 24 | `V2.1AMOUNTS` | Pruned (`null`) | No analytical or validation requirement |
| 25 | `V2.1TRANSLATIONINFO` | Pruned (`null`) | No requirement (`feed` column preserves translingual provenance) |
| 26 | `V2EXTRASXML` | Pruned (`null`) | No analytical or validation requirement |

*Table 4.4. Selective retention of the 27 GKG 2.1 positions in canonical `gkg.source_fields` (14 kept, 13 pruned). Source: ADR-011 §Decision.*

### 4.3.4 Quarantine as a Dead-Letter Table, Merge-on-Read, and Key-Scoped Canonicalization

- **Quarantine as a Dead-Letter Queue (DLQ):** Rows failing typed validation (`TYPED_REJECT`) are routed to Iceberg table `quarantine` (partitioned by ingestion day) with their `rejection_reason` and `source_fields`. `quarantine` never feeds canonicalization or Gold analytics; it provides auditable accountability (ADR-004 D1) and drives window-scoped quality degradation (`m05-v2`, Chapter 6).
- **Partitioning and Merge-on-Read:** Silver tables currently use Iceberg merge-on-read partitioned by `days(observed_at)`, writing lightweight position-delete files on `MERGE` updates rather than rewriting whole Parquet data files (`docs/report/project_report.md` §4). Note that key-derived **locator partitioning** (`truncate(event_id, 1_000_000)`, `days(observed_at)`, `record_day` prefix of `GKGRECORDID` in `data_flow.md` §4.2) is specified in the target design to prune historical `MERGE` scans, but remains **unimplemented** (ADR-010 §Consequences).
- **Key-scoped canonicalization (shared by bootstrap and streaming):** For a batch's new observations `Δ`, only the touched key set `K_Δ = keys(Δ) ∪ {k : rec(k) ∈ records(Δ)}` (the second term providing one-hop GKG reuse closure) is recomputed. Single-occurrence keys pass through without shuffling full rows; only multi-occurrence keys join against the thin index, taking payload from `Δ` or the existing canonical row, and falling back to Bronze only for newly `DISPUTED` keys or repeated-hash verification.

```mermaid
flowchart TB
    DELTA["New Batch Observations (Δ)<br/>anti-joined on row_id within batch versions"]
    K["Compute Touched Keys K_Δ<br/>keys(Δ) ∪ GKG record-ID reuse closure"]
    IDX["Scan Thin Observations Index<br/>(narrow: occurrences, distinct hashes, first row)"]
    SPLIT{"Multi-occurrence<br/>or Dispute / Reuse?"}
    FAST["Single-occurrence key:<br/>pass through from Δ"]
    JOIN["Multi-occurrence key:<br/>broadcast join, payload from Δ<br/>or existing canonical row"]
    BR{"Newly DISPUTED or<br/>repeated hash check?"}
    FETCH["Targeted Bronze Re-derivation<br/>(verify typed vectors; fail closed on mismatch)"]
    MERGE["Iceberg Merge-on-Read MERGE<br/>on business_key → canonical tables<br/>Emit changed quarters Q*"]

    DELTA --> K --> IDX --> SPLIT
    SPLIT -- "No (majority)" --> FAST --> MERGE
    SPLIT -- "Yes (rare)" --> JOIN --> BR
    BR -- "No" --> MERGE
    BR -- "Yes" --> FETCH --> MERGE
```

*Fig. 4.3. Key-scoped canonicalization with thin observation index and targeted Bronze re-derivation branch. Source: ADR-010 §Decision 3–4; `docs/architecture/data_flow.md` §4.1.*

## 4.4 Gold Layer: Quarter-Hour Cells, Sparse Outputs, and Commit Receipts

Gold separates intermediate quarter-hour state from endpoint-level analytical outputs (`docs/report/project_report.md` §4; ADR-012):
- **Five quarter-hour intermediate tables** (`occ`, `evidence`, `cells_distinct`, `cells_event_counts`, `cells_event_coords`): always computed and persisted for all **96 quarters per day**, enabling exact distinct counting via the gap algorithm and off-cadence 28-day baseline assembly on the live path.
- **Three endpoint output tables** (`windows`, `baselines`, `bursts`): follow the **sparse output contract (`m05-v3`)** (omitting zero-count absent rows while preserving exact ranks) and use **natural output cadence** during historical bootstrap (`15m` every quarter, `1h` at `:00`, `24h` at `00:00` UTC, ADR-012) vs. **full cadence** on the live path.
- **Receipted commits and snapshot pinning:** Every Iceberg write embeds `(operation_id, step, logical_digest)` in Iceberg snapshot properties and records a durable commit receipt in PostgreSQL, allowing downstream readers and recovery routines to pin exact snapshots and detect partial or ambiguous commits.

```mermaid
sequenceDiagram
    autonumber
    participant WR as "Serialized Writer<br/>(Bootstrap or Streaming)"
    participant PG as "PostgreSQL Control Plane<br/>(Operations & JDBC Catalog)"
    participant ICE as "Iceberg Table on GCS<br/>(Parquet Data + Metadata)"

    WR->>PG: Check prior receipt for (operation_id, step)
    alt Receipt already committed
        PG-->>WR: Committed snapshot_id + logical_digest (skip step)
    else Not committed
        WR->>ICE: Write Parquet data/delete files + manifest
        WR->>PG: Atomic CAS update of Iceberg metadata pointer<br/>(snapshot properties: operation, step, logical_digest)
        alt CAS succeeds
            PG-->>WR: New snapshot_id pinned
            WR->>PG: Persist commit receipt (snapshot_id, logical_digest)
        else Outcome uncertain (network / driver crash)
            PG-->>WR: Operation stays UNRESOLVED until reconciled
        end
    end
```

*Fig. 4.4. Receipted Iceberg commit protocol with snapshot pinning and `UNRESOLVED` failure handling. Source: ADR-009 O1 protocol; `docs/architecture/data_flow.md` §7.2; `docs/report/project_report.md` §4.*

## 4.5 Cloud Storage Qualification of Iceberg on Google Cloud Storage

Because the target architecture moves Iceberg Silver and Gold from SeaweedFS to GCS (ADR-008 A15), storage-level qualification (**X1**) was executed directly on GKE with Workload Identity (`2026-12-12`, `docs/report/project_report.md` §4, `docs/verification/x1_gcs_qualification.md`). All **8 of 8** qualification checks passed:

| # | X1 Qualification Check (GKE, 2026-12-12) | Measured Result [M] | Gate / Significance |
|---|---|---|---|
| 1 | Workload Identity on Spark driver and executors | **PASS** | No static GCP keys in pods |
| 2 | Merge-on-read `MERGE` with position-delete files | **PASS** | Validates Silver canonical update path on GCS |
| 3 | Data-file compaction and snapshot expiry | **PASS** | Confirms off-path maintenance on `GCSFileIO` |
| 4 | 200 sequential commits latency | **PASS:** p50 `0.82 s`, p95 **`1.03 s`**, p99 `6.60 s` | Passes `p95 ≤ 2.0 s` gate (ADR-008 X1) |
| 5 | Interrupted-commit resume | **PASS** (resumed exactly once) | Confirms receipted idempotency on GCS |
| 6 | Concurrent appenders and `MERGE` conflict | **PASS** | Validates JDBC catalog CAS conflict detection |
| 7 | Checkpoint recovery after pod termination | **PASS** | Confirms driver checkpoint persistence |
| 8 | Orphan-file detection | **PASS** | Enables safe storage cleanup |

*Table 4.5. Iceberg-on-GCS storage qualification (X1) results on GKE (2026-12-12). Four configuration findings and one classpath fix (F5) are documented in `docs/verification/x1_gcs_qualification.md`. Source: `docs/report/project_report.md` §4.*

## 4.6 Control Plane and Serving Layer Boundaries

- **PostgreSQL Control Plane (`control.m04.*`):** Hosts the Iceberg JDBC catalog (`iceberg_bprime`), source/batch registrations, coverage selections, the slot ledger, write-operation state machine (`PENDING → RUNNING → COMPLETE / FAILED / UNRESOLVED`), and the persistent `canonical` write owner enforcing a single canonical writer per domain.
- **ClickHouse Serving Layer (`gdelt_serving`, *Designed* for `m05-v3`):** Acts strictly as a disposable analytical projection. Rather than serving whole Gold generations, ClickHouse stores per-endpoint revisions keyed by `(scope, window_end, width_minutes, revision_id)`, a `releases` table, and `released_*` views. A revision becomes visible to Grafana only after its row count is verified and its release row is inserted; incomplete or orphaned revisions remain invisible and are cleaned up off-path (`docs/modules/phase4.md` §B).

## 4.7 Storage Amplification Analysis

Storage amplification (`physical layer bytes / compressed source bytes`) was a primary driver behind ADR-010 and ADR-011. Local measurements on real registered Bronze archives quantify the legacy baseline and the reductions achieved by the thin observation index and selective GKG field retention:

| Silver Table (Legacy Layout, 8 Real Slots) | Parquet Output Size [M] (local) | Ratio to Compressed Input (`119.8 MB`) [D] |
|---|---:|---:|
| `observations` (full 35-column payload) | `222.6 MB` | `1.86×` |
| Canonical `gkg` (full 27-field `source_fields`) | `211.4 MB` | `1.76×` |
| Canonical `mentions` | `7.2 MB` | `0.06×` |
| Canonical `events` | `3.9 MB` | `0.03×` |
| **Total Silver (legacy)** | **`445.1 MB`** [D] | **`3.72×` (reported ≈ `3.6×`)** |

*Table 4.6. Legacy Silver storage amplification measured locally on 8 real slots (`119.8 MB` compressed, `384.5 MB` expanded, `86,427` rows). Source: `docs/verification/bulk_silver_assessment.md` §6 (2026-12-12); `docs/report/project_report.md` §8.2.*

| Optimization & Workload (Local, `n = 1`) | Before (Old Layout) [M] | After (New Layout) [M] | Reduction [D] |
|---|---:|---:|---:|
| **ADR-010 Thin Silver** (8 real slots: `88.1 MB` compressed, `283.1 MB` expanded, `68,319` rows) | | | |
| — `observations` bytes | `181.0 MB` | `6.7 MB` | `−96.3%` |
| — Canonical `events` / `mentions` / `gkg` bytes | `3.9` / `6.6` / `162.1 MB` | `2.2` / `4.5` / `79.2 MB` | `−43.6%` / `−31.8%` / `−51.1%` |
| — **Total Silver bytes** | **`353.6 MB`** (`4.01×` input [D]) | **`92.6 MB`** (`1.05×` input [D]) | **`−73.8%`** |
| — Incremental 1-slot batch bytes written (slot 8) | `20.9 MB` | `0.8 MB` | `−96.2%` |
| **Diagnostic:** `source_fields` share of canonical GKG (same 8 slots) | `79.16 MB` (with `source_fields`) | `4.25 MB` (without `source_fields`) | `source_fields` = **`94.6%`** |
| **ADR-011 GKG Retention** (2 real slots, 4 GKG archives: `21.8 MB` compressed, `5,336` canonical rows) | | | |
| — Canonical `gkg` bytes (14 of 27 positions kept) | `21.16 MB` | `4.68 MB` | **`−77.9%`** (additional to ADR-010) |

*Table 4.7. Measured local storage impact of ADR-010 (thin observation index) and ADR-011 (canonical GKG field retention) on identical real Bronze inputs (`n = 1`, zero row differences vs. full-recompute reference). Source: `docs/verification/silver_thin_index.md` §5, §6, §9 (2026-12-13).*

| Layer | Compressed Source (`1×` / `2×` / `5×` / `10×`) | Physical Layer Bytes | Amplification Ratio (`physical / source`) |
|---|---|---|---|
| Bronze (GCS) | `[TBD]` | `[TBD]` | `[TBD]` |
| Silver (Iceberg on GCS, ADR-010 + ADR-011) | `[TBD]` | `[TBD]` | `[TBD]` |
| Gold (Iceberg on GCS, quarter cells + `m05-v3`) | `[TBD]` | `[TBD]` | `[TBD]` |
| Serving (ClickHouse `m05-v3` revisions) | `[TBD]` | `[TBD]` | `[TBD]` |

*Table 4.8. End-to-end storage amplification per layer at representative scale (pending supplementary data-volume experiment E04 on GKE). Source: `docs/planning/phase6/E04-data-volume.md`.*
