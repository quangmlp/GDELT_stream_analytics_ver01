# Phase 4 — Serving and dashboard (M07 + M08)

Status: deterministic and real-source local integration verified. The real-data
export and Grafana checks passed on 2026-11-27; see the [real-data report](phase4-real-verification-20261127.md).
The [verification report](phase4-verification.md) owns actual results and limitations;
the [operations guide](../operations/phase4.md) owns execution commands. No M09/M10
completion or multi-node claim follows from this local phase.

> **Architecture status (2026-12-11).**
> - The sections after the B′ contract below describe the **implemented legacy** M07/M08: one release per Gold
>   generation, embedded `sources` / `evidence` arrays and dense outputs (`m05-v1`).
> - That contract is superseded as the target by the B′ serving contract that immediately follows
>   ([ADR-008](../architecture/adr/ADR-008-continuous-slot-incremental-spark.md) A12–A14). The B′ contract is not
>   implemented yet.
> - The legacy sections stay authoritative for the running attempt-9 deployment until cutover.

## B′ target serving contract (`m05-v3`)

### Model

There is one complete **revision** per endpoint `(scope, window_end, width_minutes)`. The 15 min, 1 h and 24 h
results are revised and released independently.

| ClickHouse object | Key | Content |
|---|---|---|
| `windows`, `baselines`, `bursts` | `(scope, window_end, width_minutes, revision, …)`, partitioned by `toYYYYMMDD(window_end)` | Gold `m05-v3` rows. No URL or source arrays. Sparse baselines and bursts ([window computation §7](../architecture/window_computation.md#7-sparse-baselines-and-bursts-output-contract-m05-v3-a10-d2)) |
| `evidence` | `(scope, q, qrev, family, kind, label, collection_id, document_identifier, source_name)` | Distinct per-quarter document references. Each quarter revision is inserted once |
| `releases` | `(scope, window_end, width_minutes, revision)` | `gold_snapshot`, `release_seq` (the Gold snapshot sequence number, monotonic), `row_counts` per table, `quarter_revs Array(Tuple(q, qrev))`, `released_at` |
| `released_windows`, `released_baselines`, `released_bursts`, `released_evidence` (views) | — | Each joins `(scope, E, w)` to its release with the greatest `release_seq`. Evidence is restricted to that release's `quarter_revs` |

### Revision identity

`revision = hash(scope, window_end, width_minutes, gold_snapshot_id, attempt)`. This is deterministic and retry-safe.
`attempt` starts at 0 and increments only when a previous attempt's rows are found partial.

### Publication sequence

This runs inside the streaming batch, after the Gold Iceberg commit:

1. Insert the missing evidence quarter revisions.
2. Insert the complete `windows`, `baselines` and `bursts` rows of the revision. Use the existing RowBinary encoder,
   with **one INSERT per table per revision where it fits** (`max_insert_block_size`). Chunks are batched in units of
   at least 100k rows, not the legacy 2,000-row default, to avoid excessive parts. Inserts are synchronous
   (`async_insert=0`).
3. Verify the expected row counts with `count() … WHERE revision = r` per table. Expected counts come from the Gold
   revision.
4. Insert the release row.
5. Grafana reads only the `released_*` views.

### Guarantees

| Property | Status |
|---|---|
| A single INSERT block, and the release row | Atomic |
| Cross-table transaction | **Not claimed** |
| A whole revision | **Release-gated logical atomic visibility.** Rows of an unreleased revision are never read |
| Partial or failed revision | Invisible. The retry uses `attempt + 1`. Orphans are removed by off-path clean-up |
| Rows missing from a new revision | Can't stay visible: the views select only the latest release's revision, so rows of older revisions are never read. No tombstones are needed |
| Repeated release insertion | Harmless. Selection is by `release_seq` and is idempotent |
| Panels spanning several endpoints | May show different endpoint revisions (per-endpoint consistency only) |
| Two queries in one dashboard | No shared snapshot |

### Dashboard query contract

- Every analytical panel queries `released_*` views only.
- The A03 and A04 `sources` / `evidence` columns move to a **document drill-down panel** for the selected label or
  event, which reads `released_evidence`. It reconstructs distinct `(collection_id, document_identifier)` across the
  release's pinned quarters. Its distinct count equals the released `count`
  ([window computation §6](../architecture/window_computation.md#6-document-evidence-a14-d1)).
- Grafana never recomputes metrics.

### Capacity and acceptance

All of these are **unverified targets**.

**Measured legacy size.** One livea endpoint, with about 2 h of data and no history, had about:
- 179k window rows;
- 214k baseline rows;
- 214k burst rows (dense, all three widths together);
- 156 MiB of embedded URL lists.

**`m05-v3` sizes have not been measured.** Remeasure after removing the arrays and dense zero rows. Report rows and
bytes **per table, per width and per complete endpoint revision**. There is no assumed total such as 250k rows.

**Targets:**
- endpoint publication (steps 1–4) p95 ≤ 5 s, per width;
- released-view panel query p95 ≤ 2 s;
- no unreleased rows visible during partial publication (kill-during-insert probes);
- fewer than 300 active parts per partition.

**Bytes per day** must be measured before deciding ClickHouse retention and PVC sizing (the PVC is 10 Gi today).

**Clean-up** of superseded and orphaned revisions, and TTL retention, run off the critical path.

### Required tests (R4)

- An unreleased revision is invisible.
- A new revision hides the rows of the old one.
- A partial insert is followed by `attempt + 1`.
- A duplicate release is idempotent.
- The views never mix revisions within one `(scope, E, w)`.
- The drill-down distinct count equals the released count.

## Scope and integration contract

The accepted [architecture](../architecture/adr/ADR-001-spark-hybrid-baseline.md),
[publication protocol](../architecture/data_flow.md#12-legacy-frozen-epoch-path-migration-and-experiments-only),
[module ownership](../architecture/component_responsibilities.md) and
[A01–A07 catalogue](../project/business_problem.md) remain authoritative.

The path is Kafka → Phase 3 Structured Streaming → canonical Silver → M05/M06
accepted Gold → M07 ClickHouse projection → M08 Grafana. `serving/` contains all
Phase 4 implementation, configuration, dashboards, tests and verification tools.
No M03–M06 source, schema, policy, dependency or checkpoint changes are required.

M06 publishes `heads['gold:<namespace>']`, referencing a COMPLETE/ACCEPTED operation
and a SHA-256-bound `gdelt-gold-v1` manifest. The manifest lists all three required
outputs (`windows`, `baselines`, `bursts`), Iceberg table UUIDs/snapshots, generation
filters, exact counts/hashes, full endpoint scope, input/coverage revisions, source
versions, baseline policy and availability clock. `Gold.read()` pins that complete
generation and reports correction status. `serving/source.py` uses this existing
interface, checks that discovery did not cross a head change, and verifies every
relation with M05's `logical_digest` before export. Objects or table snapshots alone
cannot enter this path. Silver and unpublished Gold candidates are not dashboard inputs.

One complete Gold namespace generation is the coherent serving release unit, matching
Phase 3. No per-endpoint namespace or partial replacement is introduced. Serving does
not recompute counts, distinct identities, coverage, baselines, lift, scores or ranks.

## Implementation structure

```text
serving/
├── __main__.py             init / publish / watch / refresh / resume
├── config.py               environment configuration, secret-safe settings
├── source.py               existing accepted-Gold pinned reader
├── projection.py           typed transport representation and verification hashes
├── publisher.py            immutable plans, SQL authorization, ordered activation
├── clickhouse/
│   ├── client.py           standard-library synchronous HTTP client
│   ├── schema.py           typed tables, release views and constrained roles
│   ├── binary.py           exact typed Gold RowBinary transport
│   └── local.xml           small local server profile
├── dashboard/
│   ├── build.py            reproducible dashboard/queries
│   ├── gdelt.json          provisioned Grafana dashboard
│   ├── provisioning/       read-only datasource and dashboard provider
│   └── verify.py           actual Grafana datasource/panel query checks
├── tests/                  offline and opt-in ClickHouse boundary tests
├── verify.py               deterministic Kafka/M06/serving/Grafana scenario
├── real.py                 retained real six-archive replay and validation
└── compose.yaml            owner-operated ClickHouse/Grafana only
```

The module adds no Python package. Spark/Iceberg/JDBC/SQL/S3 access reuses the existing
environment. The local profile pins ClickHouse 25.8.4.13, Grafana 12.2.0 and the official
Grafana ClickHouse datasource 4.10.0. Services are operated by the owner, never started
by the publisher or verification script.

## Publication and recovery

1. Discover and validate the current accepted generation. Bind its head/manifest,
   projection artifact, exact output inventories and publication identity into an
   immutable record under existing `m04.heads`. These records have M07-specific keys;
   they do not modify accepted Gold heads or enter M06's unfinished-operation queue.
2. Stage each typed relation under `(scope, publication_id, row_key)`. Existing
   conflicting payloads fail closed. Retrying identical rows is safe; ClickHouse
   `ReplacingMergeTree` is always read with explicit `FINAL`. Verify unique count and
   full projected content hash on all three outputs, including zero-row relations.
3. Authorize only after validation. Hold the existing canonical advisory lock and
   source/coverage fences, start a short PostgreSQL transaction, reread the accepted
   head/operation, and reject superseded input or pending corrections. Increment the
   per-target/per-scope sequence and persist the exact activation atomically. This
   explicit locked reread is the conditional check; `Control.put()` is not CAS.
4. Mirror the authorized marker into ClickHouse and read it back before recording
   ACTIVE. `active_releases` chooses the maximum sequence, including an explicitly
   empty release. Active relations select exactly that publication. Old dimensions
   do not leak into a newer generation, even if the newer relation is empty.
5. On restart, `resume`/`watch` verifies and mirrors outstanding AUTHORIZED records
   before discovering new work. Lost activation acknowledgements retain the same
   identity/sequence. A delayed authorized older marker cannot displace a newer
   sequence. Unfinished staging has no marker and stays hidden; superseded unapproved
   staging is retained without authorizing it.

**Bounded-memory publication (2026-12-11).** Steps 1–2 now stream; the protocol above
is unchanged.
- **Pass 1 (plan)** reads the pinned Gold snapshot once. The snapshot is the Iceberg
  `versionAsOf` the accepted receipts. Pass 1 projects each row, checks duplicate keys
  and builds the inventory with the same `digest()` definition. It keeps only 32-byte
  key and row digests: about 73.5 B per row, measured.
- **Pass 2 (stage)** re-reads the same snapshot. It proves the rows are the planned
  multiset (count, XOR and sum of row hashes) and inserts RowBinary chunks.
  `M07_INSERT_CHUNK_ROWS` sets the chunk size: default 2,000, allowed 100–20,000.
  Each insert forms one ClickHouse block, so it makes one part.
- **Retries** stream the staged rows back and refuse any row that isn't planned. They
  insert only the missing rows.
- **Verification** streams the staged rows back and requires exact digest equality.
  Verify's active-release check streams the same way.

Payload memory is bounded by the chunk, but the digest index grows linearly; this is
not constant-memory. Local profile (synthetic rows calibrated to live widths, no Spark
JVM):

| Rows | Python peak |
|---|---|
| 406k | 90 MiB |
| 713k | 125 MiB |
| 1.21M | 182–201 MiB |
| 2.4M | 319 MiB |

The previous materializing path cost about 4.6 KB per row (834 MiB at 200k). A new
serving digest means new publication IDs; the coexistence characterization is in
`serving/tests/test_streaming.py`.

**One release per Gold generation (2026-12-11; not yet deployed).** Inside
the canonical lock and transaction that allocate the activation sequence, authorization
refuses a publication when another publication of the same target, scope and Gold
generation is already AUTHORIZED or ACTIVE. The same check also runs before staging, so
a refused plan stages nothing. This closes a gap: a different serving-code digest (an
older or newer image) could otherwise activate the same generation as an extra sequence.
`publish` already takes a non-blocking per-target advisory lock, so concurrent
publishers are refused rather than interleaved. The in-lock re-check is the authority.

**Abandoning an obsolete plan (supported operation).** `serving abandon` on a PLANNED or
VALIDATED publication records ABANDONED, with `abandoned_from` and a reason. On the
deployment it runs as `serving --epoch <key> abandon <publication>`, restricted to that
epoch's scope and keeping the artifact guard. An abandoned publication can never be
staged or authorized again. AUTHORIZED and ACTIVE publications are never abandoned.

- **Staged rows stay invisible.** Released views select only activated publications.
- **Removing staged rows is a separate administrative step.** First confirm the record
  is ABANDONED and that `activations` holds no row for the publication. Then delete it,
  scoped by `scope` and `publication_id`, as the ClickHouse admin: the publisher only
  has INSERT.
- **Older images lack both the guard and the ABANDONED state.** They must not run
  `serving publish` for an epoch already served under a newer digest.

Procedure for `livea` epoch 2 (prepared, not executed):
1. Deploy the guarded image.
2. Abandon `b31ace3c`, which is PLANNED.
3. Run `serving publish` for epoch `e097a435cad2`. It plans a new publication ID, stages
   it, verifies it, and activates it as sequence 2.
4. Run verify.
5. Purge the staged rows of `b31ace3c` later, under review.

**Reader result limit (documented; fix not implemented).** `m08_reader` has
`limit = 1000000`, which silently truncates any result to 1M rows. The verifier reads
each `active_<table>` whole through that identity. Once one relation exceeds 1M rows,
the streamed digest will differ from the plan and verification fails closed, never
passing falsely. Dashboard panels select small filtered subsets and are unaffected.

The minimum safe fix keeps the reader's limit and permissions unchanged. The verifier
reads each active relation in key order, in pages of at most 500,000 rows
(`WHERE row_key > last ORDER BY row_key LIMIT 500000`), and hashes the rows as they
stream. Before any relation over 1M rows is qualified, this needs a test that
deliberately crosses the 1M-row limit.

**Serving container memory (revised acceptance; 2026-12-11).** The serving Job runs
with the driver resources: memory limit 6 GiB (6,442,450,944 bytes), request 4 GiB. Its
Spark driver JVM shares the container, with `spark.driver.memory=3g`.

Local measurements of the real reader path (`toLocalIterator` without prefetch) on one
relation of 1.21M rows:

| Read partitions | JVM peak | Python peak |
|---|---|---|
| 8 (about 152k rows each) | 2,523 MiB | 254 MiB |
| 24 (about 50k rows each) | 1,801 MiB | 252 MiB |

The JVM is bounded by its heap setting, but it fills toward that bound as partitions
grow. Python grows only through the index, about 74 B per row.

Acceptance therefore needs a live measurement at 1.21M rows:
- the container working-set peak, from Cloud Monitoring;
- with JVM and Python RSS sampled separately in the pod;
- peak at most 4 GiB, at least 1.5 GiB below the limit, with no OOM.

Python RSS alone is not acceptance. If the JVM drives the peak over 4 GiB, the smallest
remedy is to bound the serving read's split size. Raising the limit is not a remedy.

The ordered publisher uses an existing PostgreSQL session advisory lock per target.
It never takes over the canonical commit-owner role or changes canonical ownership.
No new SQL migration is needed: existing JSON heads permissions suffice. Local M07
uses the existing canonical control credentials, which are broader than its logical
role; separate least-privilege PostgreSQL identities are future hardening, not a
claimed permission boundary. ClickHouse publisher INSERT and reader SELECT roles
are separate. Reader views use explicit definer security and expose only activated
data; the reader cannot insert or read staging tables.

Serving lag is explicit. A previously authorized release may become visible after
upstream advances; it remains an accepted as-of release. `serving_status` mirrors
the accepted generation, correction status and check time. Last-good values remain
visible during repair, with a pending/backlog label. If M07 stops or cannot contact
upstream, the check age grows; it does not assert freshness from a stale status row.
Serving outage never holds an M06 Kafka checkpoint open.

## Dashboard contract

Grafana reads ClickHouse views only. It has no Kafka, control-database, Silver or
Gold credentials. The publication variable pins every panel to one authorized
release, so an activation between requests cannot mix analytical generations.
Metadata shows source generation, serving publication/sequence, availability cutoff,
accept/export times, correction/backlog status and status-check age. Older pinned
releases are explicitly labeled when the active release changes.

The dashboard includes A01 action-country activity, A02 root/base/action hierarchy
drill-down, A03 theme/person/organization distinct-document attention with sources and
evidence, A04 event-document media attention, A05 HHI/coverage and valid-coordinate
map, A06 rolling totals and attention trends, and A07 separate theme/entity rankings
plus unranked eligibility and baseline training provenance. Filters select namespace,
publication, width (15/60/1440 minutes), UTC endpoint, label kind/dimension, country
and category level. Every interval is `[T-W,T)` on the existing observation time basis.
Historical endpoints are selected explicitly; the global time picker does not silently
filter the frozen release. No new categorical parent/child join is invented.

Counts, populations and denominators stay separate. GKG WEB documents are not
Mentions event-document pairs; action country is not actor affiliation; label counts
can exceed the document denominator. Missing/degraded coverage and insufficient
historical support remain visible. Unavailable values are not zero surprise. Empty
queries show no data; unavailable ClickHouse produces Grafana datasource errors,
not manufactured zeroes. The catalogue retains interpretation and detection limits.

## Verification and limits

Milestones: existing-contract inspection → offline projection/authorization tests →
real ClickHouse retry/visibility/permission tests → real Grafana queries → fresh
Kafka/M06 accepted generations and separate-process serving failures/retries → local
benchmark, regressions and documentation. The [execution report](phase4-verification.md)
separates mock-authority protocol fixtures from genuine M06 end-to-end evidence.

Single-node read routing is required. This implementation does not qualify replicas,
multi-node placement, hard-kill/host loss, automatic failover, broad scale testing,
protected retention/restore or representative real-history detection accuracy. Export
verification buffers this course-sized result projection in the driver; it does not
collect raw input facts, but very large Gold exports require a later bounded export
implementation. No serving cleanup, deletion or retention automation is added.

Official references: [ClickHouse replacement](https://clickhouse.com/docs/engines/table-engines/mergetree-family/replacingmergetree),
[view security](https://clickhouse.com/docs/sql-reference/statements/create/view),
[Grafana provisioning](https://grafana.com/docs/grafana/latest/administration/provisioning/),
[datasource configuration](https://grafana.com/docs/plugins/grafana-clickhouse-datasource/latest/configure/),
[pinned driver settings](https://github.com/grafana/clickhouse-datasource/blob/v4.10.0/pkg/plugin/driver.go).

## Minimal correctness fixes after review — 2026-11-27

Timestamp projection now formats scalar and array timestamp fields inside the UTC
Spark session before collecting into Python. Host `TZ` no longer changes exported
instants; a non-UTC Spark session is rejected rather than silently misinterpreted.
Six fractional digits and nulls are preserved. RowBinary also normalizes explicit
offsets to UTC rather than replacing their timezone. No Phase 3 code changed.

New serving authorization checks the persistent canonical owner inside the existing
canonical lock/transaction and rejects any present owner not STOPPED. A released
session lock alone is insufficient evidence that old tasks stopped. Recovery of an
already-authorized publication still mirrors its existing sequence; it does not
allocate authority or take over the owner.

Dashboard verification now compares time-series timestamp/label/value multisets,
including multiplicity. Dimension and country filters must equal the corresponding
subset of the already-verified unfiltered result. These are targeted checks, not an
exhaustive visual/filter framework.

The publisher URL and database remain a **stable binding**: changing even a hostname
alias changes the SQL sequencing key, while ClickHouse markers are keyed by scope
and sequence. Never run different URL bindings against the same database/scope. No
new identity system or automatic rebinding is added; connection changes require an
explicitly reviewed migration/isolation procedure. A local string check cannot
establish whether two endpoints alias the same server.

Verification performed (no live publication or service-data writes):

- Focused owner/projection/dashboard regressions: 10 passed, one local-Spark skip.
- Focused local Spark run: all four correctness tests passed in 11.602s, exercising
  UTC and Asia/Ho_Chi_Minh, timestamp arrays/nulls and microsecond RowBinary output.
- Offline serving suite: 17 discovered, 15 passed, two opt-in skips (ClickHouse and
  local Spark). The Spark case was executed separately above.
- Spark emitted its existing native-Hadoop/socket ResourceWarnings; the test exited 0.

Historical live verification artifacts/reports are unchanged. These new guards and
checks have offline/local-Spark regression evidence, not a new live publication or
full end-to-end acceptance run.
