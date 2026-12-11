# Phase 4 — Serving and dashboard (M07 + M08)

Status: deterministic and real-source local integration verified. The real-data
export and Grafana checks passed on 2026-11-27; see the [real-data report](phase4-real-verification-20261127.md).
The [verification report](phase4-verification.md) owns actual results and limitations;
the [operations guide](../operations/phase4.md) owns execution commands. No M09/M10
completion or multi-node claim follows from this local phase.

## Scope and integration contract

The accepted [architecture](../architecture/adr/ADR-001-spark-hybrid-baseline.md),
[publication protocol](../architecture/data_flow.md#commit-and-publication-protocol),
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
