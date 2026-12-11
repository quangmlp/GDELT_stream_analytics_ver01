# Durable coverage and bounded correction prerequisites

Implemented 2026-11-22, within the existing M04/M05 architecture. This closes two
implementation gaps identified by the [dated final verification](phase2-final-verification.md):
expected-input reconstruction and durable bounded repair. It does not implement M06,
consumer completion, automatic scheduling, protected maintenance or full disaster recovery.
Original [acceptance groups](implementation-plan.md) remain unchanged.

## Responsibilities and durable contracts

| State | Authority and meaning |
| --- | --- |
| `selections` | Immutable `FROZEN` selection: `gdelt-selection-v1`, UTC half-open range, datasets/feeds, every expected source identity, optional complete Phase 1 discovery items and their SHA-256. An absent local file is never an empty source |
| `coverage` | One row per selection/dataset/feed/quarter-hour. Acquisition, verified source/archive/manifest binding, publication proof, quality flag, monotonic revision and previous/change evidence |
| Existing `sources`, `publications`, `batches` | Source state/registration, acknowledged publication progress, and immutable parsing/artifact binding remain authoritative. The ledger references these records; it is not a second publisher |
| `repairs` | One bounded queue entry per accepted Gold namespace. Stable correction event IDs, invalidation revision, all previously accepted endpoints, dependency generation IDs, 28-day training horizon, attempts, frozen retry clock and completion generation |
| Existing `operations`, `heads` | Actual native Iceberg receipts and atomic accepted-generation pointer. A queued repair alone is not an accepted result |

Coverage acquisition states are `EXPECTED`, `MISSING`, `UNAVAILABLE`, `REJECTED`,
`REGISTERED`, `EMPTY`. `EXPECTED` means unobserved, not success or absence. Missing
listing evidence, unavailable HTTP source and rejected content remain distinct.
Only verified registration can supply REGISTERED/EMPTY. `PUBLISHED` is a derived
disposition when a bound producer publication is COMPLETE with consistent counts,
cursor, exclusive offsets and no unresolved/in-flight sends. EMPTY remains recorded
in acquisition/binding even after publication. An all-rejected nonempty file is
degraded, not EMPTY. Barriers describe **producer delivery only**; no consumer
checkpoint or M06 completion is implied. Retention/incarnation checks still belong
to the existing publication/replay contract.

New selection IDs cannot replace legacy selections that lack the versioned expected-slot
contract. Legacy records are preserved; the CLI reports that a new selection is needed.
The existing `state=FROZEN` SQL constraint is retained. Old frozen batches and accepted
generations are not rewritten or upgraded by this migration.

## One-time additive setup

Reuse the existing services, database, roles and private environment from
[M04 setup](operations.md#before-the-first-run). An administrator must review and
authorize [phase2-prerequisites.sql](../sql/phase2-prerequisites.sql) before applying:

```bash
# Schema-owner operation, not a runtime workflow identity.
M04_CONTROL_DSN="$M04_CONTROL_ADMIN_DSN" python -m storage init-prerequisites
```

This transaction installs only selections/coverage/repairs, their constraints/triggers
and scoped grants. It does not rerun bootstrap or owner RLS reconciliation.
Fresh `init-control` also includes it; existing installations should use the narrower
command above. Ingestion can update selections/coverage/repairs; canonical can read
coverage and update repairs. Worker/reader have SELECT only. Original base grants/schema
USAGE must already exist. No new credentials or database are needed.

If an existing table has extra legacy constraints, retain and inspect them; `CREATE
TABLE IF NOT EXISTS` does not replace constraints or convert old payloads. Missing
prerequisite tables stop ingest/rebuild/Gold workflows before Spark; arbitrary old
schema variants are not automatically migrated. Do not drop populated tables to retry.

## Durable expected coverage before acquisition

The example freezes a small two-slot range, then imports existing Phase 1 downloads:

```bash
python -m storage coverage-plan demo_selection_001 --start 2026-11-06T00:00:00Z --end 2026-11-06T00:30:00Z
python -m storage promote --root .local-data --selection-id demo_selection_001
python -m storage coverage-show demo_selection_001
python -m storage inspect sources
```

`coverage-plan` writes SQL only; it neither downloads files nor infers their success.
Default selection includes events/mentions/gkg and main/translingual. Limit with
`--datasets events --feeds main` when intentionally selecting less. Supply
`--discovery-report PATH` for a Phase 1 run report whose discovery completed, with
`discovery_complete=true` and `items` (acquisition/publication may still be incomplete); its source identities/status observations are
copied into the frozen contract so reconstruction does not need that file. Without
a report, deterministic expected filenames/URLs are frozen, with EXPECTED dispositions.
Synthetic nonstandard filenames need their actual discovery source identity.

Record explicit negative evidence when observed; these commands write only the ledger:

```bash
python -m storage coverage-record demo_selection_001 --dataset gkg --feed translingual --slot 20261106001500 --disposition UNAVAILABLE --reason 'HTTP 404 observed during acquisition'
python -m storage coverage-reconcile demo_selection_001
```

Replace example evidence with actual observations. `coverage-reconcile` reads existing
source manifests and rehashes archives before binding registration; it does not upload,
register, alter original source quality, or send Kafka records. If import registered
successfully but post-import ledger synchronization failed, rerun reconciliation.
An unknown/corrupt object blocks binding; a record with no verified binding is not
silently upgraded. Explicit negative observations can supersede current availability
while old bindings/history remain evidence, not present completeness.

Use actual registered IDs from inspection, preserving normal freeze/ingest ordering:

```bash
VERSION_ID='PASTE_REGISTERED_SOURCE_ID_HERE'
python -m storage freeze demo_batch_001 --versions "$VERSION_ID" --selection-id demo_selection_001
python -m storage inspect batches
python -m storage ingest demo_batch_001
```

Freeze requires exactly the selection's currently verified REGISTERED/EMPTY versions;
include every such ID after `--versions`. It pins the ledger snapshot/revision in new
batch manifests; gaps remain gaps. It does not claim interval completeness. Changing
selection/revision/code after freezing cannot rebind that batch. Old no-selection
commands remain compatible but cannot claim this new expected-coverage guarantee.

Optional [durable publication](operations.md#durable-publication):

```bash
python -m storage publish "$VERSION_ID" --epoch demo_epoch_001 --bootstrap-servers localhost:9092 --topic-prefix gdelt --selection-id demo_selection_001
python -m storage inspect publications
```

The normal producer verifies source registration and destination, sends records and
persists progress. Ledger synchronization follows that evidence; it never fabricates
barriers. If that final synchronization fails, obtain publication IDs from inspection
and use `coverage-reconcile demo_selection_001 --publications PUBLICATION_ID` (multiple
IDs permitted, at most one per source version). Missing/ambiguous evidence fails.

After disposable landing files are lost, run `coverage-show demo_selection_001` from
a new process. It needs only PostgreSQL, starts no Spark and opens no local data,
object-storage or Kafka client. It reconstructs all expected slots, current dispositions,
source/manifest bindings and historical producer barriers. It does not recreate missing
remote objects, reconstruct lost PostgreSQL without a backup, or assert current broker
retention. Do not delete real landing directories to demonstrate this; tests use temp files.

## Bounded corrections and coherent replacement

Publish new qualified Gold using the existing pinned Silver reader:

```bash
python -m storage gold --silver-head SILVER_HEAD_ID --gold-namespace gold --ends 2026-11-06T01:00:00Z --as-of 2026-11-22T00:00:00Z --selection-id demo_selection_001
python -m storage inspect-gold --gold-namespace gold --limit 0
python -m storage inspect repairs
```

Replace the head with one from `inspect heads`. `--selection-id` binds independent
coverage revisions; only verified source versions actually included in the pinned
Silver input can establish complete coverage. Missing slots and later registration
remain ineligible as of the explicit clock. No selection means SOURCE_ONLY revision
qualification, not durable expected coverage. Old manifests are LEGACY_UNBOUND;
`inspect-gold` reports qualification and pending_correction without rewriting them.

Silver completion/rebuild activation and coverage revision changes enqueue repairs
transactionally with their input changes. Reviewed source resolution also invalidates
consumers of the logical file, even when the newly selected version was not in their
old input. It retains the existing isolated Silver rebuild requirement: Gold does not
repair from stale unresolved Silver. No canonical change or rebuild activation is
performed automatically by this feature.

For a reviewed correction not already recorded by those paths:

```bash
python -m storage repair-plan gold --event-id reviewed_correction_001 --reason 'Reviewed input/coverage correction'
python -m storage inspect repairs
python -m storage repair-run repair:gold:gold --as-of 2026-11-22T00:00:00Z
python -m storage inspect-gold --gold-namespace gold --limit 0
```

`repair-plan` is SQL-only and idempotent for the same event/reason. It records pending
work for all accepted consumers of that Silver scope. New events increment revision;
different reasons under the same event are rejected. `repair-run` freezes its clock,
persists an attempt before computation and recomputes **all previously published
endpoints** in that namespace, all three widths, and their 28-day baseline/score
dependencies. This conservative finite scope is deliberately not fine-grained scheduling.
It rebuilds full dimensional payloads, including disappearing dimensions and zeros,
into a new coherent generation; old generations remain pinned/readable.

Acceptance locks input scopes briefly and checks Silver head, independent source-quality
fingerprint, coverage revision, repair revision and expected prior Gold pointer in the
existing SQL acceptance transaction. A known stale candidate is terminal
COMPLETE/REJECTED with STALE_REVISIONS, leaves the accepted head untouched and retains
PENDING repair work. CLI returns exit 2. COMPLETE on that control operation does not
mean accepted Gold. All verified writes exist before this definite rejection; normal
owner completion may therefore record STOPPED. Unknown writes/driver failures still
retain RUNNING and require the existing stopped-task/explicit owner recovery procedure.

Retry a pending/running repair using the same repair ID and frozen as-of clock. A crash
before outputs leaves an SQL attempt recoverable after reconnect. A crash after outputs
uses existing native receipt reconciliation; do not blindly clear owners or append again.
Successful acceptance and completing the current repair revision are one SQL transaction.
A retry after lost acceptance returns the same generation. Concurrent newer invalidation
cannot be cleared by an older attempt. Pending corrections are disclosed on the last
accepted reader view; no silent fallback to unaccepted/current-table mixtures occurs.

## Verification and remaining boundaries

```bash
# Offline suite; service/native tests opt in, not silently counted as passed.
python -B -m unittest discover -s tests -v
# New retained SQL schema on the EXISTING PostgreSQL service; no active m04 data writes.
RUN_PHASE2_CONTRACT_SQL=1 python -B -m unittest discover -s tests -p test_prerequisites_postgres.py -v
# Real SQL + native file-backed Iceberg; retained local warehouse, no active S3/JDBC tables.
SPARK_LOCAL_IP=127.0.0.1 RUN_PHASE2_CONTRACT_NATIVE=1 python -B -m unittest discover -s tests -p test_prerequisites_native.py -v
```

Opt-in tests require the existing schema-owner DSN, pinned JDK, cached Iceberg runtime
and existing commit bridge. They create only uniquely named retained `p2_contract_*`
test schemas/local files; do not run them with an unreviewed production connection.
No service lifecycle commands, provisioning of databases/roles, or owner release occurs.
`tests/test_coverage.py`, `test_repairs.py` and `test_prerequisite_cli.py` cover offline
reconstruction, rejection, retry and routing; doubles do not prove service semantics.
Native tests use actual Iceberg commits plus committed PostgreSQL reconnects and compare
all three corrected tables bidirectionally against a separate clean recomputation.
See the [dated evidence addendum](phase2-final-verification.md#prerequisite-implementation-addendum--2026-11-22)
for commands, results and active deployment status.

Preserve SQL selections/coverage/repairs with the original control backup; preserve
old accepted and repair-referenced snapshots/manifests. No expiry/deletion automation
is introduced. Full restore, maintenance fault qualification, real broker failure
injection and representative real historical training remain separate acceptance gaps.
Prototype append-only Bronze/C06 history is unchanged; this work does not qualify
storage-enforced immutability or implement M06 consumers.
