# Operating M04

Run commands from the repository root. This runbook covers M04 Bronze import, bounded canonical Silver ingestion, durable Kafka publication, and rebuild/recovery. For bounded Gold (M05), continue with the [M05 runbook](m05-operations.md) after Silver verification. Continuous processing (M06) remains excluded. Read [architecture](architecture.md), [data contracts](data-contracts.md), and [recovery contracts](recovery-and-consistency.md) for the underlying rules; [validation](validation.md) records actual execution evidence.

**Durable prerequisite update, 2026-11-22:** Follow [coverage and bounded repair](phase2-prerequisites.md) for the narrow additive migration, frozen expected selections, SQL-only loss reconstruction and revision-bound correction commands. Existing first-run commands remain usable, but only workflows binding `--selection-id` establish the new durable expected-coverage contract. No M06 consumer is implemented.

## Workflow and success conditions

```mermaid
flowchart TD
    A[Phase 1 download: local ZIPs and registrations] --> B[storage promote: verify and register remote Bronze]
    B --> C[storage inspect sources: select REGISTERED version IDs]
    C --> D[storage freeze: pin sources and application artifact]
    D --> E[storage inspect batches: confirm READY]
    E --> F[storage ingest: Bronze to canonical Silver]
    F --> G[Inspect operations and heads; read pinned Silver snapshots]
    C --> H[Optional storage publish: registered Bronze to Kafka]
    H --> I[storage inspect publications: inspect durable acknowledgements]
    E --> J[Optional storage rebuild: isolated candidate]
    J --> K[Compare candidate; optional activate-rebuild]
```

These are distinct operations:

- **Storage ingestion:** Phase 1 lands files locally; `promote` copies/verifies them in remote Bronze and registers them in PostgreSQL. `freeze` binds a batch; `ingest` reads Bronze and writes Silver through Spark/Iceberg. Kafka is not required for this bounded path.
- **Durable Kafka publication:** `publish` independently reads one registered Bronze source and records producer progress in PostgreSQL. It does not run Silver ingestion, and is not a Kafka consumer or proof of downstream processing.
- **Rebuild/recovery:** rebuild creates separate candidate tables; activation selects a reviewed application head. Recovery reconciles interrupted work, never fabricates success or deletes progress.

**Current Bronze guarantee:** [ADR-002](../../docs/architecture/adr/ADR-002-prototype-bronze-append-only.md) adopts application-level append-only behavior on the existing SeaweedFS. Normal writers verify/reuse matching objects and reject conflicts. Direct credential holders can still overwrite/delete outside that convention. There is no storage-enforced WORM, retention or anti-deletion guarantee. Historical C06 remains FAIL / INCOMPLETE; this does not block the approved prototype workflow.

See the [fresh Phase 2 verification](phase2-final-verification.md) for current executed checks and unresolved closure criteria. A command exiting without a traceback is only one signal. Success requires the matching SQL record, verified objects, completed operation receipts and a readable pinned Silver head. The checklist below separates those claims from unverified production/recovery guarantees.

## Before the first run

Reuse the existing project environment and services. If they have not been prepared, complete the [runtime](#runtime-and-preparation), [PostgreSQL](#postgresql-credentials-and-schema), [bucket](#bucket-setup-and-credential-diagnostics), and [bridge](#jvm-bridge-and-spark) setup sections first. Those sections contain **administrator/user-only setup mutations**, not daily workflow commands. Never rerun bootstrap, regenerate credentials, remove policies or restart services merely because an ingestion command fails.

Load your private configuration in each new terminal (these commands change the current shell only):

```bash
source .venv/bin/activate
set -a
. .local-data/m04.env
set +a
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export PATH="$JAVA_HOME/bin:$PATH"
export TZ=UTC
export M04_COMMIT_JAR="$PWD/.local-data/m04-build/spark-4.1.3-scala-2.13-iceberg-1.12.0-jdbc-42.7.8/m04-commit.jar"
python --version
java -version
javac -version
python -m storage --help
```

Use your existing JDK path if different; the exact build must match [runtime-versions.json](../runtime-versions.json). The bridge must already exist at the selected path. Version/help commands inspect local runtime/CLI only. Missing environment/bridge or mismatching runtime: stop and follow preparation; do not change frozen batch bindings. The CLI does not load `.env` automatically. Do not print environment files, credentials or Spark configuration.

Before using current ingest/rebuild/Gold paths, an administrator must have applied the reviewed [additive prerequisite migration](phase2-prerequisites.md#one-time-additive-setup), even for commands without `--selection-id`. It is not automatic runtime setup. Before writing to an existing environment, inspect `batches`, `operations`, `heads` and `owners` using the commands below. Do not use an existing unfinished operation/owner as a first-run fixture. In this baseline there is **no `storage preflight` command**; Spark starts before some batch/ownership checks. These manual checks reduce avoidable startup failures but do not certify authorization.

## What the inspection commands mean

All `inspect` commands query PostgreSQL and print an indented JSON array of concise summaries. Add `--verbose` for complete indented records or `--json` for the original full compact JSON (including schemas and histories); they do not contact Kafka, start Spark, upload manifests, repair objects or advance state. An empty array means no rows visible to that SQL identity, not verified absence of all storage objects. They use `M04_CONTROL_DSN`; use the canonical override for its RLS-protected owner row.

| Command | Inspect for / expected evidence | If missing or unexpected |
| --- | --- | --- |
| `python -m storage inspect sources` | Per-version acquisition records, `REGISTERED` state and `manifest_uri` (`manifest_ref` with `--json`); copy a source row's `id` for `--versions` or `publish` | Check Phase 1 input and promotion; do not substitute a ZIP checksum or logical `file_id` |
| `python -m storage inspect batches` | Artifact digest, source `versions`, manifest URI and `PLANNED`/`READY` state; `--json` retains nested `bound`/manifest details | PLANNED is not successful freeze; investigate upload/artifact failure |
| `python -m storage inspect operations` | Canonical ingestion/rebuild state, batch/namespace, receipts, input counts and canonical counts | Incomplete/unknown outcomes require reconciliation, not a new operation ID to bypass them |
| `python -m storage inspect heads` | Completed Silver snapshot vector for each namespace; optional `active-silver` pointer | No head means no completed accepted view for that namespace; physical files alone do not prove completion |
| `python -m storage inspect publications` | Durable Kafka publication records: cursor, attempts, counts, barriers, destination and state | **This only inspects; it does not publish anything.** Use `publish` for sends |
| `M04_CONTROL_DSN="$M04_CANONICAL_DSN" python -m storage inspect owners` | Canonical owner state/token; fresh or normally completed work has no marker or `STOPPED` | `RUNNING` requires stopped-task evidence and explicit recovery approval; absence under another role is not proof |
| `python -m storage inspect dirty` | Changes invalidating dependent analytics, including reviewed source resolutions needing rebuild | Inspect scope and complete the reviewed rebuild; do not clear rows manually |
| `python -m storage inspect selections` / `inspect coverage` | Frozen ranges and per-slot bindings/revisions; `coverage-show ID` reconstructs the ledger | Requires the additive migration; absence is not complete source coverage |
| `python -m storage inspect repairs` | PENDING/RUNNING/COMPLETE bounded Gold correction work and revision | Follow the [repair runbook](phase2-prerequisites.md#bounded-corrections-and-coherent-replacement); do not clear pending work manually |

Connection/permission errors: verify the configured DSN and setup grants without using the schema administrator as a runtime fallback.

## Minimal first-run walkthrough

### 1. Import completed Phase 1 registrations

Prerequisite: Phase 1 has completed a validated download, with both its original ZIP and `source.json`. Follow [Phase 1 operations](../../ingestion/OPERATIONS.md) if no download exists yet. With the default layout, the root is `.local-data`, containing `bronze/` and `manifests/sources/`. It is **not** the `bronze/` directory itself or an empty new directory. If Phase 1 used another root or independent directory overrides, inspect those paths first; `promote --root` alone does not accept the independent overrides.

```bash
python -m storage promote --root .local-data
python -m storage inspect sources
```

`promote` **writes remote archive/source-manifest objects and acquisition records**. It validates ZIP/member layout and checksums, verifies the remote bytes, then registers the source. Expect output records with `state=REGISTERED` and a manifest reference. Repeating matching input verifies/reuses it; conflicts fail rather than overwrite. `DOWNLOADING` in this import's transition history describes existing Phase 1 evidence, not a new HTTP transfer.

`No matching Phase 1 registrations`: check the actual download root and completed registration files; this command does not discover/download sources. `AccessDenied`: check endpoint, BRONZE credentials and effective policy; Java is not involved. If the historical deny-only containment remains installed, stop for the [approved setup procedure](#remove-historical-containment-once). For a checksum/ZIP conflict, retain evidence and investigate; never delete records/objects to force retry.

### 2. Choose registered versions and freeze an unused batch ID

Copy the `id` of a `REGISTERED` source from step 1. The placeholder below must be replaced with that actual inspected source-version ID. One source is enough for a small smoke run; select more by adding IDs after `--versions`.

```bash
VERSION_ID='PASTE_REGISTERED_SOURCE_ID_HERE'
python -m storage inspect batches
python -m storage freeze m04_walkthrough_001 --versions "$VERSION_ID"
python -m storage inspect batches
```

Use `m04_walkthrough_001` only if it is unused; otherwise choose a new name for genuinely new work. Batch names permit letters, digits, underscores and hyphens (maximum 100 characters). Keep that same name in subsequent commands. Do not recreate a failed batch simply to evade its binding.

`freeze` **writes a PLANNED SQL record, creates/verifies the exact batch manifest, then writes READY**. Inspect that batch's `state=READY`, selected `versions`, `artifact_digest` and `manifest_uri` (nested `bound.artifact_digest`/`manifest_ref` with `--json`) (`s3://<Bronze bucket>/manifests/batches/<batch>.json`). It pins source versions, parser/policy/schema versions, code revision and application artifact. The no-`--selection-id` walkthrough proves selection only, **not interval/feed completeness**. Use the [coverage-aware walkthrough](phase2-prerequisites.md#durable-expected-coverage-before-acquisition) to bind expected slots, explicit gaps and a durable ledger revision; it still does not claim missing slots are complete.

Failure after planning leaves PLANNED and preserves manifest bytes/timestamp for retry. Resolve the cause, then repeat the same freeze command with the matching artifact and versions. A changed artifact/selection is not a valid retry: use its preserved matching code for recovery or review a new batch for new work; never edit the old binding. Documentation edits do not change the artifact; implementation/dependency changes can.

### 3. Ingest the READY batch into Silver

Prerequisites: matching code/artifact, READY verified manifest, readable registered archives, prepared Spark/JDK/bridge/catalog, canonical SQL permissions and OWNER object credentials. Use the configured `M04_NAMESPACE` consistently; it determines the Silver table set and head. Record its value with your run evidence. There must be no active canonical writer or unreconciled prior operation.

```bash
M04_CONTROL_DSN="$M04_CANONICAL_DSN" python -m storage inspect owners
python -m storage inspect operations
python -m storage ingest m04_walkthrough_001
python -m storage inspect operations
python -m storage inspect heads
```

`ingest` **starts Spark, reads Bronze, creates/updates the five Iceberg tables, records operation receipts and publishes the namespace head**. Normal return is an operation with `state=COMPLETE`, counts and receipts. Match the operation's batch/namespace and ID to the namespace head's `operation_id` and `snapshot_vector`. The canonical owner normally ends STOPPED. The same frozen batch/namespace reuses its operation; a custom `--operation-id` is not a way to escape unresolved work.

**Baseline caveat:** `Bronze.load_batch` can attempt to finalize PLANNED manifests during ingestion, before artifact/owner checks. Ingestion is therefore not a read-only readiness check. Complete and inspect freeze explicitly first; do not use ingestion to diagnose upload authorization.

On failure, preserve logs, batch ID, operation/receipt and owner records. A partial table commit is not a completed multi-table head. Do not delete tables, release a marker automatically, or change bindings; see [recovery](#rebuild-and-fail-closed-recovery).

### 4. Verify readable Silver snapshots and counts

Inspection of SQL alone does not prove that files are readable. The following Python API check starts Spark and reads the **recorded head snapshots**, not each table's latest snapshot. It performs no ingestion, head update or owner release; Spark may create local scratch/cache and connect to the already initialized catalog. Keep the same `M04_NAMESPACE` as step 3.

```bash
python - <<'PY'
from storage.config import Settings
from storage.control import Control
from storage.objects import Objects
from storage.bronze.remote import Bronze
from storage.spark import session
from storage.silver import Silver

settings = Settings.environment('CANONICAL')
control = Control(settings.control_dsn)
spark = None
try:
    spark = session(settings)
    bronze = Bronze(settings, Objects(settings, role='BRONZE'), control)
    head, frames = Silver(settings, bronze, spark).read_head()
    print('Completed operation:', head['operation_id'])
    print('Pinned row counts:', {name: frame.count() for name, frame in frames.items()})
    for name in ('events', 'mentions', 'gkg'):
        print(name)
        frames[name].groupBy('status').count().show()
finally:
    if spark is not None:
        spark.stop()
    control.close()
PY
```

Compare accepted/rejected input counts in the operation with an independently parsed reference for the selected archives. `observations` retains accepted source-row provenance; `quarantine` retains rejected rows/reasons. Those tables accumulate across operations in the namespace, so their total counts need not equal this batch's counts. Canonical `events`/`mentions`/`gkg` can contain fewer rows because of deduplication; inspect `canonical_counts`, statuses and duplicate occurrences rather than asserting equality to raw input rows. Empty tables can be correct when the selected source covers another dataset or has no accepted rows. Strict consumers select `status='VALID'`; DISPUTED rows require review.

Success for this run means matching COMPLETE operation/head, readable pinned tables, and counts/provenance consistent with the independent reference. A Spark exit or nonzero row count alone is insufficient. Missing head, changed table UUID or unreadable snapshot: stop and inspect receipts/referenced files; do not fall back to latest-table reads.

## Durable publication

This optional branch publishes **one registered source version** from Bronze; it does not require a Silver batch. Prerequisites:

- The same loaded M04 environment, BRONZE credentials and ingestion SQL role; source already REGISTERED with verified remote archive/source manifest.
- Use `M04_REQUIRE_DURABLE=1` as a shell/profile safety guard: it makes Phase 1's local `publish_archive` refuse publication. M04 `storage publish` always uses its durable registered-source path regardless of this flag; it is not a backend/profile selector.
- A reachable broker with all three pre-created topics: `gdelt.events`, `gdelt.mentions`, `gdelt.gkg` (or the three equivalent suffixes for an approved alternate prefix). Metadata lookup requires all three, even for one dataset. Follow [Phase 1 Kafka setup](../../ingestion/OPERATIONS.md); publication does not create topics.
- A reviewed destination epoch, stable for retries and changed after topic recreation/restoration. Do not change it casually to avoid an error.

With `VERSION_ID` set from the inspected source in the walkthrough:

```bash
export M04_REQUIRE_DURABLE=1
python -m storage publish "$VERSION_ID" --epoch local_cluster_001 --bootstrap-servers localhost:9092 --topic-prefix gdelt --rate 100
python -m storage inspect publications
```

Use the existing broker address/prefix if different. `--rate 100` limits records per second; zero is unbounded. **`publish` sends Kafka records and writes SQL progress/owner state. `inspect publications` only reads SQL; it never sends.** Expect `state=COMPLETE`, cursor equal to accepted parsed records, `bound.counts`, output digest and per-partition exclusive offset barriers. A valid empty file completes with zero cursor/no barriers and `valid_empty=true`. A nonempty all-rejected file can also reach COMPLETE with zero accepted records/no barriers, but has nonzero rejected counts and `valid_empty=false`; do not report it as valid-empty or as successful data-quality acceptance. There is no separate DEGRADED publication state in this implementation. These are producer acknowledgements, not downstream-processing evidence or end-to-end exactly-once.

Inspect cursor, failure flags, offsets/barriers, destination and the last-attempt summary first. Use `python -m storage inspect publications --json` for full `attempts`, `last_receipts` and historical details on partial/failing attempts. Only acknowledged batches advance the contiguous cursor. A definite failure with no uncertain sends can resume using the same identity once its owner is safely stopped; unknown delivery or a crash between acknowledgement and SQL persistence must not be treated as completion. Establish old publisher shutdown, review/release its exact owner token, then choose a reviewed recovery epoch for unresolved sends. A new epoch may duplicate stable record identities. Retain the old attempt as evidence.

Repeated COMPLETE publication checks retained offset bounds before skipping sends. Changed destination metadata, topic recreation or truncated/expired progress requires review and a new epoch; topic IDs are unavailable in some client metadata, so the managed epoch is essential. Never repair by changing cursor/barriers manually. See [publication recovery contract](recovery-and-consistency.md).

Phase 1 local `publish_archive` uses local ledger/checkpoints and does not establish remote registration or SQL-authoritative progress. Historical download alone does not publish. M04 durable work must use the command above, not switch off the durable flag to make a local publisher run.

## Rebuild and fail-closed recovery

These are optional maintenance/recovery actions, not part of an ordinary successful first run. Every command here can change state; inspect before executing and retain the original evidence.

### Rebuild and activate a reviewed candidate

Use `rebuild` for repeatable reconstruction/comparison from an existing frozen batch, or after a reviewed source resolution. Prerequisites: same matching artifact/inputs as ingestion, stopped canonical owner, no unrelated unfinished operation, and a candidate namespace different from `M04_NAMESPACE`. Choose an unused candidate name; do not overwrite accepted tables as a test.

```bash
python -m storage rebuild m04_walkthrough_001 --candidate-namespace silver_rebuild_001
python -m storage inspect operations
python -m storage inspect heads
```

This **writes separate Iceberg tables and operation/head records**; it does not activate them. Expect a COMPLETE candidate operation and candidate snapshot vector. Compare pinned candidate/reference schemas, counts, source provenance and logical rows against identical inputs before cutover. The live synthetic regression in [tests/test_prototype_silver.py](../../tests/test_prototype_silver.py) performs bidirectional full-row `exceptAll` comparison; its small fixture does not prove all historical rebuilds. To reproduce an accumulated namespace, replay its intended input history into the candidate; one batch alone need not reproduce all previous namespace contents.

After comparison, read `heads` and copy the current `active-silver.operation_id` into the placeholder below. Use literal `NONE` only when that pointer is absent:

```bash
python -m storage activate-rebuild silver_rebuild_001 --expected-operation CURRENT_ACTIVE_OPERATION_ID_OR_NONE
python -m storage inspect heads
```

Activation **conditionally updates the application pointer** under canonical ownership; it checks candidate completion and source readability and rejects unresolved operations. It does **not** perform row-parity comparison or a multi-table Iceberg transaction. It also clears recorded `requires_rebuild` flags, so review all outstanding dirty work before invoking it. Expect `active-silver` to name the candidate with its operation/vector and previous head. A changed expected operation fails: inspect again, do not overwrite it. Set `M04_NAMESPACE` explicitly to the selected namespace for subsequent writes. Readers can resolve `read_head('active-silver')` once and use its pinned vector; activation does not rename tables or change environment variables. Reverting a pointer requires a separate reviewed activation, not table deletion.

### Release a stopped owner, then reconcile

Use `release-owner` only after externally proving the old driver/publisher **and all tasks have stopped** and obtaining approval. Missing local processes, a disconnected SQL session or an expired advisory lock alone is not sufficient. Inspect operations/receipts and owners before and after.

```bash
M04_CONTROL_DSN="$M04_CANONICAL_DSN" python -m storage inspect owners
python -m storage inspect operations
# Only after stopped-task confirmation and explicit approval; copy the exact current token:
python -m storage release-owner canonical OWNER_TOKEN --previous-owner-stopped
```

The command changes the matching marker to STOPPED; it does not stop tasks, erase unknown commits, repair receipts, upload manifests or make a batch READY. Wrong/stale tokens fail. For Kafka use the inspected `publication:<id>` key/token and ingestion SQL identity. After release, retry the same batch/namespace only when artifact and commit evidence permit; unresolved Kafka sends follow the epoch procedure above. Never invent a new operation ID to hide uncertainty. There is no safe generic rollback that restores RUNNING after new work starts.

### Reconcile an UNRESOLVED Silver operation

An operation becomes `UNRESOLVED` when a Silver step fails between being marked RUNNING and recording its receipt.
A retry of the same operation already adopts a commit that carries the operation's snapshot properties. Without such
evidence, it refuses ("Unknown commit lacks snapshot evidence"). `reconcile-operation` decides that case from
durable Iceberg metadata only (`storage/reconcile.py`).

**Who and when.** The canonical operator identity (`M04_CANONICAL_DSN`), after the writer is proven stopped and its
owner marker released (above). `--apply` takes the canonical owner itself, so it refuses while any writer holds it.
The ingestion, worker and reader roles can't apply it: they have no write access to `operations` or the `canonical`
owner marker.

```bash
python -m storage reconcile-operation OPERATION_ID            # report: outcome, reasons; changes nothing
python -m storage reconcile-operation OPERATION_ID --apply    # only a proven outcome; then rerun the same batch/namespace
```

| Outcome | Proof (for the UNRESOLVED step's table) | Effect of `--apply` |
|---|---|---|
| `COMMITTED` | Exactly one snapshot carries this operation and step, with the same input digest; it is on the lineage and is the current snapshot | `UNRESOLVED → FAILED` (retryable). The rerun adopts the commit after its desired-state check; it doesn't write again |
| `NOT_COMMITTED` | No snapshot anywhere carries it. The table has the same UUID and is still at its pre-operation snapshot. The metadata log reaches back to the operation's start and shows no other current snapshot since then | `UNRESOLVED → FAILED`. The rerun executes the step |
| `AMBIGUOUS` | Anything else: a tagged snapshot rolled back or followed by other commits; a different input; several tags; a table that changed without evidence; a commit later expired; truncated history; a replaced table; earlier receipts off the lineage; records without pre-operation evidence | Nothing. The operation stays `UNRESOLVED` and the reasons name the missing or contradictory evidence. Escalate; never delete data or receipts to pass the guard |

`FAILED` is still an unfinished operation: the global guard keeps refusing every other canonical write until the same
operation is rerun to `COMPLETE`. Reconciliation never marks `COMPLETE`, writes receipts or touches other operations.
Repeating it is a no-op (`NOT_UNRESOLVED`).
Don't expire snapshots or roll back tables in a namespace that has an UNRESOLVED operation: either removes the evidence
the proof needs, and the operation then stays AMBIGUOUS.

### Resolve a reviewed source-version conflict

Use `resolve-source` only after reviewing which content version should be canonical. Obtain the selected registered version from `inspect sources`, retain both variants and explain the evidence:

```bash
python -m storage resolve-source SELECTED_VERSION_ID --reason 'Reviewed source evidence and reason for selecting this version'
python -m storage inspect sources
python -m storage inspect dirty
```

**Who.** The canonical operator identity (`M04_CANONICAL_DSN`), as the CLI selects. The resolution updates existing
`sources` rows only (`Control.update`, needing UPDATE, which the canonical role has; it never inserts) and records the
rebuild requirement in `dirty`. The ingestion and worker roles are refused, which the 2026-12-12 reconciliation
qualification verified. No schema-owner privileges are needed. Before 2026-12-12 the resolution used an upsert, which
also needed INSERT on `sources`, so no runtime role could complete it.

This **records the selected version and invalidates dependent canonical work**; expect `requires_isolated_rebuild=true` in CLI output and dirty rebuild evidence. It does not delete observations, rewrite old frozen batches or complete the rebuild. If further canonical writes are blocked, perform/validate an isolated rebuild and reviewed activation. There is no automatic conflict-resolution policy.

## Acceptance checklist

Check against the selected run's evidence, not filenames or command availability. Existing results and limitations live in [validation](validation.md); do not mark unchecked items PASS by reading this runbook.

| Area | Evidence required to check it off | Scope / remaining limitation |
| --- | --- | --- |
| Bronze import | Original Phase 1 ZIP/registration; REGISTERED SQL source; verified archive and source-manifest SHA-256/length; matching retry reuses bytes; conflict fails | Offline tests plus opt-in real SQL/S3 handoff exist; append-only application convention, not backend immutability |
| Frozen batch | READY record with expected versions, artifact and verified batch manifest; interrupted freeze retry preserves identity/bytes | Without `--selection-id`, selection-only. With it, pins durable expected slots/revision but does not turn gaps into completeness |
| Expected coverage / local loss | Frozen selection and verified per-slot bindings/dispositions reconstruct from SQL after disposable landing loss | [Prerequisite evidence](phase2-final-verification.md#prerequisite-implementation-addendum--2026-11-22) includes real SQL reconnect; full database restore is separate |
| Bounded Gold correction | Durable repair revision/attempt, independent input bindings, accepted replacement and clean-recompute parity | See [bounded repair](phase2-prerequisites.md#bounded-corrections-and-coherent-replacement); no fine-grained/continuous scheduler |
| Bronze → Silver | Matching COMPLETE operation and five step receipts; namespace head points to its snapshot vector; canonical owner STOPPED | Small actual ingestion/retry/rebuild fixture recorded; not all fault/restore/distributed acceptance |
| Silver correctness/readability | Pinned reads succeed; compare schemas, counts, provenance, statuses and deduplication to an independent input reference | Spark execution/nonzero counts alone are insufficient; fixture parity is bounded evidence |
| Durable Kafka | Real broker run: COMPLETE source publication, accepted cursor/counts, destination/epoch, receipts/barriers; valid-empty and retention behavior checked | Offline regression coverage exists; current broker/recovery evidence must be supplied separately; no consumer-processing proof |
| Rebuild | Candidate COMPLETE with same input/code and logical parity evidence; reviewed activation, if needed, points at it | Activation does not calculate parity; synthetic regression is not a full historical rebuild |
| Recovery/restore | Required injected failure reconciled without false completion; stopped-owner evidence; restored objects/catalog/control references and hashes compared | Full restore, distributed faults and maintenance qualification remain incomplete; never use existing data as a destructive fixture |

Historical C06 stays FAIL / INCOMPLETE. Prototype success does not certify cloud durability, production security, full Phase 2 completion or continuous M06 functionality. M05 has its own [runbook and evidence](m05-operations.md).

## Configuration and credential reference

| Setting / identity | Actual consumer and boundary |
| --- | --- |
| `M04_S3_ENDPOINT`, `M04_S3_REGION`, `M04_BRONZE_BUCKET` | Python S3 endpoint/region and Bronze references; native FileIO receives the configured endpoint/region. Python and FileIO use path-style access in this baseline |
| `M04_WAREHOUSE`, `M04_NAMESPACE` | `s3://` curated warehouse and lowercase SQL namespace; namespace controls tables/head, not storage authorization |
| `M04_CONTROL_DSN` | Generic SQL identity for inspect/coverage-show and setup commands; initialize only with explicit schema-owner override |
| `M04_INGESTION_DSN` | Overrides generic DSN for promote/freeze/publish, coverage-plan/record/reconcile and publication owner release |
| `M04_CANONICAL_DSN` | Overrides generic DSN for ingest/rebuild/activate-rebuild/resolve-source, gold/inspect-gold, repair-plan/run and canonical owner release |
| `M04_CONTROL_ADMIN_DSN` | Explicit setup only; never selected automatically by a runtime workflow |
| `M04_CATALOG_URI`, `M04_CATALOG_USER`, `M04_CATALOG_PASSWORD` | Separate Iceberg JDBC catalog database/credential; application control code does not edit Iceberg internals |
| `M04_BRONZE_ACCESS_KEY`, `M04_BRONZE_SECRET_KEY` | Explicit normal CLI Bronze client, including manifest operations; never ADMIN fallback |
| `M04_OWNER_ACCESS_KEY`, `M04_OWNER_SECRET_KEY` | Spark archive readers and native Iceberg FileIO; propagated to managed executors |
| `M04_<ROLE>_SESSION_TOKEN` | Optional token for the selected role; explicit role clients do not fall back to ambient AWS identity |
| `M04_ADMIN_*`, `M04_WORKER_*`, `M04_READER_*` | Separate setup/restricted identities, not normal canonical-write credentials |
| `M04_SCRATCH`, `M04_SPARK_MASTER`, `M04_COMMIT_JAR`, `JAVA_HOME`, `PYSPARK_PYTHON` | Scratch, Spark execution, bridge and interpreter/JVM settings; see runtime/bridge preparation |
| `M04_REQUIRE_DURABLE` | Phase 1 local-publication guard; it does not provision storage or select S3 permissions |

The current baseline does not expose a generic cloud profile, configurable path-style switch or automatic workload-identity integration. `AWS_ACCESS_KEY`/`AWS_SECRET_KEY` are not the standard SDK variable names. Only low-level diagnostics/setup examples without explicit `role=` use the ambient SDK chain (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, optional session token). Normal CLI/Spark operations use the M04 role settings above. See [config.py](../config.py), [objects.py](../objects.py), [spark.py](../spark.py) and [env.example](../env.example). Never use ADMIN as an ingestion workaround.

## Silver table reference

Silver is Parquet-backed Iceberg with `observations`, `quarantine`, `events`, `mentions`, `gkg`, partitioned by observation day. Observations preserve accepted source-row variants; quarantine retains base64 raw rejects and reasons. Canonical facts expose typed event/document fields plus `VALID`/`DISPUTED`, with original source fields retained. Action-country codes keep the upstream code system; no ISO crosswalk is fabricated. Global source-observation resolution crosses dates/feeds; full scans prioritize a correctness reference over performance.

Bounded ingestion and future normalized Kafka inputs share `storage.normalize.normalize` and the canonical schema. No Kafka consumer/streaming checkpoint exists here. Schema changes use reviewed supported Iceberg ALTER operations; meaning/policy changes require new code/batch and a reviewed rebuild. Do not expire snapshots referenced by heads, receipts or unresolved work.

## Setup and advanced reference

The remaining sections are prerequisites, administrator procedures, diagnostics and test evidence. They are not commands to execute sequentially after each ingestion. Infrastructure commands are shown for the user to run manually; the coding agent must not execute Docker, Compose, Kubernetes or sudo.

| Procedure | Effect, prerequisite and success / failure boundary |
| --- | --- |
| Runtime/version/help and `pip check` | Inspect local installation; failures require matching prepared artifacts, not a batch rewrite |
| Dependency install, example copy, `prepare` | Setup writes local environment/dependencies/identity JSON; use only missing destinations with reviewed credentials; prepare refuses overwrite |
| Compose/image/mount/log/disk inspections | User-only infrastructure reads; image/argument/hash match is evidence of configuration, not effective authorization |
| Compose start/recreate | User-only service mutation; quiesce writers, preserve volumes/credentials and verify retained state afterward; never use volume deletion as recovery |
| PostgreSQL bootstrap/password/init/grants | Administrator-only setup mutations, in the order below; verify runtime access afterward; existing state is not a fresh bootstrap target |
| Bucket creation / historical policy removal | Administrator-only, narrowly reviewed setup mutations; inspect existing state first, preserve backup, stop on unexpected policy; never an implicit upload fallback |
| Default S3 diagnostic / `--probe` / `--create-test` | Local inspection / live reads / disposable test-bucket creation respectively; no diagnosis-only PUT to Bronze |
| Bridge build | Local compilation/artifact writes, no download; exact JAR/checksum/JDK prerequisites; inspect build evidence or stop on mismatch |
| Offline tests / opt-in tests / acceptance harness | Offline fixtures by default; explicit flags/cases may write remote objects, SQL, Kafka or Iceberg. Review each boundary before opting in; skipped tests are not PASS |
| Restart/restore | Separate operator exercise with quiescence/backups and disposable restore targets; never claim object-data recovery from a metadata-only restore |

## Prototype Bronze append-only

The owner approved [ADR-002](../../docs/architecture/adr/ADR-002-prototype-bronze-append-only.md) on 2026-11-21. Keep existing SeaweedFS, databases, buckets and identities. Bronze preserves original ZIPs and frozen manifest identities through an **application append-only convention**. It does not enforce WORM, retention, versioning or protection against direct credential-holder deletion/overwrite. Older dated instructions below requiring strict C06/server-policy qualification are historical and superseded for this prototype; historical test failures remain unchanged.

Normal source/batch writers retain existing PostgreSQL locks. `Objects.create` GET-verifies an existing key: matching bytes return without PUT, conflicts fail, and authorization/timeouts are not absence. An absent key uses supported `If-None-Match: *` and full GET/SHA-256/length verification. This header does not make credentials immutable. No ADMIN upload fallback occurs. New content has a new content-addressed key; retries reuse keys. Preserve old batch/artifact bindings.

### Remove historical containment once

The previous deny-only `storage/bronze-policy.json` blocks all Bronze uploads. Keep it as historical reference; **do not install it for the prototype**. Under the approved decision, remove only an exact match using the existing ADMIN. Stop if another policy is present. This changes policy, not identities or objects; no replacement retention/anti-deletion policy is installed.

```bash
python - <<'PY'
import json
from datetime import datetime, timezone
from pathlib import Path
from botocore.exceptions import ClientError
from storage.config import Settings
from storage.objects import Objects
settings = Settings.environment()
client = Objects(settings, role='ADMIN').client
try:
    current = client.get_bucket_policy(Bucket=settings.bronze_bucket)['Policy']
except ClientError as error:
    if error.response['Error']['Code'] != 'NoSuchBucketPolicy':
        raise
    print('No bucket policy: no change required')
else:
    if json.loads(current) != json.loads(Path('storage/bronze-policy.json').read_text()):
        raise SystemExit('Unexpected policy: stop for review')
    directory = Path('.local-data/m04b-prototype')
    directory.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    backup = directory / ('historical-policy-' + stamp + '.json')
    with backup.open('x') as output:
        output.write(current)
    client.delete_bucket_policy(Bucket=settings.bronze_bucket)
    print('Historical containment removed; backup:', backup)
PY
```

Existing identity grants remain in effect. Direct clients can mutate Bronze outside the convention. Reinstalling the backup would suspend uploads again, not roll back any objects/registrations.

### Practical acceptance

```bash
# Offline: no services, credentials or Spark.
python -B -m unittest discover -s tests -p test_bronze_append_only.py -v
# Explicit live fixture: existing SQL/S3, new synthetic source/batch only.
M04_TEST_BRONZE_HANDOFF=1 python -B -m unittest discover -s tests -p test_bronze_append_only.py -v
```

The live fixture uses BRONZE for three new PUTs (archive/source manifest/batch manifest). Matching retries and conflicts perform no additional PUT. OWNER reads/normalizes one row through the downstream archive reader. Evidence is retained at `.local-data/m04b-prototype/handoff-*.json`; synthetic objects/records are retained. No existing data or owner marker is a fault fixture. This does not start Spark or qualify Iceberg/catalog execution. Historical C06 refuses destructive denial probes and is not relabelled PASS.

## Runtime and preparation

[config.py](../config.py) loads the profile and constructs session checks/Maven coordinates. [requirements.txt](../requirements.txt) owns Python dependency pins (including PySpark and Py4J), reusing the root Kafka pin. [runtime-versions.json](../runtime-versions.json) owns Python/JDK/Scala/Iceberg/JDBC/service pins; Spark is derived from the PySpark package pin. Service compatibility remains subject to C01–C09; a successful local worker test does not certify the storage stack.

### Python 3.14 runtime migration (2026-11-13)

| Component | Selected version | Compatibility boundary |
| --- | --- | --- |
| Python | 3.14.4 | Host driver and Python workers use this profile; reuse the existing project `.venv` |
| Spark Classic / PySpark | 4.1.3 | Spark 4.1 explicitly adds Python 3.14 support; this replaces the untested 3.5.7 profile |
| Scala | 2.13.17, binary suffix `2.13` | Bundled with Spark; do not install Scala separately or load `_2.12` artifacts |
| Iceberg | 1.12.0 | `iceberg-spark-runtime-4.1_2.13` and `iceberg-aws-bundle` must share this version |
| Py4J | 0.10.9.9 | Within Spark 4.1.3's declared `>=0.10.9.7,<0.10.9.10` range |
| JDK | 17.0.21.0.3+1-1-26.04.1-Ubuntu | Existing installed build, verified by native regression; other builds still fail the exact JVM guard |
| PostgreSQL / JDBC | 16.10 / 42.7.8 | Server protocol and Java driver, independent of Python ABI; actual catalog acceptance still required |
| Psycopg binary | 3.2.13 | Python 3.14 support was added in 3.2.10; retain the existing pin and validate its installed wheel |
| S3 client | boto3/botocore 1.40.61 | Existing pins retained; dependency installation/imports and actual S3 authorization are distinct tests |
| Kafka client / broker | confluent-kafka 2.16.1 / Apache Kafka 3.9.1 | Phase 1 pins retained; no Spark Kafka connector is added in M04 (M06 is future work) |
| SeaweedFS | 4.53 | Selected local S3-compatible backend; no Python ABI dependency |

Sources: [Spark 4.1 Python 3.14 support](https://spark.apache.org/releases/spark-release-4.1.0.html), [Spark runtime requirements](https://spark.apache.org/docs/4.1.0/index.html), [Spark 4.1.3 Scala pin](https://github.com/apache/spark/blob/v4.1.3/pom.xml), [PySpark packaging constraints](https://github.com/apache/spark/blob/v4.1.3/python/packaging/classic/setup.py), [Iceberg engine compatibility](https://iceberg.apache.org/multi-engine-support/), and [Psycopg release notes](https://www.psycopg.org/psycopg3/docs/news.html).

This is a coordinated runtime migration, not just removal of the old Python guard. The session still checks Python, Spark, Scala and Java versions. Its default driver/worker interpreter is the executable running the CLI. For future distributed jobs set `PYSPARK_PYTHON` to the matching interpreter available on every executor and distribute the project and dependencies there; a host-local venv path is not a deployment strategy. Optional pandas/Arrow/NumPy/Spark Connect dependencies are unused by M04 and are not installed.

[storage/compose.yaml](../compose.yaml) contains only PostgreSQL and SeaweedFS. Neither it nor the root Kafka profile embeds Python/Spark, so the existing image pins remain unchanged. No Python or Spark container is necessary for the local host-driven profile. Keep infrastructure commands manual. See [validation](validation.md#python-314-migration-verification) for actual checks and remaining limits.

### Reuse the existing project environment

Only `.venv` exists on the audited machine. It already uses Python 3.14.4 and contains confluent-kafka 2.16.1 plus pip; no storage dependency conflict requires a second environment. The former `.local-data/m04-venv` instructions are superseded. Do not create or recreate an environment for M04.

From the repository root:

```bash
source .venv/bin/activate
python --version
python -m storage --help
```

The audit found PATH Java/javac 17 but `JAVA_HOME` selecting Java 8. Before a Spark job or bridge build, select the **existing** JDK in that shell:

```bash
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export PATH="$JAVA_HOME/bin:$PATH"
java -version
javac -version
```

This does not change system configuration. `check_java_home` rejects an incompatible launcher selection; actual Spark/JVM versions are still checked after startup. Non-Spark CLI/control operations do not need Java or PySpark. The Spark driver and workers default to the CLI's interpreter; separate remote interpreter paths are supported through `PYSPARK_PYTHON` but must provide the same Python version and dependencies. Java is a separate runtime.

**Historical audit finding (2026-11-13):** boto3/botocore and psycopg were missing then. They and PySpark were already available for the 2026-11-16 tests; reuse the prepared environment instead of reinstalling. The full dependency list includes the large PySpark package. This fix did not install or download anything. A PySpark installation already supplies Spark and Scala JARs, so no second Spark distribution/JVM download is required. An existing matching external Spark may be reused if its version/classpath passes the same guards.

```bash
# User-only future preparation, not executed by this audit:
python -m pip install -r storage/requirements.txt
cp -n storage/env.example .local-data/m04.env
chmod 600 .local-data/m04.env
```

Copy the example only if the destination does not already exist; retain existing user configuration.

Replace every placeholder in `.local-data/m04.env`, choosing distinct keys/passwords. Then load it in your shell:

```bash
set -a
. .local-data/m04.env
set +a
python -m storage.prepare
```

`prepare` writes `.local-data/m04-s3.json` with mode 0600 and refuses to overwrite it. It contacts no services. Its five identities isolate admin, Bronze, owner, staging worker and reader object scopes. Bucket names in that initial profile are fixed; if changing names, update scopes/policy consistently. Never commit generated secret files. SeaweedFS advanced policy enforcement remains subject to C06; basic action scopes alone do not establish Bronze immutability.

The user may start the two-service local candidate profile:

```bash
docker compose -f storage/compose.yaml up -d
docker compose -f storage/compose.yaml images
docker image inspect chrislusf/seaweedfs:4.53 postgres:16.10-bookworm --format '{{json .RepoDigests}}'
```

Record resolved digests, pull source and license notices in the validation evidence before treating an image as reproducible. No floating `latest` tags are used. Only loopback endpoints are exposed. SeaweedFS uses ordinary S3; its Iceberg/Lance catalog listeners are disabled. Volume-size/count and memory settings are initial fixture limits, not capacity findings. Persist the entire SeaweedFS data directory, not just blob chunks.

## PostgreSQL credentials and schema

On a fresh disposable database, the user runs bootstrap as administrator:

```bash
docker compose -f storage/compose.yaml exec -T postgres psql -U postgres -v ON_ERROR_STOP=1 < storage/sql/bootstrap.sql
docker compose -f storage/compose.yaml exec postgres psql -U postgres
```

In the interactive session use `\password` for each of `m04_control`, `m04_catalog`, `m04_ingestion`, `m04_canonical`, `m04_worker`, and `m04_readonly`. Match the local environment file; do not put passwords into versioned SQL or command arguments. Bootstrap deliberately fails on existing roles/databases rather than resetting user state.

Then initialize application tables using the control role and grant read-only worker access:

```bash
M04_CONTROL_DSN="$M04_CONTROL_ADMIN_DSN" python -m storage init-control
docker compose -f storage/compose.yaml exec -T postgres psql -U postgres -v ON_ERROR_STOP=1 < storage/sql/grants.sql
```

Catalog and control are separate databases and credentials. Iceberg creates/manages catalog internals via supported APIs; application code never updates them directly. `m04_control` is the application schema administrator, not a runtime workflow identity. Ingestion writes sources/publications/batches; the canonical role writes operations/heads/dirty and reviewed source resolutions. Row-level policies restrict their owner markers to their own scopes. `m04_catalog` owns catalog tables. Worker/reader roles have SELECT, not canonical mutation privileges. The owner-access grants and three named RLS policies are reconciled transactionally by `init-control` through `sql/owner-access.sql`. Re-running `init-control` includes schema changes and reconciles owner grants/RLS without clearing owner payloads; review its expanded scope before use. `grants.sql` no longer recreates policies, so its grants can also be reapplied; do not rerun the fresh-cluster role/database bootstrap against an existing installation.

### Canonical owner RLS correction (2026-11-16)

Historical failures used the ingestion SQL role for canonical ownership. The current CLI selects `M04_CANONICAL_DSN` for canonical workflows; it does not select the schema administrator automatically. `owner-access.sql` reconciles the named owner RLS policies and grants inside `init-control`'s transaction. It does not release owners or clear their payloads. See the [preserved investigation and results](validation.md#canonical-owner-authorization-correction-2026-11-16); historical owner observations are not current-state evidence.

For an existing installation, reapply `init-control` only as a reviewed schema-owner operation, not as routine ingestion recovery. It now executes `control.sql`, `phase2-prerequisites.sql` and `owner-access.sql` transactionally; original general grants remain a separate administrator action. Existing installations needing only the new coverage/repair tables should use `M04_CONTROL_DSN="$M04_CONTROL_ADMIN_DSN" python -m storage init-prerequisites` after reviewing the [narrow migration](phase2-prerequisites.md#one-time-additive-setup). Do not rerun `bootstrap.sql` against existing roles/databases. Neither migration changes frozen batch bindings.

The opt-in authorization regression is described in the [test reference](#validation-commands-and-limitations). It uses rollback-only writes and skips a populated canonical owner fixture rather than changing it.


## Bucket setup and credential diagnostics

`M04_ADMIN_*` defines the generated server identity. Normal CLI clients explicitly select their M04 role credentials (see [configuration](#configuration-and-credential-reference)). Low-level `Objects(settings)` without `role=`, including the setup/diagnostic examples here, uses the standard SDK credential chain. Only for those examples, select standard AWS credentials in a setup subshell; an ambient BRONZE/WORKER pair can otherwise cause setup `AccessDenied`.

Load the existing local environment file without printing it, then run the diagnostics below before retrying bucket setup. Use a fresh Python process after selecting credentials (existing boto3 clients/sessions can retain earlier credentials). Never run `env`, `set`, `cat` on secret files, or SDK debug logging for shared diagnostics.

```bash
source .venv/bin/activate
set -a
. .local-data/m04.env
set +a
python -m storage.diagnose_s3
# ADMIN is scoped to this setup subshell; normal ingestion credentials remain unchanged.
(
  export AWS_ACCESS_KEY_ID="$M04_ADMIN_ACCESS_KEY"
  export AWS_SECRET_ACCESS_KEY="$M04_ADMIN_SECRET_KEY"
  unset AWS_SESSION_TOKEN AWS_SECURITY_TOKEN
  python -m storage.diagnose_s3 --probe
  # Only after endpoint/config/credential checks are satisfactory:
  python -m storage.diagnose_s3 --probe --create-test
)
```

The default diagnostic is local-only; `--probe` lists buckets and HEADs one visible bucket. `--create-test` additionally attempts only `gdelt-test`, once per invocation, and refuses unless the actual client signer matches the file's static ADMIN credentials with no session token. Existing `gdelt-test` is checked rather than recreated. It never creates/deletes Bronze or applies policies. A match proves client selection, not server loading or authorization. Expected results are `resolved_credentials_match_admin=true`, `list_buckets.ok=true`, and `create_bucket.ok=true` (or an explicit existing-bucket skip). For the supplied local profile, the default endpoint is `http://127.0.0.1:8333`; verify it matches the intended `M04_S3_ENDPOINT`. The diagnostic does not require that specific port. Signature should be `s3v4` and addressing style `path`.

For a fresh installation only, create `gdelt-bronze`, `gdelt-curated`, and `gdelt-staging` using ADMIN in a separate setup-only subshell. Do not apply the historical containment policy. Inspect existing buckets first: the example below assumes these three do not already exist; omit existing buckets. `gdelt-test` was handled by the disposable probe. Existing installations use the prototype procedure above without creating resources:

```bash
(
  export AWS_ACCESS_KEY_ID="$M04_ADMIN_ACCESS_KEY"
  export AWS_SECRET_ACCESS_KEY="$M04_ADMIN_SECRET_KEY"
  unset AWS_SESSION_TOKEN AWS_SECURITY_TOKEN
  python - <<'PY'
from storage.config import Settings
from storage.objects import Objects
import json
client = Objects(Settings.environment()).client
for bucket in ('gdelt-bronze', 'gdelt-curated', 'gdelt-staging'):
    client.create_bucket(Bucket=bucket)
PY
)
```

[bronze-policy.json](../bronze-policy.json) is retained as the historical fail-closed policy. If still installed it blocks all BRONZE PUTs; follow the approved prototype removal procedure above. Normal application uploads use BRONZE, never an ADMIN fallback. Do not delete/corrupt existing objects as permission probes.

### Bronze immutability containment (2026-11-16)

Historical evidence, not a current installation procedure: the original policy selected an unmatched principal; the proven principal was `arn:aws:iam::000000000000:user/bronze`. SeaweedFS 4.53 did not expose `If-None-Match` to the tested policy condition. The subsequent deny-only containment blocked all BRONZE PUTs. Strict C06 remains **FAIL / INCOMPLETE**, not a prototype acceptance gate. Keep [the investigation](validation.md#bronze-policy-enforcement-investigation-2026-11-16) and [policy file](../bronze-policy.json) as historical evidence; do not install that policy for current prototype operation. See [the narrowly scoped approved removal procedure](#remove-historical-containment-once) if it remains installed. Do not use real Bronze data for denial probes.

### Canonical Iceberg S3 credentials (2026-11-16)

Current FileIO requires `M04_OWNER_ACCESS_KEY`/`M04_OWNER_SECRET_KEY` and passes them to Iceberg `s3.access-key-id`/`s3.secret-access-key`; the optional OWNER session token follows the same identity. Managed Python archive executors also receive OWNER. Missing OWNER keys fail before Spark starts. Never print Spark configuration or use ADMIN for canonical ingestion. Redaction helps diagnostics; it is not a secret-isolation boundary inside one trusted Spark job.

Previously FileIO used the independent Java default credential chain; ambient BRONZE credentials could fail at curated metadata PUT. The corrected routing and historical scoped tests are recorded in [validation](validation.md). Normal CLI Bronze operations now explicitly select BRONZE, so old examples exporting AWS credentials around `freeze`/`ingest` are unnecessary. A historical RUNNING marker or batch name is not permission to release/reuse it; follow [recovery](#rebuild-and-fail-closed-recovery).

### Diagnosing CreateBucket AccessDenied

**Observed 2026-11-15:** the host identity JSON has one ADMIN with `Admin` plus read/write/list/tagging actions, mode 0600, and credentials matching the existing `.local-data/m04.env`. That environment file does not assign standard AWS credentials. The agent process also has no AWS credentials selected; this is not evidence of the user's failing shell/session. No authenticated S3 probe was executed by the agent. Credential selection is the leading hypothesis, not a confirmed service fix. No configuration regeneration is currently justified.

The Compose source mounts `../.local-data/m04-s3.json` at `/etc/seaweedfs/s3.json:ro`, passes `-s3.config=/etc/seaweedfs/s3.json`, and maps loopback 8333. SeaweedFS 4.53 declares this flag, defaults S3 HTTP to 8333, and documents the same `identities/credentials/actions` JSON including the bare `Admin` action. See pinned [server flags](https://github.com/seaweedfs/seaweedfs/blob/4.53/weed/command/server.go), [identity example](https://github.com/seaweedfs/seaweedfs/blob/4.53/weed/command/s3.go) and [authentication/config loading](https://github.com/seaweedfs/seaweedfs/blob/4.53/weed/s3api/auth_credentials.go). This establishes source compatibility, not the running image's loaded state. Ring updates establish neither authentication nor authorization.

Run these infrastructure inspections **manually**; they deliberately exclude environment dumps and identity-file contents:

```bash
docker compose -f storage/compose.yaml port seaweedfs 8333
docker inspect --format '{{.Config.Image}}' "$(docker compose -f storage/compose.yaml ps -q seaweedfs)"
docker inspect --format '{{json .Config.Cmd}}' "$(docker compose -f storage/compose.yaml ps -q seaweedfs)" | python -c 'import json,sys; a=json.load(sys.stdin); print({"server_command": "server" in a, "s3_enabled": "-s3" in a, "expected_s3_config_argument": "-s3.config=/etc/seaweedfs/s3.json" in a})'
docker inspect --format '{{range .Mounts}}{{println .Source "->" .Destination "RW=" .RW}}{{end}}' "$(docker compose -f storage/compose.yaml ps -q seaweedfs)"
sha256sum .local-data/m04-s3.json
docker compose -f storage/compose.yaml exec -T seaweedfs sha256sum /etc/seaweedfs/s3.json
docker compose -f storage/compose.yaml logs --no-color --tail=500 seaweedfs | python -m storage.diagnose_s3 --scan-logs
```

Check the expected image/argument, resolved host file, target path, `RW=false`, endpoint mapping, and equal host/container file hashes. Hash equality confirms mounted bytes, **not** that IAM loaded them. The log scanner prints marker counts only, never raw lines that might contain credentials. It looks for static-config loading/failure, authentication enabled/disabled, empty identity configuration, access denial and signature/key errors. Zero counts are inconclusive: startup may be outside the retained tail and some success messages require higher verbosity. Do not publish raw logs or signed requests. A startup load failure/empty-identity warning is a configuration problem; missing success markers alone is not proof of one. If arguments/mounts differ, reconcile the user-managed container with the Compose source before further probes.

| Evidence | Interpretation / next check |
| --- | --- |
| Active signer differs from generated ADMIN | Runtime credential selection; re-export ADMIN in a setup subshell and start fresh Python |
| ADMIN environment differs from file | Stale generated file or changed environment; choose the intended credential set before regeneration |
| `InvalidAccessKeyId`, `SignatureDoesNotMatch`, invalid/expired token or clock-skew code | Authentication/signing issue; inspect loaded key set, secret match, session-token presence, clock and endpoint/proxy |
| `AccessDenied` alone | Ambiguous: authorization, unknown credentials or server-side policy/configuration; it does not prove the request authenticated as ADMIN |
| Verified ADMIN pair and endpoint, but denied after correct mount/startup evidence | Inspect effective server identity/policy state and actual image version; preserve the recorded failure; do not broaden permissions as a diagnostic |
| Endpoint/port or mounted bytes differ | Wrong endpoint/container or mount; fix that runtime configuration before changing identities |
| `NotImplemented` or startup flag/config parsing errors | Candidate compatibility issue; retain evidence and review the specific unsupported operation |

`bronze-policy.json` cannot explain the reported first `CreateBucket` failure because policy application was never reached. Keep the historical file and role separation; do not install containment for the prototype. Successful ADMIN bucket creation is not C06: Bronze overwrite/delete denials, worker denials, scoped positive access and owner-managed executor evidence still need validation.

If a credential change is intentional and a mismatch is demonstrated, `prepare` will not update the generated file automatically. After stopping application writers, use this **manual** backup/regeneration procedure; never do it merely to try random credentials:

```bash
# Load the intended complete M04_* credential set first; do not print it.
backup=".local-data/m04-s3.json.backup.$(date -u +%Y%m%dT%H%M%SZ)"
(umask 077; cp -p --no-clobber .local-data/m04-s3.json "$backup")
# Proceed only after confirming the backup exists and retains mode 0600.
# Retain the old bytes; moving is necessary because prepare uses exclusive creation.
mv --no-clobber .local-data/m04-s3.json "${backup}.previous"
python -m storage.prepare
python -m storage.diagnose_s3
# Rebind the file and reload startup configuration; volumes/data are retained.
docker compose -f storage/compose.yaml up -d --force-recreate seaweedfs
```

Keep the secret backups private and ignored. File replacement may leave a running bind mount pointing at the old inode, so verify hashes again after recreation. Then repeat only the disposable probe. No such backup, regeneration or service command was executed by the agent.

### Diagnosing promotion PutObject InternalError

An `InternalError` at `Objects.create -> put_object` is an unresolved upload outcome, not durable registration. The server may or may not have stored bytes before returning the error. M04 must still verify the exact object bytes and manifest before registration. A previous verified object is conditionally reused on retry; never remove `IfNoneMatch='*'`, overwrite Bronze, delete its objects/state, or bypass the Bronze identity with ADMIN to get past this failure. Java/Spark are not involved in this promotion path.

Do not keep rerunning `promote` while the backend is unhealthy. Inspect the existing failure window manually, without changing services:

```bash
source .venv/bin/activate
docker compose -f storage/compose.yaml logs --no-color --since=15m seaweedfs | python -m storage.diagnose_s3 --scan-logs
docker compose -f storage/compose.yaml exec -T seaweedfs df -h /data
docker inspect --format '{{.State.Status}} OOMKilled={{.State.OOMKilled}} RestartCount={{.RestartCount}}' "$(docker compose -f storage/compose.yaml ps -q seaweedfs)"
```

Widen the log time range if the failed upload is older; no upload retry is needed to scan retained logs. The scanner emits marker counts, never raw log lines or credentials. Share those counts and the storage/container-state output. A generic 500 alone cannot establish the exact failure. Zero marker counts are also inconclusive.

| Marker / observation | Next investigation |
| --- | --- |
| `assign volume`, `failed to find writable volumes`, `no free volumes left` | Master/volume topology, occupied volume slots, collection placement and writable capacity |
| `no space left on device` | Actual `/data` filesystem capacity; host repository free space is not a measurement of the Docker volume |
| `permission denied` | Object-store data/metadata filesystem access; distinguish this from S3 `AccessDenied` |
| `connection refused`, `deadline exceeded` | S3-to-filer/master/volume reachability or resource pressure |
| `checksum`, signature or body errors | Investigate the exact request and supported SDK/server behavior without publishing signed headers |
| OOM/restarts | Check resource limits and failure times before altering capacity or retrying |

**User-supplied evidence (2026-11-15):** topology reported `volume:2/2`, `free:0`, two small non-read-only volumes in the default collection, 28.9 GB free on `/data`, no container restart/OOM kill, and retained logs counted `failed to find writable volumes`, `no writable volumes`, `no free volumes left`, `assign volume` and `chunked upload failed`. Together these establish an allocation failure with exhausted slots, not an S3 permission diagnosis. The earlier short log window omitted those messages. Blank collection names and two occupied slots alone would not have established the cause.

The candidate profile now raises `-volume.max` from **2 to 32**, retaining `-master.volumeSizeLimitMB=64`. This is initial local-fixture headroom, not a measured long-term capacity target. SeaweedFS can grow volumes in batches (the pinned default for one-copy growth is seven); a two-slot cap is too restrictive. Thirty-two slots allow room for multiple allocation groups without changing authentication, collection routing or the 64 MB per-volume threshold. Multiplying those settings gives a nominal scale around 2 GiB, **not** a reservation or hard disk/RAM quota: metadata, overshoot, staging and other storage also consume resources. Monitor actual `/data` usage, volume occupancy and memory as fixtures grow. See the [pinned growth strategy](https://github.com/seaweedfs/seaweedfs/blob/4.53/weed/topology/volume_growth.go).

Stop/finish application writers before recreating this service. Apply the changed argument manually; an ordinary container restart does not apply edited Compose arguments:

```bash
# Load existing settings without printing them; do not overwrite the identity file.
set -a
. .local-data/m04.env
set +a
docker compose -f storage/compose.yaml up -d --no-deps --force-recreate seaweedfs
# After the service is ready, inspect actual master/volume topology:
printf 'volume.list\n' | docker compose -f storage/compose.yaml exec -T seaweedfs weed shell -master=localhost:9333 -filer=localhost:8888
```

The maximum should now report **32** with available allocation capacity; it need not allocate 32 volumes immediately. Existing volume IDs/data must remain present. This preserves the named data volume and PostgreSQL service. Never run `down -v`, delete volumes/collections, regenerate credentials or remove control progress to repair this incident. The agent did not execute these service operations. Post-change object writes/registration still require user verification. See [pinned server flag definitions](https://github.com/seaweedfs/seaweedfs/blob/4.53/weed/command/server.go) and [S3 upload/volume assignment path](https://github.com/seaweedfs/seaweedfs/blob/4.53/weed/s3api/s3api_object_handlers_put.go).

An offline `before-send` interception using the installed boto3/botocore 1.40.61, the project's client settings, an HTTP endpoint and a small file-like fixture observed `x-amz-sdk-checksum-algorithm: CRC32`, a Content-Length and no `aws-chunked` Content-Encoding/transfer trailer. No network request was sent. This does not reproduce the user's payload/environment, prove endpoint compatibility, or justify changing checksum settings solely from this traceback. Preserve remote SHA-256 verification and conditional creation.

After the confirmed backend issue is corrected manually, retry only the affected source with `python -m storage promote --root .local-data --version FILE_VERSION_ID`. Select the inspected source-version ID from `python -m storage inspect sources`; do not guess it or rewrite progress. Successful recovery must reach `REGISTERED` with verified remote hashes. B01/C02/C06 remain unproven by log scans or offline tests.

## JVM bridge and Spark

Before building the bridge or starting Spark 4.1.3, select the existing **JDK 17** in the same terminal. The system default can remain Java 8. Run this after activating the project environment/loading local settings:

```bash
source .venv/bin/activate
# Use the root of your existing JDK 17 installation, not its bin directory.
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export PATH="$JAVA_HOME/bin:$PATH"
hash -r
command -v java javac jar
java -version
javac -version
jar --version
python -c 'from storage.config import check_java_home; check_java_home()'
```

If your downloaded JDK is elsewhere, replace only the `JAVA_HOME` path. All three tools must resolve to that JDK and report version 17; a JRE alone cannot compile the bridge. The detailed runtime pin in `runtime-versions.json` still applies: Spark's post-startup guard checks the exact Java runtime, not only its major version.

These exports affect this shell and its child processes only; they do not change system Java, alternatives or shell startup files. Repeat them in each new terminal used for bridge/Spark work. The builder uses `JAVA_HOME/bin/javac` and `JAVA_HOME/bin/jar`; Spark's launcher also uses `JAVA_HOME`, so updating PATH alone is insufficient when it still points at Java 8. Restart an already-running Spark driver or notebook kernel after switching JDKs; exports cannot replace its running JVM.

The supported Iceberg `CommitMetadata` wrapper must be on Spark's classpath. `python -m storage.build` is now **compile-only**: it never downloads JARs, Spark or Java. This intentional setup change prevents implicit downloads; storage CLI commands/options are unchanged. Reuse a matching local `iceberg-spark-runtime-4.1_2.13-1.12.0.jar` (for example from an already populated Spark dependency cache), then supply its publisher checksum:

```bash
python -m storage.build --help
# Substitute an existing file and its independently obtained publisher digest:
python -m storage.build --iceberg-jar .local-data/dependencies/iceberg-spark-runtime-4.1_2.13-1.12.0.jar --sha256 3123c3798af642dd537230923548e013ef41cc28b6626e5225808cf5670a0f82
export M04_COMMIT_JAR="$PWD/.local-data/m04-build/spark-4.1.3-scala-2.13-iceberg-1.12.0-jdbc-42.7.8/m04-commit.jar"
```

Without arguments the builder searches its versioned build directory and installed PySpark JAR directory for that exact filename. An adjacent `<jar>.sha256` can supply the publisher checksum instead of `--sha256`. Missing artifacts/checksums fail explicitly; acquisition remains a separate manual prerequisite. The official artifact location follows `org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0` in [Maven Central](https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/1.12.0/). A matching checksum verifies bytes against the supplied reference; retain how that reference was obtained.

Only the Iceberg runtime is needed to compile the bridge against installed Spark. The AWS bundle and PostgreSQL JDBC driver are execution dependencies, not bridge compilation dependencies. Build output and local source-JAR/bridge SHA-256 evidence go into `.local-data/m04-build/<profile>/artifacts.json`. The Java helper only wraps actual SQL execution with Iceberg's metadata API. Rebuild it when runtime pins change.

Execution may resolve Maven packages if the existing cache is incomplete; see [runtime preparation](#runtime-and-preparation). Bridge compilation alone does not verify Iceberg/catalog operations.


## Prototype Silver continuation

M04b practical acceptance now leads directly to the existing M04c path. The native MERGE/snapshot regression and an actual SQL/S3/Spark ingestion/retry/rebuild fixture passed; see [current evidence](validation.md#prototype-m04c-native-smoke-and-rebuild--2026-11-21). The installed JDK was not upgraded: its tested build is now the exact pin. Use the existing bridge:

```bash
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export PATH="$JAVA_HOME/bin:$PATH"
export M04_COMMIT_JAR="$PWD/.local-data/m04-build/spark-4.1.3-scala-2.13-iceberg-1.12.0-jdbc-42.7.8/m04-commit.jar"
```

The session disables `spark.sql.optimizer.runtime.rowLevelOperationGroupFilter.enabled`, an optimization that caused the reproduced Spark 4.1 MERGE planning failure. It does not change canonical identity or conflict logic. Both snapshot read paths use `versionAsOf`. The isolated regression uses only temporary local files and existing JARs:

```bash
SPARK_LOCAL_IP=127.0.0.1 RUN_PHASE2_NATIVE_MERGE=1 python -B -m unittest discover -s tests -p test_storage_native_merge.py -v
```

For a new independently named smoke/rebuild fixture, this command creates a new batch, two namespaces and corresponding receipts in existing services. It requires a STOPPED canonical owner and the explicitly selected synthetic source, retains its evidence, and performs no cutover/cleanup:

```bash
M04_TEST_PROTOTYPE_SILVER=1 M04_TEST_SOURCE_VERSION=4cd3dfd916ff611005f2fcd323d7d8d02a66ef4e419b69117340c4347eff660d python -B -m unittest discover -s tests -p test_prototype_silver.py -v
```

Never release a RUNNING owner automatically. Inspect it and use the existing stopped-owner procedure only with explicit approval. Practical smoke success is not full restore/retention qualification. M05 bounded analytics now has a separate [operations guide](m05-operations.md); M06 stays out of scope.

## Validation commands and limitations

Offline tests and compilation:

```bash
python3 -m unittest discover -s tests -p test_storage.py -v
python3 -m unittest discover -s tests -v
python3 -m compileall -q ingestion storage tests
```

Dependency and local worker checks (no PostgreSQL, S3 or Kafka required):

```bash
python -m pip check
python -m unittest discover -s tests -v
SPARK_LOCAL_IP=127.0.0.1 RUN_M04_SPARK_SMOKE=1 python -m unittest discover -s tests -p test_storage_runtime.py -v
```

Test invocation boundaries: `unittest` prints passed/failed/skipped cases; a skip is not execution evidence. `compileall` writes local bytecode only and checks syntax, not services. Opt-in fixtures below create and retain disposable objects/SQL/Iceberg evidence; use only authorized targets, record the new IDs, and inspect failures without manual state repair.

Additional opt-in authorization tests (not required in the normal first-run sequence):

- `M04_TEST_POSTGRES_RLS=1 python -m unittest discover -s tests -p test_storage_control_authorization.py -v` requires the canonical/ingestion/worker/schema-owner DSNs and `M04_TEST_POSTGRES_ADMIN_DSN` for test-only role checks. It uses rollback-only writes and skips an occupied canonical owner. That test admin DSN is never a runtime workflow credential.
- `M04_TEST_S3_AUTH=1 M04_TEST_ICEBERG_AUTH=1 python -m unittest discover -s tests -p test_storage_iceberg_authorization.py -v` requires all role keys, existing services, the prepared bridge/JDK, and `M04_TEST_CACHED_JARS` pointing to the already populated JAR directory (for example `$HOME/.ivy2.5.2/jars`). It creates disposable objects and `m04_auth_*` Iceberg namespaces; ADMIN cleanup is limited to its unregistered fixture. The legacy strict Bronze test is skipped intentionally, not passed. Missing cached JARs fail instead of downloading. Review [historical/current results](validation.md) before interpreting failures.

The opt-in smoke test runs Spark `local[1]` with 512 MiB driver/executor heap settings, two shuffle partitions and project disk-backed scratch. It exercises Python worker serialization, canonical normalization, explicit Silver schema, UTC timestamp, null and array handling. It does not access remote ZIPs or prove JDBC/Iceberg commits. Java bridge compilation is a separate check above. `spark.sql.session.timeZone=UTC` is enforced; run application processes in UTC (`TZ=UTC`) for consistent Python datetime conversion. Record actual JVM/process memory separately from configured heap sizes.

For C01/C03/C04/C07/C08 select OWNER S3/catalog credentials and a fresh disposable `M04_NAMESPACE` for each case. The harness intentionally refuses to overwrite existing fixture tables. Examples:

```bash
M04_NAMESPACE=m04_c01 python -m storage.acceptance --case C01 --output .local-data/c01.json
M04_NAMESPACE=m04_c03 python -m storage.acceptance --case C03 --output .local-data/c03.json
M04_NAMESPACE=m04_c04 python -m storage.acceptance --case C04 --output .local-data/c04.json
M04_NAMESPACE=m04_c07 python -m storage.acceptance --case C07 --output .local-data/c07.json
M04_NAMESPACE=m04_c08 python -m storage.acceptance --case C08 --output .local-data/c08.json
```

C02 uses ADMIN credentials and `M04_TEST_BUCKET`; it tests object operations/multipart but remains BLOCKED for full acceptance until restart evidence is attached. The legacy C06 strict Bronze probe is disabled under the approved prototype trade-off; do not run it expecting a PASS or treat prototype tests as its replacement. Its historical FAIL / INCOMPLETE result remains recorded. Independent role-scoped positive access tests still matter; never use existing registered archives for destructive authorization probes. B02 exercises a real SQL/S3 registration fault and refuses premature publisher access. S03 uploads invalid/empty fixtures with the explicit Bronze role, then uses `M04_CANONICAL_DSN` and M04 OWNER keys for actual quarantine/empty Silver checks in a fresh namespace. R01 exercises acquisition faults but remains BLOCKED until actual C08 and stopped-owner-transfer evidence is attached. Offline doubles alone cannot promote any service criterion to PASS.

B01/C09 require `--version` of a real HTTP-retrieved promoted source. S01 requires a frozen real-source `--batch` and independent `--expected-accepted` / `--expected-rejected` counts; S02 also requires an isolated namespace plus `--reference-namespace` built from the identical batch. R02 exports inspectable durable progress. Hashes/snapshots/counts and command/timing are recorded as JSON; Python RSS alone is not total resource measurement.

### Restart/restore procedure (C05, remaining C02)

1. Run C01, then C05 `--phase before` with the same namespace/probe path. It saves table UUID/snapshot/rows and reports BLOCKED awaiting your operation.
2. Quiesce all application writers. Back up both PostgreSQL databases with `pg_dump` and preserve referenced SeaweedFS data/metadata and immutable manifests. Record exact commands, versions, timestamps and protected references.
3. Manually restart the services, without deleting volumes, then run C05 `--phase after`. Capture service logs and compare object hashes/registration/rows. This establishes restart persistence only.
4. Separately restore dumps into a disposable PostgreSQL environment pointing at retained/copied object state. Re-run comparison. Record that metadata restore reused retained objects; it is not an object-data restore.
5. Separately restore/copy the complete disposable object-store state and verify hashes; deliberately mismatch a control receipt/catalog snapshot and confirm the application blocks acceptance.
6. Attach all procedures/results to evidence before marking full C05 PASS. The harness deliberately cannot attest that a human actually restarted/restored services.

Retain all snapshots for now. No expiry or generic object lifecycle deletion is enabled. Compaction/expiry automation and distributed fault tolerance remain unqualified. Durable bounded repairs conservatively recompute the complete published range and training dependencies; fine-grained enumeration is not implemented. Maintenance must use supported Iceberg procedures under the owner and protect referenced snapshots/unknown evidence. M05 analytics is documented [separately](m05-operations.md); M06 continuous recovery remains outside this implementation.

### Historical diagnostic evidence (2026-11-15)

The following results describe the earlier diagnostic change, not execution of this runbook revision. Local inspection and the default diagnostic ran without connecting to S3. The agent did not run `--probe`, create buckets, apply policies, operate infrastructure or modify generated configuration/credentials. `.venv/bin/python -m unittest discover -s tests -p test_storage_s3_diagnostics.py -v` passed 3 offline tests for credential mismatch detection, mutation gating and secret-safe error/log output. `.venv/bin/python -m unittest discover -s tests -v` passed 76 total tests (70 executed, 6 skipped); raw output is retained in `.local-data/m04-s3-diagnostic-tests-20261115T104213187114Z.log`. Targeted Python compilation, diagnostic `--help`, local documentation link targets and `git diff --check` passed. These were not S3 authorization results; use the later dated validation entries for subsequent service results. Historical C06 remains FAIL / INCOMPLETE.
