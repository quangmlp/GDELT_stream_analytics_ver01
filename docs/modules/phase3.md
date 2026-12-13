# Phase 3 — Distributed stream processing

> **Architecture status (2026-12-11).** This module documents the implemented M06 for frozen source inventories and bounded (`availableNow`) epochs. The accepted B′ target ([ADR-008](../architecture/adr/ADR-008-continuous-slot-incremental-spark.md)) replaces it with one long-running Structured Streaming application: key-scoped Silver, slot-incremental Gold, endpoint revisions and ledger-gated completeness. See the [data flow](../architecture/data_flow.md) and [window computation](../architecture/window_computation.md). Until cutover, the content below remains authoritative for the legacy path only.

2026-11-29 identity integration supersedes the earlier preflight note below:
durable producer fingerprints and M06 preflight use the shared `describe_topics`
identity reader. Known IDs must match; a known ID becoming unavailable fails closed.
Only missing/unsupported capability or a missing/zero ID permits `unavailable`,
which requires an explicit managed epoch. Authorization, timeout and ordinary
metadata errors fail closed. Epochs remain required for producer recovery; they
do not prove identity. Legacy unbound contracts encountering available IDs require
reviewed replay/reconciliation and a newly frozen epoch/binding. No stored checkpoint,
publication fingerprint or source artifact is silently upgraded. Focused native
evidence is in [module reassessment](../verification/module_reassessment.md).

2026-11-29 remediation: restart preflight now compares a frozen available topic ID
with current metadata and fails if it differs or cannot be verified. Legacy
`unavailable` fingerprints still require managed epochs; the installed client's
metadata exposes no topic-ID attribute. This guard has focused unit evidence, not
new native recreated-topic recovery evidence. See the remediation addendum in
[module reassessment](../verification/module_reassessment.md).

Status: implemented and locally integration-verified, 2026-11-22. All six milestone
gates passed, including separate-process recovery and independent frozen-Bronze reference
comparison. See the [verification report](phase3-verification.md) for exact evidence,
retained failed attempts and limits. This completes the agreed local Phase 3 scope;
it does not qualify multi-node deployment or an unbounded live acquisition service.
The owner approved the revised plan in the conversation requesting these documents.
The owner subsequently authorized implementation and real local verification in the
Phase 3 implementation request. No external review or approval is claimed. The central deliverable is a runnable Spark
Structured Streaming workflow with analytical results and verified recovery.

## Scope and authoritative references

Phase 3 implements Kafka consumption, shared normalization and deduplication,
observation-time processing, late corrections, 15m/1h/24h analytics, historical
baseline scoring, persistent checkpoints and reproducible batch comparison.

## Execution record — 2026-11-22

The sections below retain the agreed plan; implemented status is recorded here rather
than inferred from proposed filenames or acceptance requirements.

| Gate | Actual result | Retained evidence |
| --- | --- | --- |
| M1 connector + initial consumption | PASS: Spark 4.1.3/Scala 2.13.17, pinned Kafka connector with Kafka client 3.9.1, 12 records, 3 partitions, 4 micro-batches; 17.869 seconds including Spark startup | `.local-data/phase3/m1-20261122-v2/phase1-result.json`, batch/progress files; `.local-data/phase3/m1-v2-phase1.log` |
| M1 separate-process same-checkpoint restart | PASS: 12 additional records, 4 more batches, offsets continue from 4 to 8 per partition; incompatible binding rejected; 17.280 seconds | Same directory `phase2-result.json`; `.local-data/phase3/m1-v2-phase2.log` |
| M1 first attempt | FAIL after successful consumption: progress UUID JSON serialization; fixed using Spark progress JSON representation. Original checkpoint/log retained, not replaced | `.local-data/phase3/m1-20261122/`; `.local-data/phase3/m1-phase1.log` |
| M1 offline checks | PASS: 3 checkpoint/artifact tests | `tests/test_processing_checkpoints.py` |
| M2 canonical path | PASS: real durable publication plus controlled duplicates, 6 messages → 3 facts; all five tables match an independent Bronze build with full-row bidirectional comparison; 55.997 seconds | `.local-data/phase3/m2-20261122/result.json`, input/batch/checkpoint files; `.local-data/phase3/m2.log` |
| M3 split source completion | PASS: 9 messages → 6 facts in multiple real micro-batches; completion changes from 2 to 3 sources, digest/barrier qualification and idempotent retry; 73.583 seconds | `.local-data/phase3/m3-20261122/result.json`, `completion-*.json`; `.local-data/phase3/m3.log` |
| M3 SQL/native edge cases | PASS: verified empty/all-rejected sources without facts, durable completion-intent interruption and reconnect visibility, wrong epoch/missing input, stale claim/input, competing owner rejection | `.local-data/phase3/m3-control-20261122/result.json`; `.local-data/phase3/m3-control.log` |
| Offline regression after M3 | PASS: 149 discovered, 128 passed, 21 opt-in skips | `.local-data/phase3/m4-offline.log` |
| M4 historical corpus | PASS: 1,542 registered synthetic source versions; real Kafka → native canonical Silver → accepted Gold. Theme X at every width: count 15 / denominator 20, support 7, expected ≈2, excess 13, lift ≈6.49350649, score ≈7.960841664, rank 1 | `.local-data/phase3/history-20261122/m4-check-result.json`, `m4-inspection.json`, contract/fixture/checkpoint; `history-prepare.log`, `history-m4.log`, `history-m4-check.log` |
| M4 checker first attempt | FAIL after Gold acceptance: `Row.count` accessed Python's tuple method. Persisted output was inspected and checker corrected to `row['count']`; read-only verification then passed without rewriting Gold | Original failed `history-m4.log`; separate inspection/check logs above |
| M5 first attempt | FAIL at timer-only restart: dispatcher thread had no active Spark session, so direct Iceberg catalog lookup failed. Idle advancement and late/baseline arithmetic passed before that failure | `.local-data/phase3/m5-20261122/`; `.local-data/phase3/m5.log` |
| M5 session experiment | PASS, read-only: failure reproduced before thread activation; explicit active-session initialization loaded the expected table UUID. Dispatcher now activates the configured session before each task | `.local-data/phase3/m5-thread-session.json`, `.local-data/phase3/m5-thread-session.log` |
| M5 corrected gate | PASS: idle endpoints, serialized timer, late current/older windows, baseline dependencies, orderly stop and interrupted timer recovery | `.local-data/phase3/m5-20261122-v2/timer-result.json`; `.local-data/phase3/m5-v2.log` |
| M6 independent reference | PASS: all five canonical relations; 132 windows, 24 baselines, 24 bursts at all four declared ends | `.local-data/phase3/m6-reference-20261122/reference-result.json`; `.local-data/phase3/m6-reference.log` |
| M6 corrected failure matrix | PASS, all five separate-process cases; full four-end 132/24/24 Gold parity and exact canonical parity in each; partial staging reused and lost-ack generation unchanged | `.local-data/phase3/m6-final-recovery-20261122/result.json`; `m6-final-recovery.log` |
| M6 retained real sample | PASS: 1,007 canonical GKG records, three batches, exact Silver parity; all 19,278 windows and 19,260 baseline/burst rows match | `.local-data/phase3/m6-real-20261122/result.json`; `m6-real.log` |

No canonical writes occur in the M1 spike. The pinned Spark 4.1 single-source `v1`
offset log is read before the callback to obtain planned bounds; it is never edited.
Unknown layouts and changed partition sets fail closed. The experiment confirms this
adapter on the selected runtime, not portability to arbitrary Spark versions.
Source code changes invalidate execution bindings; a new inventory is frozen for later
milestones. The two successful M1 phases used the identical artifact.

For the first M5 failure, native operations were all COMPLETE. After the failed driver
exited and Spark stopped, its exact owner token was explicitly released, with proof in
`m5-20261122/interruption/catalog-failure-recovery.json`. The failed checkpoint and
pending plan remain untouched; corrected code uses a new frozen artifact and namespace.
New execution contracts retain exact source bytes under `.local-data/phase3/artifacts/`.

The owner explicitly approved `atol=1e-10`, `rtol=1e-9` in the implementation
conversation. `processing/comparison.py` centralizes these settings. All discrete
fields and ranks remain exact; only Gold generation ID is excluded initially.
Canonical comparisons currently exclude no fields because both paths use the same
frozen batch's ingestion timestamp. Source-parser rejects remain a separate
Bronze/quality accounting boundary.

| Topic | Authority |
| --- | --- |
| Architecture | [ADR-001](../architecture/adr/ADR-001-spark-hybrid-baseline.md), [baseline](../architecture/recommended_architecture.md), [data flow](../architecture/data_flow.md) |
| Prototype Bronze guarantee | [ADR-002](../architecture/adr/ADR-002-prototype-bronze-append-only.md): application append-only, not storage-enforced immutability |
| Module boundaries and M06 requirements | [Responsibilities](../architecture/component_responsibilities.md), [roadmap](../planning/development_roadmap.md) |
| Keys, eligibility and timestamps | [Source model](../data/preliminary_data_model.md), [storage contracts](../../storage/docs/data-contracts.md) |
| Metrics and baseline semantics | [A01–A07 catalogue and baseline formula](../project/business_problem.md) |
| Windows, endpoint invalidation and hot horizon | [Window contract](../architecture/window_computation.md) |
| Existing bounded implementation/evidence | [Phase 2 overview](phase2.md), [latest verification/addendum](../../storage/docs/phase2-final-verification.md) |
| Current coverage and repair representation | [Prerequisite contracts](../../storage/docs/phase2-prerequisites.md) |
| Execution and evidence collection | [Phase 3 runbook](../operations/phase3.md) |

The original functional scope supplied by the owner and the revised plan are
captured here; no separate earlier Phase 3 specification was found in the repository.
Keep definitions in their authoritative documents; this guide maps them to work.

### Responsibilities and Phase 2 starting point

| Responsibility | Phase 2 baseline | Phase 3 extension |
| --- | --- | --- |
| Acquisition/publication, M01/M03 | `ingestion/` downloads, validates, parses and replays; `storage/publication.py` adds durable producer receipts | Consume existing topics; do not build another publisher or downloader |
| Parsing/normalization, M02 | `ingestion/parsers/`; raw-row `storage/normalize.py` | Decode/validate Kafka envelopes and share typed normalization rules |
| Historical truth, M04 | `storage/silver.py`: archive-oriented ingestion, global identities/conflicts, quarantine, receipts and completed snapshot vectors | Narrow bounded-input API shared by archive and Kafka paths; preserve canonical ownership |
| Analytics/reference, M05 | `storage/gold.py`: bounded A01–A07, windows/baselines/bursts, complete-generation persistence and pinned reads | Invoke existing calculations from micro-batches and scheduled boundaries |
| Incremental execution, M06 | No continuous consumer/checkpoint coupling; bounded coverage/repair already exists | Streaming job, due-window planning, consumer completion, late repair and recovery |
| Serving, M07/M08 | Later work | Stop at accepted Gold; no serving/dashboard logic |

Local Spark validates a local workflow, not independent-node placement, storage
replication, scale-out or node-failure tolerance. Actual multi-node deployment remains
Phase 5. Do not claim a distributed deployment from a local master or one-host Compose.

## Intended processing workflow

```text
Existing acquisition/Bronze replay → Kafka row envelopes
  → Spark Structured Streaming micro-batches
  → envelope validation + shared normalization
  → canonical owner applies Silver identity/conflict rules
  → pinned Silver vector → bounded M05 windows/baselines/bursts
  → verified complete Gold generation → accepted head
```

1. Select verified source versions and isolate replay topics/epoch from live traffic.
   Durable-mode publication follows remote Bronze registration. Local Phase 1 replay
   checkpoints alone are not durable M04 producer evidence.
2. Consume Events, Mentions and GKG with Structured Streaming. Persist topic,
   partition and exclusive offset ranges with the query epoch and micro-batch ID.
   Cross-partition input has no global file order.
3. Decode `gdelt-kafka-v1` and validate schema, provenance and identities. Kafka
   carries accepted parsed records with source fields; raw TSV parsing remains in
   the archive path. Share normalization rather than reconstructing raw bytes or
   duplicating typed rules. Preserve malformed transport bytes and their offset
   evidence with a separate create-only object and fail the batch visibly; no malformed
   transport message certifies source completion.
   Source-parser rejects remain recoverable in Bronze and source quality evidence.
4. Apply bounded incoming data through shared Silver logic. Transport row identity
   is distinct from business identity. Equal typed facts collapse with provenance;
   conflicting event/GKG identities become disputed and retract strict eligibility.
   Preserve global deduplication across feeds/dates and versioned equality rules.
5. Pin the completed Silver snapshot vector and compute existing M05 analytics.
   Do not collect input records on the driver. Keep distributed Spark transformations
   and bounded intake, with the single owner serializing authoritative commits.
6. Persist and validate every required Gold output and manifest before conditional
   acceptance. Checkpoint success requires accepted planned hot results (or an
   accepted replacement covering the required revision) and durable older work.

### Event time, windows and lateness

Use Events first-observation time, Mentions observation time and GKG document
observation proxy according to the source contract. Reported occurrence date and
Kafka arrival time do not replace them. Replay preserves source observation times.

Compute `[T-W,T)` for W = 15m, 1h, 24h, advancing every 15 minutes UTC. Exact
distinct-document/pair counts come from time-filtered facts, never summed scalar
distinct counts from smaller windows. Generate newly due ends even without new
Kafka records; skip scans only when no changed facts, due boundary or repair exists.
Replay must account for every crossed endpoint, using a recorded virtual/evaluation
clock. Future-dated rows cannot advance that clock.

Retain late facts in Silver. Enumerate ends `t < T <= t+W`; use the union of old/new
contributions for changed times, dimensions and disputes. Start with the documented
proposed hot set `F-2h < T <= F`, with F the aligned live/replay clock. Record the
chosen setting; calibration remains unmeasured. Older affected ends enter durable
repair and run automatically with a bounded work budget. A three-hour-old fact may
change a current 24h result while its old 15m result awaits repair. No watermark-based
discarding of those facts is part of this initial bounded design.

Completeness requires expected-source and consumed-input evidence. Missing sources
are not zeros; a fully verified empty source can establish an empty slot. Producer
acknowledgements alone do not prove consumption. Binding partially consumed sources
and zero-record sources is D2, and must be resolved before completeness claims.

### Checkpoint and analytical state

Persist Spark query progress in a configured checkpoint location surviving the
tested driver restart (D3). Silver, immutable plans, native receipts and accepted
Gold are persistent analytical state. M05's `localCheckpoint()` is temporary batch
materialization, not streaming recovery state. Native stateful aggregation/state-store
design is deferred under ADR-001; bounded recomputation is the initial algorithm.

Same-checkpoint restarts reuse query epoch, input ranges and frozen plans. A fresh
checkpoint creates a new epoch and explicit replay/reconciliation workflow. Lost
checkpoints, incompatible source incarnations or expired offsets must fail visibly;
never silently skip to latest. No end-to-end exactly-once claim is made.

## Historical analytical workload

The workload answers: **Which topics increased most strongly in the latest window
relative to historical behavior?** It produces analytical rankings in Gold, before
any dashboard or serving projection.

Reuse [A03/A07 and their formula](../project/business_problem.md#baseline-and-burst-proposal).
For each label kind, width and end, current x counts distinct eligible WEB documents
containing the label; N includes all eligible WEB documents, including unlabeled
ones. Document identity is exact collection plus identifier. Themes answer the topic
question; person/organization rankings remain separate. This is not raw mention-count
growth or a count of verified real-world incidents.

Training candidates end at `T-k*24h`, k=1..28, with identical width/population/policy
and no current-window overlap. Exclude incomplete/degraded or N=0 history. An absent
topic contributes zero share when historical N>0; missing history does not.
M05 computes mean coverage share, sample standard deviation and support, then expected
count, excess, smoothed lift and standardized score using the authoritative formula.
Minimum support is seven; current experimental count/excess thresholds and floors
remain those in the catalogue, not newly calibrated Phase 3 settings.

Persist x/N, training endpoints/cutoff, support, mean/stddev, expected count, excess,
lift, score, eligibility and rank in existing outputs. Rank eligible themes by score,
then excess, then stable identifier. Retain explicit unavailable/insufficient/degraded
outcomes. Pin baseline provenance and source population in the generation. A large
percentage increase alone does not establish eligibility or strongest burst rank.
Numerical correctness does not establish statistical significance or detection quality.

## Historical fixtures and independent validation

### Input fixtures

- **Deterministic synthetic corpus:** at least seven eligible daily comparison
  windows for each scored width; multiple topics, genuine absent-topic zero shares
  with N>0, a known increase, and independent arithmetic expectations. Include all
  required feed/slot evidence for current and training widths, especially 24h.
  Explicitly label generated empty sources as synthetic, not upstream observations.
  Include repeated documents, boundary times, duplicate transport, cross-feed facts,
  conflicts, out-of-order arrival and a correction to training inputs. Keep a clean
  scoring case separate from degraded cases because current quality gating is conservative.
- **Retained real-source sample:** exact ZIP provenance/checksums and selection;
  demonstrate transport/parser realism. Incomplete real history stays explicitly
  insufficient/ineligible. It does not substitute for nonzero-support arithmetic tests.

### Comparison procedure

1. Freeze archive versions/checksums, feeds, parser/identity/metric policies, current
   endpoints, required training inputs, availability evidence and evaluation clock.
   Cover the union of all requested windows and their training windows. Record code
   artifact/runtime, topology, resources and replay order/rate without secrets.
2. Replay through isolated Kafka topics, including controlled duplicates and late
   delivery. Retain broker/epoch, partition inventory, publication and consumed offsets.
3. Independently read the same Bronze selection into an isolated batch-reference
   Silver namespace using the existing bounded path. Never use streaming Silver as
   the batch input. Follow the same canonical owner; no competing authoritative writer.
4. Compute matching endpoint sets, widths, population and baseline cutoffs using M05.
   Freeze compatible availability/quality evidence for both paths. Distinguish final
   convergence checks from earlier incomplete as-of results.
5. Compare canonical relations first, then pinned accepted Gold after required repairs
   complete. Require every declared endpoint/output; an inner join that hides missing
   dimensions is insufficient. Compare in both directions and retain mismatch details.

Exact equality is required for identities, equality payloads, source provenance,
statuses, integer counts, dimensions, coverage flags, training endpoints/support,
eligibility and ranks. Compare nulls and empty results explicitly. Proposed float
tolerance was approved by the owner during implementation: `atol=1e-10`, `rtol=1e-9`;
use `abs(actual-reference) <= atol + rtol*abs(reference)`. Rank differences still fail.

Generation IDs and execution timestamps may differ. Before execution, record an
explicit field-by-field exclusion mapping for operational IDs/timestamps and isolated
namespace/location differences; all undeclared fields remain comparable. Do not
exclude source identity, event time, analytical cutoff or quality evidence as operational.
Compare source-parser rejects via Bronze/source quality accounting because they are
not published to Kafka; Kafka normalization rejects require corresponding accounting.

Shared M05 code validates path integration but can repeat the same metric bug. Keep
independent hand-calculated expected counts, baseline arithmetic and ordering alongside
fixtures, and compare both paths to those expectations. Accept no unexplained loss,
duplication, absent endpoint or unresolved mismatch.

## Required control and recovery contract

Reuse [ownership/publication rules](../architecture/data_flow.md#12-legacy-frozen-epoch-path-migration-and-experiments-only)
and [existing recovery](../../storage/docs/recovery-and-consistency.md). Controls serve
the processing workflow; no generalized scheduling service is planned.

- One canonical owner serializes Silver mutation and dependent hot acceptance.
  Independent workers cannot write canonical state. Confirm the previous driver and
  tasks stopped and reconcile unknown commits before replacement; leases alone do
  not fence Iceberg commits.
- Persist immutable intent before writes: query epoch/batch ID, offsets, source and
  artifact bindings, clock, snapshot inputs, baseline provenance and planned outputs.
  Retry identical input with the same identity; changed input needs a superseding plan.
- Preserve logical window claim keys, owner/authority epoch, input/completeness and
  baseline revisions, expected previous head and stable publication identity. The
  physical mapping is D5; these fields are not all implemented today. Stale epochs,
  expired claims or changed revisions cannot accept output; replan explicitly.
- Persist dirty work and repair dependencies before declaring source processing
  complete. Duplicate transport with no canonical change creates no extra analytical
  contribution; genuine source-quality/coverage changes can invalidate results alone.
- Reuse whole published-range repair, all widths and 28-day baseline dependencies.
  This conservative execution may recompute extra data. It does not remove logical
  affected-window accounting or permit lost invalidations. Keep hot processing ahead
  of bounded older work and expose pending correction/backlog.
- Use existing complete-generation scopes for the bounded demonstration range.
  Never advance a head with an undeclared endpoint subset. Do not introduce per-endpoint
  namespaces. Define complete scope evolution in the execution plan before milestone 3.
- Reconcile native step receipts after uncertain writes; do not blindly append.
  Only complete verified generations can advance the accepted pointer. Preserve old
  accepted generations and newer invalidations when an older attempt fails or returns.

## Implementation milestones and verification

Complete independent checks at each boundary before integrated qualification. New
implemented command names and exact executed checks are recorded in the runbook and
verification report. Planned acceptance below remains a requirement until executed.

| Milestone / objective | Components and deliverables | Verification / acceptance | Dependencies |
| --- | --- | --- | --- |
| 1. Connector/checkpoint spike | Real Kafka source, pinned connector, immutable binding and planned offset adapter | Three partitions, multiple batches, separate-process same-checkpoint restart, incompatible reuse rejection; no canonical writes | Existing broker/runtime |
| 2. Shared normalized input | Field-parser projection, envelope validation, bounded `Silver.apply`, source inventory/artifact binding | Exact archive/Kafka canonical parity, within-batch duplicates, conflicts/reject evidence and receipt recovery support | M1, existing M02/M04 |
| 3. Consumer completion/control | Digest/count/barrier qualification; query/claim/revision/dirty payloads in existing SQL | Partial/interleaved/duplicate inputs, empty/all-rejected source, missing input/wrong epoch, stale revision, competing owner, interrupted completion | M2; no migration assumed |
| 4. Windows/historical workload | Existing M05 15m/1h/24h and A03/A07 through actual streaming | Independently calculated counts, zeros, support, expectation/excess/lift/score/rank; accepted output readback; positive and real-source fixtures kept distinct | M3, complete source coverage |
| 5. Quiet timer/conservative repair | One dispatcher, due-endpoint plans, automatic whole-scope correction and baseline dependencies | Idle Kafka, multiple due ends, replay pause/resume, queued timer during batch, stop/restart, late current/older windows and training correction | M4, explicit bounded schedule |
| 6. Recovery/independent reference | Real process interruptions, native receipt reconciliation, direct-Bronze batch reference and comparison | Silver commit/receipt, completion, partial Gold and lost acceptance boundaries; same checkpoint; all canonical/Gold comparisons and retained real-source execution | M5, approved tolerance/exclusions |

### Implemented code organization

The core package below now exists. Execution/verification helpers also live in
`processing/`; their presence is not a claim that unexecuted gates have passed.

```text
processing/
  __main__.py                  # CLI and explicit verification commands
  streaming/job.py             # Kafka source, boundary evidence, connector/session
  streaming/checkpoints.py     # binding + read-only pinned Spark offset-log adapter
  streaming/envelopes.py       # shared source-field projection and validation
  streaming/control.py         # consumer proof and claim checks in existing SQL
  streaming/pipeline.py        # bounded owner-held processing/window/repair plans
  streaming/dispatcher.py      # one serialized execution queue
  streaming/runtime.py         # timer/query lifecycle and stopped-fixture recovery
  batch/reference.py           # independent Bronze reference and comparisons
  comparison.py, evidence.py   # approved tolerance/exclusions and source snapshots
  fixtures.py, demo.py, spike.py, experiments.py, verify_*.py
```

Keep parsers in `ingestion/parsers`, normalization in `storage/normalize.py`,
canonical persistence in `storage/silver.py`, analytics in `storage/gold.py` and
existing control/repair authority in `storage/`. Do not add duplicate transformation
or aggregation libraries merely to match an illustrative directory tree. Window planning is currently a small part of `Pipeline`; a separate planning package
was unnecessary for the bounded scope. Checkpoint
data belongs in configured runtime storage outside Git, not a source directory.

`storage/manifests.py` now hashes `ingestion/`, `storage/` and `processing/` plus dependency
inputs. Processing code is included in reproducible artifact binding. Preserve old frozen bindings and use pinned old code where
required; never rewrite historical artifacts to make new code appear compatible.

## Open decisions and implementation dependencies

The original decisions below are resolved in the approved assessment and current
implementation; verification status remains separate in the execution record:

- D1: `Silver.apply()` accepts a bounded normalized frame and frozen input plan;
  `normalize_parsed()` and extracted field parsers serve both inputs. Invalid transport
  writes immutable evidence separately and fails the batch rather than certifying it.
- D2: `heads['m06:query:<epoch>']` binds contiguous planned offset ranges, producer
  counts/output digest and complete source versions to the Silver head. Source parser
  rejects retain Bronze evidence and conservative Gold quality exclusion. No migration.
- D3: absolute local persistent checkpoint with a sibling immutable contract, local
  execution lock, source-incarnation/retention validation and read-only pinned offset-log
  adapter. This qualifies local driver restart only.
- D4: `Dispatcher` serializes micro-batches and timer submissions. Runtime timer and
  interrupted-plan acceptance passed the corrected M5 local execution.
- D5: heads hold query/scope/claim state; dirty holds frozen finite work plans;
  operations remains finite canonical writes; existing repairs holds conservative
  dependency work. Canonical owner RLS is unchanged. Claim epochs fence candidates;
  the recorded planned physical owner token is audit evidence. A resumed logical
  query can reconcile its unchanged claim only after explicit stopped-driver recovery
  and acquisition/validation of the current physical canonical token.

`Gold.run()` retains the frozen batch lookup but uses explicit completed-source
bindings for stream completeness. Inventory membership or observation presence alone
cannot establish a complete source. Long-lived query records do not enter operations,
whose existing global unfinished-operation checks remain intact.

The live database retains legacy slots/revisions/generations/protections tables outside
`Control.TABLES`; this implementation does not adopt or mutate them. Fresh-install
selection checks are not assumed retrofitted onto older retained SQL tables.

The original D1–D5 decision gates have been resolved as above. The pinned offset-log
adapter and thread-local Spark activation were validated through actual execution;
these are runtime-specific integration choices, not general portability guarantees.
No schema or permission gap required a SQL migration. The owner approved the explicit
floating-point tolerances. Any future incompatible contract change still needs review.
Remaining qualification limits are listed below and in the execution report.

## Deferred work and documentation reconciliation

Defer fine-grained repair optimization, parallel staging workers, automatic failover,
native stateful/window-cell optimization, unbounded cross-dataset joins, serving and
dashboards, multi-node deployment and broad scale/fault experiments. Record memory,
batch duration, input/processed rates, Kafka lag, source freshness and repair backlog
locally without promising measured targets.

Phase 2's representative complete real baseline, full restore/maintenance and broader
fault qualification remain deferred unless a specific M06 dependency fails. Preserve
its historical incomplete acceptance and ADR-002 limits; do not reopen them as blanket gates.
Phase 3 does require its own driver/checkpoint recovery evidence.

Older ADR/Phase 2 reports say M06 was excluded or not authorized at their dates. They
are historical scope statements; this agreed plan does not claim implementation is
already present or rewrite those reports. Broad logical authority fields in architecture
documents exceed today's physical records; D5 preserves that distinction. No change
to the accepted processing algorithm or A03/A07 definitions is introduced here.

## Downstream Phase 4 integration

[Phase 4](phase4.md) now consumes the existing accepted Gold head/manifest/pinned
outputs asynchronously through M07. M08 queries ClickHouse serving views only. No
Phase 3 code, checkpoint, ownership, analytical policy or acceptance interface changed.
Serving failures do not hold M06 checkpoint completion open. Historical Phase 3
verification and its scoped exclusions above remain unchanged.
