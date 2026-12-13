# Processing semantics, failure and recovery audit

Audit date: 2026-11-29. Authority: [writer protocol](../architecture/data_flow.md#12-legacy-frozen-epoch-path-migration-and-experiments-only),
[storage recovery](../../storage/docs/recovery-and-consistency.md),
[Phase 3 guide](../modules/phase3.md), [Phase 4 guide](../modules/phase4.md).
**Fresh** below means executed in this audit; **retained** means inspected prior
execution artifacts, not a newly rerun test.

## Observed guarantees by boundary

| Boundary | Supported semantics | Limit |
| --- | --- | --- |
| Source acquisition/Bronze | Checksum-addressed preserved bytes; matching retries reuse verified evidence, conflicts require resolution | Application append-only under ADR-002; no storage-enforced anti-deletion or complete restore claim |
| Kafka publication | Acknowledged batches, idempotent producer session, resumable cursor and explicit publication epochs | At-least-once across uncertain acknowledgements/restarts; producer idempotence is not end-to-end exactly once |
| Kafka→Silver | Immutable offset plans, occurrence deduplication and global business equality/dispute semantics | Incoming same-occurrence conflict check is within batch; F03 cross-batch risk needs native reproduction |
| Silver visibility | Per-table native commits plus receipts and completed pinned snapshot vector | Not a single distributed transaction across all tables/Kafka/control; uncertain commits fail closed until reconciled |
| M05/M06 Gold | Revision-/claim-bound complete generation, explicit late correction and durable dirty work; coherent accepted snapshot | Effectively-once final analytical outcomes for tested replay/retry fixtures; intermediate last-good results may be pending correction |
| M07/M08 | Immutable full-payload retry, monotonic authorized activation, publication-pinned read-only views | Single stable serving endpoint/database assumed; status age/backlog visible, not synchronous live freshness; no replica/failover qualification |

Do not claim an end-to-end exactly-once transaction. Deduplication plus replay/reference
convergence is distinct from delivery semantics. A checkpoint can lag committed SQL/
Gold; safe retry resolves the same immutable plan rather than skipping unknown work.

## Scenario evidence

| Scenario | Fresh audit evidence | Retained evidence / qualification |
| --- | --- | --- |
| Duplicate transport/facts | Offline identity/control tests; real Kafka replay/resume checks stable IDs and counts | M2: six messages→three facts; M3: nine→six with split/interleaved sources. Native relation rerun blocked |
| Late current/older observation | Independent initial/corrected serving arithmetic now matches expected 24h-only contribution | Phase 3 timer/late gate and Phase 4 E2E actual repair previously passed; fresh M06 mutation blocked |
| Historical training correction | Fresh hand calculation verifies 0/20→1/21 sample and propagated X/Y baselines/ranks | Retained late-publication, repair and three accepted serving generations; not a fresh repair execution |
| Consumer/driver restart | Checkpoint binding/offset unit tests, retained five commits reread; new spike attempted | Spike stopped before consumption due F01. Prior M1 separate-process restart passed; no fresh checkpoint restart PASS |
| Checkpoint restoration/incompatible reuse | Existing binding tests pass; documented spike rejects incompatible binding before failing runtime setup | Existing Spark driver restart evidence is local-host persistence, not machine-loss restore |
| Interrupted Kafka publication | Four real Kafka integration tests pass, including interruption after one acknowledgement and resume of five records | New test topics/roots isolated; uncertain-ack duplicate behavior remains at-least-once |
| Interrupted M07 staging | Real ClickHouse isolated audit leaves partial rows hidden; matching retry activates one coherent release | Authority/control doubles used; not fresh M06 acceptance integration |
| Authorized marker/retry | New isolated authorization interruption, recovery under simulated RUNNING owner, old-marker ordering and empty generation pass | Production code SQL fences inspected; actual SQL authority race not re-faulted |
| Lost acceptance response | Offline Gold tests and M07 marker tests pass | Retained five-case M06 matrix checks same accepted generation after lost response; not rerun |
| Changed epoch/input revision | Completion/claim/Gold rejection tests pass; SQL ledger concurrency constraints pass in isolated schema | Retained native claim/control gate exists; no new live native stale-input attempt |
| Empty/all-rejected source | Offline `completed_source`/coverage tests pass; new real ClickHouse empty generation clears old dimensions | Retained native empty/all-rejected gate has zero Kafka rows and explicit rejection accounting. General reference representations limited by F02 |
| Independent historical rebuild | Existing rebuild/head/receipt tests pass; real-source arithmetic independent of streaming Silver passes | Prior full-row archive/reference Silver parity retained; no fresh native physical table reread under current Java |
| Quiet input/queued timer | Dispatcher/idle tests pass; retained final release preserves repaired old endpoint values | Prior idle, multi-endpoint, pause/resume and interrupted timer-plan evidence exists; no fresh timer execution |
| Worker kill/node loss/partition | NOT VERIFIED in this audit | Prior controlled exceptions do not establish SIGKILL, independent-node or automatic failover behavior; M10 qualification deferred |

## Retained recovery evidence assessment

The five-case matrix under `.local-data/phase3/m6-final-recovery-20261122/`
contains per-case failure/resume commands, stopped-task proofs, checkpoint files and
result JSON for native observations commit-before-receipt, after Silver completion,
durable consumer intent, partial Gold after windows, and accepted Gold before response.
Reference results bind the same frozen batch/timestamp and declared complete four-end
scope; expected canonical counts are 164 observations, 162 GKG, one Event, one Mention,
zero quarantine; Gold 132/24/24. File existence/command statuses were checked separately
in this audit's retained-evidence inventory. This supports the dated local results,
not proof those scenarios can pass under today's rejected JVM runtime.

Recovery uses explicit stopped Spark/process evidence and exact owner token; a lost
connection or lease expiry alone never authorizes a new canonical owner. The durable
RUNNING marker remains after uncertainty. New M07 authorization checks it even when
the advisory lock is available; already-authorized recovery simply mirrors its existing
sequence. Both distinctions passed focused regressions and the isolated real ClickHouse
audit. No live owner was killed, released or repaired during this task.

M06 preserves late facts rather than silently dropping them through an assumed watermark.
The initial policy serializes hot work and conservative older/baseline repair over
the whole declared published scope. Native state-store/window APIs are not falsely
credited with this hybrid behavior. M05 `localCheckpoint()` is temporary bounded
materialization; it is not the persistent streaming recovery checkpoint.

## Remaining acceptance

Restore/qualify the supported runtime, then rerun the existing isolated native and
full-chain/reference/recovery workflows. Keep old topics/checkpoints immutable; use
fresh namespaces/epochs and explicitly handle retention. Do not repair active state
automatically. Full restore/maintenance, hard failure and independent-node replication
require their own approved M04/M10 work, not a benchmark workaround. The mandatory
fault experiment remains separate from Phase 6 E04 volume.
