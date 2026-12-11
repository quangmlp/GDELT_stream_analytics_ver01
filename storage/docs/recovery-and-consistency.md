# Recovery and consistency

**Prototype Bronze amendment:** [ADR-002](../../docs/architecture/adr/ADR-002-prototype-bronze-append-only.md) replaces backend immutability with an application append-only convention. Acquisition/registration/retry ordering below remains required. Recovery verifies existing content and never silently overwrites a conflicting key. Unknown upload outcomes remain unknown until verified. Direct credential-holder modification/deletion is outside this convention; no storage-level retention guarantee is claimed.

**Status: bounded M04/M05 and coverage/repair contracts implemented with local evidence; full acceptance incomplete.** Guarantees below retain original requirements to test; the [verification/addendum](phase2-final-verification.md) distinguishes tested recovery from full restore/maintenance and broader fault gaps. [Validation](validation.md) is the dated evidence archive. [Data contracts](data-contracts.md) own identities/formats; [implementation plan](implementation-plan.md) preserves acceptance groups. Existing [architecture recovery design](../../docs/architecture/data_flow.md) remains the wider system context.

Current operational details are in [operations](operations.md). M04 imports completed Phase 1 landing sources and exposes the durable publication entry point with SQL progress. It retains conservative owner markers, blocks unresolved sends/commits and uses whole-input invalidation rather than implementing M05 window scheduling. `Silver.read_head` resolves one completed snapshot vector; physical latest-table reads are not the canonical multi-table interface. No service-level guarantee is established by offline boundary doubles.

## Guarantee boundaries

**2026-11-22 implementation:** The [prerequisite runbook](phase2-prerequisites.md) adds SQL-authoritative expected-slot reconstruction and durable bounded repair revisions. SQL reconnect and native Iceberg tests exercise interruption, independent stale rejection and corrected/clean parity. This is bounded M05 recomputation, not M06 scheduling or consumer checkpoint recovery. Existing full-restore/maintenance obligations below remain unqualified.

| System | Provided boundary | Application responsibility |
| --- | --- | --- |
| Object storage | Behavior of completed object operations on the tested endpoint | Verify bytes; immutable keys/manifests; registration ordering; reconciliation and backup |
| Kafka | Delivery acknowledgements and partition offsets under configured durability; producer-session idempotence when enabled | Whole-publication accounting, retry duplicates, incarnation/retention checks and durable progress |
| Iceberg | Atomic individual-table commits, consistent snapshots, optimistic concurrency, evolution and maintenance | Business identity, single logical owner, cross-table reconciliation and accepted generations |
| PostgreSQL | Transactions over its control rows and catalog operations performed by Iceberg | Correct grants, conditional acceptance, backups and reconciliation with external commits |

There is no transaction spanning Kafka, S3, Iceberg and application receipts. Multiple Gold tables do not share one Iceberg transaction. Use Iceberg APIs for table commits; do not implement a second metadata log, custom two-phase commit or direct catalog-table edits. [Iceberg reliability](https://iceberg.apache.org/docs/latest/reliability/), [Kafka producer configuration](https://kafka.apache.org/39/configuration/producer-configs/), [PostgreSQL transactions](https://www.postgresql.org/docs/current/tutorial-transactions.html).

## Durable control state

PostgreSQL application control is authoritative for acquisition state, publication cursors, attempts, barriers, canonical operation receipts, revisions and accepted-generation pointers. Local JSON progress and logs are caches/diagnostics only after M04b migration. Immutable Bronze/generation manifests and Iceberg snapshots provide independently reconcilable evidence, not automatically interchangeable authority.

Use unique logical identities and transactions to reject changed payloads under reused IDs. Serialize source acquisition and each publication key initially; record attempt identity and owner. Do not begin replacement while the previous publisher may still send. Preserve errors, retries and previous proven state, rather than converting a failed transition into success.

## Source acquisition state machine

```mermaid
stateDiagram-v2
    [*] --> DISCOVERED
    DISCOVERED --> DOWNLOADING
    DOWNLOADING --> LOCAL_VERIFIED
    LOCAL_VERIFIED --> UPLOADING
    UPLOADING --> REMOTE_PRESENT
    REMOTE_PRESENT --> REMOTE_VERIFIED
    REMOTE_VERIFIED --> REGISTERED
```

The acquisition key starts with logical `file_id`; bind a `file_version_id` after local hashing. Multiple retained versions never overwrite one another. Missing/unavailable, quarantine and unresolved conflict are explicit outcomes attached to that key/attempt; they do not advance registration eligibility. A conflicting version may be retained and verified, but selection for publication remains blocked until explicit resolution.

| Transition / boundary | Evidence before advancing in PostgreSQL | Crash/retry behavior |
| --- | --- | --- |
| Discovery → `DISCOVERED` | Expected dataset/feed/slot, URL and immutable discovery snapshot/reference | Rediscover/reconcile the frozen range; delayed files require a new discovery observation; absence is not zero |
| `DISCOVERED` → `DOWNLOADING` | Attempt ID, expected metadata, local spool target and start/error history | Inspect existing spool; initially restart partial download; do not register partial bytes |
| `DOWNLOADING` → `LOCAL_VERIFIED` | SHA-256, byte count, provider checks when present, ZIP/member validation and source-version identity | Revalidate complete spool; if lost, redownload and require the same checksum for that version; changed bytes are another version |
| `LOCAL_VERIFIED` → `UPLOADING` | Intended immutable remote key, attempt and multipart ID when applicable | Check completed target; abort/restart incomplete multipart initially; verify before reusing an existing object |
| `UPLOADING` → `REMOTE_PRESENT` | Completed upload and readable object/length evidence | Lost upload acknowledgement requires HEAD/GET reconciliation; multipart parts alone are not a completed object |
| `REMOTE_PRESENT` → `REMOTE_VERIFIED` | Remote SHA-256/length verification and method; read-back hash is the initial portable method | Repeat verification if its receipt was lost; mismatch quarantines/blocks registration, never overwrites conflicting bytes |
| `REMOTE_VERIFIED` → `REGISTERED` | Immutable source manifest uploaded/readable with matching digest, then a control transaction records its reference and verification evidence | Crash before manifest leaves an unregistered object; after manifest but before SQL leaves an unregistered manifest; reconcile and register idempotently |

Verify before manifest creation and register last. Upload, manifest creation and SQL registration are separate operations. Registration is prohibited for incomplete uploads, failed checks or unresolved selected-source conflicts. Multipart ETag is not SHA-256. Content addressing alone does not enforce immutability: access controls and application validation must prevent overwrite/delete; test those boundaries.

Local spool loss before registration does not establish durable acquisition. After registration, remote archive/manifests are sufficient to rebuild local parsing. If a registered object later disappears or fails integrity checks, fail closed, mark source availability degraded and invalidate dependent coverage; do not keep publishing from an unverified replacement.

Implemented boundary: `promote` imports an already completed Phase 1 download; its
DOWNLOADING state does not perform HTTP retrieval. Expected unregistered/gap outcomes
live in the SQL coverage ledger, not fabricated source registrations. `coverage-reconcile`
verifies existing manifest/archive bytes before binding them; failures do not silently
manufacture a new success. Explicit negative observations use `coverage-record`.
`coverage-show` reconstructs stored evidence without live object/broker checks; it is
not an automatic source-health monitor. See the [coverage runbook](phase2-prerequisites.md#durable-expected-coverage-before-acquisition).

## Publication state machine

```mermaid
stateDiagram-v2
    [*] --> PENDING
    PENDING --> PUBLISHING
    PUBLISHING --> COMPLETE
```

Publication key: registered source version + pinned parsing contract + destination identity + replay epoch. Production incremental runs share a destination epoch; fresh deliberate replay uses an isolated epoch. Parser labels must resolve to the pinned code/artifact/schema contract, not mutable code bearing the same label. Existing transport IDs remain run independent.

| Boundary | Required evidence and durable action | Crash recovery |
| --- | --- | --- |
| Create `PENDING` | Registered source manifest, parsing-batch reference, destination incarnation and immutable input digest | Idempotent create; reject changed input under the same key |
| Enter `PUBLISHING` | Attempt owner, reproducible ordered accepted-row stream, total/accepted/rejected counts and output hashes | Regenerate from remote Bronze; verify identical parser output; resume durable contiguous accepted-row cursor |
| Send bounded batch | Track every record's accepted-stream index, source row/record ID and delivery disposition; multiple sends may be in flight inside the batch | Queue acceptance is not delivery; timeouts leave uncertainty; do not start a replacement while old sends can continue |
| Batch fully acknowledged | All batch callbacks successful and no batch send unresolved; transactionally advance contiguous cursor, counts and barrier vector | Kafka acknowledgement before SQL persistence may duplicate on replay; SQL failure does not undo Kafka delivery |
| Batch partial failure | Retain attempt dispositions/errors and last proven cursor; do not advance across failed/unresolved rows | Drain/terminate uncertain producer attempt; retry entire incomplete batch with stable IDs; acknowledged members may repeat |
| Enter `COMPLETE` | Cursor equals accepted count, every required row has a definitive successful delivery, all publication attempts are quiescent/resolved, final barrier evidence and counts are persisted together | If only finalization was lost, reconstruct from durable proven progress; an existing completion is returned without sending |

An accepted-row cursor is not a raw source-row number: rejections do not renumber source provenance. Counts distinguish delivery attempts from unique accepted occurrences. At-least-once retry safety relies on canonical deduplication; no end-to-end exactly-once claim follows.

### Producer publication barriers

For each destination topic/partition `p`, record the exclusive upper offset `P[p] = max(successful acknowledged offsets belonging to the publication) + 1` **only as a completed-publication barrier after all of the following hold**:

1. Every accepted source occurrence has a proven successful delivery under the pinned publication contract.
2. No earlier or concurrent send belonging to this publication remains in flight or unresolved, including previous attempts that could still append.
3. The producer has drained callbacks; the publication owner has accounted for every submitted send and prevented stale attempts from sending more.
4. The durable contiguous cursor covers the full accepted stream and the destination incarnation is unchanged.

A maximum offset by itself proves none of these. Out-of-order callbacks/multiple in-flight sends cannot justify skipping earlier records. Per-batch provisional maxima may be stored as progress, but are not completed-file barriers. Other publications may interleave offsets; the barrier is conservative, not an exclusive interval containing only this file.

On partial failure, drain and inspect callbacks; do not finalize with unresolved sends. If an attempt cannot be proven quiescent/accounted, leave its completion uncertain and use a controlled recovery publication epoch/destination once the old attempt is stopped. Do not invent missing offsets. A replay may create later duplicate occurrences; old barriers describe their original publication only, not all future replay copies.

Valid zero-row source files require explicit `COMPLETE`, zero counts, `valid_empty=true` and an empty barrier map. All-rejected nonempty files also have no valid-record offsets, but retain nonzero rejection counts and degraded quality; they are not genuine empty-source observations.

### Consumer processing barriers and incarnations

M04b establishes producer publication completion only. **M06 is deferred/future work** and must separately validate processing/checkpoint recovery. Define consumer `C[p]` as the exclusive offset through which every earlier input has reached its required durable processing outcome. Fetch position or consumer-group offset alone is not that proof. Coverage requires `C[p] >= P[p]` for each referenced partition, matching source versions/policy and the same destination incarnation, with quality/exclusions disclosed.

Record Kafka cluster ID, topic name and topic ID where supported, partition inventory and managed destination epoch. Bootstrap-server spelling is configuration, not incarnation. A broker process restart retaining the same log does not itself create a new incarnation. Topic deletion/recreation, changed cluster, restored/truncated logs or unprovable identity invalidates reuse of old barriers. If topic IDs are unavailable, require explicit managed epoch transitions and administrative evidence; uncertainty blocks completion claims. Detect partition-count/routing changes and reconcile rather than assuming identical ordering.

Offsets below current log start cannot be treated as consumed. Historical publication completion records remain historical evidence after retention, but cannot authorize current replay skipping or consumer recovery. Recover missing transport history from Bronze into an explicitly recorded epoch; never silently skip to latest.

### Loss of local progress

After local-directory loss, recover registered archives and pinned manifests from S3, load publication state from PostgreSQL, regenerate matching parse output and resume the durable cursor. Local files cannot override SQL completion. Import Phase 1 local progress only as evidence: verify archive identity and broker incarnation/retained records before trusting it. Otherwise replay conservatively; changing envelopes/identities requires versioned compatibility handling.

If control state is lost, restore its backup first. Progress beyond that recovery point is uncertain and may be republished under a controlled recovery epoch. S3 listings, source row counts and topic end offsets cannot reconstruct the lost acknowledgement map. Preserve the resulting duplication/reconciliation evidence.

## Canonical ownership and permissions

| Actor | Catalog/control permissions | Object permissions |
| --- | --- | --- |
| Canonical owner driver | Iceberg canonical commits via catalog API; application intents/receipts/revisions/acceptance | Read canonical/staging; canonical writes needed for managed jobs |
| Owner-managed Spark write executors | No independent commit/acceptance authority; avoid distributing driver SQL credentials | Data-file writes required by the owner's write job; no separate canonical publication |
| Independent staging workers | Read-only catalog metadata as needed; no canonical mutation or accepted-pointer writes | Canonical/Bronze reads and isolated staging writes only |
| Analytical readers | Read accepted-generation references; no mutation | Read referenced snapshots/data only |

Use separately scoped credentials and negative tests; split buckets if prefix authorization is insufficient. Catalog namespace names do not enforce authorization. Executors belong to the owner's trusted write job; independent jobs must never inherit those credentials.

A PostgreSQL lease/epoch can reject stale candidate acceptance but does not fence an Iceberg commit from a running old driver. Initially transfer ownership only after confirming the previous driver and write attempts have stopped, resolving unknown commits and preventing old credentials/tasks from continuing. If termination cannot be established, pause authoritative writes. Automated takeover is not claimed.

## Canonical operation and unknown-commit reconciliation

Operation identity binds exact inputs and policy: historical operations use frozen batch/manifest identity and versions; repairs add scope/input revision; future M06 operations add query epoch, batch ID and Kafka offset ranges. Each table step binds table UUID, action/input digest and stable step ID. Attempts are separate. An identity/input mismatch is rejected.

1. Persist operation intent, table-step plan, base snapshots and old/new contribution evidence needed for recovery before mutation. Pause dependent acceptance while an operation is unresolved.
2. Reduce source actions to one deterministic desired-state action per target key, considering all canonical partitions. Use supported Iceberg MERGE/delete/write APIs, not additive retry updates.
3. Attach operation/table-step/input identifiers to the **corresponding snapshot commit** through supported write metadata facilities. M04a must prove the actual write paths; a later table-property update is not equivalent evidence.
4. After commit, persist the resulting table UUID/snapshot/step receipt. Treat receipts as acknowledgements of Iceberg truth, not a second transaction log.
5. Once all steps reconcile, transactionally record the complete snapshot vector, dirty keys/revisions and operation completion in application control. Incomplete operations may have committed tables, but no dependent Gold generation is accepted.

Iceberg documents DataFrame snapshot properties and SQL `CommitMetadata`; support through the project's chosen Python/JVM integration and exact runtime must be tested. If a required path cannot attach/recover metadata, report a failed compatibility case and review a supported path before M04c relies on it. [Snapshot metadata API](https://iceberg.apache.org/docs/latest/spark-configuration/).

| Observed outcome | Required handling |
| --- | --- |
| Snapshot committed, SQL receipt missing | Refresh catalog, find operation/step metadata on canonical snapshot ancestry, verify table/input identity, recreate receipt |
| Commit timeout/connection loss | Mark unknown; do not treat as failure or blindly repeat append; stop later canonical mutation until reconciled |
| No matching snapshot | Prove prior attempt stopped and refresh the relevant retained history before idempotent retry; absence from only the current snapshot is insufficient |
| Successful no-op with no snapshot | Verify desired state at a pinned current snapshot and persist an explicit no-change receipt; do not invent a new snapshot |
| Some table steps committed | Reuse reconciled steps and finish missing deterministic steps; no cross-table rollback is assumed |
| Receipt references missing/divergent table or ancestry | Block dependent completion; investigate restore/rollback/expiry mismatch; do not repair pointers by SQL |
| Evidence expired or outcome still ambiguous | Fail closed and require explicit repair/rebuild; preserve evidence instead of guessing |

Compaction/rebuild/schema operations use the same owner and retention protection. Snapshot IDs are table-scoped, so UUID plus ID is required. A receipt's existence alone cannot establish canonical state after restore or explicit rollback.

## Gold generation publication

Generation states are `PLANNED → STAGED → VALIDATED → ACCEPTED`, with rejected/superseded outcomes. Later serving export/activation remains outside this storage phase. Existing per-window publication heads are special cases or members of an explicitly coherent generation scope.

1. Freeze the exact Silver snapshot vector, revision vector, baseline, clock, scope and expected previous accepted head. New inputs produce a new plan, never silent mutation of a retry.
2. Compute and commit every required Gold table output, retaining stable generation identity and idempotent row keys. Reconcile unknown commits as above; do not blindly append candidates twice.
3. Validate complete dimensional-key uniqueness, counts/logical hashes, denominator/coverage rules and explicit empty outputs. Persist the immutable generation manifest and verify referenced snapshots exist.
4. In one application PostgreSQL transaction, check authority epoch, expected previous head, current input/completeness revisions and validation evidence; register acceptance and advance the scope's pointer. A stale plan remains unaccepted even if its objects exist. For a coherent multi-scope release, update the release pointer transactionally to the complete manifest.
5. Readers resolve the accepted pointer once per analytical request, then read every table at the recorded snapshot and generation filter. Preserve referenced snapshots for active readers. Never independently resolve each table's latest snapshot.

If a crash interrupts table writes or manifest registration, the prior accepted generation stays visible. A crash after acceptance but before response is resolved by generation ID. PostgreSQL acceptance cannot make missing objects valid: storage/catalog failure produces an explicit unavailable read, not a partial fallback to unrelated snapshots.

An accepted-pointer reader contract provides coherent application visibility; a direct read of current Gold tables can include candidates and has no such guarantee. Acceptance and downstream serving visibility are distinct.

### Late correction dependencies

Keep valid late facts in Silver. For changed observation time `t` and width `W`, mark aligned ends `t < T <= t + W`; corrections use the union of old/new times/dimensions. Recompute the whole dimensional payload and denominator, including disappearing dimensions/empty results. Source-gap recovery, conflict/retraction and coverage/quality changes also invalidate dependent outputs even without added fact rows.

Record durable dirty work and increment input/completeness revisions; pending canonical operations block dependent acceptance. M05 implements bounded enumeration/repair. Continuous scheduling and checkpoint coupling belong to future M06. The proposed two-hour hot horizon in [window computation](../../docs/architecture/window_computation.md) is an initial hypothesis about window-end age, not a rule for discarding old facts or ignoring their effect on current 24h windows.

Track baseline dependencies on exact training windows/snapshots. A changed training window invalidates affected baseline candidates/versions for corrected results, then their dependent scores. Produce new immutable baseline and generation versions. Keep original accepted as-of versions and availability schedule for reproducible historical evaluation; never use later available knowledge as though it was available then. Show pending-correction status on the last accepted as-of result until replacement is accepted. Retain the existing [baseline cutoff/formula](../../docs/project/business_problem.md#baseline-and-burst-proposal); no new formula is defined here.

## Backup and restore

Back up catalog and application control separately as logical responsibilities, even on one server. Record PostgreSQL backup/recovery positions, table UUID/snapshot vectors, manifest digests and protected object references. Persist all object-store metadata/data directories required by the selected backend. An object-only copy does not restore catalog registration; a database-only restore cannot recreate deleted files.

Initially perform a quiesced prototype backup across both SQL stores and the required object state, then restore into a disposable environment. A live backup design, recovery point/time objectives and durations remain pending measurement/review. Coordinate expiry so backup-referenced snapshots/files survive the restore horizon.

After restore, stop owners/publishers, validate objects and snapshot ancestry, reconcile receipts/intents/accepted pointers, then resume. Do not assume control and catalog restored to matching external commits. Uncertain post-backup publication may duplicate; unknown canonical outcomes require the snapshot protocol. Test explicit mismatches rather than claiming atomic backup across systems.

## Required failure coverage

The [implementation matrix](implementation-plan.md) assigns cases. Cover interrupted download/upload/verification/registration; manifest-only orphans; missing/corrupt registered objects; partial/out-of-order/unresolved sends; acknowledgement before progress commit; empty/all-rejected files; local-state loss; topic recreation/retention; denied worker writes; stopped-owner transfer; unknown/no-op/multi-step commits; receipt/catalog mismatch; partial Gold outputs; stale acceptance; empty/disappearing dimensions; late baseline invalidation; protected maintenance and restore. Consumer processing/checkpoint recovery is a separate future M06 test obligation.
