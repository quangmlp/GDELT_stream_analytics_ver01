# Independent module reassessment — M01–M08

## Local E2E evidence — 2026-12-04

The dedicated [local E2E report](local_e2e_verification.md) concludes **PASS WITH
QUALIFICATIONS** under corrected artifact `661a40789feba11b1bd59e062863a5cbd3ebd2c8a927bf2118edbb2cde7bea73`.
R09's Python RDD worker-launcher default defect is corrected and native-tested,
including preservation of an explicit override. The failed old-artifact attempt is
retained; qualification uses fresh bindings.

| Module boundary newly qualified | Updated scope / overall status |
| --- | --- |
| M04 typed quarantine and late business-key disputes | Real S3/JDBC archive/stream comparison reconciles parser/typed-reject evidence and preserves all disputed occurrences; overall **PARTIALLY VERIFIED** (restore/maintenance remain) |
| M06 integrated correction/recovery | Source-to-serving replay/duplicates, idle advancement, late fact/training repair and controlled acceptance recovery match Bronze reference; overall **PARTIALLY VERIFIED** (hard infrastructure failures/unavailable-ID native coverage remain) |
| M07 actual empty-output replacement | Native accepted Gold with empty baselines/bursts activates without exposing stale dimensions; independent reference-to-reader projections match; overall **PARTIALLY VERIFIED** (generic all-output-empty, service-loss/replicas remain) |

M05's overall status remains PARTIALLY VERIFIED. No M08/UI requalification or
Phase 6 readiness claim is made. Source/revision/eligibility details, commands,
identities and limitations belong to the dedicated report; earlier evidence below
is preserved as dated history.

## Focused native M06/M07 requalification — 2026-11-29 (current assessment)

**The requested local recovery/export boundaries pass after one minimal catalog
compatibility correction. M04, M06 and M07 remain PARTIALLY VERIFIED overall.**
This section supersedes affected status/next-action statements in the historical
sections below; their observations and failed runs are retained.

The unchanged exact reference Ubuntu OpenJDK
`17.0.21.0.3+1-1-26.04.1-Ubuntu` was used with Spark 4.1.3, Iceberg 1.12.0, native
Kafka, PostgreSQL/JDBC catalog, S3-compatible storage and ClickHouse. New isolated
source/query/checkpoint/publication bindings were created. The final processing
artifact is `825a73582662f55b618a2fbd2214d0ae93a70dc0fa96f20c88f55974ee04343e`;
M07 serving artifact is `875b133a29ae7825a079af1412587b6609aaaad9ad9fa31e0273e2261559b87d`.
Existing user datasets, bindings, checkpoints and accepted generations were preserved.

### M06 recovery matrix

Each case starts with its own empty namespace/checkpoint, consumes the same frozen
Bronze-backed publication inventory, records native durable state and a controlled
fault, confirms stopped tasks/process, explicitly releases only that fixture owner,
then restarts and retries with the same frozen binding.

| Interruption | Durable state at fault | Observed recovery / assessment |
| --- | --- | --- |
| `AFTER_SILVER` | Silver head committed; no query completion or Gold head; checkpoint batch not acknowledged | **VERIFIED within fixture**: retry reconciles facts/completion and accepts Gold; subsequent retry changes neither query evidence nor accepted head |
| `COMPLETION_PLANNED` | Silver committed; completion intent written before transaction; no finalized query or Gold head | **VERIFIED within fixture**: retry completes source evidence once, accepts Gold, then remains stable |
| `GOLD:windows` | All 1,542 sources complete; windows receipt persisted; generation incomplete, no accepted head | **VERIFIED within fixture**: same generation/claim completes; no partial acceptance or extra logical effects |
| `GOLD:accepted` | Gold accepted, but scope finalization/checkpoint acknowledgement not returned | **VERIFIED within fixture**: restart reuses that exact accepted generation and finishes acknowledgement; retry leaves query/head unchanged |

Every recovered case matches the independent direct-Bronze rebuild: 164 observations,
1 event, 1 mention, 162 GKG, zero quarantine; Gold 132 windows, 24 baselines and
24 bursts. All 1,542 source versions complete. Claims, operations, scope and accepted
heads agree; final canonical owner is STOPPED and no operations remain unfinished.
Timer advancement at T+15 and T+30 minutes changed endpoint scope without changing
processed Kafka offsets. Two late sources triggered a durable repair including
28-day training dependencies; revision 2 completed, with independently checked
positive scores at all three widths. Late repair was exercised separately from the
four fault cases; interruption *inside that repair* was not tested here.

### M07 boundary matrix

Primary exports use actual accepted Gold from the above running M06 path, not
constructed Gold rows or fabricated accepted heads.

| Boundary | Native result / assessment |
| --- | --- |
| Acceptance and pinned export | **VERIFIED within fixture**: complete G1/G2 snapshots resolve the intended generation; old G1 snapshot hashes still agree after G2 commits |
| Payload verification | **VERIFIED within fixture**: Source validation and all three ClickHouse projected payload digests agree; G1 98/18/18 rows, G2 132/24/24 |
| Persisted SQL authorization | **VERIFIED within fixture**: AUTHORIZED survives process exit; a fresh process resumes it. Separate resumes cannot activate PLANNED or VALIDATED-only exports |
| Partial publication | **VERIFIED within fixture**: initial partial staging exposes no release; partial G2 staging retains complete G1 |
| Activation / lost response | **VERIFIED within fixture**: fault after G2 marker exposes complete G2; fresh resume and retry keep publication/sequence 2 stable |
| Reader visibility | **VERIFIED within fixture**: all three active relations match the complete selected release; released G1 and G2 also remain readable by pinned publication ID; replaying an older authorized marker does not supersede G2 |

These are distinct checks of acceptance, export, SQL authorization, activation and
reader visibility. Multiple independent unpinned reader queries are not a
transactional snapshot; clients pin the publication ID for coherent multi-query reads.

### Finding, remaining gaps and next action

**R08 — CONFIRMED DEFECT, corrected and reverified:** the earlier occurrence fix used
Spark's view-aware `catalog.tableExists`. On the deployed JDBC catalog without view
support, the missing-table check throws before first Silver commit. The smallest
correction uses the existing Iceberg catalog's table-only existence API. No catalog
schema migration, dependency change or guard relaxation was made. A native two-process
JDBC occurrence regression passes; all final M06/M07 runs use the corrected artifact
and new bindings. The failed old-artifact run and safe stopped-owner recovery are
retained. Contract semantics for occurrence conflicts remain unchanged.

| Module / remaining limitation | Current assessment |
| --- | --- |
| M04 | **PARTIALLY VERIFIED**: new real S3/JDBC writes, pinned reads and cross-process recovery pass; complete backup/restore/maintenance qualification remains outside this run |
| M06 | **PARTIALLY VERIFIED**: requested controlled boundaries, repair, idle advancement and Bronze parity pass locally; abrupt process/service loss and native unavailable-topic-ID fallback remain unqualified |
| M07 | **PARTIALLY VERIFIED**: actual native export/authorization/activation boundaries pass locally; service-loss/replica behavior and actual empty-output export were not exercised |
| R03 reference limitation | Unchanged: fixture is parser-clean; rejected-row archive/transport evidence-equivalence remains unresolved |
| Infrastructure | No blocker for these scenarios. Broker/SeaweedFS container image digests were not captured because infrastructure management is user-owned |

**Recommended next action:** a separately authorized local E2E correctness gate on
this explicitly qualified clean reference scope, with fresh bindings and an explicit
policy for any rejected-row comparison. This evidence is sufficient to proceed to
that separate gate; it does not establish full-system correctness, distributed
failure tolerance, or Phase 6 readiness. No E2E runner, Phase 6 experiment,
Docker/Compose/Kubernetes/sudo command, commit or push ran.

Exact commands, identities, expected/actual results and retained raw state are in the
[execution addendum](module_reassessment_evidence.md#focused-native-m06m07-requalification--2026-11-29).

## Occurrence and topic identity fixes — 2026-11-29 (latest)

R04 is corrected in `storage/silver.py`: the old comparison saw only rows in one
incoming frame, while occurrence MERGE ignored matches. Validation now compares
incoming occurrences with both persisted observations and quarantine under the
canonical lock, held through commit. This occurs before owner/operation allocation
and before returning a completed retry. Definite conflicts reject without modifying
prior rows, heads, receipts or owner state. It does not overwrite or resolve them.

The same within/across-batch rule compares all normalized fields except operational
ingestion time. Known raw-byte copies must match; a missing transport copy is allowed
under the existing Bronze-provenance contract. Source fields/provenance/rejection
still compare. This preserves valid replay at a new ingestion clock, archive versus
transport typed-reject evidence, and separate business-key dispute semantics.
See the clarified [storage contract](../../storage/docs/data-contracts.md).

R06 now captures/validates broker IDs using a shared `describe_topics` reader in
`ingestion/publisher/kafka.py`, used by durable producer destination capture and M06
preflight. The connector fixture also freezes IDs and invokes actual preflight.
Available IDs must match regardless of managed epoch. A known ID becoming unavailable
fails closed. Missing API, explicitly unsupported capability, or absent/zero ID uses
`unavailable`; that path requires a managed epoch. Other metadata/auth/timeout errors
propagate. Per-topic unsupported responses do not discard other available IDs.

**Compatibility:** old unbound/`unavailable` contracts encountering available IDs
are rejected, since their original identity cannot be reconstructed safely. Stop and
reconcile/replay under an explicitly reviewed new epoch and frozen binding. Producer
publication fingerprints likewise refuse mismatch. No existing progress or checkpoint
is rewritten, and no recovery silently starts at latest. When IDs truly remain
unavailable, epoch plus existing cluster/partition/offset/binding checks remain a
fallback; an unchanged epoch alone is not evidence of unchanged broker data.

Focused regressions are in `tests/test_occurrence_native.py`, `test_topic_native.py`,
`test_topic_ids.py` and updated `test_remediation.py`. Native evidence covers real
SQL/Iceberg cross-process rejection/persistence/reprocessing, actual production
destination capture, same-topic restart, and stale-ID rejection after recreating only
a new empty test topic with the **same managed epoch**. Available-ID connector restart
also executes real Spark/Kafka checkpoints. Unsupported capability cases are unit
tests, not claimed as native evidence on this ID-capable broker.

| Boundary / finding | Updated assessment |
| --- | --- |
| R04 cross-batch rejection | **VERIFIED in focused native regression**; original confirmed defect corrected |
| R06 available identity capture/restart/recreation | **VERIFIED in focused native regression** |
| R06 unavailable-ID fallback | **PARTIALLY VERIFIED**; focused unit cases pass, no unsupported-capability broker was deployed |
| M04 overall | **PARTIALLY VERIFIED**; corrected native occurrence boundary does not establish full S3/catalog restore/maintenance qualification |
| M06 overall | **PARTIALLY VERIFIED**; connector and identity checks do not replace integrated canonical/Gold claims, repair and hard-failure recovery evidence |
| M07 overall | **PARTIALLY VERIFIED**, unchanged; no new serving/export claim |

Exact runs and retained failed invocation are in the
[execution evidence](module_reassessment_evidence.md#occurrence-and-topic-identity-fixes--2026-11-29).
Native fixtures use the unchanged exact project-local reference JDK. Existing data,
checkpoints, source artifacts, user changes and Phase 6 planning were preserved.
New code artifacts require newly frozen execution bindings, not reuse of old ones.
No Docker, full E2E, Phase 6 experiment, commit or push occurred.

Java policy remains a **separate proposed follow-up**: qualify Java 17 maintenance
builds against dependency requirements and native regressions, record exact vendor/
build/configuration per run, and retain the exact reference runtime. No Java pin or
guard was changed here. Remaining work is integrated M06/M07 boundary qualification,
unavailable-capability native coverage when a suitable broker is available, and the
previously recorded broader restore/reference/history gaps.

## Native continuation — 2026-11-29 (latest assessment)

The exact runtime is restored project-locally and the native gate passes. New
isolated native execution confirms R04's rejection defect; it does not establish
wrong analytical totals. No production code, runtime pin or guard was changed in
this continuation. Earlier remediation changes and user work remain intact.
See [native execution evidence](module_reassessment_evidence.md#native-continuation--2026-11-29)
for commands, package provenance, actual state and limits.

| Finding/boundary | Assessment | Native evidence |
| --- | --- | --- |
| R01 exact runtime | **VERIFIED — blocker resolved** | Ubuntu OpenJDK `17.0.21.0.3+1-1-26.04.1-Ubuntu`, official retained package hashes, unchanged guard, successful native MERGE test |
| R04 unequal occurrence across batches | **CONFIRMED DEFECT** | Actual `Silver.apply` over native Iceberg and PostgreSQL rejects unequal occurrences together, but completes a later conflicting batch without rejection. Persisted original stays VALID; one observation remains. Retrying the conflicting operation repeats that completed disposition |
| M04 application restart/persistence | **VERIFIED within fixture boundary** | Separate JVM/process reopens SQL head and native Iceberg snapshots; identical operation reuses receipts; consistent second batch retains one observation/event |
| M06 connector restart/checkpoint | **VERIFIED within connector boundary** | Two processes, same native checkpoint: 12 records in four micro-batches each; three partitions advance 0→4→8; incompatible binding rejected |
| M06 native source/epoch preflight | **PARTIALLY VERIFIED** | Actual broker cluster mismatch/out-of-range offsets reject; persistent binding rejects changed managed epoch. Native recreation changes topic ID, but unchanged `unavailable` fingerprint/epoch still passes preflight |
| M07 publication-state persistence/recovery | **VERIFIED within fixture boundary** | Real PostgreSQL authorization survives process exit; next process activates verified real ClickHouse staging. Two retries preserve sequence/publication and one logical visible row |
| Integrated M06 canonical/Gold fault recovery; full M07 native Gold export | **NOT VERIFIED in this continuation** | Connector and publication protocol tested independently; no full pipeline was run |

**Updated module assessments:** M04 **PARTIALLY VERIFIED with a CONFIRMED DEFECT**;
M06 **PARTIALLY VERIFIED**; M07 **PARTIALLY VERIFIED**. Native boundary successes do
not close complete restore, integrated canonical/Gold recovery or full export gaps.
The native Silver fixture uses file-backed Iceberg and actual SQL control; it does
not requalify S3/JDBC-catalog deployment. The M07 fixture starts from synthetic
accepted-head/manifest inputs, not a newly computed M05 generation.

R04's expected rejection is explicit in `storage/docs/data-contracts.md`. Changing
the action-country source field while holding occurrence identity and ingestion
timestamp fixed removes operational-timestamp ambiguity from this reproduction.
The incoming-only duplicate comparison does not compare with persisted occurrences;
the occurrence MERGE inserts unmatched IDs and checks presence, so the later unequal
payload is ignored. Business-key dispute semantics are separate. No fix was applied.
Recommended remediation: validate immutable occurrence content against persisted
observations/quarantine under ownership before any commit; explicitly settle the
comparison treatment of operational timestamps and rejected-row evidence, then
rerun this native regression. Do not change business-key resolution rules implicitly.

**Correction to the earlier metadata conclusion:** the installed client's
`list_topics` metadata lacks IDs, but actual `describe_topics` responses expose IDs.
The application currently uses the former API for producer fingerprints and restart
checks. A known-ID contract fails closed as unverifiable on that path even before
recreation; an `unavailable` contract cannot distinguish recreation without an
externally changed epoch. The native test deleted/recreated only its own new empty
topic and observed distinct IDs. No analytical consumption or loss was tested on
that topic. This is evidence of the current fallback limitation/application API gap,
not a demonstrated data-loss defect. Review use of `describe_topics` consistently on
both fingerprint creation and validation; retain an explicit fallback when unavailable.

### Why Java was pinned, and whether it can be flexible

History (`2f55c8f`, 2026-11-21) changed the pin from `17.0.20.1+1` to the then-tested
Ubuntu build. The storage runbook says its tested build became the exact pin.
This supports reproducibility and conservative qualification; no inspected evidence
establishes a functional need for this precise Ubuntu patch build.
[Spark 4.1.3 supports Java 17/21](https://spark.apache.org/docs/4.1.3/), without this
distribution patch requirement. That does not certify every maintenance update for
the complete storage/connector stack.

**Recommendation, not an adopted change:** retain an exact reference-runtime lock
for reproducing runs, while admitting qualified Java 17 maintenance builds under a
reviewed support policy and recording exact vendor/build/configuration per run.
The current system build needs native qualification under that policy before it is
accepted. Do not treat exact-string equality as a complete environment fingerprint:
the extracted packages initially linked to host configuration; final reference runs
use their matching project-local configuration. No policy, pin or guard was relaxed.

Next work is R04 remediation and the metadata-API/epoch decision, followed by focused
native regression and integrated M06/M07 boundary checks. No E2E or Phase 6 work,
Docker command, existing-dataset cleanup, commit or push occurred.

## Remediation addendum — 2026-11-29 (supersedes affected statuses below)

This is focused remediation, not another audit. Original observations below remain
the dated pre-fix evidence. Exact commands/results are appended to the companion
[execution report](module_reassessment_evidence.md).

| Finding | Classification and disposition | Updated scope/status |
| --- | --- | --- |
| R01 | Environment blocker persists. Pinned Java build absent from inspected installations/caches and apt package inventory; native gate again fails before assertions. Pin/guard unchanged | M04/native M06/M07 remain PARTIALLY VERIFIED |
| R02 | Confirmed representation defect corrected in `normalize_parsed`: parser-accepted collections above INT max become typed rejects before projected assignment. Source parser range, valid existing IDs and physical schema unchanged | M02 PARTIALLY VERIFIED: focused unit and actual Spark row-schema regression; native persistence blocked |
| R04 | Unresolved correctness concern. Contract explicitly says unequal payloads under one occurrence ID fail; incoming-only check and insert-only occurrence MERGE warrant a native two-batch regression. No native corruption has been demonstrated; no speculative Silver mutation added | M04/M06 PARTIALLY VERIFIED |
| R06 | Confirmed preflight comparison omission corrected for available frozen topic IDs, including fail-closed missing current ID. Mocked comparison evidence does not confirm native data loss. Live metadata has no topic-ID attribute on this client; managed epochs remain necessary | M06 PARTIALLY VERIFIED; native recreated-topic recovery blocked |
| R05 | Diagnostic defect corrected. Owner explicitly approved null/empty/whitespace-only as missing, without changing stored strings. Actual Spark tests include Unicode whitespace, meaningful padded names, non-WEB and disputed rows | M05 PARTIALLY VERIFIED: diagnostic and numerical checks pass; native manifest persistence blocked |
| R03 | Reference/contract limitation remains; dirty-row evidence-equivalence policy has not been decided or changed | Unresolved; no dirty-corpus parity claim |
| R07 | Deferred qualification evidence, outside this remediation | Unchanged |

The collection guard quarantines before setting `collection_id`, so rejected rows
also fit Silver's physical schema. Exact source fields/raw archive evidence survive;
Kafka typed rejects retain Bronze provenance under the established contract. Parser
semantics and table schema do not change. Code artifacts change, so existing frozen
execution bindings must not be reused with this code; freeze fresh inputs for future
native tests. Existing data and historical manifests were not rewritten.

The source-name diagnostic uses Unicode `str.strip` only to classify missingness;
it never writes back trimmed names. The predicate remains restricted to VALID WEB
rows. Commit/repair state tests mock this Spark-specific counter; a separate actual
Spark regression tests the real counter and unchanged input strings.

Next: supply the exact pinned JDK (or its trusted package/archive location), configure
it process-locally, then run isolated occurrence-conflict, canonical/quarantine,
manifest and M06 restart/recovery checks. No end-to-end or Phase 6 run is authorized
by this addendum. No Docker commands, existing-data deletion, commit or push occurred.

## Original reassessment (before remediation)

Assessment date: **2026-11-29**. Overall: **PARTIALLY VERIFIED, with specific failed
behaviors**. The tested analytical counts and scores agree with independent
expectations. Fresh module checks also reproduce a collection-ID schema mismatch
and an input-quality diagnostic defect. Native storage/streaming verification remains
blocked by Java version drift. Proceed with remediation and module qualification
before requesting another end-to-end gate or Phase 6 execution.

This assessment uses [AGENTS.md](../../AGENTS.md), [problem.md](../../problem.md),
accepted [ADR-001](../architecture/adr/ADR-001-spark-hybrid-baseline.md) and
[ADR-002](../architecture/adr/ADR-002-prototype-bronze-append-only.md),
[module responsibilities](../architecture/component_responsibilities.md),
[data flow](../architecture/data_flow.md),
[roadmap](../planning/development_roadmap.md), module contracts, implementation and
tests. The coursework statement supplies context; accepted module contracts define
the boundaries tested here. This report supplements the earlier
[audit](end_to_end_correctness_audit.md), without rewriting its historical results.

Code revision: `343b8a6b25cc7e408da8c0337add1b61e5cc0c95`.
M01–M06 artifact digest remains
`596e56529978b64f3c2cc8e37c4e9c966ecb93e1c2048729d0fc87a20b8f0a8f`.
No production code/configuration, existing data, architecture or Phase 6 planning was
changed. No Docker commands, full-pipeline runs, performance experiments, commits
or pushes were performed. Tests used new isolated resources; existing user changes
were preserved. Only verification documents and owner-authorized `lessons.md` were
edited; generated test evidence is separate.

## Status and evidence standard

`VERIFIED` means important behaviors have sufficient evidence within the stated
local boundary, not that the entire original project acceptance is complete.
`PARTIALLY VERIFIED` means important execution/coverage gaps remain. `NOT VERIFIED`
means insufficient execution evidence. `FAILED` identifies a reproduced behavior
that violates its contract; it does not mean every function in that module fails.
Environment failures are blockers, not application defects. Mocked dependencies and
fresh reads of retained outputs are explicitly distinguished from new native runs.

| Module | Assessment | Decisive evidence / limitation |
| --- | --- | --- |
| M01 acquisition | **VERIFIED**, tested local scope | Discovery/download/error fixtures; six retained source archives reread and checked. No fresh upstream HTTP campaign |
| M02 parsing/normalization | **FAILED**, collection-ID representation boundary | Normal parsing/provenance passes, including 8,559 real rows; accepted large collection IDs fail actual Silver-schema row creation |
| M03 publication/replay | **VERIFIED**, standalone local broker scope | Four real Kafka tests plus acknowledgement, partial-retry, queue saturation and unresolved-delivery checks. Durable SQL/S3 handoff belongs to M04 |
| M04 storage/history | **PARTIALLY VERIFIED** | Actual SQL reconstruction/constraints and Bronze read integrity pass; fresh native MERGE/rebuild/receipt recovery blocked |
| M05 analytics | **FAILED**, missing-source diagnostic only | Core numerical checks, all-width ties and retained scoring arithmetic pass; blank-source quality counter fails. Native generation persistence remains partly verified |
| M06 incremental/recovery | **PARTIALLY VERIFIED** | Envelope/offset/completion/dispatcher checks pass; source-incarnation validator gap and native recovery/conflict gaps remain |
| M07 serving publication | **PARTIALLY VERIFIED** | Real ClickHouse staging/visibility/retry protocol and Spark UTC export pass; upstream authority is mocked in fresh protocol checks |
| M08 dashboard | **VERIFIED**, tested local dashboard scope | Both real-data and positive-fixture Grafana query/value checks; fresh Firefox smoke. Exhaustive visual interactions remain untested |

The M02/M05 ratings deliberately expose failed behaviors that the earlier audit's
broader local-scope ratings did not classify as module failures. M05's diagnostic
failure is **not** evidence of wrong event counts, burst scores or ranks.

## Execution summary

Exact commands, fixture definitions, skips, failed attempts, raw artifact locations
and reproduction details are in [module execution evidence](module_reassessment_evidence.md).

- Fresh core suite: **153 discovered, 130 passed, 23 skipped**. Serving suite:
  **17 discovered, 15 passed, 2 skipped**.
- Separate opt-in runs: M05 **8/8 passed**, serving UTC **4/4 passed**, actual Kafka
  **4/4 passed**, actual PostgreSQL contract **1/1 passed**. These overlap discovery
  and are not additive unique-test totals.
- Additional synthetic probes exercised actual Spark schema creation and full
  `Gold.compute`; publisher backpressure and M06 malformed-input/source guards used
  controlled doubles. Characterization success reproduces defects; it is not a fix.
- Nine isolated real ClickHouse protocol assertions passed. Six retained archives
  yielded **8,559** parser/typed-accepted rows and unique occurrence IDs. Fresh
  read-only arithmetic matched **18** retained X/Y burst rows across three releases.
- Grafana 12.2.0 passed **22 panel/filter checks per fixture**, plus empty and absent
  scope checks, for both real and positive fixtures. Browser smoke passed separately.
- Native MERGE: **one ERROR before assertions**, exact JVM mismatch. Initial socket
  sandbox failures were rerun with permitted loopback access; they are not code failures.

## M01 — Source discovery and download

**Design and implementation.** [Ingestion design](../../ingestion/DESIGN.md),
`downloader/{sources,http}.py`, `validator/integrity.py`, `coordinator.py` and
`storage/bronze/local.py` implement six-stream quarter-hour selection, independent
manifest snapshots, bounded HTTP retries, ZIP/CRC/size/MD5/SHA-256 checks, retained
invalid bytes, content-addressed local archives and conflict-aware registration.
Missing/unavailable intervals remain distinct from valid empty sources.

**Verified.** `test_ingestion`, `test_runtime`, archive-validation and Bronze tests
cover malformed manifests, bare directory entries, missing intervals, partial HTTP
responses/timeouts, retry/resume, bad/multiple ZIP members, empty input, conflicting
content and interrupted registration/parsing. Actual retained remote archive reads
checked SHA-256/length and read every member row with current parsers.

**Limits/action.** HTTP failure behavior is exercised with injected responses, not a
fresh official-source download. Remote evidence is a retained one-slot sample, not
an availability/volume profile. Bounded scans require external scheduling; a
continuous acquisition service is not implemented. Keep this local acceptance;
profile/freeze broader real input when that work is authorized.

## M02 — Parsers, normalization and identities

**Design and implementation.** `ingestion/parsers/{events,common,models}.py` and
`storage/normalize.py` preserve strict UTF-8, 61/16/27-field layouts, lexical codes,
UTC observation times, original source fields and provenance. Typed normalization
adds versioned occurrence/business/equality identities, numeric/domain/geography
checks, deduplicated exact labels and explicit rejects. This is deliberately a
bounded projection, not entity resolution or a complete semantic taxonomy mapper.

**Verified.** Events and Mentions/GKG parser tests cover terminators/trailing blanks,
invalid encoding/width/required values, leading zeros, timestamps and determinism.
Storage/envelope tests cover typed equality, unknown geography, out-of-range latitude
and clean archive/transport projection parity. Current parsers and normalization
accepted all 8,559 retained real rows: 2,380 Events, 3,878 Mentions, 2,301 GKG, with
preserved provenance and no conflicting business-key payloads in that sample.

**Failed/action — R02.** Both collection parsers accept positive signed-64-bit IDs;
normalization leaves them accepted, but Silver's `collection_id INT` cannot represent
`2147483648` or `9223372036854775807`. Actual `createDataFrame(..., SCHEMA)` raises
`VALUE_OUT_OF_BOUNDS` for both datasets and both archive/envelope projections;
`1` and `2147483647` pass. A row can therefore stop materialization instead of becoming
a representable fact or explicit quarantine result. Reconcile the normalization and
physical-type contract, with regression coverage, before native requalification.

**Other limits.** Dirty typed rejects have different `raw_b64` representations on
archive and transport paths (R03). No such defect was observed in the retained clean
sample; exhaustive source-field/domain coverage is not established.

## M03 — Kafka publication and replay

**Design and implementation.** `publisher/{kafka,archives,parsing}.py` and
`replay/{sources,rate}.py` produce stable row IDs/routing, callback-based receipts,
fully acknowledged batch checkpoints, frozen resumable selections and monotonic
enqueue pacing. Parser rejects stay in Bronze/local evidence. Delivery across
restarts is at-least-once; source-row identity is not business deduplication.

**Verified.** Real broker tests used three-partition isolated topics and local source
fixtures: six accepted/six rejected rows, all dataset/feed routes, paced replay,
no resend on completed resume/repeated incremental scan, one acknowledged record
then interruption followed by five on resume, unavailable broker without committed
progress, and invalid/missing/unavailable files. Topics were retained by disabling
only test cleanup. Additional producer doubles verified temporary full-queue retry,
bounded permanent saturation, unresolved-flush rejection of further sends, and no
catch-up pacing burst after a stall. Partial acknowledgement tests retry the whole
uncommitted batch and preserve duplicate-attempt accounting.

**Limits/action.** High-rate sustained backpressure and broker restart/retention are
not newly exercised. Standalone filesystem progress is not durable M04 producer
barrier evidence or consumer completion. Keep those qualifications separate; no new
delivery guarantee or performance claim is warranted.

## M04 — Durable Bronze, control and canonical Silver

**Design and implementation.** `objects.py`, `bronze/remote.py`, `publication.py`,
`coverage.py`, `control.py`, `silver.py`, `spark.py` and control SQL implement
verified-before-registration Bronze, frozen versions, producer barriers, reconstructible
coverage, persistent owner fencing, per-table commit evidence, completed snapshot
vectors, business-key disputes and isolated rebuild activation. Bronze is application
append-only under ADR-002; physical objects alone do not supply a global transaction.

**Verified.** Offline boundary tests exercise acquisition/manifest gaps, conflicting
bytes, partial receipts, unknown outcomes, UUID/lineage guards and rebuild selection
with doubles. Actual PostgreSQL in new schema `p2_contract_9b90c0eaed5a44cf` passed
committed reconnect reconstruction, immutable selection/monotonic revision checks,
malformed-row rejection, concurrent-lock exclusion and fixture-table privilege checks.
Existing S3 archives were read and verified; no existing object was changed.

**Unverified/action.** R01 blocks fresh native MERGE, deduplication/dispute transitions,
snapshot rereads, rebuild parity and commit/receipt recovery. SQL tests use object
doubles, not actual SQL/S3 failure transactions. R04 remains an unconfirmed
cross-batch occurrence-payload risk. Retained Phase 2/3 native results support prior
local behavior, not current-runtime acceptance. Full catalog/control/object restore,
protected maintenance and broad authorization/failure qualification remain incomplete.
Resolve runtime and run isolated native cases before new integration work.

## M05 — Analytical windows, baselines and Gold acceptance

**Design and implementation.** `storage/gold.py` is the sole A01–A07 calculation
authority: VALID populations, exact distinct events/documents/pairs, half-open
observation-time 15m/1h/24h windows, country/category/HHI/coordinate views, 28-day daily
comparison endpoints, eligible-history zeros, minimum support and stable burst ranks.
`repairs.py` tracks conservative full-scope dependency revisions. `Gold.run` writes
three outputs and a verified manifest before conditional accepted-head replacement.

**Verified.** Existing numerical Spark tests independently check populations,
boundaries, repeated documents, disputed-event exclusion, unknown geography,
zero/missing distinctions, historical support, score floors and complete empty outputs.
New `Gold.compute` fixtures place events exactly at T and at each left boundary:
expected counts are **1/2/3** for 15m/1h/24h. Ten of twenty WEB documents carry X/Y;
seven eligible historical windows have neither label. Every width yields support 7,
expected 0, excess 10, score 5000 and ranks X=1/Y=2, identically after reversing input
and repartitioning. This closes the earlier audit's unexecuted exact-tie check.
Separate hand arithmetic matches all 18 retained initial/corrected X/Y score rows.
Acceptance/stale-input/partial-output tests use mocked native commits.

**Failed/action — R05.** For both valid WEB Mentions and GKG rows with blank source
names, the actual manifest predicate counts **0**, while one name is missing.
`source_name IS NULL` omits the preserved `''` value. Correct this quality diagnostic
and test blank/null/nonblank inputs. No observed analytical count/score/rank mismatch
follows from it. Full native manifest generation was not rerun.

**Limits.** Persistence/acceptance recovery is blocked by R01. The real sample has no
eligible training support; synthetic positive scoring does not qualify representative
real historical detection. Global degradation on quarantined/disputed input is the
documented conservative policy, not a newly discovered defect.

## M06 — Incremental processing, completion and recovery

**Design and implementation.** `processing/streaming/` binds Kafka/checkpoint/artifact
identity, reads pinned offset-log boundaries, validates envelopes, applies shared
Silver/M05, certifies consumed sources using digests/barriers, serializes timer/batch
work, and persists plans/claims/repairs before accepted Gold. It processes a frozen
inventory and declared endpoints, including scheduled endpoints through a supplied
clock. It is not an unbounded acquisition scheduler. Late facts remain available;
bounded recomputation replaces the declared scope rather than dropping late data.

**Verified.** Fresh tests cover altered envelope/schema/provenance rejection, parser
projection parity, incompatible/unbound checkpoints, partition changes, source digest/
offset/destination qualification, empty/all-rejected completion and dispatcher ordering.
Additional malformed-JSON/tombstone probes preserve exact offset/raw evidence and
raise before callback completion (object creation mocked). Source guard probes reject
changed cluster/partitions and expired offsets. These do not execute a streaming query.

**Gap/action — R06.** `runtime.validate_source` accepts mocked metadata advertising a
different topic ID when cluster/name/partitions and numeric offset range match, even
with an original ID in the frozen destination. The validator omission is reproduced;
actual topic recreation, downstream behavior and data loss are **not verified**.
Review/enforce available topic identity, and document managed-epoch requirements when
IDs are unavailable; retain fail-closed restart semantics.

**Other limits.** Fresh connector consumption, idle scheduling, late repair and the
native recovery matrix cannot be requalified under R01; no full pipeline was run.
Prior Phase 3 evidence includes five controlled failure/separate-process restart cases
and independent Bronze parity, but orderly Spark shutdown and host-local checkpoints
do not establish hard-kill/node-loss recovery. R04 remains open. Requalify isolated
completion/timer/repair/native retry cases after runtime and boundary remediation.

## M07 — Serving publication

**Design and implementation.** `serving/{source,projection,publisher}.py` and
`clickhouse/` read accepted pinned Gold, verify typed contents, stage all three
relations, allocate SQL-authorized sequence and mirror a complete activation.
Marker order controls visibility; empty generations remove previous dimensions.
Status mirrors upstream checks/backlog/corrections. Serving is a rebuildable
projection and does not hold M06 checkpoint completion open.

**Verified.** Offline tests cover duplicate/nonfinite values, manifest substitution,
unaccepted/pending/superseded inputs, unresolved owners and lost-marker responses.
Actual Spark UTC/non-UTC-host tests preserve scalar/array/null/microsecond timestamps.
Nine fresh real ClickHouse checks cover invisible partial staging, identical retry,
exact Float64 longitude/share, already-authorized recovery, unresolved-owner rejection,
empty activation, old-marker ordering, pending correction and denied reader access
to staging. They use existing tables and a fresh isolated scope.

**Limits/action.** Fresh ClickHouse checks use in-memory upstream control/objects;
they do not verify live PostgreSQL sequence fencing or physical accepted-Gold export.
R01 blocks the native source path. Retained real full-export evidence remains useful
but is not a new run. Stable endpoint/database binding, single-node routing and
driver-buffered bounded projections remain explicit constraints. Requalify real
authority/export at module level after runtime repair, before requesting E2E work.

## M08 — Dashboard

**Design and implementation.** `serving/dashboard/build.py`, stored `gdelt.json`
and provisioning implement read-only A01–A07 panels, one pinned publication,
UTC/population/eligibility labels, filters, baseline provenance and freshness status.
Dashboard queries select upstream values rather than recomputing metrics.

**Verified.** Builder/provisioned JSON and publication-pinning checks pass. Existing
Grafana/ClickHouse panel SQL matches the builder; fresh queries compare scalar values,
time/label/value multisets, selected-dimension/country subsets, widths, entity kinds
and category levels. Both retained real and positive scoring fixtures pass. A new
Firefox profile displays TAX_FNCACT/1909 and lower panels without query errors.

**Limits/action.** Query parity is against stored serving data, not a fresh upstream
run. Browser smoke checks text/count and errors, not every geomap marker, table array,
filter interaction or pixel. The initial `/tmp` profile did not start Marionette;
the workspace profile passed. No unresolved dashboard defect was found. Keep this
local acceptance and retain explicit insufficient-history/freshness labels.

## Prioritized findings and remediation

| ID / priority | Classification | Recommended action |
| --- | --- | --- |
| R01 — High | **Environment blocker**, exact Java build mismatch | Restore the pinned build or approve/qualify a compatibility-pin change; never bypass `check_jvm`. Rerun isolated native module gates |
| R02 — Medium | **Confirmed defect**, M02/M04 collection representation | Make accepted normalization output representable or explicitly rejected/quarantined; agree compatibility implications before changing schema/policy |
| R03 — Medium | **Reference limitation**, dirty rows | Define archive/transport evidence equivalence and parser-rejection accounting before claiming arbitrary dirty-corpus parity |
| R04 — Medium | **Unverified correctness risk**, cross-batch occurrence conflict | Apply two unequal self-consistent payloads with one occurrence ID in separate native batches; assert rejection and preserved prior state |
| R06 — Medium | **Confirmed validator gap; native impact unverified**, topic incarnation | Cover available topic IDs and unavailable-ID epoch procedure; test isolated restart behavior without altering existing topics |
| R05 — Low | **Confirmed diagnostic defect**, blank source names | Count blank and null names under the established policy; keep original source strings and analytical populations unchanged |
| R07 — Medium qualification gap | **Deferred evidence**, representative history/restore/faults | Obtain complete real history and separately qualify restore/hard failures/distributed execution when authorized |

R01 exact error: required Java `17.0.21.0.3+1-1-26.04.1-Ubuntu`, installed
`17.0.21.1+2-1-26.04.1-Ubuntu`; Spark 4.1.3/Scala 2.13.17 match. All five local
service ports were reachable. No service availability problem or dependency install
failure was substituted for this specific blocker.

Recommended order: **(1)** reconcile runtime and collection representation;
**(2)** verify native occurrence conflicts and source-incarnation recovery;
**(3)** correct the source-name diagnostic and formalize dirty-row reference accounting;
**(4)** repeat scoped M04/M05/M06/M07 persistence/recovery checks and qualify sufficient
real history; **(5)** request a separate E2E gate, then resolve the existing Phase 6
and M09/M10 prerequisites. This task authorizes none of those implementation or later
phase transitions. Existing Phase 6 planning remains intact.
