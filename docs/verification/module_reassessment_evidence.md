# Module reassessment — execution evidence

## Local E2E module evidence link — 2026-12-04

See the dedicated [local E2E execution report](local_e2e_verification.md) for the
current PASS WITH QUALIFICATIONS decision, exact commands/frozen identities and
reference policy. Raw final evidence is
`.local-data/audits/e2e-correctness-20261204/qualified/`; original failed invocation
evidence is retained in its parent. `gate-result.json`, `postflight.json`,
`primary/reference/reference-result.json`, `dirty/reference-result.json` and both
`*-reference-serving.json` establish the new module-boundary evidence.

R09 changes only the documented Python worker default in `storage/spark.py`;
`tests/test_worker_runtime_native.py` verifies actual default/explicit workers in
separate native processes. The failed system-worker dependency import and corrected
worker fingerprints are retained. M04/M06/M07 overall statuses stay PARTIALLY VERIFIED;
actual typed-reject/dispute propagation and empty-output serving boundaries now pass.
The full lifecycle/retry/correction matrix is maintained only in the dedicated report.

## Focused native M06/M07 requalification — 2026-11-29

Evidence root (new, ignored, retained):
`.local-data/audits/m06-m07-requalification-20261129/` (abbreviated **R/** below).
Run UTC interval and expanded argv are in each `*-command.json` and runtime run
record. `campaign-result.json`, `validated-recovery-matrix.json`, `m07-result.json`,
`authguard-result.json` and `postflight.json` all report PASS. Failed attempts remain.
`checksums.json` indexes the retained evidence. Source at Git
`343b8a6b25cc7e408da8c0337add1b61e5cc0c95` plus existing working changes and the
catalog fix is frozen at the artifact below; no commit was created.

### Environment, source and isolated bindings

- Actual reference JDK: Ubuntu OpenJDK
  `17.0.21.0.3+1-1-26.04.1-Ubuntu`, project-local matching configuration; unchanged
  runtime guard passed in each native canonical Spark process. Java pin unchanged.
- Python 3.14.4, Spark 4.1.3, Scala 2.13.17, Py4J 0.10.9.9, Iceberg 1.12.0,
  PostgreSQL JDBC 42.7.8, confluent-kafka 2.16.1/librdkafka 2.16.0,
  psycopg 3.2.13, boto3 1.40.61. Actual SQL server PostgreSQL 16.10;
  actual ClickHouse 25.8.4.13. SeaweedFS 4.53 is the configured version, not a
  newly inspected image digest. Broker image/build was not independently inspected.
- Processing/storage artifact:
  `825a73582662f55b618a2fbd2214d0ae93a70dc0fa96f20c88f55974ee04343e`;
  full source snapshot `.local-data/phase3/artifacts/<artifact>/`.
  M07 artifact: `875b133a29ae7825a079af1412587b6609aaaad9ad9fa31e0273e2261559b87d`.
- Frozen batch `p3_run_fc00f39cc803`, SHA-256
  `c160faefb795f6b1d8b95c490a5373f62c2224459631e8c1b540dc8c787e8dee`.
  `R/execution-bindings.json` and `base-fixed/input-bindings.json` contain all
  1,542 source versions, manifest references/checksums, Bronze source selection,
  publication identities, batch timestamp and checkpoint location. Independent
  references and all recovery cases use this same batch and artifact.
- Managed producer epoch `2dfa7f27e64a`, cluster `4L6g3nShT-eMCtK--X86sw`.
  New topics `p3-timer-2dfa7f27e64a.events/.mentions/.gkg`, three partitions each;
  actual IDs respectively `JbQIt1PMSd2MNYeCExePIw`, `zOhksxHnSPGG7FjnWioiWg`,
  `UjMaFEIqR0ihBNbF61feMQ`. Final native preflight rechecked all five bindings.
- Final offsets Events/Mentions `(1,0,0)` each; GKG `(58,58,50)`:
  168 transport records, including four deliberate duplicate effects, yield
  164 distinct valid occurrences. Spark's `numInputRows` was not used as a
  unique-record measure. Most selected archives are empty coverage fixtures.
- T = `2026-10-09T01:00:00Z`; initial declared endpoints include T−2h45 and T;
  scheduled T+15/T+30. Historical seven-day 20-document windows have theme X
  counts `(0,2,4,0,2,4,2)`; current window has 20 documents and X count 15.
  Two withheld late sources exercise old facts and baseline-training correction.
  Both GKG feeds have eight days' fixture coverage; Events/Mentions incompleteness
  remains explicitly flagged rather than inferred complete.

| Directory | Fresh query epoch | Silver / Gold namespace suffix | Checkpoint |
| --- | --- | --- | --- |
| `base-fixed` | `fc00f39cc803` | `fc00f39cc803` | `base-fixed/runtime/checkpoint` |
| `recovery-1` | `4c4161be5454` | `4c4161be5454` | `recovery-1/runtime/checkpoint` |
| `recovery-2` | `4aa12de87fc7` | `4aa12de87fc7` | `recovery-2/runtime/checkpoint` |
| `recovery-3` | `dfb9108d0f16` | `dfb9108d0f16` | `recovery-3/runtime/checkpoint` |
| `recovery-4` | `9f66f8a72f65` | `9f66f8a72f65` | `recovery-4/runtime/checkpoint` |

Namespace prefixes are `p3_live_` / `p3_gold_`. Every binding has a separate
`contract.json`, source-artifact snapshot, run metadata and query lock. The campaign
shares only its own immutable inventory/new producer topics between cases; it never
rebinds an older query/checkpoint. The first preparation cloned the retained synthetic
history contract `.local-data/phase3/history-20261122/contract.json`, read-only,
using `processing clone-run --training-correction`. After the catalog correction,
`processing clone-run --source-contract R/base/contract.json --directory R/base-fixed`
created the replacement binding. Old failed `base/` and all older project data remain.

### R08: deployed catalog defect and exact correction

Initial `R/base-stage.log` / `base/runtime.log` records the native exception:
`UnsupportedOperationException: JDBC catalog is initialized without view support`
(suggesting `jdbc.schema-version=V1`). It occurs in the occurrence guard's generic
Spark `catalog.tableExists` before any Silver head is created. This is a confirmed
application/catalog API compatibility defect, not evidence requiring a catalog upgrade.

`storage/silver.py` now uses pinned Iceberg
`Spark3Util.loadIcebergCatalog(..., 'lake').tableExists(TableIdentifier.parse(...))`
for this table-only probe. This API works with the deployed catalog schema. No SQL
catalog migration or production contract change occurred. `tests/test_occurrence_native.py`
adds an `OCCURRENCE_JDBC=1` mode using the real catalog/driver and an isolated
file warehouse plus SQL-control fixture. Its two processes prove missing-table
creation, native MERGE/reopen, cross-batch rejection, consistent retries,
valid/quarantine conflict rejection and original-data preservation.

The failed process stopped Spark and exited. Its `base/runtime/runs/*.stopped-proof.json`,
`unexpected-failure-stopped-recovery.json` and matching token show why releasing
only that fixture's stopped owner was safe; no Silver head or unfinished operation
existed. A new artifact/binding was then frozen. Historical preflight records the
old artifact `4da1ef…d76847a`; all successful final cases record `825a73…04343e`.

### Commands and execution inventory

Run from repository root, sourcing service credentials without printing them:

```bash
set -a
. .local-data/m04.env
. .local-data/phase4/services.env
set +a
export JAVA_HOME="$PWD/.local-data/runtimes/ubuntu-openjdk-17.0.21.0.3/usr/lib/jvm/java-17-openjdk-amd64"
export SPARK_LOCAL_IP=127.0.0.1 TZ=UTC PYTHONDONTWRITEBYTECODE=1
export M04_COMMIT_JAR="$PWD/.local-data/m04-build/spark-4.1.3-scala-2.13-iceberg-1.12.0-jdbc-42.7.8/m04-commit.jar"
# R in the following commands denotes the literal evidence-root path above.
```

| Exact entry point (paths abbreviated with R) | Result / logs |
| --- | --- |
| `RUN_OCCURRENCE_NATIVE=1 OCCURRENCE_JDBC=1 .venv/bin/python -B -m unittest discover -s tests -p test_occurrence_native.py -v` | PASS: 1 two-process native regression, 75.346 s; `jdbc-occurrence-regression.log`, `*-command.json`; fixture `.local-data/audits/identity-fix-20261129/occurrence-qbifdnf1/` |
| `.venv/bin/python -B R/base_fixed_run.py` | PASS: actual M06 initial/idle/late path; `base-fixed-stage.log`, `base-fixed/base-result.json`, `command.json`, `runtime.log`, `runtime/runs/` |
| `.venv/bin/python -B R/campaign.py` | PASS: independent native references, actual accepted-Gold export, serving faults/retries, four M06 faults/recoveries/comparisons/retries; each child has `*-command.json` and `.log` |
| `.venv/bin/python -B R/auth_guard.py` | PASS: separate-process resumes leave PLANNED and VALIDATED-only actual-Gold staging invisible; `authguard.log`, `authguard-result.json` |
| `.venv/bin/python -B R/validate_faults.py` | PASS: read-only cross-check of four real markers, stopped proofs, durable state, reference results and stable retries; `validated-recovery-matrix.json` |
| `.venv/bin/python -B R/postflight.py` | PASS: real topic-ID/checkpoint preflight, accepted claim/head/scope agreement, 1,542 complete sources each, STOPPED owner, zero unfinished operations; `postflight.log/json` |
| `.venv/bin/python -B -m unittest discover -s tests -v` | Exit 0: 161 discovered, 135 passed / 26 skipped; `core-final.log`, `offline-regressions.json` |
| `.venv/bin/python -B -m unittest discover -s serving/tests -v` | Exit 0: 17 discovered, 15 passed / 2 skipped; `serving-final.log`, `offline-regressions.json` |

Offline discovery removed inherited `RUN_*`, `M04_*`, `KAFKA_*` and `GDELT_SMOKE*`
flags. Skips are opt-in native paths, not extra native passes. Focused native paths
above ran explicitly against existing services. Harnesses are retained with exact
subprocess argv/expected exits; injected faults intentionally exit 1 and retries exit 0.

For each N=1..4, the campaign executed:

```text
.venv/bin/python -B -m processing run --contract R/recovery-N/contract.json --directory R/recovery-N/runtime --available-now --fault STAGE
# After confirmed task shutdown and absent old PID:
processing.streaming.runtime.recover_fixture(<that run's stopped-proof.json>)
.venv/bin/python -B -m processing run --contract R/recovery-N/contract.json --directory R/recovery-N/runtime --available-now
.venv/bin/python -B R/compare_case.py R/recovery-N
.venv/bin/python -B -m processing run --contract R/recovery-N/contract.json --directory R/recovery-N/runtime --available-now
```

`recover_fixture` refuses unrelated unfinished operations, requires the controlled
fault proof and only releases its matching owner. This is explicit fixture recovery,
not automatic failure detection. The native read-only validator initially expected a
wrong plan-kind label; correcting its assertion to actual `m06-batch-plan` required
no application change. Real completion intents are also retained separately below.

### M06 fault/state/reference matrix

| N / STAGE | State before restart (expected = observed) | Recovery and retry (expected = observed) |
| --- | --- | --- |
| 1 / `AFTER_SILVER` | Native Silver committed; query and Gold absent; checkpoint commit 0 absent | Complete source evidence, accept one final generation, commit checkpoint; second retry leaves query/head identical |
| 2 / `COMPLETION_PLANNED` | Silver committed; immutable completion intent written; final query and Gold absent | Completion transaction finishes at query revision 1 with all 1,542 sources; accept Gold; stable retry |
| 3 / `GOLD:windows` | Source evidence complete; windows receipt exists; no accepted head; source batch unacknowledged | Same generation operation/claim resumes to ACCEPTED; checkpoint commits; stable retry |
| 4 / `GOLD:accepted` | Accepted Gold head exists; source checkpoint still unacknowledged | Reuse exact pre-fault generation `7a2bbd…e92d2`; finalize plan/scope/checkpoint; stable retry |

For each case `recovery-N-initial.json`, `-fault-state.json`, `-final-state.json`,
`-retry-state.json` retain complete SQL head/query/plan/claim/owner/operation state.
`recovery-N/runtime/injected-*.json` records exact stage/time/run ID; `runtime/runs/`
contains Spark-stopped proof and recovered-token receipt. `recovery-action.json`
records the procedure. `completion-intents.json` collects immutable SQL intents
after recovery (not a time-of-fault dump); the fault hook executes after their
initial durable write. `runtime/checkpoint/commits/0` proves final acknowledgement.
`comparison-result.json` contains the full native logical comparison and revision
bindings. `validated-recovery-matrix.json` records all exact generation IDs and offsets.

Every case's final five Silver relations match a native rebuild directly from frozen
Bronze by bidirectional `exceptAll`, including `ingested_at` (same frozen batch),
with counts observations=164, events=1, mentions=1, gkg=162, quarantine=0.
Gold matches the independent native reference at four endpoints: windows=132,
baselines=24, bursts=24. Comparison checks schema, multiset, nulls, multiplicity,
exact non-floats; only generation ID is excluded. Existing approved float tolerance
`atol=1e-10`, `rtol=1e-9` is unchanged. References execute the common transformations
over archive input, so hand arithmetic is additional evidence, not assumed independence
from all transformation bugs. No claim is made for dirty-row equivalence.

`base-fixed/initial.json`, `idle-first.json`, `pending-late-repair.json`, `late-final.json`
prove the live sequence: 1,540 complete sources → idle T+15 without offset change →
two late sources → all 1,542 complete with repair revision 2 COMPLETE. Persisted
repair dependencies include all published endpoints and their 28-day training
windows/scores. `before-second-idle.json` / `after-second-idle.json` prove T+30
advance without new input. `arithmetic-g1.log` independently confirms X count/denominator
15/20 at 15m and 60m, 16/21 at 24h, support 7 and positive corrected scores at all
widths. This tests late repair/dependency invalidation separately from fault recovery;
no interruption inside a late repair was injected.

### M07 accepted export, authorization, activation and reader matrix

Primary scope `p3_gold_fc00f39cc803`, actual M06 G1
`f96212760d9707c9410c5dce6b5dcaaadb7671cab3d21bd802b439dafec6ad49`
and G2 `71e876b0852b4c050f5129167c194388e0c860bbc967e9d2b865ac730b7ea347`.
Serving uses the same recorded source batch, artifacts and accepted manifests.

| Boundary | Native commands / evidence | Expected = observed |
| --- | --- | --- |
| Direct Bronze reference | `processing reference --contract R/base-fixed/contract.json --directory R/reference-g1` and `.../reference-g2` | Silver equality; Gold 98/18/18 (3 endpoints) then 132/24/24 (4 endpoints); both PASS |
| Export/snapshot identity | `R/export_probe.py export-g1`; `... export-g2 R/export-g1.json` | Actual `Source.load()` validates manifest/receipts and complete generation; pinned old G1 native snapshot hashes/counts remain identical after G2 commits |
| Partial initial staging | `serving publish --gold-namespace p3_gold_fc00f39cc803 --directory R/publications --fault STAGED:windows` | Expected exit 1; no active release; `m07-g1-partial-hidden.json` |
| Durable authorization | Same publish with `--fault AUTHORIZED`; new `serving resume --gold-namespace p3_gold_fc00f39cc803` | SQL AUTHORIZED survives exit; initially invisible, new process activates verified complete G1; `m07-g1-authorized-hidden.json`, `m07-g1-active.json` |
| G1 retry | Same publish without fault, new process | Same publication, sequence 1 and exact projected results; `m07-g1-retry-active.json` |
| Partial replacement | G2 publish with `--fault STAGED:windows` | Complete G1 remains visible across all three relations; `m07-g2-partial-old-visible.json` |
| Lost activation response | G2 publish with `--fault ACTIVATED` | Complete G2 visible; SQL still AUTHORIZED; no partially visible generation; `m07-g2-complete-visible.json` |
| G2 recovery/retry | Separate `serving resume`, then publish without fault | Same publication/sequence 2 and exact full results; `m07-g2-recovered.json`, `m07-g2-retry-active.json` |
| Stale marker | Reinsert only this scope's older previously authorized G1 activation | G2 remains selected; `m07-old-marker-after-new.json` |
| Authorization enforcement | Actual accepted Gold in isolated recovery-4 scope; publish faults `STAGED:windows`, then `VALIDATED`; separate resume after each | Both resumes return no authorized work; zero releases; SQL PLANNED then VALIDATED contains no activation. `authguard-result.json` and state/command/log files |
| Pinned readers | Read released G1 and G2 using reader credentials and publication IDs after G2 activation | All three relations retain exact expected digests; `m07-pinned-reader-result.json`, fresh repeat `m07-pinned-reader-repeat.json` |

These serving commands have prefix `.venv/bin/python -B -m`. Each command's expanded
argv, expected fault exit, timestamps and actual exit are in the corresponding
`*-command.json` (authorization-guard commands in `authguard-result.json`). Source
probe and all visibility states retain full projected row count/hash evidence.
Publication manifests and receipts are under `R/publications/`; no manual Gold
payload substitutes were used. SQL authorizes before the ClickHouse marker; the
marker response can be lost while complete data is already visible. Pinned IDs
provide coherent multi-query reads; independent unpinned queries straddling a
completed activation are not claimed to share a transactional snapshot.

### Final regression and evidence checks

After the catalog correction, clean offline discovery executed:

- `.venv/bin/python -B -m unittest discover -s tests -v`: 161 discovered,
  135 passed / 26 explicitly skipped, exit 0; `core-final.log` and command JSON.
- `.venv/bin/python -B -m unittest discover -s serving/tests -v`: 17 discovered,
  15 passed / 2 skipped, exit 0; `serving-final.log` and command JSON.

Opt-in native flags and infrastructure settings were removed for this offline
matrix; its skipped tests are not counted as native successes. The separate JDBC
native regression and campaign above supply this task's native evidence.
Read-only `.venv/bin/python -B R/postflight.py` confirms owner STOPPED, no unfinished
canonical operations, no pending plans in the five query epochs, all source evidence
complete, accepted head/operation/claim/scope agreement, and real source preflight.
`.venv/bin/python -B R/pinned_reader.py` independently rechecks both released
publications using the actual reader role; `pinned-reader.log` and
`m07-pinned-reader-repeat.json` retain the repeat result.

Two evidence-helper corrections did not change native processing: the read-only
matrix validator initially looked for a completion-intent kind in the filtered
batch-plan list; it now checks the actual `m06-batch-plan` and separately retains
immutable completion intents from SQL. A fresh reader probe initially queried
base tables and was correctly denied (HTTP 500 / code 497 ACCESS_DENIED); it was
corrected to the contract's `released_*` views and passed. The denial log is retained
as `pinned-reader-denied-base-table.log`. Neither was treated as a product defect.
In-memory Python compilation and content/link/diff checks are recorded in
`final-content-checks.json`; no compilation output or secrets are committed.

### Scope and disposition

R08 is corrected and native reverified; no other new implementation defect was
observed in these cases. A table-only API change is the only production change in
this task. Earlier occurrence/topic-ID changes and unrelated user work were preserved.
Controlled exceptions followed by orderly Spark shutdown and explicit stopped-owner
recovery are the measured failure model. No SIGKILL, node/service/storage loss,
network partition, replicas, unsupported-ID broker, dirty source corpus, or actual
empty Gold export was tested. Restore/maintenance/distributed qualification remains
outside this scope. Resources and logs from this campaign are deliberately retained;
its authorization guard leaves only isolated, invisible staging and a VALIDATED plan.
No older data or accepted generation was cleaned up or modified.

M04/M06/M07 remain **PARTIALLY VERIFIED overall**. The requested local matrices are
**VERIFIED within the stated fixture/failure scope**. A separate local E2E correctness
gate can now be planned/run with fresh bindings and explicit reference limitations,
subject to authorization. Full-system correctness and Phase 6 readiness are not
established. No Docker/Compose/Kubernetes/sudo, full E2E, Phase 6, Java policy change,
commit or push occurred.

## Occurrence and topic identity fixes — 2026-11-29

Evidence root: `.local-data/audits/identity-fix-20261129/`, ignored and retained
locally. Final reference runs are labelled **`*-verified`**; earlier logs remain.
Each execution JSON records exact argv, environment flags, UTC interval, exit and
source artifact. Final source artifact is
`4da1ef1d5c7ea53cf9f54d50f1594eea7a0960f705d2836d9aad8cd12d76847a`, at Git revision
`343b8a6b25cc7e408da8c0337add1b61e5cc0c95` plus the retained working-source delta.
`checksums.json` indexes raw evidence; source/test snapshots preserve untracked tests.
This task changes occurrence validation and topic metadata integration, not Java,
Gold formulas, dashboard logic or deployment architecture.

### Contract, implementation and regression basis

`storage/docs/data-contracts.md` requires unequal payloads under one source occurrence
to fail. Occurrence identity is source version/row/policy; ingestion time is the
batch's operational timestamp, not source identity. Transport typed rejects may
omit a raw-byte copy while retaining fields and Bronze provenance. The corrected
comparison therefore excludes `ingested_at`, compares other normalized fields, and
compares `raw_b64` when both sides supply it. Within-batch grouping uses the same
rule, including conflicting known raw copies. Business-key typed deduplication and
dispute rules are unchanged.

`Silver.apply` holds the canonical advisory lock while checking both native occurrence
tables and through the existing canonical commit protocol. This rejects conflicting
input before this call allocates an owner/operation or returns a completed retry.
Standalone deterministic rejection keeps the old STOPPED owner/head/receipts intact.
An externally held Pipeline owner continues to follow its existing fail-closed
lifecycle if an exception propagates; this code does not release another caller's
owner or establish automatic failover. Additional indentation in the diff scopes
the existing commit body under that lock; its protocol is otherwise unchanged.

`topic_ids` is a shared reader in `ingestion/publisher/kafka.py`, used by
`storage.publication.destination` and `runtime.validate_source`. It uses installed
confluent-kafka `describe_topics(TopicCollection(...))` and opaque broker IDs. Managed
epochs remain in the existing fingerprint; no new metadata schema was introduced.
Known-ID mismatch or inability to verify it fails closed. An old unbound fingerprint
encountering available IDs is rejected and requires a reviewed new epoch/binding;
it is not upgraded in place. Genuine missing/unsupported capability or missing/zero
IDs allow the existing `unavailable` representation, requiring an explicit epoch.
Authentication/timeout/ordinary metadata errors propagate. Unsupported responses for
one topic preserve identities obtained for other topics. `processing.spike` now
captures the same identity metadata and invokes preflight on both starts.

### Environment and exact commands

Reference JDK remains project-local Ubuntu OpenJDK
`17.0.21.0.3+1-1-26.04.1-Ubuntu`, with matching localized configuration from the prior
restoration. Native Spark checks actual JVM properties using the unchanged guard.
Python 3.14.4; PySpark 4.1.3; Scala 2.13.17; Py4J 0.10.9.9; confluent-kafka 2.16.1;
psycopg 3.2.13. Existing cached Iceberg 1.12.0/runtime bridge were reused.

Native harness sourced `.local-data/m04.env` (and the initial invocation also sourced
`.local-data/phase4/services.env`), without printing credentials. Child environment:

```bash
export JAVA_HOME="$PWD/.local-data/runtimes/ubuntu-openjdk-17.0.21.0.3/usr/lib/jvm/java-17-openjdk-amd64"
export SPARK_LOCAL_IP=127.0.0.1 TZ=UTC PYTHONDONTWRITEBYTECODE=1
export PYTHONPATH="$PWD"
export M04_COMMIT_JAR="$PWD/.local-data/m04-build/spark-4.1.3-scala-2.13-iceberg-1.12.0-jdbc-42.7.8/m04-commit.jar"
```

Inherited `RUN_*` flags were removed before setting each listed native flag. Clean
offline runs additionally removed `M04_*`, `KAFKA_*`, `GDELT_SMOKE*`. Commands below
ran from repository root; JSON records contain expanded executable/argument paths.

| Final label / command | UTC interval | Outcome |
| --- | --- | --- |
| `occurrence-verified`: `RUN_OCCURRENCE_NATIVE=1 .venv/bin/python -B -m unittest discover -s tests -p test_occurrence_native.py -v` | 15:06:25–15:07:44 | Exit 0; one native regression containing the cases below, in two separate JVM/processes |
| `topic-verified`: `RUN_TOPIC_NATIVE=1 .venv/bin/python -B -m unittest discover -s tests -p test_topic_native.py -v` | 15:07:44–15:07:45 | Exit 0; one actual broker capture/restart/recreation regression |
| `connector-verified-1`: `.venv/bin/python -B -m processing spike --directory .local-data/audits/identity-fix-20261129/connector-verified --phase 1` | 15:07:45–15:07:59 | Exit 0; frozen available broker ID, native preflight, 12 records/four batches/three partitions |
| `connector-verified-2`: same command with `--phase 2` | 15:07:59–15:08:14 | Exit 0; same ID/epoch/checkpoint, 12 additional records/four batches, offsets 4→8 per partition |
| `core-verified`: `.venv/bin/python -B -m unittest discover -s tests -v` | See execution JSON | Exit 0; 161 discovered, **135 passed / 26 skipped** |
| `serving-final`: `.venv/bin/python -B -m unittest discover -s serving/tests -v` | See execution JSON | Exit 0; 17 discovered, **15 passed / 2 skipped** |

Focused unit commands also executed:
`.venv/bin/python -B -m unittest discover -s tests -p test_topic_ids.py -v`
(three final cases pass), and the same command with `test_remediation.py`
(two pass/one Spark skip). Those overlap discovery and are not additive totals.
Final core discovery reexecutes all these units after the final capability refinement.

The initial `core.log` run failed twelve standalone ingestion/publication cases
because it inherited `M04_REQUIRE_DURABLE=1`. This was a harness-environment error;
clean reruns passed. Its log and metadata remain. Earlier successful matrices are
also retained; expanded native cases added rejected-row evidence checks, and the
final metadata refinement preserved available IDs in mixed-capability responses.
Final `*-verified` native runs all use the same recorded source artifact. No initial
failure was hidden or attributed to native storage semantics.

### Native expected versus actual results

**Occurrence regression:** `occurrence-sknoc18x/`, PostgreSQL fixture schema
`p2_contract_c65ea7fc28a6465d`, Iceberg namespace `native_dbd4153c905b`. Control
transactions/locks, native Iceberg MERGE/receipts and pinned reads are real; source
inventory is a synthetic fixture adapter and storage is a file-backed Iceberg
catalog. This is not new S3/JDBC-catalog or remote Bronze qualification.

- First process writes one valid observation/event and retries the same operation:
  identical persisted receipts, one row.
- New process reopens that head/snapshot vector and applies a consistent second
  batch: still one observation. Same-batch unequal source fields reject.
- Later changed-country payload under the same occurrence rejects; repeat rejection
  leaves the old head, valid data and STOPPED owner intact and allocates no conflicting
  operation. Reusing an already-completed operation ID with the changed content also
  rejects before the idempotency shortcut.
- Reprocessing original content at a later ingestion clock remains valid and retains
  the previously persisted source data.
- Changing that valid occurrence into a typed reject rejects without moving it into
  quarantine. A separate rejected occurrence persists once; replay with absent
  transport raw bytes/new ingestion clock succeeds without replacing original bytes.
  Conflicting known raw bytes reject. The original event remains VALID.

Expected rejection/preservation and actual persisted state agree. Source code,
child-process logs and full heads/operation receipts are retained in the fixture
directory and tracked `tests/test_occurrence_native.py`.

**Topic regression:** `topic-osatewdu/`, production destination capture over three
new `identity-test-872569729135.*` topics. It captures available IDs, persists the
contract and validates the original topic in another process. Changing the managed
epoch is rejected by the existing persistent binding. The test deletes/recreates
only its own empty Events topic. Actual ID changes from
`y8NvAGVCQymLEdG3AnpUyw` to `0+/3vzsnQheUW5mONOblyA`; the epoch and valid numeric
offset range remain unchanged. Actual preflight now rejects the stale ID. A legacy
`unavailable` binding also rejects when current IDs are available. All expectations
pass; other existing topics/data are untouched and fixture replacements are retained.

**Native connector restart:** topic `p3-spike-8f33d35c2603`, captured ID
`YletyGVWQaCdDXO9IbrbRQ`, managed epoch `18ce3de8bd8146bb9fa500f57808217a`.
Real Spark Kafka consumption and checkpoint offset/commit logs survive a separate
process restart with the frozen ID unchanged. Both phases reject incompatible
binding reuse before starting another query. No canonical writes or serving export
occur in this connector fixture.

**Fallback limits:** installed broker/client provide IDs, so a native unsupported-ID
environment was not deployed. Unit cases cover absent API, absent/zero IDs, explicitly
unsupported API/version, mixed available/unsupported topics, rejection of auth/timeouts,
known identity becoming unavailable, and requirement for a managed epoch. These are
not substitutes for native unsupported-broker evidence. The fallback still cannot
automatically detect recreation if IDs remain unavailable and the operator leaves
the epoch unchanged. Epochs add protection; they do not prove topic identity.

### Remaining qualifications and final checks

No runtime blocker remains for these scoped cases. M04 and M06 stay **PARTIALLY
VERIFIED** overall: S3/catalog restore/maintenance, integrated canonical/Gold repair
and hard-failure recovery remain outside this matrix. M07 remains **PARTIALLY
VERIFIED** with its existing independent protocol evidence; it was not promoted.
Dirty-row reference equivalence and representative-history gaps are unchanged.

Python source compilation, local documentation links/whitespace and `git diff --check`
pass. At 15:08:56 UTC the existing main owner is STOPPED with no unfinished main
operations (`postflight-environment.json`). Production pin/guard diffs are empty;
no Java policy change, Docker, full E2E, Phase 6 run, commit or push occurred.
The separate Java 17 policy proposal still requires dependency compatibility review
and native qualification while retaining the exact reference runtime.

## Native continuation — 2026-11-29

New evidence root: `.local-data/audits/native-unblock-20261129/` (ignored, retained
locally). **Final reference executions are under `final-native/`**. Original runs
remain outside that subdirectory. Scripts, command argv, UTC start/finish, exits,
logs, persisted fixture heads/operations/receipts, connector checkpoint files and
results are retained. `checksums.json` indexes non-package evidence by SHA-256.
No production code, pin, guard or existing dataset was changed by this continuation.
Code revision is `343b8a6b25cc7e408da8c0337add1b61e5cc0c95`, with the pre-existing
remediation working source artifact
`33ca9682d6d2efc9e25ae9982de68f9d8b2621e365a7825d5d861bfcbcdf50b6`.
`working-source.patch` and the untracked remediation-test snapshot preserve that
working-code delta. Postflight at 14:55:27 UTC found the existing main canonical
owner STOPPED and no unfinished main operations; isolated fixture schemas are separate.

### Exact runtime restoration and pin review

The actual pin is Ubuntu's OpenJDK build
`17.0.21.0.3+1-1-26.04.1-Ubuntu`, not a generic Oracle/Temurin Java 17 build.
Official Ubuntu [security announcement](https://lists.ubuntu.com/archives/ubuntu-security-announce/2026-November/011512.html)
names package `17.0.21.0.3+1-1~26.04.1`. The official
[primary-archive publication](https://api.launchpad.net/1.0/ubuntu/+archive/primary/+binarypub/253300304)
links the [retained build](https://launchpad.net/~openjdk-security/+archive/ubuntu/ppa/+build/33884705).
It was superseded and removed from the active archive on November 20; absence from
current apt candidates did not mean the historical binary was unobtainable.

Actual retrieval used Python `urllib.request.urlopen` over HTTPS:

1. Query `https://api.launchpad.net/1.0/ubuntu/+archive/primary` with
   `ws.op=getPublishedBinaries`, `binary_name=openjdk-17-jre-headless`, exact package
   version, `exact_match=true`, and the resolute/amd64 architecture-series URL.
2. GET build metadata and its `+files/openjdk-17_17.0.21.0.3+1-1~26.04.1_amd64.changes`.
   A devel publication `binaryFileUrls` query also returned the official archive URL.
3. Download the two headless packages from that build's `+files/`, compare byte length
   and SHA-256 with its `Checksums-Sha256` section, then execute
   `dpkg-deb -x <package.deb> .local-data/runtimes/ubuntu-openjdk-17.0.21.0.3`.

| Package | Bytes | Verified SHA-256 |
| --- | --- | --- |
| `openjdk-17-jdk-headless_17.0.21.0.3+1-1~26.04.1_amd64.deb` | 71906392 | `f2ca258bc05fbefbffacd2c019011f76a64f51cb85bd4586d26c12374066cf74` |
| `openjdk-17-jre-headless_17.0.21.0.3+1-1~26.04.1_amd64.deb` | 48216840 | `09b806fb68456085299d7b63686ba66a6c96fd06237b03c659168671507e28a1` |

Provenance: official HTTPS build/publication/checksum metadata; no detached-package
signature verification is claimed. `downloads.json`, `changes.txt`,
`launchpad-publications.json` and `build.json` preserve the retrieved evidence.
Initial sandbox DNS failed and was retried with permitted network access. Some
unsupported API operations returned HTTP 400; valid publication/build requests
succeeded. Initial extraction failed because the destination parent was missing;
creating it and reusing the checksum-verified JDK resolved that setup error.

The first extracted runtime linked to `/etc/java-17-openjdk`; one effective security
configuration hash differed from its package's configuration. Those first runs
are retained but are not the final reference. Twenty-four links were relocated
within the project-local extraction to the matching packaged configuration
(`runtime-relocation.json`). The entire isolated matrix was repeated with new
resources in `final-native/`. Host OS libraries/CA trust remain host dependencies;
this is not a hermetic system image. No system package/alternatives/configuration
was modified.

`final-runtime-fingerprint.json` records vendor Ubuntu, runtime
`17.0.21.0.3+1-1-26.04.1-Ubuntu`, effective configuration hashes, Python 3.14.4,
PySpark 4.1.3, Py4J 0.10.9.9, confluent-kafka 2.16.1, psycopg 3.2.13 and boto3
1.40.61. `check_jvm` passes, and each native Spark case checks actual Spark/Scala/
Java properties again. Native sessions report Scala 2.13.17. System Java remains
`17.0.21.1+2-1-26.04.1-Ubuntu`.

Pin rationale was reviewed with `git log -p -- storage/runtime-versions.json` and
the storage runbook's Prototype Silver continuation. Commit `2f55c8f` on November
21 pinned the installed, tested build; no inspected record demonstrates a functional
requirement for that exact patch. [Spark's requirements](https://spark.apache.org/docs/4.1.3/)
allow Java 17/21. A more flexible **qualified Java 17 maintenance-build policy** is
recommended separately from the exact reference lock, not implemented here. No
native qualification of the newer system build is claimed.

### Final native commands and outcomes

All commands ran from the repository root. Private service environment was sourced
without printing values:

```bash
set -a
. .local-data/m04.env
. .local-data/phase4/services.env
set +a
.venv/bin/python -B .local-data/audits/native-unblock-20261129/final-native/run_native.py
```

The retained runner sets the following per-child environment and executes the exact
argv below sequentially; it does not start/manage services:

```bash
export JAVA_HOME="$PWD/.local-data/runtimes/ubuntu-openjdk-17.0.21.0.3/usr/lib/jvm/java-17-openjdk-amd64"
export SPARK_LOCAL_IP=127.0.0.1 TZ=UTC PYTHONDONTWRITEBYTECODE=1
export PYTHONPATH="$PWD"
export M04_COMMIT_JAR="$PWD/.local-data/m04-build/spark-4.1.3-scala-2.13-iceberg-1.12.0-jdbc-42.7.8/m04-commit.jar"
```

Here `F=.local-data/audits/native-unblock-20261129/final-native` abbreviates paths
in this table only; `*-execution.json` contains fully expanded actual argv.

| Label / command | UTC start → finish | Exit / expected versus actual |
| --- | --- | --- |
| `RUN_PHASE2_NATIVE_MERGE=1 .venv/bin/python -B -m unittest discover -s tests -p test_storage_native_merge.py -v` | 14:50:23–14:50:42 | 0; one native regression passes, including snapshot/commit metadata, retry and pinned reads |
| `.venv/bin/python -B F/native_cases.py silver-first` | 14:50:42–14:51:06 | 0; one native observation/event; repeat operation returns identical native receipts |
| `.venv/bin/python -B F/native_cases.py silver-restart` | 14:51:06–14:51:41 | 0 characterization; persisted row reopens; consistent second batch stays one row; same-batch conflict rejects, separate-batch conflict does not reject (**CONFIRMED DEFECT**) |
| `.venv/bin/python -B -m processing spike --directory F/connector --phase 1` | 14:51:41–14:51:56 | 0; 12 records, three partitions, four actual micro-batches |
| Same spike command with `--phase 2` | 14:51:56–14:52:12 | 0; separate process resumes checkpoint, 12 new records/four batches, partition offsets advance 4→8 |
| `.venv/bin/python -B F/m06_guards.py` | 14:52:12–14:52:12 | 0; actual metadata preflight passes; wrong cluster/beyond-high offsets reject; changed managed epoch rejected by persistent binding |
| `.venv/bin/python -B F/native_cases.py serving-first` | 14:52:12–14:52:13 | 0; interrupted after committed SQL authorization, before marker; actual staging remains invisible |
| `.venv/bin/python -B F/native_cases.py serving-restart` | 14:52:13–14:52:14 | 0; new process recovers intent, activates verified staging; two retries preserve publication/sequence and one logical visible row |

Exit 0 in a characterization harness means its observations/assertions completed,
not that a reproduced contractual violation passed acceptance. These are independent
module boundaries, not eight additive unit tests or an end-to-end workflow.

### Resources, persisted state and limitations

**M04 / occurrence conflict.** Final SQL schema:
`p2_contract_9725c76769a84322`. Native file-backed Iceberg warehouse:
`final-native/silver-warehouse/`; namespace and exact table UUID/snapshot-vector
receipts are in `silver-*-result.json`. Actual PostgreSQL control transactions and
native `Silver.apply`/commit bridge/read-head APIs execute. Only the input inventory
is supplied by a synthetic fixture adapter; no remote Bronze registration or S3/
JDBC-catalog deployment is claimed. The fixture uses current versioned normalization
and actual Silver schema with a fixed ingestion timestamp.

Expected: equal repeated source occurrences remain one row; unequal occurrence
payloads reject. Actual: first-process retry and second-process pinned reads pass;
a consistent second operation preserves one observation/event. A changed action
country with identical occurrence ID is rejected when supplied with the original
in one batch. Supplied in a later batch, it completes without rejection; persisted
original equality payload and VALID event remain unchanged, and retry returns the
completed conflicting operation. Incoming duplicate checking is batch-local, while
occurrence MERGE has no matched-content comparison. This confirms a rejection
defect, **not overwritten canonical content or wrong analytical totals**. No fix
was applied. Operational-timestamp/rejected-evidence comparison details need explicit
handling before a general immutable-occurrence guard is implemented.

**M06.** Final connector topic `p3-spike-54cc18701e00`, three partitions, eight
committed batches across two processes; each partition advances 0→4→8. Original
query binding/artifact and offset-log files are retained. Incompatible query-epoch
reuse is rejected before a new query starts. Native broker high offsets and cluster
metadata are used in the preflight cases; no metadata mocks are involved. A separate
new file binding demonstrates rejection of a changed producer-managed epoch.
This does not exercise integrated Silver/Gold claims, late repair or hard-kill recovery.

Additional native commands, outside the Java matrix:

```bash
.venv/bin/python -B .local-data/audits/native-unblock-20261129/topic_incarnation.py > .local-data/audits/native-unblock-20261129/topic-incarnation-v2.log 2>&1
```

Read-only `AdminClient.describe_topics(TopicCollection([topic]))` proves the installed
client exposes actual broker topic IDs (`topic-description.json`). `list_topics`
does not expose them. The successful recreation fixture owns only
`p3-native-incarnation-174af6b19fd2`: original ID `llVa4QjsRJadFvz3wWUf1Q`, replacement
ID `8/xQHkV3Q1qrlC1LLu0pMA`. It deletes/recreates only its empty newly created topic;
replacement remains retained. With the same `unavailable` fingerprint and epoch,
actual `validate_source` passes before and after recreation. With a frozen known ID,
it fails closed even on the original topic because the selected metadata API cannot
verify it. No Spark data was consumed on this recreated topic. Automatic detection
is therefore not established; manually changing epochs is still the application's
fallback. Earlier claims that the *client* lacks IDs were too broad and are corrected.
Using `describe_topics` in both producer and consumer is a proposal, not an applied fix.

The first recreation attempt hit `UNKNOWN_TOPIC_OR_PART` immediately after recreating
its own topic. `topic-incarnation.log`, `topic_incarnation_v1.py` and its resource
record remain. The successful retry uses bounded metadata polling and a new name;
this is a harness timing correction, not a production fix. Existing topics,
connector checkpoints and datasets were untouched.

**M07.** Final SQL schema `p2_contract_5cbf46f219f04bbe`, ClickHouse scope
`p4_contract_native_904bbdd108af`, publication
`75fe0ee138e17e95ae7e75570cdd529b519cb54a4121e1b03c68193ef7972cc5`, sequence **1**.
Actual persisted SQL locks/transactions/authorization and real ClickHouse typed
staging, digest checks and activation run in separate processes. Source accepted
head/manifest/payload are prepared synthetic fixtures, with manifest bytes stored
and reread from disk; this is not a fresh native M05 generation or `Source.load`
export. All three required relations participate (baseline/burst fixtures empty).
After restart, authorization is recovered and two identical retries preserve the
same activation. One logical visible row retains count 3, denominator 5, share 0.6.
ReplacingMergeTree retry copies may exist physically; no claim of zero physical
duplicate staging rows is made. Service reboot, disk loss, replicas and full native
Gold export remain outside this evidence.

Native source/harness compilation, new documentation link/whitespace checks and
`git diff --check` pass. No bridge/source build was needed: existing pinned bridge
and cached Iceberg/Kafka/JDBC dependencies were reused. Isolated fixtures and runtime
are retained for review; no existing dataset was cleaned up, no Docker command,
full E2E, Phase 6 experiment, commit or push was performed.

## Remediation execution addendum — 2026-11-29

Raw logs and command metadata: `.local-data/audits/remediation-20261129/`.
`environment.json` records Python 3.14.4, Spark 4.1.3, Py4J 0.10.9.9,
confluent-kafka 2.16.1, psycopg 3.2.13, boto3 1.40.61, full runtime pins and SHA-256
of the cached Iceberg runtime/commit bridge. Native gate reports Scala 2.13.17.
Java remains `17.0.21.1+2-1-26.04.1-Ubuntu`; required is
`17.0.21.0.3+1-1-26.04.1-Ubuntu`. No pin/guard/JVM spoofing was used.

Runtime investigation read `/usr/lib/jvm` (Java 8/17 and aliases), `/opt`, local
dependency/cache paths and `/var/cache/apt/archives`; no matching JDK/package archive
was found. `apt-cache policy openjdk-17-jre-headless` lists installed/current
17.0.21.1 and 17.0.18, not the pinned build. This establishes local unavailability,
not that no historical package exists elsewhere. No package installation, global
alternatives switch or other environment modification occurred. To unblock, obtain
the trusted exact build, unpack to an isolated location, set process-local JAVA_HOME,
and rerun the native gate. No other runtime is silently accepted.

Commands ran from the repository root with `JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64`,
`SPARK_LOCAL_IP=127.0.0.1`, `PYTHONDONTWRITEBYTECODE=1`. The harness removed inherited
`RUN_*`, `M04_*` and `KAFKA_*`, then added only the flags listed below. Spark tests
used permitted loopback access and temporary fixtures, without external data services.

| Log | Exact command (using `.venv/bin/python -B`) | Result |
| --- | --- | --- |
| `focused-final.log` | `RUN_REMEDIATION_SPARK=1 .venv/bin/python -B -m unittest discover -s tests -p test_remediation.py -v` | Exit 0; 3/3 pass, including actual Spark physical schema and diagnostics |
| `gold-final.log` | `RUN_M05_SPARK=1 .venv/bin/python -B -m unittest discover -s tests -p test_gold.py -v` | Exit 0; 8/8 pass |
| `native.log` | `RUN_PHASE2_NATIVE_MERGE=1 M04_COMMIT_JAR="$PWD/.local-data/m04-build/spark-4.1.3-scala-2.13-iceberg-1.12.0-jdbc-42.7.8/m04-commit.jar" .venv/bin/python -B -m unittest discover -s tests -p test_storage_native_merge.py -v` | Exit 1; one ERROR at exact Java guard, before native assertions |
| `core.log` | `.venv/bin/python -B -m unittest discover -s tests -v` | Exit 0; 156 discovered, 132 pass, 24 skips |
| `serving.log` | `.venv/bin/python -B -m unittest discover -s serving/tests -v` | Exit 0; 17 discovered, 15 pass, 2 skips |
| `focused-unit-final.log` | `PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -B -m unittest discover -s tests -p test_remediation.py -v` | Exit 0; 2 pass, 1 Spark skip after improving matching-ID offset responses in the test double |

Initial `focused.log` passed six tests because importing an existing test class
caused three unrelated tests to be rediscovered; final import uses the module instead.
Initial `gold.log` failed four mock-publication cases because the new Spark counter
was invoked without a real session. Those commit-state tests and repair tests now
explicitly mock the diagnostic; its implementation is exercised by the actual Spark
fixture. Initial logs remain retained. Final numerical suite passed; no failure was
reclassified as a native defect. Overlapping suite counts are not additive.

Focused collection fixture tests both Mentions and GKG tokens `1`, `2147483647`,
`2147483648`, `9223372036854775807`, `9223372036854775808`, `0`, `-1`, `1.5`, empty.
The first two remain accepted; all others are explicit rejections with a null
projected collection ID. Actual Spark creates all 18 accepted/quarantine rows with
the production Silver schema. For parser-accepted rows, archive and decoded-envelope
rejection decisions agree. This verifies representation, not an Iceberg write.

The owner explicitly approved whitespace-only names as diagnostic missing values
in this task. Real Spark verifies null, empty, space, tab/CR/LF, Unicode NBSP/em-space,
meaningful strings and meaningful strings with surrounding whitespace. Five missing
VALID WEB names are counted; non-WEB/disputed rows are excluded; exact input strings
are unchanged after classification. Existing M05 numerical computation also passes.

Topic guard regressions reject changed/missing actual IDs when the frozen ID is
known, and allow matching or legacy `unavailable` fingerprints through offset checks.
The actual broker metadata probe (`AdminClient.list_topics(timeout=10)`) found **0 of
52 topics exposing a `topic_id` attribute** with this client. No topic was recreated,
deleted or modified. Available-ID enforcement is unit-verified; actual topic
recreation/recovery and its native impact remain unverified. Managed epochs are
still required when IDs are unavailable.

Occurrence contract inspected: `storage/docs/data-contracts.md` says unequal payloads
under one occurrence ID fail. `Silver.apply` checks incoming duplicates only, then
inserts unmatched occurrences and checks row-ID presence. This supports investigation
of separate-batch conflicts but does not establish a native failure. No occurrence
fix was applied without that evidence. Native checkpoint/timer/repair and full
manifest export checks were not attempted beyond the common failing runtime gate.
R03 evidence-equivalence policy and broader R07 qualification remain unchanged.

In-memory compilation of Python files under ingestion/storage/processing/serving/tests
and `git diff --check` passed. No bridge rebuild or migration was needed: the physical
schema and bridge are unchanged. Existing frozen artifacts require their original
code; future native checks must freeze new bindings. No Docker, full E2E, Phase 6,
existing-data deletion, commit or push occurred.

## Original reassessment execution record

Companion to [module_reassessment.md](module_reassessment.md), 2026-11-29.
All execution times below are UTC. No duration is a Phase 6 measurement.

## Evidence storage and execution boundary

Commands ran from the repository root at commit
`343b8a6b25cc7e408da8c0337add1b61e5cc0c95`. Temporary harness/fixture root was
`/tmp/gdelt-module-reassessment-1korph24`. Its 276 non-profile files are preserved
under ignored `.local-data/audits/module-reassessment-20261129/raw/`, with relative
paths, byte lengths and SHA-256 values in
[raw-index.json](../../.local-data/audits/module-reassessment-20261129/raw/raw-index.json).
Those ignored artifacts are available in this workspace, not a public remote archive.
Executed commands retain their original `/tmp` paths; the preserved copies provide
the exact probe sources and results. Use a fresh root/resources for another run.

Browser results/screenshots are under
`.local-data/audits/module-reassessment-20261129/browser-real/`; its private profile
is deliberately excluded from the portable raw index. SQL fixture report:
`.local-data/phase2-prerequisites/postgres-p2_contract_9b90c0eaed5a44cf.json`.
Existing test SQL creates only its new schema, fixture constraints/functions and
grants; it does not migrate active `m04`. New ClickHouse scope:
`p4_contract_audit_2b0e1045a4d7`, in existing `gdelt_serving` tables/views, with
mocked upstream authority. Four new `gdelt-test-*` topic families remain retained;
the harness replaced only `KafkaIntegration.delete_topics` with a no-op.

Core/serving discovery used an environment copy removing names prefixed by
`RUN_`, `M04_`, `M05_`, `M07_`, `KAFKA_` and `GDELT_SMOKE`. For isolated Spark runs:

```bash
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export SPARK_LOCAL_IP=127.0.0.1
export PYTHONDONTWRITEBYTECODE=1
```

Service checks loaded existing private environment files without printing values:

```bash
set -a
. .local-data/m04.env
. .local-data/phase4/services.env
set +a
```

`service_checks.py` further removed inherited `RUN_*`; Kafka's subprocess environment
also removed all `M04_*`/`KAFKA_*` and explicitly set
`KAFKA_BOOTSTRAP_SERVERS=localhost:9092`,
`KAFKA_TEST_ARTIFACT_ROOT=/tmp/gdelt-module-reassessment-1korph24/kafka-fixtures`.
This tests standalone M03 without accidentally invoking durable-mode guards. Probe
imports used `PYTHONPATH` pointing to the repository. No runtime pin, guard or source
artifact was monkeypatched. Doubles and disabled test cleanup are
identified below.

## Commands and observed outcomes

For named suite labels, `<label>.json` contains full argv/start/finish/exit/log hash;
`<label>.log` retains stdout/stderr. Overlapping reruns are not unique-test totals.

| Label | Exact test command / additions | UTC interval | Outcome |
| --- | --- | --- | --- |
| `offline-core` | `.venv/bin/python -B -m unittest discover -s tests -v` | 14:16:00–14:16:06 | Exit 0; 153 discovered, 130 passed, 23 skipped |
| `offline-serving` | `.venv/bin/python -B -m unittest discover -s serving/tests -v` | 14:16:06–14:16:06 | Exit 0; 17 discovered, 15 passed, 2 skipped |
| `spark-numerical-permitted` | `RUN_M05_SPARK=1 .venv/bin/python -B -m unittest discover -s tests -p test_gold.py -v` | 14:17:24–14:17:56 | Exit 0; 8/8 passed |
| `spark-utc-permitted` | `RUN_M07_SPARK_UTC=1 PYSPARK_SUBMIT_ARGS='--driver-memory 512m pyspark-shell' .venv/bin/python -B -m unittest serving.tests.test_correctness -v` | 14:17:56–14:18:04 | Exit 0; 4/4 passed |
| `native-merge-permitted` | `RUN_PHASE2_NATIVE_MERGE=1 M04_COMMIT_JAR="$PWD/.local-data/m04-build/spark-4.1.3-scala-2.13-iceberg-1.12.0-jdbc-42.7.8/m04-commit.jar" .venv/bin/python -B -m unittest discover -s tests -p test_storage_native_merge.py -v` | 14:18:04–14:18:10 | Exit 1; one ERROR at `check_jvm`, before MERGE assertions |
| `kafka-retained-topics` | Existing `test_kafka` suite, exact loader below | 14:20:17–14:20:27 | Exit 0; 4/4 passed; cleanup disabled only for its new topics |
| `postgres-contract` | `RUN_PHASE2_CONTRACT_SQL=1 .venv/bin/python -B -m unittest discover -s tests -p test_prerequisites_postgres.py -v` | 14:20:27–14:20:28 | Exit 0; 1/1 passed |
| `clickhouse-protocol` | `.venv/bin/python -B /tmp/gdelt-module-reassessment-1korph24/audit_serving.py` | 14:20:28–14:20:30 | Exit 0; nine protocol assertions, real ClickHouse/mock authority |
| `real-parser-normalization` | `.venv/bin/python -B /tmp/gdelt-module-reassessment-1korph24/audit_parsing.py` | 14:20:30–14:20:33 | Exit 0; all 8,559 retained rows checked |
| `history-dashboard` | `.venv/bin/python -B /tmp/gdelt-module-reassessment-1korph24/audit_history.py` | 14:20:33–14:20:35 | Exit 0; 18 independent retained score rows and positive dashboard checks |
| `real-dashboard` | `serving.dashboard.verify.run` via Python `-c`, exact argv in JSON | 14:20:35–14:20:37 | Exit 0; 22 real panel/filter checks, empty and absent scopes |

The service probes are byte-for-byte copies of the earlier audit-only scripts under
`.local-data/audits/correctness-20261129T101846Z/`. Only their filesystem location
changed, so their relative result destinations are new. They do not replay Kafka,
recompute native Gold or run `serving.verify`. The copied parsing probe reads
`real-20261123-v2/input.json`, GET-verifies each selected Bronze ZIP and independently
parses/normalizes its rows. Its results do not establish a new native Silver read.

Kafka loader, executed with the clean environment above:

```bash
.venv/bin/python -B -c "import sys,unittest; sys.path.insert(0,'tests'); import test_kafka; test_kafka.KafkaIntegration.delete_topics=lambda self:None; r=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromModule(test_kafka)); sys.exit(not r.wasSuccessful())"
```

Additional actual commands:

```bash
JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 SPARK_LOCAL_IP=127.0.0.1 .venv/bin/python -B /tmp/gdelt-module-reassessment-1korph24/module_edge_probes.py > /tmp/gdelt-module-reassessment-1korph24/module-edges.log 2>&1
.venv/bin/python -B /tmp/gdelt-module-reassessment-1korph24/transport_edges.py > /tmp/gdelt-module-reassessment-1korph24/transport-edges.log 2>&1
.venv/bin/python -B /tmp/gdelt-module-reassessment-1korph24/service_checks.py
.venv/bin/python -B -m pip check
```

The first two exited 0 with **characterization assertions**, including reproduced
defects. The third orchestrates the six service-level commands already listed, not
another test total. `pip check` reported **No broken requirements found**; a pip cache
permission warning did not change exit 0. No application build was needed for these
documentation-only changes; native compatibility was attempted through the existing
MERGE test rather than rebuilding or replacing its bridge.

## New module fixtures and independent expectations

| Probe | Actual processing exercised | Expected / observed |
| --- | --- | --- |
| Collection bounds | Existing `EnvelopeTests.fixture`; mutate Mentions index 3/GKG index 2; current parser, `normalize`, self-consistent `message`/`decode`, actual Spark `createDataFrame` using `storage.silver.SCHEMA` | For each dataset 1 and 2147483647 materialize. 2147483648 and 9223372036854775807 are accepted with no rejection, then raise `VALUE_OUT_OF_BOUNDS`. Archive and transport normalization agree |
| Dirty reference | Events latitude index 56 = `999`; current normalization on both paths | Same row identity/reason/fields, only `raw_b64` differs. Bronze provenance survives |
| Blank names | Mentions index 4/GKG index 3 = empty; actual normalized WEB rows plus VALID status in Spark | Existing predicate reports 0 missing; explicit null-or-empty predicate reports 1 per dataset |
| Boundary windows | Full `Gold.compute` with events exactly at T, T−15m, T−60m, T−1440m | A01 totals 1, 2, 3 at 15/60/1440 minutes; event at T excluded |
| Eligible exact ties | Twenty current WEB documents, ten with themes X/Y; seven prior daily one-document windows with neither label; synthetic complete coverage for every width | Six burst rows: x=10, N=20, support=7, mean/stddev=0, expected=0, excess=10, score=5000, X rank 1/Y rank 2. Identical with input reversed and repartitioned from one to two partitions |
| Producer queue | Actual `KafkaPublisher` with controlled producer/clock | One BufferError then callback succeeds; persistent full queue returns failure/no offset; unresolved flush closes producer and rejects more work |
| Replay stall | Actual `RateLimiter` with monotonic clock double | At 4 records/s after a jump to t=10, next send then following send at 10.25; no catch-up burst |
| Malformed transport | Actual `decode_partition`, malformed JSON and Kafka tombstone; object client mocked | Exact topic/partition/offset/base64 evidence passed to create; raises `checkpoint held` rather than returning accepted rows |
| Source guard | Actual `validate_source`, AdminClient metadata/offset responses mocked | Original passes; changed cluster/partition inventory and expired offsets reject. Changed topic ID with the same cluster/name/partitions and offset range 0–20 containing required 5 still passes |
| Occurrence conflict construction | Current parser/message/decode for original event and changed action country at same source row | Both individually self-consistent envelopes decode; row ID equal, equality payload unequal. No native two-batch `Silver.apply` result is claimed |

The tie fixture supplies coverage deliberately; it does not establish upstream source
coverage. It injects only a Spark session into `Gold.compute`, bypassing service-backed
constructor setup, not replacing analytical SQL. Numerical sessions do not invoke the
native exact-Java guard and cannot qualify that path. Assertions retain complete
synthetic fixture definitions in the preserved scripts.

Primary new artifact checksums:

| Artifact | SHA-256 |
| --- | --- |
| `module_edge_probes.py` | `267275e439106e3bf277bc9bde688a724b5c3b28085e689fbb95045509ce4571` |
| `transport_edges.py` | `95fe4de9359895dad8d8a153d23d118d6a8cd287101a7be17b6b4c6160bbe710` |
| `module-edge-results.json` | `12933d50f8bd2810460e00e4770159a5f67678ac562ac20a50bec4564108f417` |
| `transport-edge-results.json` | `f75cbf3096532333c3f8781ad02184cdba16a5bd21048190d59f42f7008a4a6c` |

Source locations for review:

- Collection mismatch: `ingestion/parsers/common.py:36–60`,
  `storage/normalize.py:87–100`, `storage/silver.py:11–18`.
- Missing-source diagnostic: `storage/gold.py:370–373` versus normalized blank strings.
- Topic identity omission: `processing/streaming/runtime.py:21–36` versus frozen
  `destination.topics[*].id`; `storage/publication.py` constructs that fingerprint.
- Cross-batch risk: `storage/silver.py:179–182` compares only incoming occurrences;
  `:209–215` inserts unmatched IDs and checks presence, without a matched-payload
  comparison. Whole-source digests/barriers remain separate protections.

## Dashboard and browser checks

Both fixtures use retained publications, not a new upstream run:

- Real scope `p4_real_53a55e97c388`, publication
  `3346702a1284def4df9f2c2beab495e90675a2bc9c7a8a274b57856830f341e0`, endpoint
  `2026-11-06 00:30:00.000000`, `expect_ranked=False`.
- Positive scope `p3_gold_6eb45d355188`, currently active retained publication,
  endpoint `2026-10-09 01:00:00.000000`, `expect_ranked=True`.

Exact API entry point: `serving.dashboard.verify.run(scope, publication, endpoint,
expect_ranked=...)`. Results: `real-dashboard-results.json` and
`positive-dashboard-results.json`, each 22 panel/filter entries plus empty/absent
scope checks, Grafana version 12.2.0. Series verification compares timestamp/label/
value multisets; dimension and country filters compare original-value subsets.
Not every additional kind/category/width query independently asserts every value.

The first positive dashboard result filename collided with the harness execution
metadata filename (`history-dashboard.json`). The 18-row arithmetic result remained
intact; positive dashboard verification was repeated read-only and saved separately
as `positive-dashboard-results.json`. This is an evidence-harness error, not a project
defect. No earlier audit files were overwritten.

Actual browser command, after sourcing the existing service environment:

```bash
.venv/bin/python -B -m serving.tests.browser_smoke --directory .local-data/audits/module-reassessment-20261129/browser-real --scope p4_real_53a55e97c388 --publication 3346702a1284def4df9f2c2beab495e90675a2bc9c7a8a274b57856830f341e0 --endpoint '2026-11-06 00:30:00.000000' --expected-text TAX_FNCACT --expected-count 1909 > /tmp/gdelt-module-reassessment-1korph24/browser-workspace-profile.log 2>&1
```

Exit 0; browser result reports **14:22:51.982–14:23:12.855**, PASS, login,
TAX_FNCACT/1909 in initial viewport and lower-panel scroll without query errors.
The initial same command using directory
`/tmp/gdelt-module-reassessment-1korph24/browser-real` exited 1:
`TimeoutError: Firefox Marionette did not start`; Firefox log was empty. Workspace
profile retry passed. `/usr/bin/firefox` is a snap launcher, so `/tmp` isolation is a
plausible explanation, not a proven root cause or dashboard defect. No installation,
normal-profile changes or browser security-flag workaround was performed.

## Failed attempts, skipped checks and limits

Initial Spark numerical, UTC and native test attempts failed at the local Py4J socket:
`Failed to bind to /127.0.0.1:0`, caused by `SocketException: Operation not permitted`.
Local service socket probes likewise returned PermissionError. Required commands were
rerun with permitted loopback access. Numerical/UTC checks then passed; native failed
specifically at the Java guard:

```text
M04 requires Spark 4.1.3, Scala 2.13.17, Java 17.0.21.0.3+1-1-26.04.1-Ubuntu;
got Spark 4.1.3, Scala 2.13.17, Java 17.0.21.1+2-1-26.04.1-Ubuntu
```

Logs/metadata for the failed sandbox attempts remain as `spark-numerical.*`,
`spark-utc.*`, `native-merge.*`; permitted retries have the suffix above. Service
preflight found PostgreSQL 5432, Kafka 9092, S3 8333, ClickHouse 8123 and Grafana 3000
reachable. Native block is environment drift, not failed MERGE semantics. Spark's
native-Hadoop and socket ResourceWarnings did not fail the successful numerical tests.

Discovery skips are retained verbatim in `offline-core.log`/`offline-serving.log`:
23 core cases cover Bronze handoff, numerical Spark, four Kafka tests, live HTTP,
native prerequisites/Silver/worker/MERGE, real M06/recovery and role/S3 authorization;
two serving skips cover native UTC and stock ClickHouse integration. Numerical,
Kafka, PostgreSQL and UTC cases were executed separately. Stock ClickHouse test
provisions a database/roles, so the no-DDL protocol probe was used instead. Strict
Bronze enforcement is superseded for the prototype by ADR-002, not silently passed.

No new live upstream acquisition, native Silver/MERGE/rebuild, native Gold publication,
M06 connector/timer/late/recovery campaign, full physical reference comparison,
live-authority M07 export, hard-kill/node loss, catalog/control restore or Phase 6
work was completed. Existing recovery reports remain historical evidence.

Postflight at **14:26:46 UTC**: canonical owner **STOPPED**, no unfinished native
operations, unchanged M01–M06 artifact digest (`postflight.json`). Documentation
verification checked the new reports' local links, whitespace and required module/
finding coverage; `git diff --check` passed and application-path diffs were empty.
Existing Phase 6 edits were preserved. No commits/pushes were made.
