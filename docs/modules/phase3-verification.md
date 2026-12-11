# Phase 3 local execution verification — 2026-11-22

Status: all six implementation milestones passed their required local execution gates.
The scoped Phase 3 frozen-inventory demonstration is complete. This is not multi-node,
unbounded-live-acquisition, representative real-history or production fault qualification.

See the [implementation guide](phase3.md), [runbook](../operations/phase3.md),
[accepted architecture](../architecture/adr/ADR-001-spark-hybrid-baseline.md) and
[analytical catalogue](../project/business_problem.md). Phase 2 historical records
and deferred acceptance gaps are preserved.

## Baseline and environment

Implementation started on `main`, preserving the pre-existing modified roadmap and
untracked Phase 3 documentation. No commit, push, Docker command, system-package
installation, database bootstrap, SQL migration or storage policy change occurred.
Existing services were checked through clients: Kafka, PostgreSQL and S3 were reachable;
the canonical owner was initially STOPPED with no unfinished operations.

Runtime: Python 3.14.4, Spark 4.1.3, Scala 2.13.17, Java 17.0.21.0.3,
Kafka broker/client 3.9.1 for Spark, existing confluent-kafka 2.16.1 and PostgreSQL
16.10. The pinned connector and dependencies resolved into `.local-data/phase3/ivy`.
Existing Iceberg/JDBC/commit-bridge paths were reused. New run artifacts retain source
bytes and per-file hashes in `.local-data/phase3/artifacts/`; manifests preserve prior
artifact bindings. Local host checkpoint persistence qualifies driver restart only.

## Implemented integration changes

| Area | Changed/added implementation |
| --- | --- |
| Streaming execution | `processing/streaming/job.py`, `checkpoints.py`, `envelopes.py`, `pipeline.py`, `runtime.py`, `dispatcher.py`, `control.py`; `processing/__main__.py` CLI |
| Fixtures, real execution and reference | `processing/fixtures.py`, `spike.py`, `verify_silver.py`, `verify_control.py`, `demo.py`, `experiments.py`, `verify_timer.py`, `batch/reference.py`, `comparison.py`, `evidence.py` |
| Shared Phase 2 integration | `ingestion/parsers/common.py`, `events.py`; `storage/normalize.py`, `silver.py`, `gold.py`, `control.py`, `spark.py`, `manifests.py`, `bronze/remote.py` |
| Tests | `tests/test_processing_{checkpoints,envelopes,control,dispatcher,recovery,real_sample}.py` |
| Guides/current-status links | Phase 3 guide, runbook and this report; roadmap, root/storage READMEs, Phase 2 overview, architecture data flow/responsibilities and storage data contracts |

Existing source registration/publication barriers, canonical identities/native merge
receipts, global owner, revision-bound repairs, A01–A07 calculations, complete-generation
acceptance and bounded archive rebuilds remain authoritative. No new SQL table, migration,
service, metric definition or serving component was introduced. Source-version lookup was
narrowed to one logical source to avoid transferring the full ledger per fixture member.

## Actual gates

| Gate | Observed result | Evidence under `.local-data/phase3/` |
| --- | --- | --- |
| M1 initial + separate-process restart | PASS: 12 records in 4 batches per process, three partitions; offsets 0→4 then 4→8 per partition; incompatible checkpoint binding rejected; no canonical writes | `m1-20261122-v2/phase1-result.json`, `phase2-result.json`, receipts, progress and checkpoint; `m1-v2-phase*.log` |
| M2 native Silver/reference | PASS: 6 messages including duplicates → 3 facts; full-row bidirectional parity on all five Silver tables; original heads preserved | `m2-20261122/result.json`, `m2.log` |
| M3 split/interleaved completion | PASS: 9 messages → 6 facts over multiple batches; source completion based on unique source rows, parser-output digest and offset bounds; partial-source and identical retry behavior observed | `m3-20261122/result.json`, `completion-*.json`, `m3.log` |
| M3 SQL/native controls | PASS: empty and all-rejected sources, zero Kafka records, interrupted completion intent/reconnect, wrong epoch/missing input, stale claim/input, competing owner | `m3-control-20261122/result.json`, `m3-control.log` |
| M4 historical workload | PASS after independent checker correction: real Kafka → canonical Silver → accepted Gold; all three widths checked against independent arithmetic | `history-20261122/m4-check-result.json`, `m4-inspection.json`, fixture/contract/checkpoint; `history-m4*.log` |
| M5 idle/late/timer recovery | PASS on corrected fresh run: idle quarter-hour advancement, pause/resume, timer queued during batch, old/current window repair, training dependency correction, orderly stop, interrupted timer recovery | `m5-20261122-v2/timer-result.json`, `late-check-result.json`, `pending-late-repair.json`, `interruption/timer-recovery-result.json`, process logs and `m5-v2.log` |
| M6 independent historical reference | PASS: direct frozen Bronze → isolated reference Silver → reference Gold; 164 observations, 162 GKG facts, 1 Event, 1 Mention, 0 quarantine; all 132 window, 24 baseline, 24 burst rows match | `m6-reference-20261122/reference-result.json`, `m6-reference.log` |
| M6 receipt/driver failures | PASS: five separate-process failure/restart cases, each with exact five-table canonical parity and all 132/24/24 Gold rows; 698.123s total | `m6-final-recovery-20261122/result.json`, individual cases, failure/resume logs, stopped proofs/checkpoints; `m6-final-recovery.log` |
| Retained real-source sample | PASS: 1,007 source records, 0 rejects, three micro-batches; exact five-table Silver parity; 19,278 windows and 19,260 rows each in baselines/bursts match; 165.547s end to end | `m6-real-20261122/result.json`, `input.json`, `reference/reference-result.json`, runtime checkpoint/logs; `m6-real.log` |

Historical reference checks every declared end in the complete four-end generation.
The first failed matrix used its explicitly declared initial two-end scope. The
corrected matrix declares the full four-end scope before its first checkpoint binding
and compares all members against its newly computed independent reference. No accepted scope is replaced
with an undeclared subset. No reference input is copied from streaming Silver.

The corrected-artifact historical reference also passed independently in 89.584s:
`m6-final-reference-20261122/reference-result.json`. Its frozen batch is
`p3_run_a39f557879d3`, artifact
`596e56529978b64f3c2cc8e37c4e9c966ecb93e1c2048729d0fc87a20b8f0a8f`.
The corrected five-case matrix compared all four declared endpoints after every retry:

| Controlled failure boundary | Failure + retry + comparison seconds | Result |
| --- | --- | --- |
| Native observations commit before receipt | 154.740 | PASS |
| Silver completion before consumer/Gold work | 134.062 | PASS |
| Durable consumer-completion intent | 134.678 | PASS |
| Partial Gold staging after windows | 146.800 | PASS; same staged generation reused |
| Gold acceptance before acknowledgement | 125.740 | PASS; same accepted generation retained |

The retained real-source archive version is
`588c8a20419ba9b403ad591a74fa8efa33c40e41cef69c8bfd07083d6b60227c`,
SHA-256 `919683f91beb6051a64792fd630bf860fec5c11e67f0689c42ea49f147c806f3`.
It was replayed to `p3-real-85867ccd2265.{events,mentions,gkg}`, each with three
partitions. The GKG topic carried 1,007 records; independent reference observations/GKG
are both 1,007, Events/Mentions/quarantine are zero. Acknowledged publication took
0.947s (~1,063.7 records/s); this is one local publication measurement, not stream
throughput or a capacity claim. Per-run progress/checkpoint evidence retains the three
Spark batch boundaries. A single archive has insufficient historical coverage; matching
ineligible baseline rows does not establish a real historical scoring result.

## Numerical expectations and observations

Synthetic GKG history contains 20 documents per daily comparison window. X counts
over seven historical windows are `[0,2,4,0,2,4,2]`; zeros are eligible absent-topic
observations with N>0. Current X is 15/N=20; Y is separate and below ranking thresholds.
All required GKG feed/slot archives, including genuine synthetic empty members, are
stored/verified; absent earlier history contributes no fabricated baseline support.

Initial X at each width: support 7, expected ≈2, excess 13, lift ≈6.4935064935,
score ≈7.9608416640, rank 1. The delayed current observation changes 24h X to 16/N=21.
A separate delayed training observation changes one historical sample from 0/20 to
1/21. Independently verified corrected values at the original end:

| Width | X/N | Support | Expected | Excess | Score | Rank |
| --- | --- | --- | --- | --- | --- | --- |
| 15m | 15/20 | 7 | 2.1360544218 | 12.8639455782 | 8.7501296912 | 1 |
| 1h | 15/20 | 7 | 2.1360544218 | 12.8639455782 | 8.7501296912 | 1 |
| 24h | 16/21 | 7 | 2.2428571429 | 13.7571428571 | 8.9120834401 | 1 |

These are observed synthetic arithmetic results, not real news findings or detection
accuracy. A03/A07 definitions remain unchanged. Owner-approved `atol=1e-10`,
`rtol=1e-9` are centralized in `processing/comparison.py`; discrete fields, support,
training endpoints, eligibility and ranks are exact. Gold generation ID is the only
excluded column; canonical comparisons exclude no fields for these parser-clean inputs.

## Failures preserved and corrected

- First M1 run consumed input but evidence serialization failed on progress UUIDs.
  Fixed by using Spark's JSON progress representation; original directory/log retained.
- First M4 checker used `Row.count`, resolving to tuple's method. Accepted values were
  inspected and a corrected bracket-access checker passed read-only. The failed log
  was not overwritten and no tolerance was loosened.
- First M5 timer-only restart failed catalog lookup on a dispatcher thread without an
  active Spark session. A read-only experiment reproduced it and verified the expected
  UUID after session activation. Dispatcher initialization now activates its configured
  session for each task. All first-run evidence remains. Its stopped test owner was
  explicitly released only after process/task-stop proof and zero unfinished native ops.

- The first M6 matrix passed its first three cases, then stopped at partial Gold:
  retry entered Silver's global unfinished-operation guard before resuming Gold.
  A direct retry also exposed claim hashing that depended on nested JSON key order
  after PostgreSQL JSONB round-tripping. The fixes reuse an exactly matching completed
  Silver receipt and canonicalize only the new claim before operation hashing. Existing
  identity contracts were not changed. Original failed logs/checkpoints were retained.
  The original partial generation was reconciled with its retained exact source artifact
  and original claim ordering (`m6-partial-gold-reconcile-v2.log`,
  `m6-recovery-20261122/GOLD_windows/manual-reconciliation.json`). A new artifact/inventory
  and independent reference were then created for the full corrected matrix; historical
  bindings were not rewritten.

These failure experiments use injected exceptions followed by recorded Spark shutdown
and a separate process restart. They do not establish SIGKILL, machine-loss or automatic
failover behavior.

Controlled recovery preserves operation intents, native commit metadata, receipts,
offset logs, dirty/repair revisions and prior accepted output. Fixture recovery is an
explicit experiment action with exact-token checks, not automatic production failover.

## Acceptance coverage

| Required capability | Verification status |
| --- | --- |
| Existing Kafka publication/replay; three partitions and multiple batches | PASS, M1–M3 and historical replay |
| Shared parsing/normalization, provenance, duplicates and conflict rejection | PASS, envelope/contract tests and M2/M3 native parity; malformed transport remains separate fail-closed evidence |
| Observation event time, 15m/1h/24h outputs and late policy | PASS, M4 arithmetic and M5 current/older-window repairs; no watermark silently drops late data |
| Historical A03/A07 distinct-document share workload | PASS, seven eligible comparison days, genuine topic zeros, expected/excess/lift/score/eligibility/rank checked independently |
| Persistent checkpoint, separate-process restart, incompatible reuse rejection | PASS, M1 and M5; driver-local filesystem only |
| Consumer completeness, empty/rejected inputs, epoch/revision/owner controls | PASS, M3 SQL/native cases; producer completion alone is insufficient |
| Quiet input, serialized mutation, durable repair and interrupted timer | PASS, corrected M5 |
| Independent frozen-Bronze Silver and complete-generation Gold parity | PASS, original M6 reference and fresh corrected-artifact reference; no streaming-derived reference input |
| Native commit-before-receipt, completion interruption, partial Gold and lost acceptance response | PASS, corrected five-case matrix; original failed matrix remains FAIL |
| Retained HTTP-source transport/parsing and independent reference | PASS, 1,007-record retained HTTP GKG archive, three micro-batches; historical qualification remains insufficient |
| Multi-node deployment, broad failure/performance qualification | Deferred; local execution does not satisfy these later-phase requirements |

Final offline regression: `env -u RUN_PHASE3_RECOVERY -u RUN_PHASE3_REAL_SAMPLE
-u RUN_M05_SPARK -u RUN_PHASE2_NATIVE_MERGE PYTHONDONTWRITEBYTECODE=1
.venv/bin/python -B -m unittest discover -s tests -v` exited 0: 153 discovered,
130 passed, 23 opt-in skips (`final-offline.log`). In-memory Python compilation
passed for all 97 source/test files; `.venv/bin/python -m pip check` reported no
broken requirements. The existing Spark numerical regression
`RUN_M05_SPARK=1 .venv/bin/python -B -m unittest discover -s tests -p test_gold.py -v`
(with the runbook environment) exited 0: all 8 tests passed in 29.473s (`final-m05.log`).
Final read-only SQL checks found the canonical owner STOPPED, no unfinished native
operations, and final accepted scopes/source bindings matching both contracts
(`final-state.json`). Documentation checks passed for 175 local file/anchor references
and syntax of 12 Bash blocks without executing them (`final-doc-check.json`).
`git diff --check` passed. Opt-in real cases are reported
separately rather than being counted among these offline passes.

## Commands and limits

Exact CLI commands are in the [runbook execution record](../operations/phase3.md#executed-milestone-commands).
Per-run JSON records retain commands, timestamps, durations, offsets, counts, checkpoint
and output references. Child failure/resume commands and exit statuses are retained
alongside each case. Large fixtures/logs/source snapshots remain ignored local artifacts;
the versioned report and fixture-generation commands provide reconstruction instructions.

Observed Spark warnings include the intentionally short one-second test trigger falling
behind long bounded calculations, and PySpark socket ResourceWarnings during repeated
native comparisons. Do not interpret a passing correctness fixture as throughput/SLO
qualification. Full restore/maintenance, representative eligible real historical training,
fine-grained optimization, parallel staging, automatic failover, serving/dashboard and
multi-node deployment remain deferred. Retain snapshots/manifests; no expiry/deletion
automation was added.
