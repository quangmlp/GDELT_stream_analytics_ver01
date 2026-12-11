# Phase 4 execution verification — 2026-11-23

**Update 2026-11-27:** real export and dashboard verification passed. See the
[real-data completion report](phase4-real-verification-20261127.md). The dated
failures and stop-point instructions below are historical evidence.

Status: **deterministic local acceptance PASS; real-data extension incomplete.**
The owner subsequently required real source data in the dashboard. Its M06 run
passed; real ClickHouse publication failed memory limits and awaits a full retry.
See the [shutdown handoff](phase4-handoff-20261123.md). The corrected deterministic
Kafka/M06/ClickHouse/Grafana scenario, regressions, serving recovery and browser smoke
passed. This does not establish distributed deployment or production qualification.

See the [implementation contract](phase4.md), [runbook](../operations/phase4.md),
[Phase 3 baseline evidence](phase3-verification.md) and
[analytical catalogue](../project/business_problem.md).

## Baseline and environment

Implementation began on clean `main`, commit `ec584b8` (Phase 3 implementation).
All implementation is under `serving/`; upstream source, tests, configuration,
migrations, historical datasets and checkpoints are preserved. No agent Docker
command, system installation, global configuration change, commit or push occurred.
The owner pulled/started the separate serving profile manually.

Kafka 9092, PostgreSQL 5432 and S3 8333 were reachable. Grafana 12.2.0 and ClickHouse
25.8.4.13 were started by the owner; the datasource is pinned to 4.10.0. Existing
Python 3.14/Spark 4.1.3/Scala 2.13/Java 17 and M04 bridge/dependencies are reused.
All fixture/output/log/checkpoint artifacts are ignored under `.local-data/phase4/`.
Private environment values were not displayed or versioned.

## Current gates

| Gate | Actual result | Evidence under `.local-data/phase4/` |
| --- | --- | --- |
| Existing Phase 3 offline regression | PASS: 153 discovered, 130 passed, 23 opt-in skips; 4.323s | `phase3-regression.log` |
| Existing M05 Spark numerical regression | PASS: 8 passed; 32.148s | `m05-regression.log` |
| M07/M08 offline contracts | PASS: 11 discovered, 10 passed, 1 opt-in skip | `unit-final-v2.log` |
| Actual ClickHouse protocol | PASS: all 11 tests, including isolated-database staging/retries, empty replacement, disappearing dimension, delayed old activation and view-only permissions; 0.727s | `clickhouse-tests-final-v2.log`; mock-authority boundary fixture, not M06 E2E |
| Grafana empty/unavailable scope | PASS: healthy datasource and all 13 initial panel queries returned zero rows for absent scope | Actual datasource query API during preflight; later dashboard adds an attention-trend panel |
| Grafana real positive preflight | PASS: real accepted M06 generation from first run, analytical values checked through real datasource backend, filters and hierarchy; 21 panel/filter queries | `dashboard-preflight.json` |
| Corrected full M06/M07/M08 scenario | PASS: 382.499s, three initial batches, accepted generations and sequences 1→2→3, all final relation values verified | `e2e-v2.log`, `e2e-20261123-v2/result.json`, `commands.json`, runtime/logs/checkpoints |
| Actual Firefox browser | PASS: Firefox 152.0.5, real login and provisioned dashboard, visible theme X count 15 / denominator 20, no query error in initial viewport; 15.157s | `browser.log`, `browser-20261123/result.json`, `dashboard.png`, Firefox log; separate isolated profile |
| Polling lifecycle | PASS: unchanged accepted generation skipped Spark, status revision 9→12, SIGTERM exit 0; 4.374s | `watch-result.json`, `watch.log` |
| Final state | PASS: accepted=served generation, canonical owner STOPPED, no unfinished native operations, repair COMPLETE, pending=false, original processing artifact unchanged | `final-state.json` |

Source authority is deliberately distinguished. Protocol unit tests mock accepted
Gold control records; the actual ClickHouse boundary test uses the same narrow fixture
to exercise fully empty relations. It does not prove M06 analytics or acceptance.
The genuine end-to-end run reads retained Bronze, publishes new Kafka topics, executes
unchanged Structured Streaming/M06 and discovers its actual native accepted manifest.
No accepted-Gold object is manually constructed for that end-to-end claim.

## Failures retained and corrected

- The initial local ClickHouse profile's four-thread background pool violated the
  server's default MergeTree mutation free-entry threshold. Owner-provided error log
  identified BAD_ARGUMENTS. Restoring 16 background threads fixed that startup error.
- A custom global pool limit of 128 left `/ping` healthy while authenticated SQL
  timed out. Removing that cap and owner restart made `SELECT version()` respond.
  `init.log` preserves the failed setup; later initialization passed. Memory limits
  and persistent volumes were retained, without system-setting changes.
- Default invoker-security views required underlying staging-table SELECT. The first
  actual ClickHouse test reached that denial. Explicit definer views fixed the narrow
  read path; the dashboard still cannot read staging or insert rows. Original failure
  remains in `clickhouse-tests.log`.
- Grafana's pinned driver sends the `limit` setting during connection creation.
  A direct read-only experiment returned READONLY for that setting, while other
  required connection options worked. The reader now allows a bounded change to
  `limit` and `max_execution_time`, retaining readonly=1 and view-only grants. Health
  and all panel queries then passed. No broad write permission was granted.
- First full E2E run completed M06 and real M07 interrupted/retried publication, then
  failed a verifier DateTime64 query parameter on an ISO-offset timestamp. The check
  now binds a string and explicitly parses UTC; analytical data was not changed.
  `e2e.log`, `e2e-20261123/commands.json`, checkpoints and serving records remain.
  The corrected full run uses new topics/namespaces and separate evidence.

## Acceptance and measurements

The corrected run executed from **2026-11-23 08:35:03 UTC to 08:41:25 UTC**.
Its scope is `p3_gold_6eb45d355188`; the three fresh topics and their partition maps
are recorded in `e2e-20261123-v2/contract.json`. There are three partitions per topic.
M06 consumed 60, 59 and 45 records in its initial batches, then 2 deliberately delayed
records after restart: **166 transport records**, including two controlled duplicates.
Final native canonical facts are 162 GKG, one Event and one Mention. The input corpus
includes seven eligible daily baseline observations and genuine absent-topic zeros.
This is deterministic analytical verification, not observed news or detection accuracy.

| Release | Native accepted Gold generation | Windows / baselines / bursts | Activation |
| --- | --- | --- | --- |
| Initial | `6db5950b2dd13ed2ea80e3d5862e69554cef184881526dd251b7023a32845493` | 61 / 12 / 12 | 1 |
| Late correction | `fa01f7a1fa90e6e2a680cdd0bdaf6efb4543e349c29e7c206f987f281b232b3d` | 64 / 12 / 12 | 2 |
| Quiet-input endpoint | `e8c8be07383895e922580b5b7168e7b005d54267f837600865d543156f2513cd` | 98 / 18 / 18 | 3 |

Final serving publication:
`a3c0a034cea8f36d041cb3cd8d33c6e9591c32d8b0ce9f1558ab9ec066d61435`.
The final complete scope has three endpoints, including the timer-added endpoint;
no undeclared subset was substituted. M07 verified every original Gold receipt with
Spark, then compared every projected typed field and relation multiplicity in
ClickHouse. At final acceptance all **134 serving rows** matched their bound inventory.
The original M06 artifact remains
`596e56529978b64f3c2cc8e37c4e9c966ecb93e1c2048729d0fc87a20b8f0a8f`.

The run recorded a real pending repair/status before late replay, then let unchanged
M06 process the delayed current/training observations and accept the repaired full
scope. An interrupted stage had no active marker. An authorization interruption left
the previous active release visible until separate-process `resume`. A lost marker
response recovered the same authorized identity/sequence. Mirroring the older sequence
again did not displace sequence 3. Same-generation, unchanged-code retry did not advance
its activation or multiply visible rows. Fake-authority protocol tests separately cover
fully empty generations and removed dimensions; M05 itself retains population-total
rows even for zero-population windows.

Final X at the original endpoint preserves the accepted A03/A07 numerical definitions:

| Width | Distinct documents / N | Support | Expected | Excess | Score | Rank |
| --- | --- | --- | --- | --- | --- | --- |
| 15m | 15 / 20 | 7 | 2.1360544218 | 12.8639455782 | 8.7501296912 | 1 |
| 1h | 15 / 20 | 7 | 2.1360544218 | 12.8639455782 | 8.7501296912 | 1 |
| 24h | 16 / 21 | 7 | 2.2428571429 | 13.7571428571 | 8.9120834401 | 1 |

These values and lift are retained in `final-state.json`; baseline zero/training support
semantics were not replaced by mentions percentage change. M07 adds no analytical
calculation. Grafana's **14 panels / 21 panel-and-filter queries** passed through the
actual datasource. Scalar analytical values, ranks, dimensions and statuses were
compared with direct view queries. Arrays/time formatting and the time-series reshape
are presentation conversions, not recomputation; full typed payload parity was checked
before serving activation. Browser smoke verifies the initial visible positive viewport;
it does not claim exhaustive visual inspection of every lazy-rendered panel.

| Local measurement | Observed result | Scope |
| --- | --- | --- |
| Successful initial publication | 17.506s for 85 rows | Complete CLI includes Spark startup, pinned Gold validation, SQL and HTTP; after controlled partial staging |
| Same-generation CLI retry | 16.406s | Includes pinned read/verification; activation unchanged |
| Authorization recovery | 0.967s | Separate process, inventory verification and marker mirror; no Spark |
| Lost marker-response recovery | 0.817s | Separate process, same authorized sequence |
| Representative ClickHouse query | 20 iterations: median 16.316ms, p95 21.336ms, max 23.206ms | Read-only theme query over small local served fixture |
| Grafana panel/filter queries | Median 27.814ms, max 46.735ms | 21 sequential datasource queries; no concurrent-user load or browser rendering included |
| Full corrected scenario | 382.499s | M06 initial/late/quiet processing plus real publisher faults/retries, Grafana queries and benchmark |

Each M06 and M07 child command, timestamp, duration, log and status is in
`e2e-20261123-v2/commands.json`; commands are reproduced in the runbook. Expected
fault exits were: stage 1, authorization 1, marker-response 1. Their separate-process
retries/resumes exited 0. M06 initial/late/quiet invocations exited 0 (131.230s,
92.759s and 63.529s). No injected-failure log was overwritten or relabeled as a
successful initial execution.

## Acceptance assessment

| Definition-of-done requirement | Result / evidence |
| --- | --- |
| M07 publishes accepted Gold through ClickHouse | PASS, genuine M06 source/manifests and final inventories |
| Ordering, consistency, idempotency and recovery | PASS, full payload verification, unchanged retry, three separate-process failure/recovery boundaries and delayed old marker |
| M08 displays served analytics | PASS, actual Grafana datasource/14 panels/filters and Firefox positive viewport |
| Phase 3→M06→M07→M08 exercised | PASS, fresh Kafka topics, native Spark writes/acceptance; no fabricated accepted object |
| Relevant Phase 3 regressions | PASS, 130 offline and eight Spark numerical tests; 23 unrelated opt-in tests skipped separately; native M06 pipeline exercised by E2E |
| Architecture documents | Updated data flow, accepted-head/activation/query path and M05–M08 responsibilities; M09/M10 unchanged |
| Phase 4 documentation | Module, operations and this evidence report, with exact commands and retained failures |
| Implementation organization | All code/tests/config/fixtures under `serving/`; upstream code/tests/migrations unchanged |
| Actual evidence and limitations | Retained ignored manifests/logs/checkpoints/results/screenshot; local limitations below remain explicit |

The previous full Phase 3 independent batch-reference/recovery matrix was not rerun:
its evidence remains authoritative for unchanged upstream code. This phase reran its
offline and Spark numerical suites and exercised real M06 initial processing,
checkpoint restart, late repair and quiet-input handling. Broader Phase 3 opt-in
suites were skipped, not marked passed. No serving interpretation substitutes for
an independent historical reference.

## Final repository checks

In-memory compilation passed for 114 Python source/test files, dependency consistency
reported no broken requirements, and `git diff --check` passed. Final documentation
link/Bash-syntax results are recorded after the final check. The final diff consists
of `serving/`, three Phase 4 documents, and focused current-status/integration links in
README, architecture, roadmap and Phase 3 guides. No upstream application source was
modified; no commit or push was made.

Only local single-node behavior is qualified. Hard-kill/host failure, replicas,
automatic failover, large exports, full restore, M09/M10 and representative real-world
historical detection accuracy remain deferred. Browser evidence is separate from the datasource/API checks. No benchmark value is
estimated or used to claim distributed scalability.

## Real-source extension and shutdown — 2026-11-23

The owner requested actual GDELT data rather than only the synthetic correctness
fixture. Six verified retained HTTP archives at `20261106001500`, both feeds for
Events/Mentions/GKG, were replayed into fresh topics. Publication accepted 8,559
records with no source-parser rejects. Five real M06 batches committed successfully;
all six sources are complete, with 2,380 valid Events, 3,878 valid Mentions and
2,301 valid GKG facts. Accepted Gold in `p4_real_53a55e97c388` has 44,730 window,
27,783 baseline and 27,783 burst rows. Exact retained manifest/checksum/progress
evidence is under `.local-data/phase4/real-20261123-v2/`.

The full real export failed with ClickHouse MEMORY_LIMIT_EXCEEDED (511.15 MiB RSS,
512 MiB maximum, 5.34 MiB next allocation). No activation was emitted; partial
staging remains hidden. The client now bounds parser/insert blocks and thread
counts. A 500-row identical retry of existing largest-evidence rows passed
(`memory-spike.json`), but **a full export retry has not run**. This is not real-data
serving acceptance. New real scopes are prioritized in the selector once activated;
no eligible historical burst claim is possible from a single quarter-hour.

The owner requested shutdown preparation at about 10% battery. Heavy processing is
stopped. `shutdown-state.json` confirms canonical owner STOPPED, no unfinished
native operations, five committed batches and no real serving release. Resume
M07 from accepted Gold, not Kafka/Spark. The [handoff](phase4-handoff-20261123.md)
contains exact current identities, next commands, unexecuted checks and test limits.
