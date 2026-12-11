# Phase 3 processing operations

Status: 2026-11-22. All six milestones passed local execution, including the corrected
five-case recovery matrix and retained real-source independent reference.
Use the [verification report](../modules/phase3-verification.md) for actual results and
[implementation guide](../modules/phase3.md) for scope/contracts. A command existing is
not evidence that every associated acceptance test passed.

## Environment and service preparation

Run from the repository root. The owner manages Docker manually; processing commands
neither start nor stop infrastructure. Kafka must be reachable at the contract's broker,
and the existing PostgreSQL control/JDBC catalog and SeaweedFS endpoint must be available.
If unavailable, use the owner procedures in [Kafka operations](../../ingestion/OPERATIONS.md)
and [M04 setup](../../storage/docs/operations.md#before-the-first-run). Do not rerun
bootstrap, grants, migrations or bucket policies as routine processing setup.

The actual executions below used this existing environment without printing credentials:

```bash
set -a
. .local-data/m04.env
set +a
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export SPARK_LOCAL_IP=127.0.0.1
export TZ=UTC
export M04_COMMIT_JAR="$PWD/.local-data/m04-build/spark-4.1.3-scala-2.13-iceberg-1.12.0-jdbc-42.7.8/m04-commit.jar"
```

Use the existing project `.venv`. `processing.streaming.job` adds the exact Spark
Kafka connector to the existing Spark/Iceberg/JDBC session. `--ivy` defaults to
`.local-data/phase3/ivy`; the initial run copied the existing Ivy cache there and
resolved missing connector dependencies. No global/system package installation occurred.
The local processing profile uses a 768m driver, two shuffle partitions and the
configured M04 Spark master. A short one-second runtime trigger is used in these
verification workflows; timer checks default to 60 seconds. These are local settings,
not performance promises.

Useful existing SQL-only inspections:

```bash
.venv/bin/python -B -m storage inspect owners
.venv/bin/python -B -m storage inspect operations
.venv/bin/python -B -m storage inspect heads
.venv/bin/python -B -m storage inspect repairs
.venv/bin/python -B -m processing --help
```

There is no `storage preflight` command. Do not treat an unfinished operation/owner as
an available fixture. The runtime validates source metadata and retained offsets,
never silently falls back to latest, and preserves failures for reconciliation.

## Executed milestone commands

All commands below were executed with the environment above. Large evidence remains
under ignored `.local-data/phase3/`; keep it and the referenced remote objects.

```bash
.venv/bin/python -B -m processing spike --directory .local-data/phase3/m1-20261122-v2 --phase 1 > .local-data/phase3/m1-v2-phase1.log 2>&1
.venv/bin/python -B -m processing spike --directory .local-data/phase3/m1-20261122-v2 --phase 2 > .local-data/phase3/m1-v2-phase2.log 2>&1
.venv/bin/python -B -m processing verify-silver --directory .local-data/phase3/m2-20261122 > .local-data/phase3/m2.log 2>&1
.venv/bin/python -B -m processing verify-silver --directory .local-data/phase3/m3-20261122 --completion > .local-data/phase3/m3.log 2>&1
.venv/bin/python -B -m processing verify-control --directory .local-data/phase3/m3-control-20261122 > .local-data/phase3/m3-control.log 2>&1
```

These all exited 0. The spike used three partitions and four micro-batches in each
separate process, 12 records each, the same checkpoint and incompatible-reuse rejection.
M2 produced three facts from six messages and exact five-table Bronze reference parity.
M3 produced six facts from nine messages with split/interleaved completion proof.
The control gate used verified empty/all-rejected sources without Kafka records.

The first spike attempt in `m1-20261122` failed evidence serialization after consumption;
its checkpoint/log remain. Do not rerun phase 2 repeatedly or delete a failed directory.
Use a fresh directory for another two-phase experiment.

```bash
.venv/bin/python -B -m processing prepare-demo --directory .local-data/phase3/history-20261122 > .local-data/phase3/history-prepare.log 2>&1
.venv/bin/python -B -m processing demo --directory .local-data/phase3/history-20261122 > .local-data/phase3/history-m4.log 2>&1
.venv/bin/python -B -m processing demo --directory .local-data/phase3/history-20261122 --check-only > .local-data/phase3/history-m4-check.log 2>&1
```

Preparation exited 0, storing 1,542 synthetic source versions with actual verified
empty ZIP members. The stream command accepted Gold but exited 1 because the independent
checker accessed `Row.count` as an attribute. Corrected read-only checking exited 0;
all three widths have X=15/N=20, support 7 and rank 1. The original failed log and
accepted generation were preserved. No tolerance was loosened.

```bash
.venv/bin/python -B -m processing verify-timer --source-contract .local-data/phase3/history-20261122/contract.json --directory .local-data/phase3/m5-20261122 --ivy .local-data/phase3/ivy > .local-data/phase3/m5.log 2>&1
.venv/bin/python -B -m processing verify-timer --source-contract .local-data/phase3/history-20261122/contract.json --directory .local-data/phase3/m5-20261122-v2 --ivy .local-data/phase3/ivy > .local-data/phase3/m5-v2.log 2>&1
```

The first attempt passed idle/late arithmetic but failed timer-only restart because
the dispatcher thread lacked an active Spark session. A read-only experiment verified
the fix; the exact stopped fixture owner was explicitly released after proof, without
changing data/bindings. The corrected fresh-epoch run exited 0, including the interrupted
plan restart. `timer-result.json` lists child commands/logs and observed acceptance.

```bash
.venv/bin/python -B -m processing reference --contract .local-data/phase3/m5-20261122-v2/contract.json --directory .local-data/phase3/m6-reference-20261122 --ivy .local-data/phase3/ivy > .local-data/phase3/m6-reference.log 2>&1
```

This exited 0: direct Bronze reads rebuilt separate reference Silver/Gold, matching
164 observations and every Gold row at all four declared endpoints (132 windows,
24 baselines, 24 bursts). No canonical columns were excluded; only Gold generation ID
is operationally different. Owner-approved float tolerances are centralized in
`processing/comparison.py`; discrete fields and ranks remain exact.

The first process-failure matrix used this actual invocation (it stopped at partial Gold):

```bash
export RUN_PHASE3_RECOVERY=1
export PHASE3_REFERENCE_CONTRACT="$PWD/.local-data/phase3/m5-20261122-v2/contract.json"
export PHASE3_REFERENCE_RESULT="$PWD/.local-data/phase3/m6-reference-20261122/reference-result.json"
export PHASE3_RECOVERY_ROOT="$PWD/.local-data/phase3/m6-recovery-20261122"
.venv/bin/python -B -m unittest discover -s tests -p test_processing_recovery.py -v -f > .local-data/phase3/m6-recovery.log 2>&1
```

`-f` stops at a failed gate. Each case explicitly interrupts a separate process,
retains its checkpoint/stopped-task proof, releases only its stopped fixture owner,
and retries before comparing with the pinned independent reference. Aggregate PASS
is recorded only when all five cases finish. The first matrix failed; the corrected
matrix below passed. Real-source execution is recorded separately.

The initial matrix passed the first three cases but failed partial-Gold recovery.
Original logs/checkpoints were preserved; the original partial generation was reconciled
using its pinned source artifact. The corrected attempt froze a new inventory under the
new code and declared all four endpoints before first binding. The clone operation used the original M5 contract and directory
`.local-data/phase3/m6-final-base-20261122`; its `clone-evidence.json` records the source
batch, new batch and artifact. The contract was explicitly prepared with `ends` equal
to all four original scope endpoints, `initial_clock=max(ends)`, `scheduled_ends=[]`.
No previously bound contract was changed.

```bash
.venv/bin/python -B -m processing run --contract .local-data/phase3/m6-final-base-20261122/contract.json --directory .local-data/phase3/m6-final-base-20261122/runtime --available-now > .local-data/phase3/m6-final-base.log 2>&1
.venv/bin/python -B -m processing reference --contract .local-data/phase3/m6-final-base-20261122/contract.json --directory .local-data/phase3/m6-final-reference-20261122 > .local-data/phase3/m6-final-reference.log 2>&1
export PHASE3_REFERENCE_CONTRACT="$PWD/.local-data/phase3/m6-final-base-20261122/contract.json"
export PHASE3_REFERENCE_RESULT="$PWD/.local-data/phase3/m6-final-reference-20261122/reference-result.json"
export PHASE3_RECOVERY_ROOT="$PWD/.local-data/phase3/m6-final-recovery-20261122"
.venv/bin/python -B -m unittest discover -s tests -p test_processing_recovery.py -v -f > .local-data/phase3/m6-final-recovery.log 2>&1
```

The corrected base run, independent reference and all five corrected recovery cases
exited 0. Each case matched exact canonical relations and the full 132/24/24 Gold rows;
the matrix took 698.123 seconds. The initial failed run remains recorded as failed.

The retained HTTP GKG sample passed with this actual command; its result is separate
from the synthetic historical support claim:

```bash
export RUN_PHASE3_REAL_SAMPLE=1
export PHASE3_REAL_ROOT="$PWD/.local-data/phase3/m6-real-20261122"
export PHASE3_REAL_SOURCE_VERSION=588c8a20419ba9b403ad591a74fa8efa33c40e41cef69c8bfd07083d6b60227c
.venv/bin/python -B -m unittest discover -s tests -p test_processing_real_sample.py -v -f > .local-data/phase3/m6-real.log 2>&1
```

This exited 0 in 165.562s (unittest elapsed): 1,007 source records, no parser rejects,
three micro-batches, full canonical parity and all 19,278/19,260/19,260 Gold rows matched.
`m6-real-20261122/result.json` retains the source SHA-256, topic/partition inventory,
child command, checkpoints and independent reference result. Historical qualification
remains insufficient for this single archive.

## Prepare inputs and an execution contract

Use [Phase 1 replay](../../ingestion/OPERATIONS.md) for registered local archives, or
[M04 publication](../../storage/docs/operations.md#durable-publication) for durable
registered sources. Historical download alone does not publish. Preserve expected
slots and explicit gaps with the [coverage procedure](../../storage/docs/phase2-prerequisites.md).
Producer receipts/barriers alone do not certify consumption. The real tests use the
existing durable publisher and isolated topics, never fabricated barriers.

`prepare-demo` creates the deterministic historical fixture. It is resumable through
its `preparation.json` during preparation; reproducing a completed run uses its retained
exact ZIP versions/checksums. Generating a new isolated fixture deliberately creates
new identities. `verify-timer` freezes a new artifact/inventory while retaining old
sources, explicitly selecting a new training-correction archive in place of one future
empty source. Corrected attempts use fresh topics and producer epochs.

`clone-run` can freeze a compatible execution in a fresh directory; its `--help`
describes the optional deterministic training-correction experiment. Existing frozen
batches and checkpoint contracts are never silently rebound to changed code. A changed
artifact requires a new compatible inventory/query epoch or the retained original code.
Exact source snapshots are under `.local-data/phase3/artifacts/<digest>/manifest.json`.

The current JSON contract contains actual implemented fields:

| Field | Meaning |
| --- | --- |
| `schema` | `m06-checkpoint-v1`; unknown contracts fail |
| `query_epoch`, `artifact`, optional `source_artifact` | Query identity and exact processing code binding |
| `bootstrap`, `cluster_id`, `destination` | Broker plus producer-managed incarnation fingerprint; managed epochs remain necessary when topic IDs are unavailable |
| `batch_id`, `publications` | Frozen registered source inventory and source-version → producer-publication ID mapping |
| `silver_namespace`, `gold_namespace` | Isolated canonical scope and complete-generation output scope |
| `initial_offsets` | Explicit topic/partition start map; checkpoint resume takes recorded progress |
| `ends`, optional `scheduled_ends`, `initial_clock` | Declared initial endpoint scope and finite replay schedule |
| `as_of` | Frozen information-availability/evaluation clock |
| optional `max_offsets` | Bounded Kafka intake; default 1000 |

Never copy credentials into this contract. The bounded demonstration uses a frozen
source inventory and replay/evaluation clock; unbounded acquisition/scope evolution
is not claimed. New records outside the registered scope fail validation visibly.

## Run, observe, stop and restart

Use `processing run --help` for exact options. Supply the frozen contract and a
runtime directory; checkpoints live at `<directory>/checkpoint`, with a sibling
binding, per-batch intents/completions and a local execution lock. A replay clock file
is JSON containing `clock` as an explicit UTC-offset timestamp. Keep clock progression
within the contract's declared schedule/availability clock; equal clocks pause, earlier
clocks fail. Future record timestamps never advance the clock.

The dispatcher serializes Spark/canonical work. Timer submissions do not independently
write tables and are coalesced while work is pending. No input-only callback is relied
on for idle boundaries. Generations replace the full declared scope, including empty
outputs/disappearing dimensions; older work uses the existing conservative repair path.

Observe `runs/*.json`, `checkpoint.batches/*.json`, SQL query/scope/claim records,
repair state and the accepted manifest. Run JSON contains exact command, timestamps,
duration, query progress and serialized dispatcher events. Spark progress input counts
can reflect repeated actions; producer receipts and planned offset ranges establish
transport accounting. Do not treat source publication completion or a healthy broker
as analytical completion.

`storage inspect-gold --gold-namespace <actual namespace> --limit 5` is an existing
Spark-backed pinned reader; replace the bracketed value with the actual contract
namespace. It is not a writer. Native files alone do not grant acceptance. Read the
accepted manifest once; inspect source/quality flags, baseline support, pending correction,
full endpoint membership and receipts rather than mixing latest table snapshots.

SIGINT/SIGTERM stop timer submission, drain work, stop the query/Spark and retain
evidence. Restart with the same contract, runtime directory and checkpoint. Do not
edit offset logs, delete checkpoints or default to latest after retention loss. Restore
or replay Bronze into an explicit new epoch when retained offsets are unavailable.

For a failed canonical writer, preserve RUNNING ownership and inspect operations first.
Follow [stopped-owner recovery](../../storage/docs/operations.md#release-a-stopped-owner-then-reconcile).
The isolated `recover-fixture --proof <actual proof JSON>` command additionally requires
an exited controlled-fault process, recorded stopped Spark, exact owner token, isolated
p3 namespaces and no unrelated unfinished native operation. It is an explicit test
recovery action, not automatic failover. Failed or stale candidates do not become visible.

## Independent reference and result interpretation

`processing reference` requires all selected sources complete and repairs finished.
It reads the same frozen Bronze archives into a separate reference namespace, compares
canonical relations first, then computes matching endpoints and Gold baselines. It
never copies streaming Silver or activates reference heads as live truth.

Exact identities/statuses/counts/dimensions/coverage/support/training endpoints/eligibility/
ranks must match. Float comparison uses the approved tolerance, preserving nulls and
row multiplicity. Only explicitly declared operational exclusions are allowed. Independent
hand-calculated fixture expectations remain necessary because shared metric code can
repeat a bug in both paths. Parser-rejection/quality edge fixtures are accounted separately
from the clean positive-scoring corpus.

A pending repair, missing endpoint, unaccepted candidate or unexplained difference is
not final convergence. An incomplete real baseline must remain labeled; it does not
establish eligible representative historical scoring. Skipped tests are not PASS.

## Regression and limits

Final offline regression exited 0 (153 discovered, 130 passed, 23 opt-in skips).
The existing numerical Spark regression also exited 0 (8 passed, 29.473s).
These actual final invocations used the environment above:

```bash
env -u RUN_PHASE3_RECOVERY -u RUN_PHASE3_REAL_SAMPLE -u RUN_M05_SPARK -u RUN_PHASE2_NATIVE_MERGE PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -B -m unittest discover -s tests -v > .local-data/phase3/final-offline.log 2>&1
RUN_M05_SPARK=1 .venv/bin/python -B -m unittest discover -s tests -p test_gold.py -v > .local-data/phase3/final-m05.log 2>&1
```

Opt-in SQL/native cases and their write scopes are described in the
[prerequisite runbook](../../storage/docs/phase2-prerequisites.md#verification-and-remaining-boundaries).
Do not enable unrelated service/fault tests casually. Retain fixture ZIPs, source
snapshots, manifests, checkpoint/receipt evidence and accepted snapshots. No automatic
cleanup/expiry is provided. Local Spark success proves neither multi-node deployment
nor scalability, storage replication, full restore or detection accuracy. Fine-grained
repair, parallel staging, automatic failover, serving/dashboard and Phase 5 infrastructure
remain outside this implementation.

## Downstream serving

After M06 accepts Gold, use the separate [Phase 4 runbook](phase4.md) to publish or
poll that namespace. M06 does not require ClickHouse/Grafana to accept Gold or
advance its checkpoint. Keep the original query contract/checkpoint unchanged.
