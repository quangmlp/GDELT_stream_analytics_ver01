# Phase 4 shutdown handoff — 2026-11-23

**Update 2026-11-27:** real export and dashboard verification passed. See the
[real-data completion report](phase4-real-verification-20261127.md). The dated
failures and stop-point instructions below are historical evidence.

**Stop point requested by the owner at approximately 10% battery.** Heavy work is
stopped. Do not mark the expanded real-data requirement complete: the real M06 run
passed, but its full ClickHouse export/retry and real-data dashboard checks remain.

## Current state

- Branch: `main`, starting commit `ec584b8`. Nothing committed or pushed. All Phase 4
  code/config/tests are under `serving/`; upstream implementation remains unchanged.
- Deterministic Phase 4 E2E passed: Kafka → unchanged M06 → accepted Gold → M07 →
  ClickHouse → Grafana, three micro-batches, late repair, quiet input, ordered
  activations, separate-process publisher recoveries, panel queries and browser smoke.
  Evidence: `.local-data/phase4/e2e-20261123-v2/result.json` and `commands.json`.
- Owner then explicitly required **real data**. Six retained verified HTTP GDELT
  archives (Events, Mentions, GKG × main/translingual) at `20261106001500` were
  replayed into new three-partition topics. **8,559 records**, zero source-parser
  rejects. Frozen checksums/manifests/publications are in
  `.local-data/phase4/real-20261123-v2/input.json` and `contract.json`.
- Real M06 processing **passed**, all five checkpoint batches committed (`0..4`).
  Canonical facts: **2,380 Events, 3,878 Mentions, 2,301 GKG**; all six sources
  consumer-complete. Do not rerun/replay this work merely to retry serving.
- Real Gold scope: **`p4_real_53a55e97c388`**. Accepted generation:
  `ed0e057f64b1635719d0a5796e3ea033184e6ebaaaa0e415c44cc43ab4e7943e`.
  Outputs: **44,730 windows, 27,783 baselines, 27,783 bursts**.
- Real M07 export **failed** on ClickHouse total memory limit: current RSS 511.15 MiB,
  maximum 512 MiB, next allocation 5.34 MiB. Partial staging is retained and **hidden**;
  there is no active release for the real scope. This is why the user still sees
  only the two synthetic `p3_gold_...` scopes.
- `serving/clickhouse/client.py` now bounds publisher reads/inserts to one thread,
  small blocks and no parallel parsing. A real experiment reread and identically
  reinserted 500 existing largest-evidence staged rows successfully without activation.
  Evidence: `.local-data/phase4/memory-spike.json`. **The complete real export has
  not been retried with this change.** Keep this distinction explicit.
- Final lightweight shutdown check: canonical owner **STOPPED**, **no unfinished
  native operations**, six sources complete, real serving visibility false.
  Evidence: `.local-data/phase4/shutdown-state.json` (2026-11-23 09:12:35 UTC).

Checkpoint: `.local-data/phase4/real-20261123-v2/runtime/checkpoint`.
Native logs: `real-20261123-v2/m06-real.log`, `m07-real.log`; coordinator
`.local-data/phase4/real-e2e.log`; exact commands in the real run's `commands.json`.
Private credentials: `.local-data/m04.env` and `.local-data/phase4/services.env`.
Never print them or commit browser profiles/data/checkpoints.

## First actions on resume

Read root `AGENTS.md`, this handoff, [module contract](phase4.md),
[verification](phase4-verification.md) and [runbook](../operations/phase4.md).
Check Git status and existing processes/services. The owner manages Docker manually;
do not execute Docker commands. Never delete/reset data, checkpoints or failed logs.

If services were stopped, the **owner** can start them with their retained volumes:

```bash
sudo docker compose -f compose.yaml up -d
sudo docker compose -f storage/compose.yaml up -d
sudo docker compose --env-file .local-data/phase4/services.env -f serving/compose.yaml up -d
```

No initialization or SQL migration is needed on resume. Reuse private credentials:

```bash
set -a
. .local-data/m04.env
. .local-data/phase4/services.env
set +a
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export SPARK_LOCAL_IP=127.0.0.1
export TZ=UTC
export M04_COMMIT_JAR="$PWD/.local-data/m04-build/spark-4.1.3-scala-2.13-iceberg-1.12.0-jdbc-42.7.8/m04-commit.jar"
```

**Next command, NOT executed yet:** retry only M07 against the already accepted Gold.
Use a fresh log name; preserve the failed export:

```bash
.venv/bin/python -B -m serving publish --gold-namespace p4_real_53a55e97c388 --directory .local-data/phase4/real-20261123-v2/publication > .local-data/phase4/real-publish-retry.log 2>&1
```

The serving artifact changed with the bounded-memory fix, so the retry may create a
new publication identity; old unactivated staging remains hidden. Do not rewrite its
immutable plan, manually insert markers or loosen content comparisons.
If memory still fails, inspect the actual error and retained state first. The
ClickHouse container budget is 768 MiB and its internal server limit is 512 MiB;
do not assume the small successful experiment proves a complete export fits.

`serving.real run` currently creates logs with exclusive mode and is **not resumable**
over the existing run directory. Do not invoke it again unchanged: it would collide
with `m06-real.log`. Either add a narrow resume/verification mode in `serving/real.py`
or separately verify the successful M07 retry; do not repeat expensive M06 work.

## Remaining verification and user-visible result

1. Finish the real M07 export and verify all three counts/full typed hashes before
   activation. Check accepted=served generation and repair/pending status.
2. Run `serving.dashboard.verify.run(scope, publication, endpoint, expect_ranked=False)`
   through the actual Grafana datasource. It checks nonempty real A01/A03/A04/A06,
   scalar parity, filters, widths and explicit absence of qualified burst rankings.
   The real endpoint is **`2026-11-06 00:30:00.000000`**, width **15**.
3. Verify real burst support/eligibility honestly: one quarter-hour cannot qualify
   historical baselines. 1h/24h source coverage is partial. Do not fabricate prior
   observations or produce percentage-increase rankings.
4. Give the user the exact real-data dashboard URL/scope **after** activation:
   `http://localhost:3000/d/gdelt-phase4?var-scope=p4_real_53a55e97c388`.
   Refresh the provisioned dashboard/variables, choose latest publication and the
   endpoint above. Real scopes now sort before synthetic scopes on a new load.
5. Optional real browser smoke: `serving/tests/browser_smoke.py` accepts
   `--expected-text`/`--expected-count`; choose an actual top real theme/count from
   ClickHouse, not synthetic X/15. Use a fresh profile/evidence directory.
6. Rerun proportionate tests, compilation, final links/Bash-syntax and diff checks.
   Update Phase 4 report/roadmap and record the real retry's actual outcomes, commands,
   performance and failures. Do not claim the real E2E passed before this finishes.

## Existing verification and known test issue

- Phase 3 offline: 130 passed, 23 opt-in skips; existing Spark numerical: 8 passed.
- Serving: 11 tests passed with real ClickHouse boundary enabled (before latest
  real-workload memory settings); offline suite has one opt-in skip. Rerun after fix.
- Browser initial positive synthetic viewport passed. A later full-scroll diagnostic
  failed because it expected X text after scrolling the first panel out of the
  virtualized DOM. Its log remains `browser-full.log`; this was not a backend-data
  failure. The test now checks initial positive content before scrolling, but that
  modified full-scroll test has not yet been rerun. User confirmed A04's one row and
  A06 rolling totals were visible for the synthetic fixture.
- Real preparation's first attempt used manifest `id` instead of `file_version_id`;
  fixed from the actual contract and rerun in a new directory. Original failure and
  unused topics are retained. The corrected real M06 execution passed.
- Existing reports currently call deterministic local Phase 4 accepted; this handoff
  and real-data addendum explicitly supersede any implication that the later
  real-data requirement is already complete.

## Safe stopping

The agent has not left a publisher/watch/browser/Spark job running. Existing Docker
services are owner-managed. For shutdown, the owner may use `docker compose ... stop`
for the serving, storage and Kafka profiles; **do not use volume deletion**. Accepted
Gold and Bronze are retained independently of Kafka retention. Full restore,
multi-node deployment, broad monitoring/experiments and automatic failover remain
outside this task.
