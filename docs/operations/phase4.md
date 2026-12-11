# Phase 4 serving operations

Read the [module contract](../modules/phase4.md) and [execution evidence](../modules/phase4-verification.md).
All commands run from the repository root in the existing `.venv`. No new Python
dependency, upstream migration or dataset reset is needed.

## Services and private configuration

The owner starts/stops containers manually. The profile contains only ClickHouse and
Grafana; it does not operate Kafka, PostgreSQL or S3. `serving/.env.example` lists the
four independent secrets. For this execution `.local-data/phase4/services.env` was
created with mode 0600 and random values, never printed or committed. On another
checkout copy the example to an ignored private file, set mode 0600 and fill each
value before using it. Do not regenerate credentials against an existing data volume.

Owner commands (executed by the owner during this task, not by the agent):

```bash
sudo docker compose --env-file .local-data/phase4/services.env -f serving/compose.yaml up -d
sudo docker compose --env-file .local-data/phase4/services.env -f serving/compose.yaml ps
```

Services bind host loopback: ClickHouse HTTP 8123, Grafana 3000. Persistent volumes
retain their data. Do not use `down -v`, delete checkpoints, reset databases or change
existing artifact bindings. Server readiness is `/ping` **and** an authenticated SQL
query, not container state alone. Grafana readiness includes its datasource health.
Image/plugin pulls require connectivity; the first owner pull was slow locally.

The tested small profile retains the normal global ClickHouse thread-pool capacity;
restricting it to 128 caused SQL timeouts even while `/ping` worked. A pool of four
MergeTree background threads also failed the default mutation-threshold checks; the
corrected profile uses 16. Local memory limits remain explicit. No system setting or
package was changed. To inspect a stopped container's actual error file, the owner
can use `docker cp`; a new one-off container has a different log directory.

Load the private existing environments without printing secrets:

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

Runtime options: `M07_CLICKHOUSE_URL` (default `http://127.0.0.1:8123`),
`M07_DATABASE` (default `gdelt_serving`), role-specific secrets above,
`M08_GRAFANA_URL` (default `http://127.0.0.1:3000`), and `M08_GRAFANA_USER`
(default `admin`). The provisioned dashboard uses `gdelt_serving`; a custom database
requires matching provisioned queries/datasource. Keep the publisher endpoint/database
binding stable across retries. Multiple independent serving targets sharing one scope
in the same ClickHouse database are outside this local profile.

## Initialize and publish

```bash
.venv/bin/python -B -m serving init
.venv/bin/python -B -m serving --help
```

`init` uses explicitly selected `m07_admin` credentials to create its database, tables,
views and roles. It replaces only this module's view definitions and reconciles the
two serving users' grants/settings; existing data is retained. It never changes the
upstream control schema or canonical data. Do not run it with unrelated admin targets.
The publisher uses `m07_publisher`; Grafana uses `m08_reader`. The reader has SELECT
on definer-security release views, no staging-table read or write permission, and
readonly=1. The pinned driver needs `max_execution_time` and bounded `limit` changes;
those settings alone are changeable in readonly mode.

Select the actual accepted Gold namespace from an execution contract. Available CLI
forms (replace `ACTUAL_NAMESPACE`; these examples are not fabricated verification):

```bash
.venv/bin/python -B -m serving publish --gold-namespace ACTUAL_NAMESPACE
.venv/bin/python -B -m serving watch --gold-namespace ACTUAL_NAMESPACE --interval 60
.venv/bin/python -B -m serving refresh --gold-namespace ACTUAL_NAMESPACE
.venv/bin/python -B -m serving resume --gold-namespace ACTUAL_NAMESPACE
```

`publish` performs a verified pinned read and one complete export. `watch` polls the
accepted head asynchronously, skips Spark reads for an unchanged served generation,
refreshes status, and reconciles authorized activations before new work. SIGINT/SIGTERM
stops the polling loop. A foreground Spark export finishes before cleanup. M06 does
not call M07 synchronously; no serving outage holds its Kafka checkpoint open.

Progress is in `m04.heads` keys prefixed `m07:`: immutable publication plans, state,
inventories, sequence authorization and status revision. Local JSON receipts default
to `.local-data/phase4/publication`; `--directory` selects another evidence location.
These receipts are evidence, not serving authority. Existing `storage inspect heads`
can inspect SQL; do not edit records to manufacture accepted or active state.

On an interruption, preserve all staging/receipts. Retry with unchanged code/config
and the same source generation. `resume` reconciles AUTHORIZED markers without Spark;
`publish`/`watch` can restage matching rows. Unknown/conflicting content fails closed.
An obsolete, never-authorized staged generation cannot allocate an activation. No
automatic takeover, deletion or expiry is implemented.

## Dashboard

Open `http://127.0.0.1:3000/d/gdelt-phase4` and log in as `admin` with the private
`GRAFANA_PASSWORD`. Keep Grafana credentials private. The dashboard is provisioned,
read-only and in the GDELT folder. Regenerate its JSON with the existing builder:

```bash
.venv/bin/python -B -m serving.dashboard.build
```

Select a real M06 namespace, publication, width and stored endpoint. The publication
variable pins every analytical panel; refresh variables to move to the latest release.
Choose label kind/dimension, country and category hierarchy for supporting views.
The global time picker does not silently trim frozen endpoint scope. All intervals
and clocks are UTC; observation cutoff and information-availability cutoff differ.

Read pending-correction, backlog and status-check age before treating data as current.
An old replay cutoff is not newly observed news. Missing sources are not zero rows,
insufficient support is not a zero burst, and a source outage is not “no news.” Empty
filters return no data. ClickHouse errors surface as datasource/panel errors. Neither
Grafana nor its SQL adds corrections or recomputes analytical metrics.

`serving/dashboard/build.py` contains reproducible panel queries. `active_*` views
select the newest authorized sequence; `released_*` views permit coherent reads of
an already authorized pinned release. `active_releases` includes an empty generation.
Do not query raw staging tables for dashboard results. `p4_contract_*` protocol
fixtures are not business data and are excluded from the dashboard scope selector.

## Actual verification commands

The first replay used `.local-data/phase4/e2e-20261123`; the corrected run used a fresh
directory and fresh topics. Earlier failed logs/checkpoints are preserved.

```bash
env -u RUN_PHASE3_RECOVERY -u RUN_PHASE3_REAL_SAMPLE -u RUN_M05_SPARK -u RUN_PHASE2_NATIVE_MERGE PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -B -m unittest discover -s tests -v > .local-data/phase4/phase3-regression.log 2>&1
RUN_M05_SPARK=1 .venv/bin/python -B -m unittest discover -s tests -p test_gold.py -v > .local-data/phase4/m05-regression.log 2>&1
.venv/bin/python -B -m unittest discover -s serving/tests -v > .local-data/phase4/unit-final-v2.log 2>&1
RUN_M07_CLICKHOUSE=1 .venv/bin/python -B -m unittest discover -s serving/tests -v > .local-data/phase4/clickhouse-tests-final-v2.log 2>&1
.venv/bin/python -B -m serving.verify prepare --source-contract .local-data/phase3/m6-final-base-20261122/contract.json --directory .local-data/phase4/e2e-20261123-v2 > .local-data/phase4/prepare-v2.log 2>&1
.venv/bin/python -B -m serving.verify run --directory .local-data/phase4/e2e-20261123-v2 > .local-data/phase4/e2e-v2.log 2>&1
```

Use a fresh directory for a reproduction; `prepare` refuses existing directories and
creates new source/transport identities. Retain existing evidence. Its source contract
references the retained deterministic historical corpus, not streaming Silver. If that
corpus is absent, use the [Phase 3 preparation procedure](phase3.md#executed-milestone-commands)
to create it first. Fixture preparation reuses actual Bronze/publisher implementations,
registers the extra training-correction archive and holds two late sources. The run
uses real M06 subprocesses, persistent checkpoint restarts, M07 separate-process
interruptions, real ClickHouse and Grafana queries. `commands.json` records each exact
child command, date, duration, log and exit status. Injected failures must exit nonzero;
aggregate PASS requires all recovery and output checks to finish.

The optional ClickHouse protocol test uses a new `p4_contract_*` database with mocked
Gold authority to test entirely empty releases; it is not M06 end-to-end evidence.
M05 normally emits population-total rows even with zero observations. Genuine M06
integration is exclusively the Kafka/Spark scenario and its accepted native manifests.

## Troubleshooting and deferred work

If SQL is unreachable, leave M06 intact; serving is a rebuildable projection. If a
view returns ACCESS_DENIED, check explicit definer security and view grants rather
than granting the dashboard staging access. If Grafana says “failed to create
ClickHouse client,” check the constrained driver's settings and credentials. The
local integration confirmed `limit` must be changeable for plugin 4.10.0.

Use one consistent ClickHouse node. Replication/read routing, protected backups,
hard-kill/machine-loss qualification, large-result export optimization, full M09
monitoring and M10 deployment remain deferred. No multi-node capacity or production
exactly-once claim follows from these tests.

## Verified dashboard selection and browser smoke

The corrected run passed in 382.499s. Open `http://localhost:3000/d/gdelt-phase4`,
select `p3_gold_6eb45d355188`, the latest publication, width 15 and endpoint
`2026-10-09 01:00:00.000000`. Theme X is 15/20 with rank 1. Scroll wide tables to see
additional score/lift/support/status columns. The new endpoint 01:15 is a separate
interval and may have no eligible themes. Do not mistake that for missing processing.

A real Firefox 152.0.5 smoke test used a separate retained profile and logged in with
private credentials, without browser installation or default-profile changes. It
passed in 15.157s and retained `.local-data/phase4/browser-20261123/dashboard.png`.
Its already-authorized publication was pinned to sequence 2 while M06 progressed;
this also exercised coherent older-release viewing. The actual invocation was:

```bash
.venv/bin/python -B -m serving.tests.browser_smoke --directory .local-data/phase4/browser-20261123 --scope p3_gold_6eb45d355188 --publication aa1e73e94014b85099b0bd960d8c8f431f6561aff841718b8d4fddc11fd04e0d --endpoint '2026-10-09 01:00:00.000000'
```

Use a fresh directory on reproduction. Browser profiles contain a login session and
remain private ignored artifacts. The existing Snap Firefox needed execution outside
the restricted shell sandbox; no AppArmor/system setting was modified. API tests cover
all panels/filters; the browser smoke only asserts the initial positive viewport.

The polling smoke started `serving watch --gold-namespace p3_gold_6eb45d355188
--interval 1 --directory .local-data/phase4/watch`, refreshed status revision 9→12,
and exited 0 on SIGTERM. The publisher is not left running as a background service.
To follow future accepted generations, run `watch` explicitly with the environment
above; the stopped test does not promise live status refresh afterward.

## Real-data run and current resume point

The owner requested a real GDELT dashboard. These commands were executed with the
environment above:

```bash
.venv/bin/python -B -m serving.real prepare --directory .local-data/phase4/real-20261123-v2 > .local-data/phase4/real-prepare-v2.log 2>&1
.venv/bin/python -B -m serving.real run --directory .local-data/phase4/real-20261123-v2 > .local-data/phase4/real-e2e.log 2>&1
```

Preparation passed; real M06 consumed 8,559 records and accepted Gold. M07 failed
the local ClickHouse memory limit; partial staging is hidden. A bounded 500-row
retry experiment passed, but the complete real export/dashboard checks remain.
The owner requested shutdown at low battery. **Follow the [current handoff](../modules/phase4-handoff-20261123.md)**
for the exact M07-only retry and verification; do not rerun the non-resumable full
runner or discard logs/checkpoints. The real scope will not appear until activated.

## Real-data completion — 2026-11-27

The [real-data continuation report](../modules/phase4-real-verification-20261127.md)
supersedes the pending export above. ClickHouse now uses a 1536 MiB container and
1024 MiB server budget, applied by the owner without volume deletion. Gold rows use
exact typed RowBinary; JSON markers are unchanged. Keep UTC execution settings.

Open [the real dashboard](http://localhost:3000/d/gdelt-phase4?var-scope=p4_real_53a55e97c388&var-width=15&var-endpoint=2026-11-06%2000%3A30%3A00.000000).
Choose the latest publication if necessary. The real scope is `p4_real_53a55e97c388`,
endpoint November 6, 2026 at 00:30 UTC. Historical burst rankings are unavailable
because support is zero; unranked eligibility and real attention views are populated.

The executed recovery commands were:

```bash
.venv/bin/python -B -m serving publish --gold-namespace p4_real_53a55e97c388 --directory .local-data/phase4/real-20261123-v2/publication > .local-data/phase4/real-publish-retry-20261127-v4.log 2>&1
.venv/bin/python -B -m serving.real verify --directory .local-data/phase4/real-20261123-v2 > .local-data/phase4/real-verify-20261127.log 2>&1
```

`verify` reads accepted/served results and queries Grafana without running M06,
publishing, or replacing original command logs. It writes `verification-result.json`.
The original `run` command remains an initial-run operation; do not use it to resume
an existing directory. Serving is not left polling automatically: use `serving watch`
for future accepted generations, following the earlier lifecycle instructions.

## Correctness guardrails after review

Export now converts timestamps to UTC strings inside Spark before Python collection;
`TZ=UTC` remains a convenient reproducibility setting, not the correctness mechanism.
The Spark session itself must be UTC (the existing session builder already sets it);
other session zones fail closed. Microsecond precision is preserved.

An unresolved canonical RUNNING marker blocks **new** serving authorization even
when its advisory lock has disappeared. Follow the existing stopped-driver recovery
procedure; do not clear the marker merely to export. `resume` can still recover a
previously authorized marker with its unchanged sequence. It grants no new authority.

Keep `M07_CLICKHOUSE_URL` and `M07_DATABASE` unchanged for an existing target. Even
`localhost` versus `127.0.0.1` creates different sequencing identities. Do not point
a differently bound publisher at the same ClickHouse database/scope or expect this
module to migrate counters automatically. No endpoint-identity redesign is included.

Executed focused and offline commands, with no publication or external data writes:

```bash
env -u RUN_M07_CLICKHOUSE .venv/bin/python -B -m unittest serving.tests.test_publication serving.tests.test_correctness -v
JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 SPARK_LOCAL_IP=127.0.0.1 RUN_M07_SPARK_UTC=1 .venv/bin/python -B -m unittest serving.tests.test_correctness -v
env -u RUN_M07_CLICKHOUSE -u RUN_M07_SPARK_UTC .venv/bin/python -B -m unittest discover -s serving/tests -v
```

The local Spark regression uses literal in-memory data and a local session; it does
not read Kafka/Gold, contact the catalog/S3 or publish to ClickHouse. The focused
non-Spark cases and full offline suite use in-memory control/serving fixtures.
