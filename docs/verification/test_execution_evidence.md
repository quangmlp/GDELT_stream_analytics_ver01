# Audit execution evidence — 2026-11-29

All times below are **UTC**. Commit and pre-existing working-tree state are retained
in `baseline.json`; code commit is `343b8a6b25cc7e408da8c0337add1b61e5cc0c95`.
This is a correctness audit, not a Phase 6 benchmark. Incidental verification durations
are not capacity measurements. [Summary](end_to_end_correctness_audit.md) separates
fresh executions, read-only checks of prior results and deferred qualification.

## Artifact location

Ignored raw root: `.local-data/audits/correctness-20261129T101846Z/`.
The [evidence manifest](evidence_manifest.json) records commands, timestamps, exit
statuses, lengths/checksums and relative locations. Audit-only Python probes are kept
there for reproduction; they are not application changes, test-suite modifications,
M09 implementation or experiment runners. Retrieve these files from this workspace
and the existing source object store; a public remote artifact mirror was not created.
Preserve the failed attempts as well as final results. Browser profiles contain private
session state and are excluded from the portable evidence index; never publish them.

Existing `.local-data/phase3/`, `.local-data/phase4/` and remote Bronze artifacts were
read without rewriting their reports. The isolated SQL contract creates retained schema
`p2_contract_7396489d37224a39`; it does not migrate/alter active `m04` tables. The M07
audit inserts only scope `p4_contract_audit_00a960ee57bd` in existing serving structures;
it does not provision schemas or roles. Kafka tests create/delete only their own new
`gdelt-test-*` topics, retaining filesystem evidence. The failed spike's new topic
and receipts remain. No existing topic/checkpoint/data was deleted or owner released.

## Environment and safety

Initial `free -m`: total 6,801 MiB, available 1,562 MiB; swap used 2,168 MiB.
`df -h . /tmp`: workspace about 15 GiB available. Spark executions were sequential;
later available memory was 3,639 MiB. No resource limits or global environment were
changed. PostgreSQL 5432, S3 8333, Kafka 9092, ClickHouse 8123 and Grafana 3000 were
reachable by client probes. `ss -ltn` was sandbox-restricted, so it was not interpreted
as service downtime; permitted external local-port checks succeeded.

Preflight canonical owner: STOPPED; unfinished canonical operations: none. Existing
commit bridge and cached Iceberg/Kafka dependencies were present. No bootstrap,
migrations, installation or Docker/Compose commands were run.

Actual versions: Python 3.14.4, PySpark 4.1.3, Scala 2.13.17 (JVM guard output),
Py4J 0.10.9.9, confluent-kafka 2.16.1, psycopg 3.2.13, boto3 1.40.61,
ClickHouse 25.8.4.13; Grafana version is in the datasource result JSON.
Java installed: `17.0.21.1+2-1-26.04.1-Ubuntu`; exact pin:
`17.0.21.0.3+1-1-26.04.1-Ubuntu`. This mismatch is F01.

Service/native invocations used the existing shell-scoped environment:

```bash
set -a
. .local-data/m04.env
. .local-data/phase4/services.env
set +a
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export SPARK_LOCAL_IP=127.0.0.1
export PYTHONDONTWRITEBYTECODE=1
export M04_COMMIT_JAR="$PWD/.local-data/m04-build/spark-4.1.3-scala-2.13-iceberg-1.12.0-jdbc-42.7.8/m04-commit.jar"
```

Audit probes additionally set `PYTHONPATH` to the repository root. Secrets stayed in
the private environment and are not included in manifests. Offline runs unset `RUN_*`
and `KAFKA_BOOTSTRAP_SERVERS`. The successful standalone Kafka invocation also removed
all inherited `M04_*` variables: standalone local receipts must not bypass durable mode.
These are recorded actual setups, not instructions to change pins or global settings.

## Test invocations and outcomes

Each row has `<label>.log` and execution metadata under the raw root. Metadata is
`<label>.json` for the initial suites and `<label>-execution.json` for later probes.
Durations include process startup; unittest's own durations appear in the logs.

| Label / exact command (from repository root) | UTC start → finish | Exit | Result |
| --- | --- | --- | --- |
| `offline-core`: `.venv/bin/python -B -m unittest discover -s tests -v` | 10:19:01.747 → 10:19:05.019 | 0 | 153 discovered; 130 passed, 23 opt-in skips |
| `offline-serving`: `.venv/bin/python -B -m unittest discover -s serving/tests -v` | 10:19:05.019 → 10:19:05.217 | 0 | 17 discovered; 15 passed, 2 opt-in skips |
| `spark-numerical`: `RUN_M05_SPARK=1 .venv/bin/python -B -m unittest discover -s tests -p test_gold.py -v` | 10:21:01.899 → 10:21:33.076 | 0 | 8/8 passed; numerical Spark + contract/publication assertions |
| `spark-utc`: `RUN_M07_SPARK_UTC=1 PYSPARK_SUBMIT_ARGS='--driver-memory 512m pyspark-shell' .venv/bin/python -B -m unittest serving.tests.test_correctness -v` | 10:21:33.077 → 10:21:41.096 | 0 | 4/4 passed; host UTC and Asia/Ho_Chi_Minh, arrays/nulls/microseconds |
| `spark-native-merge`: `RUN_PHASE2_NATIVE_MERGE=1 .venv/bin/python -B -m unittest discover -s tests -p test_storage_native_merge.py -v` | 10:21:41.097 → 10:21:47.102 | 1 | One ERROR before native assertions: Java pin mismatch |
| `kafka-integration`: `.venv/bin/python -B -m unittest discover -s tests -p test_kafka.py -v` with Kafka flag and inherited M04 variables | 10:23:11.985 → 10:23:14.776 | 1 | Four failures: standalone fixture expectations hit intentional durable-mode guard; retained, not hidden |
| `postgres-contract`: `RUN_PHASE2_CONTRACT_SQL=1 .venv/bin/python -B -m unittest discover -s tests -p test_prerequisites_postgres.py -v` | 10:23:14.777 → 10:23:15.322 | 0 | 1/1 passed; committed reconstruction, constraints, concurrent lock and fixture table privileges |
| `kafka-integration-clean`: same Kafka command, `KAFKA_BOOTSTRAP_SERVERS=localhost:9092`, `KAFKA_TEST_ARTIFACT_ROOT=<raw-root>/kafka-clean`, all M04 variables unset | 10:26:31.874 → 10:26:41.346 | 0 | 4/4 passed; actual publication, paced replay, incremental idempotence, rejected rows, interruption/resume and failed-delivery accounting |
| `connector-spike`: `.venv/bin/python -B -m processing spike --directory .local-data/audits/correctness-20261129T101846Z/connector-spike --phase 1` | 10:27:21.858 → 10:27:29.085 | 1 | 12 records acknowledged on new three-partition topic; incompatible binding rejected; Java guard stops before streaming consumption |

Do not add overlapping class reruns into a fictitious unique test total. Exact skipped
test names/reasons remain in both offline logs and the evidence index.

## Audit-only execution and raw references

Commands below used `.venv/bin/python -B <raw-root>/<script>` with the environment
above; actual complete argv is retained in each `*-execution.json` and evidence index.

| Probe | UTC interval | Exit / observed result |
| --- | --- | --- |
| `audit_real.py` | 10:25:44.877–10:25:45.667 | 1: audit-harness error treating a returned path string as `Path`; no project defect or mutated data. Original source/log retained |
| `audit_real_v2.py` | 10:26:41.347–10:26:54.052 | 0: independent source/serving arithmetic and Grafana checks pass; original result retained |
| `audit_real_v3.py` | 10:29:47.812–10:29:59.979 | 0: adds explicit dimensional-key sets, endpoint, generation/publication identity checks; `real-audit-v3.json` / `real-dashboard-v3.json` |
| `audit_serving.py` | 10:29:59.980–10:30:00.693 | 0: nine real ClickHouse protocol checks; mocked upstream authority, isolated scope; `serving-protocol.json` |
| `audit_history.py` | 10:30:00.693–10:30:01.679 | 0: 18 independent hand-scored X/Y rows, exact training ends/cutoffs/ranks, positive Grafana checks; `history-arithmetic.json` / `history-dashboard.json` |
| `audit_followups.py` | 10:37:55.777–10:37:57.245 | 0: ten extra value-based entity/category/width/series checks, real Mentions grain decomposition, reproducible contract-edge probes and actual environment versions; `followups.json` |
| `audit_parsing.py` | 10:45:20.984–10:45:22.748 | 0: current production parsers and pure typed normalization classify all 8,559 real rows accepted, preserve unique occurrence/provenance identities and produce expected business keys; `parsing-real.json` |

Postflight connection role was `m04_canonical`; canonical owner remained STOPPED and
there were no unfinished operations. This is not a fresh native Silver table read or
a comprehensive deployment-privilege audit.

The existing browser test was also executed:

```bash
.venv/bin/python -B -m serving.tests.browser_smoke --directory .local-data/audits/correctness-20261129T101846Z/browser-real --scope p4_real_53a55e97c388 --publication 3346702a1284def4df9f2c2beab495e90675a2bc9c7a8a274b57856830f341e0 --endpoint '2026-11-06 00:30:00.000000' --expected-text TAX_FNCACT --expected-count 1909
```

UTC 10:40:39.191–10:41:05.180, exit 0, 25.988s process duration. It used the existing
Firefox executable, a new headless profile and private Grafana login. Result/screenshots
are in `browser-real/`; `browser-real-execution.json` and `browser-real.log` record the
invocation. Initial real analytical text/count and lower-panel scrolling without query
errors passed; exhaustive screenshots/plot accuracy are not claimed. The normal browser
profile and provisioned dashboard were not changed.

The earlier inline pure edge probe at 10:31:25 UTC wrote `contract-edge-probes.json`;
its assertions are reproduced by the retained `audit_followups.py` above. F02/F04
characterization PASS means the limitation was reproduced, not that it was fixed.
The initial read-only probe error and initial environment-misconfigured Kafka failures
are explicitly retained. Stronger later checks did not overwrite old verification.

## Deferred, skipped and blocked workflows

- Native M06 fresh replay, direct-Bronze native reference, full native failure matrix,
  timer/repair rerun and native rebuild: **not executed to completion**, because the
  shared runtime gate fails before processing. The spike directly reproduced the gate;
  no redundant 1,542-source campaign was prepared merely to fail the same check.
- Offline opt-in skips include live-source HTTP smoke, native contract/real/recovery/
  rebuild/worker checks, existing-role authorization and SeaweedFS denial probes.
  Kafka, numerical Spark, PostgreSQL contract and UTC skips were exercised separately.
  The stock ClickHouse test remains skipped; the equivalent real protocol boundary
  was exercised without its schema/role provisioning in the isolated audit scope.
- Existing-role privilege rewriting, destructive storage-denial/retention probes,
  hard process/service/node kills, checkpoint deletion and replica/restore experiments
  were not performed. They are not silently converted into passed unit tests.
- Historical records inspected: Phase 3 M1–M6/reference/late/timer and five-case final
  recovery; Phase 4 corrected E2E and 2026-11-27 real/browser reports. Five failure/resume
  log pairs, stopped proofs and committed checkpoints exist and agree with their case
  result files (`retained-evidence-index.json`). No historical matrix was reexecuted.

## Reproduction safeguards

Use fresh isolated roots and epochs for mutating tests; do not rerun a completed spike
phase 1 or reuse original verification directories. Fix/review F01 before running any
native path. Preserve the complete declared endpoint/training/source inventory; do not
substitute a subset or streaming Silver for the independent reference. Current read-only
audit scripts expect the named retained resources; their existence is a prerequisite,
not a portable dataset download command. Use the six version/checksum/source references
and original runbooks for retrieval/reproduction. Missing evidence is NOT VERIFIED.
