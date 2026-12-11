# Local E2E correctness verification — 2026-12-04

Decision: **PASS WITH QUALIFICATIONS** for the tested local, frozen synthetic
Bronze-to-ClickHouse lifecycle, after correcting R09 below. This establishes local
integration correctness within the recorded populations/failure model. It does not
establish representative real-data coverage, multi-node execution, performance,
restore resilience or Phase 6 readiness.

## Scope and execution environment

The report follows the existing [verification evidence](module_reassessment_evidence.md)
conventions and accepted [module responsibilities](../architecture/component_responsibilities.md),
[storage contracts](../../storage/docs/data-contracts.md),
[analytical definitions](../project/business_problem.md) and
[Phase 3 procedure](../modules/phase3.md). M01 input is an existing frozen Bronze
selection; additional edge archives are explicitly synthetic and pass actual Bronze
promotion/validation. No new upstream HTTP acquisition or Grafana/browser gate ran.

Raw evidence root **R**: `.local-data/audits/e2e-correctness-20261204/`.
Successful corrected-artifact run **Q**: `R/qualified/`. Both are ignored and retained.
`Q/gate-result.json` and `Q/postflight.json` are the final machine-readable results;
`R/checksums.json` indexes raw evidence and retained harnesses. Large logs/data are
referenced rather than copied here. Git base is
`b6a8c054705acff46029947b4b06b226664d886a`; changes are uncommitted.

| Identity | Frozen / observed value |
| --- | --- |
| Processing/storage artifact | `661a40789feba11b1bd59e062863a5cbd3ebd2c8a927bf2118edbb2cde7bea73` |
| Serving artifact | `875b133a29ae7825a079af1412587b6609aaaad9ad9fa31e0273e2261559b87d` |
| Java | Ubuntu OpenJDK `17.0.21.0.3+1-1-26.04.1-Ubuntu`, exact unchanged reference pin |
| Java location | `.local-data/runtimes/ubuntu-openjdk-17.0.21.0.3/usr/lib/jvm/java-17-openjdk-amd64` |
| Python / Spark / Scala | Python 3.14.4, Spark 4.1.3, Scala 2.13.17 |
| Dependencies | Iceberg 1.12.0, JDBC 42.7.8, Py4J 0.10.9.9, boto3 1.40.61, psycopg 3.2.13, confluent-kafka 2.16.1 |
| Native servers | PostgreSQL 16.10; ClickHouse 25.8.4.13; exact SQL-reported strings in binding JSON |
| Execution | `local[1]` on one host; three partitions/topic, one replica; no multi-node claim |
| Declared infrastructure | Repository Kafka image 3.9.1, SeaweedFS image 4.53; these image/build identities were not independently inspected |

`Q/configured-preflight.json` records actual installed package versions and Java
properties. Every canonical Spark session checks the existing exact JVM guard.
`Q/primary/execution-bindings.json` and `Q/dirty/execution-bindings.json` include
full frozen batch bytes/identity, source manifests, publication records, topic
configuration/replicas and cached dependency/bridge JAR SHA-256 values. Kafka cluster
is `4L6g3nShT-eMCtK--X86sw`. Service endpoints were initially refused, then reachable
after the operator made infrastructure available; both preflight records are retained.
No service was started or reconfigured by this gate.

## Frozen bindings, source population and identities

| Scope | Batch | Query/managed epoch | Silver / Gold | Sources |
| --- | --- | --- | --- | --- |
| Primary | `p3_run_7edc2ead4d29` | `7edc2ead4d29` | `p3_live_7edc2ead4d29` / `p3_gold_7edc2ead4d29` | 1542 |
| Dirty/empty | `p3_e2e_dirty_06581d551b5f` | `06581d551b5f` | `p3_live_06581d551b5f` / `p3_gold_06581d551b5f` | 5 |

Each scope has its own `Q/<scope>/contract.json`, `runtime/checkpoint`, runtime
query lock, run/fault records and M07 publication directory. Contracts and batch
manifests are immutable; the corrected artifact uses entirely new bindings and topics.
Source/artifact snapshots are retained at each contract's `source_artifact` path.

Primary batch SHA-256: `5a7429dd64df8c05bb2d040a329aa83231deee9629e62e9df9a01d8cea413842`.
Dirty batch SHA-256: `0033ac4550409ed4d076b5ae871e168fcf37fb0623b08037c14123df36cc4ce5`.
The primary source selection reuses the retained deterministic eight-day Bronze
history, replacing its isolated training-correction fixture during clone preparation.
All 1,542 selected manifests/URIs/checksums are in its binding inventory; most are
valid empty coverage ZIPs. Unique final facts are 1 Event, 1 Mention and 162 GKG rows.
Transport includes two deliberate duplicate deliveries. Both GKG feeds are selected;
partial Events/Mentions feed/time coverage remains explicitly disclosed in Gold.

Primary analytical T is `2026-10-09T01:00:00Z`; endpoints are T−2h45, T, T+15 and
T+30. All three widths, 15/60/1440 minutes, run under `m05-v1`. Baselines retain
28-day same-time-of-day eligibility and the existing support/threshold policies.
Seven historical 20-document windows have X counts `(0,2,4,0,2,4,2)`; the current
20-document window has X count 15. Two late sources correct old facts and a
training window. The monotonic observation clock trajectory T → T+15 → T+30 is
explicit, separate from the frozen as-of clock and source event times.

Dirty selection contains five actual Bronze registrations: two consistent GKG
occurrences, a withheld conflicting occurrence for their business key, one
parser-accepted collection ID `2147483648` rejected by Silver INT validation,
one invalid-UTF8 parser rejection, and a valid empty Events member. The first two
consistent occurrences share one source archive; there are five archives in total.
The dirty endpoint is `2026-11-01T00:15:00+00:00`. `Q/dirty/fixture-specification.json` freezes
raw archive identity and hand-defined expected dispositions before native execution.

| Scope | New topic | Actual topic ID |
| --- | --- | --- |
| Primary | `p3-timer-7edc2ead4d29.events` | `pcqh5u7fQ3y6WJhCfJbk8w` |
| Primary | `p3-timer-7edc2ead4d29.gkg` | `uY00kCecS/eeZkL2PMyYxA` |
| Primary | `p3-timer-7edc2ead4d29.mentions` | `iPgOJk3ARzKdYQK5rZ3JGg` |
| Dirty | `p3-e2e-dirty-06581d551b5f.events` | `ghUwdoMLR4SBt4ibc3Rp/A` |
| Dirty | `p3-e2e-dirty-06581d551b5f.gkg` | `Q7+c3kXPQyilMbRtbtratw` |
| Dirty | `p3-e2e-dirty-06581d551b5f.mentions` | `srbJZQl3QQWVNaPRodaz7w` |

Relevant retention/cleanup/minimum-ISR configuration and partition inventories are
captured in the binding JSON, and actual topic IDs/checkpoint ranges revalidate at
final preflight. No old topic, query, checkpoint or accepted generation was rebound.

## Actual sequence and reproducible commands

All commands run at repository root. Credentials are sourced privately; no environment
file contents enter reports:

```bash
set -a
. .local-data/m04.env
. .local-data/phase4/services.env
set +a
export JAVA_HOME="$PWD/.local-data/runtimes/ubuntu-openjdk-17.0.21.0.3/usr/lib/jvm/java-17-openjdk-amd64"
export SPARK_LOCAL_IP=127.0.0.1 TZ=UTC PYTHONDONTWRITEBYTECODE=1
export M04_COMMIT_JAR="$PWD/.local-data/m04-build/spark-4.1.3-scala-2.13-iceberg-1.12.0-jdbc-42.7.8/m04-commit.jar"
.venv/bin/python -B .local-data/audits/e2e-correctness-20261204/qualified/run_all.py
# Continue only the remaining checks after the retained memory-limit failure:
.venv/bin/python -B .local-data/audits/e2e-correctness-20261204/qualified/finish_resume.py
```

The initial orchestrator stopped on the additional reader memory-limit error below;
`finish_resume.py` completed the remaining checks without replaying or rebinding the
finished pipeline. The retained orchestrator serializes `gate.py`, `capture_bindings.py`, `dirty_gate.py`,
`dirty_reference.py`, both `reference_reader.py` checks and `postflight.py`.
For a future repetition, copy harnesses into a **fresh evidence directory** and
create new bindings; replaying this already-populated directory is intentionally
not a reset procedure. Each `*-command.json` / `*-orchestrator.json` records expanded
argv, UTC interval and exit. `Q/command-index.json` indexes them with expected fault
exits. Native runtime records also retain actual CLI arguments and fault stages.

| Execution boundary | Actual entry point / evidence |
| --- | --- |
| Frozen selection and publication | `processing clone-run --source-contract R/primary/contract.json --directory Q/primary --training-correction`; actual Bronze/publication APIs; `prepare-primary*` |
| Stream consumption / restart / retries | `processing run --contract Q/primary/contract.json --directory Q/primary/runtime --available-now`, with recorded fault and clock-file arguments; `primary-*-command.json` |
| Proven-stopped recovery | `processing recover-fixture --proof <matching runtime/runs/*.stopped-proof.json>`; matching token, old PID absent and Spark stopped required |
| Independent primary rebuild | `processing reference --contract Q/primary/contract.json --directory Q/primary/reference`; `primary-reference.log`, `reference-result.json` |
| Scalar arithmetic | `processing.demo.check(Q/primary, '.local-data/phase3/ivy', late=True, training=True)`; `primary-arithmetic.log`, `primary/late-check-result.json` |
| Accepted native export | `probe.py <contract> <output.json>` calls actual `serving.source.Source.load`; initial/final export records retain complete verified payloads |
| Serving | `serving publish --gold-namespace <scope> --directory <scope>/publications`, with `STAGED:windows`, `AUTHORIZED`, `ACTIVATED` faults; separate `serving resume` and publish retries |
| Dirty canonical/reference gate | `dirty_gate.py`; `dirty_reference.py Q/dirty/contract.json`; actual Bronze, Kafka, Silver, M06, Gold and M07 paths |
| Reference-to-reader equality | `reference_reader.py <contract> <reference Gold namespace> <result.json>`; `primary-reference-serving.json`, `dirty-reference-serving.json` |
| Final preservation and identity checks | `postflight.py`; `postflight.json`, `missing-generation-check.json` |

These application subcommands have prefix `.venv/bin/python -B -m`.
Nonzero exits at injected faults or deliberately refused authorization are expected;
success is assessed from the actual stage/state and final reference, not exit alone.

## Independent reference and dirty-row policy

`Q/scope-policy.json` records the comparison population before execution.
The native archive reference independently reads the frozen Bronze objects and
rebuilds new Silver/Gold namespaces; it never copies streaming Silver. Primary
comparison is full bidirectional multiset `exceptAll` for all five Silver relations,
including provenance and ingestion timestamp (same frozen batch clock). Gold
comparison checks schema, nulls, multiplicity and exact non-floats; only operational
`generation_id` is excluded. Existing `atol=1e-10`, `rtol=1e-9` remain unchanged.

The archive reference shares parser/canonicalization/analytical implementation code;
it is independent of Kafka transport/checkpoint state, but is not an independently
implemented metric engine. Additional scalar hand arithmetic checks the positive
X baseline/score/expected/excess/lift/rank at all three widths. Dirty fixture counts,
disputed status and zero-population expectations are separately asserted from the
fixture specification. No performance measurement is inferred from execution timing.

Dirty row domains follow existing contracts explicitly:

- **Parser rejection:** raw bytes remain authoritative in Bronze; producer bound
  counts record rejection, no Kafka data row is emitted, and completion records
  the parser rejection. The archive reference has one additional quarantine row.
- **Typed rejection:** both paths preserve identical normalized fields/provenance
  and reject disposition. Streaming does not invent `raw_b64`; archive bytes are
  independently recovered/hash-verified from the same Bronze row. That byte-copy
  representation is compared separately; every other shared field is compared.
- **Business-key dispute:** all three valid source occurrences remain observable;
  the canonical GKG row is DISPUTED with `source_occurrences=3`. It remains in the
  canonical comparison and is ineligible for strict analytics under the existing rule.
- **Completeness/quality:** all five selected sources complete, including empty and
  all-parser-rejected inputs. Their valid-empty/rejected dispositions differ as
  required. Parser/typed rejects and disputes conservatively degrade analytical
  quality on both reference and streaming paths. Acceptance certifies the coherent
  declared generation, not complete global feed coverage or pristine source quality.

This resolves the selected fixture's eligibility/comparison rule without introducing
universal byte-for-byte archive/transport quarantine equality. The general R03
representation distinction remains; no rows were silently removed to obtain parity.

| Compared result | Expected | Observed |
| --- | --- | --- |
| Primary canonical relations | observations=164, events=1, mentions=1, gkg=162, quarantine=0 | events=1, gkg=162, mentions=1, observations=164, quarantine=0; full equality PASS |
| Primary final Gold | Four endpoints; windows=132, baselines=24, bursts=24 | baselines=24, bursts=24, windows=132; complete multiset/tolerance PASS |
| Primary hand arithmetic | X support=7 and rank=1 at all widths, corrected 24h population=21 | All three rows PASS; actual numerical values retained in scalar-check JSON |
| Dirty canonical relations | observations=3, events=0, mentions=0, gkg=1 DISPUTED, quarantine=1 | events=0, gkg=1, mentions=0, observations=3, quarantine=1; all shared fields PASS; archive quarantine=2 with explicit parser-only row |
| Dirty final Gold | 18 zero-population windows; empty baselines and bursts; no X/Z dimensions | baselines=0, bursts=0, windows=18; native reference PASS |
| Final serving | Complete projection of independent native reference, with operational generation identity mapped | Both `*-reference-serving.json` PASS; exact fields/multiplicity plus unchanged float tolerance |

Serving also matches the actual accepted Gold payload digests exactly in every
visibility/retry check. The reference-to-serving check maps only the independently
created generation ID to the actual accepted generation, then checks all projected
fields against reader results. It does not round values or relax tolerances.

Coherent multi-query readers must pin a publication ID. Independently issued
unpinned queries may straddle a completed activation; this gate does not claim
transactional atomicity across such queries.

## Failure, correction, authorization and empty-output matrix

| Scenario | Durable state / expected behavior | Observed result |
| --- | --- | --- |
| Duplicate/retried ingestion | Two duplicate Kafka deliveries collapse by occurrence; completed producer retry reuses cursor/barriers | PASS; canonical multiplicities match Bronze; `nonempty-producer-retries.json` proves positive-cursor retries preserve progress and all broker high offsets |
| Initial partial Gold | Windows receipt exists, generation unaccepted, source checkpoint unacknowledged; no serving release | PASS; matching stopped proof recovery completes generation and checkpoint |
| Initial M07 partial staging | Incomplete projection cannot activate | PASS; no active release |
| Persisted authorization | AUTHORIZED survives process exit, remains invisible until marker | PASS; new `serving resume` activates verified complete initial generation |
| Idle advancement | T+15 and T+30 scope advance without new offsets | PASS; processed ranges preserved in state dumps |
| Late correction | Two late sources invalidate facts/completion/training dependencies and recompute scope | PASS; all 1,542 complete, repair revision 3 COMPLETE; 28-day dependency scope retained |
| Accepted Gold / lost response | After all late data is durable, interrupt a T+30 timer publication after Gold acceptance, before M06 scope finalization | PASS; explicit recovery reuses accepted generation; subsequent checkpoint retry leaves head/query stable. This fault is timer-scope acknowledgement, not a new Kafka batch acknowledgement |
| Accepted versus authorized | Canonical owner remains unresolved after fault; new export cannot authorize despite accepted Gold | PASS; real SQL guard refuses; previous complete serving release remains visible |
| Replacement and lost activation response | Partial replacement keeps old release; committed marker exposes complete new release; response may be lost | PASS; fresh resume and retry preserve publication/sequence and all three payloads |
| Late business-key dispute | Previously eligible GKG contributions retract under dispute without deleting provenance | PASS; native canonical DISPUTED status matches archive; X disappears from current analytical dimensions |
| Empty-output activation | Baselines/bursts change from three rows each to explicit empty outputs; old release stays visible until activation | PASS; final active baselines/bursts contain zero rows; old X rows do not leak into the new release |
| Missing generation | No accepted head must not masquerade as accepted empty output | PASS; native `Source` rejects `No accepted Gold head` in an unused namespace |

M05 requires a nonempty endpoint scope and deliberately emits zero-population summary
windows. Thus the native empty case has 18 valid summary rows and two genuinely
empty relations, with explicit `empty_result` receipts, accepted manifest and SQL
activation. An artificial all-three-tables-empty Gold payload was not substituted;
that generic protocol case is not claimed as newly native-qualified here.

| Final scope | Accepted Gold generation | Active serving publication | Sequence |
| --- | --- | --- | --- |
| Primary | `db741a11d012e43a00f862f7b318fdadfc0d9398f0a208a68da87d8105aee964` | `4d09a3dd9deb67217ad8ea7f200e232e25751b440248cea9698e8145366d1cb4` | 2 |
| Dirty/empty | `9d92798e474f1a9ce84dc4aa330d358930fc9c0c62f72ecfc48890a0c6bab8a8` | `7fab0e7a69cd7744978369f9b7bae4dcacc4d555bcd0f9d83de5c97588e1c4cf` | 2 |

The active generation, accepted operation, scope, immutable claim, source completion,
repair state and SQL authorization agree in `Q/postflight.json`. Owner is STOPPED,
all canonical operations and per-query plans COMPLETE. Preservation checks compare
all original SQL record hashes and 11 pre-existing serving
releases; they remain unchanged. New resources/logs are retained without destructive
cleanup. Historical bindings, data and accepted generations were not overwritten.

## R09 defect, remediation, regression and retained failures

**CONFIRMED DEFECT — corrected and native reverified.**
`storage/docs/operations.md` promises that driver/workers default to the CLI
interpreter. `storage.spark.session` set `spark.pyspark.python`, while installed
PySpark's Python RDD launcher reads `PYSPARK_PYTHON` (default `python3`). In the first
attempt the driver was `.venv/bin/python` but a worker was `/usr/bin/python3` without
boto3. `R/worker-before.json` records the config/actual discrepancy; independent
archive rebuild failed with `ModuleNotFoundError: No module named 'boto3'`.

The minimal `storage/spark.py` correction supplies the documented process-local
default with `os.environ.setdefault('PYSPARK_PYTHON', sys.executable)` before Spark
context creation, while preserving an explicit override. No dependency, Java pin,
architecture or analytical contract changed. `tests/test_worker_runtime_native.py`
executes two fresh processes, verifying actual RDD worker interpreter/prefix and
pinned boto3/PySpark imports under both default and explicit wrapper launchers.

```bash
RUN_WORKER_RUNTIME_NATIVE=1 .venv/bin/python -B -m unittest discover -s tests -p test_worker_runtime_native.py -v
```

PASS: one native regression with both process cases; evidence
`.local-data/audits/worker-runtime/native-1h3mb_3d/` and `R/worker-regression.log`.
Final offline commands `.venv/bin/python -B -m unittest discover -s tests -v` and
`... -s serving/tests -v` passed: 162 discovered, 135 passed/27 skipped; 17 discovered,
15 passed/2 skipped. Their command JSON/logs are in Q. Native skips are not counted
as native evidence. In-memory compilation and content/link/diff checks are recorded
in `R/final-content-checks.json`.

The first artifact `825a73582662f55b618a2fbd2214d0ae93a70dc0fa96f20c88f55974ee04343e`
and its partial run under R are retained; no binding was edited to the corrected
artifact. Other retained preparation errors were evidence-helper parsing/record-ID
assumptions and an invocation supplying the initial observation clock after an idle
advance. The latter correctly rejected `Observation clock regressed` with query/head
unchanged and owner STOPPED (`R/stale-clock-rejection.json`). It was not the intended
accepted-Gold injected fault. The corrected-artifact Q run uses explicit monotonic
clock files and unique recovery-log labels; actual fault markers/stopped proofs
establish the requested stages. These failures were not converted into native passes.

A further reference-to-reader query returned ClickHouse HTTP 500 / code 241
`MEMORY_LIMIT_EXCEEDED` (`Q/dirty-reference-serving.log`). The client raised an
explicit error, distinguishing failed reads from successful empty results. One exact
retry in a fresh process passed with unchanged data, settings and tolerances
(`dirty-reference-serving-retry-command.json`, `dirty-reference-serving.json`).
No service limit was raised and no infrastructure configuration changed. The cause
of that memory-pressure event was not diagnosed; reliable serving availability
under the local resource budget remains a qualification, not a performance result.

## Limits and final decision

The actual local pipeline completed from selected immutable Bronze input through
parsing, durable Kafka publication, normalized/quarantined Silver, M06 correction
and recovery, accepted Gold, verified M07 export, persisted authorization, activation
and ClickHouse reader queries. Tested identities, revisions and generation boundaries
are consistent, and final logical results match the documented independent reference.
No unresolved contract issue blocks this selected population; dirty representation
and zero-population/empty-output semantics are explicitly bounded above.

Remaining unverified: new upstream HTTP acquisition in this run, representative
real history and malformed transport envelopes, native unavailable-topic-ID broker
fallback, abrupt process/host/service/broker loss, network partitions, catalog/object
backup/restore and maintenance, replicated/multi-node behavior, Grafana/browser
presentation and native generic all-three-output-empty publication. The archive
reference shares transformation code; scalar arithmetic provides additional but
bounded implementation independence. No performance/scalability conclusion follows.

M04/M05/M06/M07 remain **PARTIALLY VERIFIED overall**; R09 is corrected and the
selected native integration/empty-output boundaries now have execution evidence.
A separate **Phase 6 readiness assessment** can proceed, with M09 instrumentation,
M10 multi-node readiness and representative workload gates still to assess. This
report neither executes Phase 6 nor declares it ready. No Docker/Compose/Kubernetes/
sudo command, dependency upgrade, commit or push occurred.
