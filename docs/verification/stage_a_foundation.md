# Stage A foundation — implementation and local evidence

Date: 2026-12-04. Assessment: **IMPLEMENTED / LOCALLY TESTED; NATIVE AND
CLUSTER QUALIFICATION OUTSTANDING**. This is not Stage A exit qualification.
The owner requested a continuation checkpoint before remaining native tests:
[handoff](../operations/stage_a_checkpoint_20261204.md).

## Execution identity

Repository HEAD: `d6d092d9dfc6e017af96612df25764d231c39f86`, with uncommitted
A1/A2–A6 work. No commit/push or cloud operation was performed. Local interpreter:
Python 3.14.4 from `.venv/bin/python`. Current processing artifact:
`8ed97716ff36188a8f74e946a8b4bf8f2f50399bc792ef16f347eddd66314575`.
Recompute after source changes; this hash is not a newly built image identity.

Original [A1 image qualification](a1_image_qualification.md) is preserved.
Its source predates the new application integration. No Stage A derivative has
been built/pushed or assigned a registry digest. All image references/artifact
values in offline manifest fixtures are **synthetic**, not trusted deployable
inputs. Production configuration intentionally retains REQUIRED placeholders.

Local evidence: `.local-data/deployment/stage-a-foundation/`, with
`evidence-sha256.json`, `local-environment.json`, public test configuration,
rendered resources, CLI plans, schema result and test logs. No credentials/data
from existing pipeline runs were used. Logs are referenced rather than copied
into this report. Preserve this directory for continuation; it is ignored by Git.

## Implemented scope

| Area | Implementation | Evidence / limitation |
|---|---|---|
| A2 | Provider-input JSON renderer: namespace/accounts/Role, six separate PVCs, private Services, six stateful/compute controllers, master, two workers with node anti-affinity, controlled Jobs, NetworkPolicies, existing dashboard provisioning | Strict API schema pass. No admission/scheduling/CNI/CSI or service startup evidence |
| A3 | Explicit public deployment configuration; narrow Spark network/resource/auth settings; mounted role-specific secrets and verified TLS endpoints | Default/protected-option tests. New node startup and source-overlay image need native tests |
| A4 | One Kafka security configuration reused by producer, publication metadata/retention, M06 preflight, Spark reader and existing preparation harnesses; mTLS target, SASL_SSL translation for managed-service follow-up | Python/Spark option and credential tests; actual secured broker/ACL/offset/Spark-read behavior NOT VERIFIED |
| A5 | Plan-first CLI, context/config/ownership checks, request accounting, immutable Secret install, guarded fresh initialization, read-only READY rerun, semantic dependency health | Focused guard tests with synthetic SQL/API replies, real OpenSSL credential-file validation. Initializer and Kubernetes commands NOT natively exercised |
| A6 | Create-only no-retry Jobs, manual unresolved-owner handling, public identity evidence collection, runbook and restore gates | Serialization/guard tests. Remote process fencing, ordinary pod recovery and restore NOT VERIFIED |

No dynamic source admission, claim renewal, automatic owner release, automatic
successor epochs, analytical changes or direct serving activation was added.

## Exact local checks and results

All commands ran from repository root. Test logs use the names in the last column.
Counts below are the final run of each command, not sums of repeated development runs.

| Command | Discovered / skipped | Result | Log |
|---|---:|---|---|
| `.venv/bin/python -m unittest discover -s tests -p 'test_deployment*.py' -v` | 33 / 0 | PASS | `deployment-tests.log` |
| `.venv/bin/python -m unittest discover -s tests -p 'test_ingestion.py' -v` | 20 / 0 | PASS | `ingestion-tests.log` |
| `.venv/bin/python -m unittest discover -s tests -p 'test_publication.py' -v` | 6 / 0 | PASS | `publication-tests.log` |
| `.venv/bin/python -m unittest discover -s tests -p 'test_topic_ids.py' -v` | 3 / 0 | PASS | `topic-id-tests.log` |
| `.venv/bin/python -m unittest discover -s tests -p 'test_processing_checkpoints.py' -v` | 3 / 0 | PASS | `checkpoint-tests.log` |
| `.venv/bin/python -m unittest discover -s tests -p 'test_processing_envelopes.py' -v` | 3 / 0 | PASS | `envelope-tests.log` |
| `.venv/bin/python -m unittest discover -s tests -p 'test_processing_control.py' -v` | 2 / 0 | PASS | `processing-control-tests.log` |
| `.venv/bin/python -m unittest discover -s tests -p 'test_processing_dispatcher.py' -v` | 1 / 0 | PASS | `dispatcher-tests.log` |
| `.venv/bin/python -m unittest discover -s tests -p 'test_storage_runtime.py' -v` | 8 / 1 | 7 PASS; native worker skipped | `storage-runtime-tests.log` |
| `.venv/bin/python -m unittest discover -s tests -p 'test_kafka.py' -v` | 4 / 4 | All native Kafka tests SKIPPED | `kafka-tests.log` |
| `.venv/bin/python -m unittest discover -s serving/tests -p 'test_publication.py' -v` | 7 / 0 | PASS | `serving-tests.log` |

Total: **85 passed, 5 explicitly skipped, 0 failures**. Mocked guard tests establish
local rejection/dispatch logic only. They do not qualify a SQL initializer, broker,
cluster or recovery procedure. OpenSSL tests use newly generated temporary test
certificates, check actual signing/key/hostname validation, then remove only their
temporary directory; they are not native Kafka handshakes.

Additional successful checks:

```bash
.venv/bin/python -m compileall -q deployment ingestion storage processing serving
git diff --check
.venv/bin/python -m deployment --help
.venv/bin/python -m deployment --config .local-data/deployment/stage-a-foundation/offline-test-configuration.json preflight
.venv/bin/python -m deployment --config .local-data/deployment/stage-a-foundation/offline-test-configuration.json driver
.venv/bin/python -m deployment --config .local-data/deployment/stage-a-foundation/offline-test-configuration.json stage-contract --contract .local-data/deployment/stage-a-foundation/offline-contract.json
.venv/bin/python -m deployment --config .local-data/deployment/stage-a-foundation/offline-test-configuration.json render --output .local-data/deployment/stage-a-foundation/rendered
```

The render directory was new; repeating its exact command correctly refuses an
existing output. Driver/staging commands above omit `--execute`: plans only.
Local preflight explicitly reported `kubectl: false` and repository-only scope.

## Kubernetes schema check

Downloaded official kubeconform **v0.7.0** archive and release CHECKSUMS over HTTPS:

```bash
curl --fail --location --silent --show-error https://github.com/yannh/kubeconform/releases/download/v0.7.0/CHECKSUMS --output /tmp/gdelt-kubeconform-checksums.txt
curl --fail --location --silent --show-error https://github.com/yannh/kubeconform/releases/download/v0.7.0/kubeconform-linux-amd64.tar.gz --output /tmp/gdelt-kubeconform-linux-amd64.tar.gz
/tmp/gdelt-kubeconform-0.7.0/kubeconform -strict -summary -output json -kubernetes-version 1.34.1 .local-data/deployment/stage-a-foundation/resources.json > .local-data/deployment/stage-a-foundation/schema-validation.json
```

Before extracting/executing, a Python SHA-256 check matched the archive against
the official checksum list:
`c31518ddd122663b3f3aa874cfe8178cb0988de944f29c74a0b9260920d115d3`.
Only the regular `kubeconform` tar member was extracted using the safe data filter.
Result: **69 valid, 0 invalid, 0 errors, 0 skipped**. Validated resource bundle SHA:
`e38a83be61dcefe1b343f34ba6ef13977a0d2e1ee826871523e84092d6795862`.
Public schemas were fetched by the validator; no Kubernetes API was contacted.
This bundle covers foundation plus seven rendered Job templates. The subsequently
composed contract-staging Job/ConfigMap plan was not separately schema-validated.

## Container inspection and restrictions

Earlier in this implementation continuation, the pinned existing SeaweedFS image's
`server -h` was inspected with a temporary network-disabled container:
`docker run --rm --network none --entrypoint /usr/bin/weed chrislusf/seaweedfs:4.53 server -h`.
Two help invocations returned exit 2 (help), not service failure; supported S3 TLS
flags were confirmed. Retained help text: `/tmp/gdelt-seaweed-server-help.txt`.
No Seaweed server or entire stack was started.

A later read-only command was rejected by automatic approval review:
`docker image inspect clickhouse/clickhouse-server:25.8.4.13 --format '{{.Id}}'`.
The stated reason was the earlier Docker prohibition. No workaround or substitute
native result was used. The owner subsequently offered to run rejected commands.
Pinned upstream ClickHouse entrypoint/source was inspected via HTTPS instead;
that is source evidence, not installed-image startup verification.

## Remaining gates

The [runbook](../operations/deployment_foundation.md) lists owner commands,
prerequisites and expected evidence. Required next work: review unexecuted runtime/
initializer paths, build and qualify the source-only derivative, resolve official
service registry digests, exercise real mTLS producer/Admin/offset/Spark boundaries
and role denials, then obtain a selected/approved cluster for two-node runtime,
persistence, guarded initialization, controlled recovery and serving/Grafana gates.
No local E2E, module reassessment or Phase 6 status is promoted by this evidence.

## Continuation — 2026-12-05

The owner resumed Stage A and explicitly directed: preserve the already qualified
A1 images, do not rebuild/requalify A1, and defer registry/provider selection and
publication. No registry was assumed, and no image/container/cluster operation
ran during this continuation. Application source preparation and local validation
continued independently of registry selection.

### Changes and established local behavior

- Added focused coverage for the last ingestion argument guard, valid full frozen
  contracts and changed binding rejection, identical Secret reuse/different-value
  refusal, and preflight reruns with already-owned pods. These tests use synthetic
  API replies where appropriate; they do not claim native Kubernetes evidence.
- Fixed a preflight accounting omission: owned pods were replaced by the planned
  footprint without checking whether their actual requests exceeded it. Preflight
  now rejects such drift (including sidecars/init containers/pod overhead), and
  subtracts overhead for unrelated workloads. A regression exercises this case.
- Contract staging now checks all relevant epoch-volume Jobs, including preparation,
  serving and probe, and refuses an unowned or mutable existing contract ConfigMap.
  Tests verify refusal before resource creation. This preserves frozen binding and
  ownership safeguards; it does not add automatic recovery or release.
- Fixed deployment version handling: configuration formerly excluded vendor/build
  suffixes while preflight discarded `+` metadata. Configuration accepts the full
  explicit server version and preflight compares it exactly. Synthetic EKS/GKE/build
  strings test parsing only; no provider-specific deployment is claimed.
- Added `deployment.stage_image snapshot --output ...`: source inventory plus the
  previously recorded qualified A1 local identities, no Docker invocation, parent
  substitution, build, registry publication or image qualification. It creates a
  fresh output and deliberately reports that the new application image is pending.
  Existing digest-based `prepare --parent ...` remains available for later deployment
  packaging with a selected registry reference.

### Commands and actual results

Evidence root: `.local-data/deployment/stage-a-continuation-20261205/`.
Previous logs and evidence are retained unchanged.

| Exact command | Result | Evidence |
|---|---|---|
| `.venv/bin/python -m unittest discover -s tests -p 'test_deployment*.py' -v` | 40 PASS | `deployment-tests.log` |
| `.venv/bin/python -m unittest discover -s tests -p 'test_processing_checkpoints.py' -v` | 3 PASS | `checkpoint-tests.log` |
| `.venv/bin/python -m unittest discover -s tests -p 'test_topic_ids.py' -v` | 3 PASS | `topic-id-tests.log` |
| `.venv/bin/python -m unittest discover -s tests -p 'test_publication.py' -v` | 6 PASS | `publication-tests.log` |
| `.venv/bin/python -m deployment.stage_image snapshot --output .local-data/deployment/stage-a-continuation-20261205/source-snapshot` | Source frozen; image build pending | `source-snapshot-result.json`, `source-snapshot/stage-source.json` |
| `.venv/bin/python -m compileall -q deployment ingestion storage processing serving` | PASS | Local compilation, no service activity |
| `git diff --check` | PASS | Working-tree whitespace check |

**52 tests passed, zero failed/skipped in the suites run this continuation.** The
five earlier native skips are still unverified; those tests were not rerun here.
The application/runtime unit tests do not requalify the A1 image.

The previous `/tmp` validator did not survive the session. The first automatic
approval review for its re-download timed out without execution; the explicitly
permitted single retry succeeded:

```bash
curl --connect-timeout 10 --max-time 60 --fail --location --silent --show-error https://github.com/yannh/kubeconform/releases/download/v0.7.0/kubeconform-linux-amd64.tar.gz --output /tmp/gdelt-kubeconform-20261205.tar.gz
/tmp/gdelt-kubeconform-20261205/kubeconform -strict -summary -output json -kubernetes-version 1.34.1 .local-data/deployment/stage-a-continuation-20261205/resources-with-staging.json > .local-data/deployment/stage-a-continuation-20261205/schema-validation.json
```

Python verified archive SHA-256 against the previously verified official checksum
`c31518ddd122663b3f3aa874cfe8178cb0988de944f29c74a0b9260920d115d3`, then extracted
only its regular binary member with the data filter. Current renderer output plus
the composed staging Job and immutable contract ConfigMap were validated:
**71 valid, 0 invalid/errors/skipped**. The actual staging Job plan was generated by:

```bash
.venv/bin/python -m deployment --config .local-data/deployment/stage-a-foundation/offline-test-configuration.json stage-contract --contract .local-data/deployment/stage-a-foundation/offline-contract.json
```

That invocation omitted `--execute`. The schema bundle's ConfigMap contains the
same offline contract bytes and metadata used by the CLI. All deployment identities
in this fixture remain synthetic, and no Kubernetes API was called.

Pinned Spark [MasterArguments](https://github.com/apache/spark/blob/v4.1.3/core/src/main/scala/org/apache/spark/deploy/master/MasterArguments.scala)
and [WorkerArguments](https://github.com/apache/spark/blob/v4.1.3/core/src/main/scala/org/apache/spark/deploy/worker/WorkerArguments.scala)
were inspected to check property loading and worker path configuration against the
launcher. This is source review, not proof of daemon startup or pod networking.

### Remaining gates and current assessment

Stage A remains **locally validated, not natively/cluster qualified**. The A1 image
assessment is unchanged. Source-only snapshotting is complete; registry publication
is deliberately pending and is not a blocker for toolkit development. Native Stage A
connectivity/image tests require explicit Docker permission or owner-executed
commands because of the previous automatic review rejection. No new A1 qualification
is requested. After container access is available, inspect only required image
identities and prepare isolated native Kafka producer/Admin/offset/Spark tests;
never alter the existing broker's project topics or start the whole stack.
Cloud gates remain dependent on separately selected and authorized infrastructure.

### Owner image inspection and prepared native kit — 2026-12-05

The owner executed the requested read-only `docker image inspect` and supplied:

| Image | Local ID / available local RepoDigest |
|---|---|
| Qualified A1 | `sha256:b81f6334839c1c6adee7a69217d1174483548acf57c2bfbf40e42a1d959bc3e8`; `gdelt-driver@sha256:b81f6334839c1c6adee7a69217d1174483548acf57c2bfbf40e42a1d959bc3e8` |
| Kafka 3.9.1 | `sha256:4ceccc577f03f51f6af8dbfda55194d0d892f4fa7913ffbded567ce3895622ed`; `apache/kafka@sha256:4ceccc577f03f51f6af8dbfda55194d0d892f4fa7913ffbded567ce3895622ed` |

A1 tags included `gdelt-application:a1-qualification-20261204-v4`,
`gdelt-driver:a1-qualification-20261204`, `gdelt-worker:a1-qualification-20261204`.
The A1 ID matches its retained qualification record. This is **owner-supplied native
metadata**, not an assistant-executed image build, registry publication or repeat
A1 qualification. No further registry selection was requested.

Added `deployment.qualify_kafka` to prepare one isolated owner-run native test.
The broker ConfigMap's settings and initialization ACLs are now small shared
functions used directly by the renderer/initializer and this fixture; all 69
previous resource payloads remain equal when compared by kind/name (list order
of PVCs depends on public JSON key ordering). The test kit is not replacement
infrastructure and does not change application ownership/analytical contracts.

**Confirmed initializer API defect discovered during preparation:** constructing
ACLs raised `AttributeError` because the installed confluent-kafka 2.16.1
`ResourceType` has no `CLUSTER` member. Its `BROKER` member has wire value 4;
Kafka's ACL protocol defines value 4 as CLUSTER. Corrected the binding for
`kafka-cluster` and moved ACL construction ahead of SQL bootstrap writes. The
regression checks wire resource 4 / idempotent operation 12 and principal scope.
This confirms the Python API failure/fix; native broker acceptance remains untested.
References: [installed-version Python API](https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html),
[Kafka 3.9 ACL resource enum](https://github.com/apache/kafka/blob/3.9/clients/src/main/java/org/apache/kafka/common/resource/ResourceType.java).
The initial failing run is retained in `native-kit-tests.log`, followed by the
passing regression logs; do not replace that history with a native-pass claim.

Executed preparation checks:

```bash
.venv/bin/python -m unittest discover -s tests -p 'test_deployment*.py' -v
.venv/bin/python -m deployment.qualify_kafka prepare --output .local-data/deployment/stage-a-native-20261205-v2
bash -n .local-data/deployment/stage-a-native-20261205-v2/run-native.sh
.venv/bin/python -m compileall -q deployment
git diff --check
free -h
```

Result: **41 deployment tests passed** (`native-kit-tests-v4.log`). Tests exercised
actual temporary test-certificate preparation, parser/envelope fixture construction,
ACL objects from the installed client, generated command isolation and shell syntax;
no Docker command was run by the tests. The 12 related checkpoint/topic/publication
tests above remain passing: **53 passing tests across the continuation**, not a
claim of 53 native checks. Fixture parser/envelope was also invoked directly and
confirmed Event key `123456789` and consistent source/version identity.

Latest prepared kit: `.local-data/deployment/stage-a-native-20261205-v2/`, state
**PREPARED_NOT_EXECUTED**. Metadata: `native-kit-preparation-v2.json` in the
continuation evidence directory. Earlier `stage-a-native-20261205/` is superseded
because its generated runner predates the memory guard; do not run that version.

Host observation: approximately **6.6 GiB total, 2.0 GiB available**, swap enabled.
The runner's conservative 3 GiB check prevents starting under the observed pressure;
no services/data were stopped or removed to free memory. Owner action is needed
before the actual native test. Exact ready command, after sufficient memory:

```bash
bash .local-data/deployment/stage-a-native-20261205-v2/run-native.sh
```

This creates a new source-overlay image, never rebuilds/re-tags A1, creates only
its private test network/broker/client, and cleans up only those runtime resources.
Existing infrastructure, topics, datasets, checkpoints and serving state remain
outside its mounts/network. Build and native results are **NOT RUN** until actual
owner execution and evidence inspection. Cluster qualification remains outstanding.

## Authorized native execution — 2026-12-05

**Outcome: PASS for the isolated local A4 boundary; Stage A is still not fully
cluster-qualified.** The owner explicitly authorized the assistant to execute the
prepared script. Docker socket access required the normal escalated execution
mechanism; no sudo, Compose, cloud or Kubernetes deployment command ran. Initial
memory-guard exits started no containers. Existing A1, services and project data
were not modified. The failures below are retained separately from the successful run.

### Failures, causes and changes

| Run | Observed result | Finding / correction |
|---|---|---|
| Owner v2 | Build exit 1, before broker start | BuildKit tried Docker Hub for unpublished `gdelt-driver@...`. No registry was provisioned. Local build now resolves the cached dated tag, requires the recorded exact parent ID before/after and proves the child's layer ancestry. Runtime/JAR/bridge/pin guards remain enabled. |
| Assistant v4 | Overlay build/lineage PASS; native late assertion FAIL | Old failure recording omitted the assertion location. Retained logs are not enough to attribute every detail; added safe phase, completed-check and traceback evidence, without changing expectations. |
| Assistant v5 | Broker started; producer reported cluster authorization failure just after ACL creation | Controller ACK alone was insufficient readiness evidence. Added `wait_acls`, which observes all required bindings through the broker authorizer's describe API before publication/READY. This addresses the observed bootstrap timing boundary; general broker-loss behavior was not exercised. |
| Assistant v6 | Producer, identities, Spark payload and checkpoint retry PASS; negative metadata assertion FAIL | Observed code `-197` is local `_DESTROY`, not broker authorization rejection. The test helper created an async AdminClient as a temporary expression and released it before its future completed. Retain the client through future completion; added a lifetime regression. No native application authorization defect was inferred from this harness failure. |
| Assistant v7 | Build, ancestry and all native checks PASS; process exit 0 | Same native assertions; strong client lifetime and ACL readiness barrier. No analytical or ownership contract changes, runtime guard relaxation or broadened ACL grants. |

Fixtures v3 and other prepared contexts were not promoted to successful native
runs. Never sum failed/prepared attempts into the successful test count. The
small source overlay was rebuilt only after justified source/test corrections;
the qualified A1 base was neither rebuilt nor retagged. Shared broker configuration
and ACL functions are used by production deployment and the test fixture.

`prepare-local` records both the local tag locator and immutable expected A1 ID.
The operator runner verifies ten original filesystem layers remain an exact prefix
of the child. A regression rejects changed parents and foreign layer ancestry.
Source manifests continue to bind the complete deployment/serving source, and
the native fixture checks its source-manifest SHA against the image's own record.
Thus an unchanged processing artifact cannot silently admit a different deployment
source snapshot.

### Exact execution and identities

All commands ran from repository root. Earlier build-only/native-only phases:

```bash
bash .local-data/deployment/stage-a-native-20261205-v4/run-native.sh --build-only
bash .local-data/deployment/stage-a-native-20261205-v4/run-native.sh --native-only
bash .local-data/deployment/stage-a-native-20261205-v5/run-native.sh
bash .local-data/deployment/stage-a-native-20261205-v6/run-native.sh
# Successful final execution:
bash .local-data/deployment/stage-a-native-20261205-v7/run-native.sh
```

V7 frozen identity:

| Item | Recorded value |
|---|---|
| Run | `gdelt-a4-8ba24ca5476d` |
| Parent A1 local ID | `sha256:b81f6334839c1c6adee7a69217d1174483548acf57c2bfbf40e42a1d959bc3e8` |
| New Stage A image/index ID | `sha256:8d500cc61ce93cac0ad6a32b8fe24c5208bd5eaedf6b0577f13a4ad2b57acad4` |
| New platform manifest | `sha256:675a911804d3b997a01f4a57270614b24967b5ac7fdd7b59ea1269681df0122b` |
| New image config | `sha256:ca686fd4c88fcfdaf8f8e7f0c806d3907e193d89854b9b6bb1bf8a36ee21f2e5` |
| Kafka reference | `apache/kafka@sha256:4ceccc577f03f51f6af8dbfda55194d0d892f4fa7913ffbded567ce3895622ed` |
| Processing artifact | `8ed97716ff36188a8f74e946a8b4bf8f2f50399bc792ef16f347eddd66314575` |
| Python / Java | `3.14.4` / `17.0.21.0.3+1-1-26.04.1-Ubuntu` |
| Kafka cluster ID | `laxM4r1aQ-SXfsPV2gnScg` |
| Transport | One synthetic Events row through actual parser/envelope/publisher; three topics, three partitions each |

Broker log confirms Kafka 3.9.1. Image build/runtime guards verify the inherited
Spark 4.1.3, Scala 2.13.17, Iceberg 1.12.0, JDBC 42.7.8, confluent-kafka 2.16.1,
and unchanged bridge/JAR/runtime inventory. The overlay's network-disabled local
Python/Spark import probe passed. No A1 reassessment or registry-publication claim
is made. Native test runs use the new immutable local image ID, not a mutable tag.

Primary evidence:
`.local-data/deployment/stage-a-native-20261205-v7/results/` containing `result.json`,
`progress.json`, `build.log`, `client.log`, `broker.log`, `transport-contract.json`,
`input-images.txt`, `application-image-id.txt`, `parent-before.json`, `parent-after.json`,
`child-identity.json` and `lineage.json`. Exact generated script:
`../run-native.sh`; full source inputs: `../image-context/stage-source.json`.
Failure evidence remains in each corresponding v2/v4/v5/v6 `results/` directory.

### Expected versus actual native checks

| Check | Expected | Observed |
|---|---|---|
| Bootstrap readiness | Required ACLs visible on broker before publication | PASS |
| Publication | Real acknowledged record with no delivery error | PASS, Events partition 2, offset 0 |
| Topic identity | Actual IDs for all three topics, frozen managed epoch | PASS; IDs in `transport-contract.json` |
| M06 preflight | Authenticated metadata/earliest/latest/checkpoint validation | PASS |
| Spark reader | Exact original key and value, no loss or duplicate | PASS, one row; payload SHA `427793d28069677d75299a322fba22c46fd783cc41a57c41e7add4fe2e80df15` |
| Checkpoint retry | Same committed input not delivered again | PASS, zero replayed records |
| Trusted but unauthorized principal | Broker rejects metadata authorization | PASS, code 29 (`TOPIC_AUTHORIZATION_FAILED`) |
| Producer consumption | Write-only principal cannot read the known record | PASS, code 29 |
| Wrong server CA / untrusted client certificate | Requests cannot succeed; valid control still works afterward | PASS; metadata requests timed out with code -185 and broker logs recorded SSL-handshake authentication failures |
| Final valid preflight | Broker remains usable after negative cases | PASS |

TLS-negative metadata timeout alone is not treated as proof of TLS correctness:
controlled certificate inputs, positive control requests and retained handshake
logs support the interpretation. No host/broker-loss experiment was performed.
Query restart/checkpoint replay occurred within the same application container;
it is not separate-process canonical recovery or infrastructure-loss qualification.
The ephemeral Spark checkpoint was removed with its test container; the frozen
contract, recorded assertions/progress and logs are retained, not a restorable
checkpoint backup.

Latest regression command:

```bash
.venv/bin/python -m unittest discover -s tests -p 'test_deployment*.py' -v
```

**44 passed**; log:
`.local-data/deployment/stage-a-native-continuation-20261205/deployment-tests-v4.log`.
`compileall`, generated script `bash -n` and `git diff --check` also passed.
The earlier 71-resource schema result remains applicable: shared broker config
extraction preserved resource payloads; no new Kubernetes resource type was added.

Read-only post-run checks confirmed no containers/networks remain for v4-v7 and
A1's original ID is unchanged. Recorded in
`.local-data/deployment/stage-a-native-continuation-20261205/cleanup.json`.
No cleanup of existing services, datasets, checkpoints or serving releases occurred.
New source-overlay images and logs remain available; no commit/push was made.

### Current Stage A boundary

A4's tested local mTLS/ACL/producer/Admin/offset/Spark/checkpoint path is natively
verified within this fixture. A2/A3/A5/A6 still need actual target-cluster evidence
for two-node executor/driver networking and Spark RPC protection, CSI/POSIX
persistence, full SQL/S3/ClickHouse/Grafana initialization, ordinary restart,
canonical stopped-task proof and backup/restore. The SQL initializer itself was
not executed against a new PostgreSQL service here. No Silver/Gold/serving workflow,
cloud deployment, full E2E or Phase 6 experiment ran in this continuation. Registry
selection/publication remain deferred as instructed by the owner.

## Roadmap B1, B3–B4 and A6 local implementation — 2026-12-07

Implemented on top of the qualified A1 baseline. Label note: commits `26bcc90`, `0dc86dd`
and `b07fee2` use earlier working labels; their "B2" (verify Job, Grafana isolation,
`collect`) maps to roadmap **B3/B4** and **A6**, not roadmap B2 (pipeline execution).
The earlier "C4 source integrity" work is part of roadmap **A1**, not roadmap C4. The exported source was unchanged
between A1 run `f5d6df7` and `c9714d7` (documentation only), so A1 evidence applied at
the start of this work. These changes alter exported source; a fresh overlay build is
required before any cluster use.

### Roadmap B1 — real-slot preparation

| Check | Command / evidence | Result |
|---|---|---|
| Unit and contract tests | `.venv/bin/python -B -m unittest discover -s tests -p test_real_prepare.py -v` | PASS (10 run, 1 opt-in skipped) |
| Native offset semantics on a disposable Kafka 3.9.1 broker (`apache/kafka@sha256:4ceccc57…`, loopback-only, removed afterwards with its three anonymous volumes) | `RUN_B1_KAFKA=1 KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:19092 …/python -B -m unittest discover -s tests -p test_real_prepare.py -k Native -v` | PASS: pre-existing records outside the captured range; all partitions present; 6 published records proved exclusive; an interleaved foreign record detected |

Logs: `.local-data/deployment/b1-native-20261207/`. In-cluster mTLS execution of the
prepare Job is **PENDING STAGE A/B**.

### Roadmap B3 — reference Job

| Check | Command | Result |
|---|---|---|
| Rendering, least credentials, `spark-driver` label selection, NetworkPolicy reach, ordering after a successful driver, epoch-volume serialization, in-pod preflight, no evidence overwrite, canonical namespace isolation | `.venv/bin/python -B -m unittest discover -s tests -p test_deployment_reference.py -v` | PASS (9) |

The canonical reference implementation has earlier native evidence (local E2E and
real-sample tests). Its execution as a Kubernetes Job is **PENDING STAGE A/B**. No
reference processing was executed on real-ingestion data in this work.

### Roadmap B3/B4 verification Job and A6 evidence

| Check | Command | Result |
|---|---|---|
| Verify Job rendering, verifier-only Grafana credentials, admin refused as verifier, NetworkPolicy reach (Grafana ingress only health/verify), ordering after driver+reference+serving, split-path `serving.real.run` with explicit identities (refuses without them), local layout unchanged, evidence manifest inclusion/exclusion, no overwrite, collect exit codes/timing/Job logs, plaintext 8333 gate logic, no Service/NetworkPolicy port 8333 | `.venv/bin/python -B -m unittest discover -s tests -p test_deployment_verification.py -v` | PASS (16) |

### Combined checks

```bash
env -u RUN_M05_SPARK -u RUN_B1_KAFKA PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -B -m unittest discover -s tests -p 'test_deployment*.py' -v
kubeconform -strict -summary -output json -kubernetes-version 1.34.1 .local-data/deployment/b1-b3-integration-20261207/resources.json
```

Deployment suites: **96 passed, 1 opt-in skipped**; B1 suite 10 (1 opt-in skipped,
which passed natively). kubeconform v0.7.0 (archive SHA-256 re-verified):
**71 valid, 0 invalid/errors/skipped** for the 62 foundation objects plus 9 Job
templates, including `reference` and `verify`.

### Status

B1, B3 and B2 are implemented and locally tested. **Live Kubernetes execution of the
prepare, reference and verify Jobs, NetworkPolicy enforcement (including the 8333
gate) and evidence persistence on a real CSI volume are PENDING STAGE A/B.** The
application source changed after A1, so a fresh overlay must be built from the new
committed revision (with the A1 source-integrity checks) before any cluster use. Registry publication
remains NOT DONE.

### Roadmap reconciliation additions — 2026-12-07

- **B2:** the driver Job records executor placement; `verify` requires executors on two distinct worker hosts; `collect` records pod IPs.
- **B4:** `verify -- retry` compares a post-retry verification with the first.
- **A1/A3:** `deployment.qualify_spark` adds a local same-image Standalone check.

Commands at `4421bb4`, with logs in `.local-data/deployment/roadmap-reconciliation-20261207/`:

```bash
env -u RUN_M05_SPARK -u RUN_B1_KAFKA PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -B -m unittest discover -s tests -p 'test_deployment*.py' -v
kubeconform -strict -summary -output json -kubernetes-version 1.34.1 .local-data/deployment/roadmap-reconciliation-20261207/resources.json
```

Results: deployment suites **109 passed, 1 opt-in skipped**. `test_real_prepare` 10
(1 opt-in skipped), ingestion 20, publication 6, topic IDs 3, checkpoints 3, envelopes 3,
control 2, storage runtime 8 (1 skipped), Gold 8 (1 skipped), coverage 9, repairs 8,
storage 20, Kafka 4 (opt-in skipped), serving 17 (2 skipped): all pass. Compilation
passed. kubeconform: **71/71 valid**. The final image qualifications are in the
[A1 record](a1_image_qualification.md#final-local-image-for-stage-a--2026-12-07).
Live Kubernetes behaviour remains **PENDING CLOUD VERIFICATION**; see the roadmap's
[status section](../planning/minimum_cloud_implementation.md#8-implementation-status--2026-12-07).

### Full initializer and Stage A material — 2026-12-07

Commits `93c9f22` (material generator, initializer kit) and `2135e4b` (ClickHouse
HTTPS-only listeners, specific-denial checks). Deployment suites at `2135e4b`:
**128 passed, 1 opt-in skipped**, including `test_deployment_material.py` (11) and
`test_deployment_initializer_qualification.py` (7). kubeconform 1.34.1: **71/71 valid**.
Native results for the final image `sha256:f5e28983…`, including the retained first
initializer run and its false-pass findings, are in the
[A1 record](a1_image_qualification.md#final-image-with-full-initializer-and-stage-a-material--2026-12-07).

## Live GKE Stage A — 2026-12-08

**Target.** GKE Free Trial zonal cluster: 2 × e2-standard-4, `1.35.8-gke.1796003`,
Dataplane V2, private nodes over PSC, Cloud NAT. Config `3864c435…`. Application image
`sha256:044acfdb6416f1f5086076d41a458511dee54e71cdcbcfb084fe06970265ff00` (revision
`097d0f2`; its storage, Spark and initializer kits all PASS). Raw evidence (owner-only,
git-ignored): `.local-data/deployment/stage-a-live-20261208-attempt3/`.

**Attempts.**
- **Attempts 1 and 2** stopped before or at their first Job. Three defects appear only
  on Kubernetes:
  - Service-link `SPARK_MASTER_PORT` (fixed in `b4d712e`);
  - Grafana's 217 KB CA environment variable (fixed in `b4d712e`);
  - DNS dropped under NodeLocal DNSCache (fixed in `097d0f2`, proven first in a
    disposable namespace).
- **Each retry** used a fresh namespace. Its empty retained PVs and disks were deleted
  with owner approval.

| Check | Result |
|---|---|
| `preflight --cluster`, `apply` (62), `install-secrets` (26) | PASS |
| Pods | 8/8 Ready, 0 restarts; services and worker-0 on one node, worker-1 plus the Job slot on the other |
| `initialize` | `READY`, config `3864c435…` |
| `health` | `HEALTHY_DEPENDENCIES_ONLY`; three buckets; topic IDs for events, gkg and mentions; ClickHouse and Grafana `ok`; `seaweedfs_plaintext_8333: BLOCKED`; 0 unfinished operations |
| `probe` | PASS; observed hosts `spark-workers-0` and `spark-workers-1` on distinct nodes |
| TLS negatives | PostgreSQL plaintext refused (`no encryption`); Kafka without a client certificate refused (`BAD_CERTIFICATE`); ClickHouse refuses system roots only (verify failure) and a wrong hostname (mismatch); correct CA and name give TLSv1.3; plain HTTP on 8443 is reset; ClickHouse pod ports 8123/9000/9004/9005/9009 and SeaweedFS 8333 are unreachable |
| Role negatives (no writes) | S3 READER→bronze and BRONZE→curated `AccessDenied`; Kafka consumer produce and producer create-topic `TOPIC_AUTHORIZATION_FAILED`, the topic stays absent; ClickHouse reader `SELECT` OK and `INSERT` `497 ACCESS_DENIED`; PostgreSQL ingestion TLSv1.3 login, `INSERT` into operations `42501` |
| Persistence | All six service pods replaced, with k2h1 cordoned. PVC bindings identical; the second `health` output is byte-identical (log SHA-256 `0713e0ac…`); the `initialize` rerun returned `HEALTHY_DEPENDENCIES_ONLY` with unchanged topic IDs |
| A6 `collect` | Before and after replacement: 3 Job logs with SHA-256, 11 pod identities |

**Limitations.**
- **Placement** relies on a documented operator step: cordon the Job node while the
  services schedule.
- **Not exercised live:** foreign-state and partial-marker initializer refusals, the
  failed-driver procedure, and the PVC evidence export.
- **Throwaway test pods:** the TLS and role checks used temporary pods carrying the
  health Job's labels; they were deleted afterwards.

## Stage A closeout audit, T1 and T2 — 2026-12-08

**The audit corrects the attempt-3 record above.**

1. **Persistence.** The "Persistence" row shows identity and health-response
   consistency, not data persistence. The ClickHouse schema and Grafana state were
   not covered.
2. **Spark recovery defect.**
   - After the master pod was replaced (04:38 UTC), both workers kept retrying the old
     master pod IP until Spark gave up ("All masters are unresponsive! Giving up.").
   - They exited with code 1 and the kubelet restarted them at 04:52 and 04:53: about
     14 minutes with no usable workers.
   - TCP readiness stayed green throughout, and the post-replacement health Job does
     not inspect Spark.
3. **Cause.** Standalone workers reconnect to the master's *advertised* address (its pod
   IP) unless `spark.worker.preferConfiguredMasterAddress` is set.
4. **Fix: `9e5d8f8`.**
   - The worker StatefulSet sets
     `SPARK_WORKER_OPTS=-Dspark.worker.preferConfiguredMasterAddress=true`; the key
     exists in the image's Spark 4.1.3.
   - **Local reproduction:** the master advertised its own IP and was replaced at a new
     IP. The control worker stayed on the old IP; the fixed worker re-registered by
     name.

Other audit results:

- **8-vCPU guardrails (live GCP):** 2 VMs, both e2-standard-4, in one pool; autoscaling
  and auto-provisioning off; managed instance group target 2, not autoscaled;
  maxSurge 0, maxUnavailable 1; `CPUS_ALL_REGIONS` 8/12.
- **Secrets:** no secret value appears in any evidence file. 24 actual values were
  searched across 77 files.
- **Mirrors:** identical to the upstream amd64 manifests.

**Attempt 4: `eee8e193…`, config `989459a7…`, deployed after the owner approved retiring
attempt 3.**

Retirement of attempt 3:
- final `collect`;
- a fingerprint showing no data beyond initialization (1 SQL row, 0 objects, 0 records);
- an evidence checksum manifest (`EVIDENCE-SHA256SUMS`, 54 files);
- deletion of only the 6 inventoried PVCs, PVs and disks.

| Check | Result |
|---|---|
| Bring-up | `preflight`, `apply`, placement (one unstarted pod moved), 26 Secrets; 8/8 Ready, 0 restarts |
| `initialize` / `health` | READY / `HEALTHY_DEPENDENCIES_ONLY`, 8333 `BLOCKED` |
| Fix active | Both worker JVM command lines contain `-Dspark.worker.preferConfiguredMasterAddress=true`; both registered with `spark://spark-master.gdelt-cloud.svc.cluster.local:7077` |
| **T1** master replacement | New master pod on a new IP (`10.116.0.42` → `10.116.0.49`). Both workers re-registered through the DNS address **36.6 s** after deletion (about 10 s after the new master started). Worker UIDs unchanged; restart counts 0/0/0 |
| T1 probe | Previous result archived on the PVC (`evidence/worker-probe-app-20261208095534-0000.json`, exported locally); probe Job retired after `collect`; re-run **PASS** on `spark-workers-0` and `spark-workers-1` |
| **T2** persistence | All five stateful pods replaced (new UIDs, 0 restarts). Read-only fingerprints identical in every section, detailed below |

T2 fingerprint coverage:
- **PostgreSQL:** role OIDs and salted password-hash digests, database and table OIDs,
  row content, the READY marker.
- **SeaweedFS:** bucket creation dates, object listings.
- **Kafka:** cluster ID, topic IDs, configs, 14 ACLs, offsets.
- **ClickHouse:** table UUIDs, metadata times, rows, users, grants.
- **Grafana:** admin-user and dashboard `created` timestamps.
- **Epoch volume:** file hashes.

Evidence: `.local-data/deployment/stage-a-live-20261208-attempt4/`, holding
`checks/t2-*.json`, `20–25-*`, and the `checks/` scripts.

**Limitations.**
- **T2 data volume.** T2 covered initialization data only. It is repeated after B1
  writes real data.
- **Spark health.** Readiness probes still do not prove Spark worker registration;
  check master and worker logs after any Spark pod replacement.
- **Lost scripts.** The attempt-3 TLS and role check scripts were not preserved (the
  session scratchpad was cleared). Their outputs are preserved.

Stage A remains **OPEN** (see roadmap §8).

## Attempt 5 and B1/B2 canary — 2026-12-08

**Image and fix.** Image `sha256:fd0eebb1007f977fd23127de021e93bb22ca63fbcfc4ce19a3252524f1a9ccf4`
(`29cc26d`: stage-contract lock root must be a `Path`). Storage, Spark and initializer
kits PASS; registry digest = local ID = running image ID. Config `858c9558…`.

**Retiring attempt 4** (B1 run 1 data, owner-approved):
- final `collect` and fingerprint;
- 35 B1 and 45 attempt-4 evidence files verified against checksums;
- deletion of only the 6 inventoried PVCs, PVs and disks.

| Check | Result |
|---|---|
| Bring-up, `initialize`, `health`, `probe` | 8/8 Ready; READY; HEALTHY with 8333 `BLOCKED`; PASS. Fix active in both worker JVMs |
| **T1** | Both workers re-registered through the DNS master address 50.3 s after the master was deleted (new master started at +~35 s). Restarts 0. Re-probe PASS |
| **T2 (initialization data)** | Identical in every section |
| **B1 run 2** (slot `20261207120000`) | Detailed below |
| **T2 (B1 data)** | 20 SQL rows, 13 Bronze objects, 11,192 Kafka records, 108 epoch files: identical in every section across replacement of the five stateful pods |
| **stage-contract** (fixed) | Complete; staged SHA-256 = contract SHA-256 |
| **B2 driver** | **FAILED** after ~30 s (`StreamingQueryException`). Detailed below |

**B1 run 2 against run 1** (`06-b1-comparison.txt`):
- **Identical:** the six archives (SHA-256, MD5, sizes, members); publication counts
  (11,192 accepted, 14 GKG translingual rows rejected); EXCLUSIVE 11,192 = 11,192; the
  end offset of every one of the 9 partitions.
- **Contract digest** `b3976681…` differs from run 1's `91c31295…`, and only in
  expected fields: the epoch key, `as_of`, `batch_id`, the namespaces, and the three
  topic IDs (new topics on a freshly formatted broker; the contract binds to topic IDs
  by design).
- **Download bytes** differ by 2,027, only because GDELT's master file lists grew
  between runs.

**B2 failure.**
- **Executor error:** `ClassCastException: cannot assign instance of
  scala.collection.generic.DefaultSerializationProxy to field
  DataSourceRDDPartition.inputPartitions`.
- **Executor logs, both workers:**
  - 16 JARs were fetched;
  - only `m04-commit.jar` was "added to class loader";
  - the 15 resolved package JARs (`spark-sql-kafka-0-10`, `kafka-clients`,
    `iceberg-spark-runtime`, `postgresql`, …) arrived as plain files and were never put
    on the executor classpath.
- **Why earlier checks passed:** the driver has these JARs through spark-submit, so the
  probe (driver-side class loads) and the single-JVM local kits passed.
- **Likely mechanism (to verify):** the explicit `spark.jars` (commit bridge) replaces
  the resolved package JARs in a PySpark client-mode session.

**Fail-closed state after the failure:**
- **Canonical owner:** `RUNNING`, not released.
- **Stop proof:** the driver pod terminated with exit 1; the master unregistered and
  removed the application; 0 executor JVMs on either worker.
- **Further epoch Jobs** are refused while the failed driver Job exists.
- **`recovery-assessment`:** `MANUAL_FENCING_REVIEW_REQUIRED` / `NEVER_AUTOMATIC`.
- **Release interface:** `storage release-owner --previous-owner-stopped` exists but is
  not exposed in-cluster; ownership was left unresolved.

**Evidence:**
- `.local-data/deployment/stage-a-live-20261208-attempt5/` (T1, T2 and `checks/`);
- `.local-data/deployment/stage-b-canary-20261208/` (run 1, 35 files);
- `.local-data/deployment/stage-b-canary-20261208-run2/` (run 2, comparison, driver
  and executor logs, post-failure state; 44 files with checksums).

## Attempt 6: B1 run 3 and first successful B2 — 2026-12-08

**Image and fix.** Image `sha256:b4252303…` (`1a5a537`), processing artifact `6b1dd2ba…`, config
`37de6bcd…`. All three kits PASS, including the Spark kit's remote-executor Kafka read.

**Retiring attempt 5** (owner-approved):
- final `collect` and fingerprint;
- 35 + 44 + 51 evidence files verified against checksums;
- deletion of only the 6 inventoried PVCs, PVs and disks.

| Check | Result |
|---|---|
| Bring-up, `initialize`, `health`, `probe` | 8/8 Ready; every application pod runs the qualified digest; READY; HEALTHY with 8333 `BLOCKED`; PASS; both workers registered through the DNS master address |
| **B1 run 3** | Identical to runs 1 and 2 (archives, counts, per-partition end offsets); EXCLUSIVE 11,192 = 11,192. The contract artifact moved `8ed97716` → `6b1dd2ba` with the fix. Staged contract `6edb2b63…` |
| **B2 driver** | Job Complete, pod exit 0, 11:58:23–12:06:57 (run duration 509 s), Spark stopped, executors on two distinct hosts (`RECORDED`) |
| **T2 after B2** | 69 SQL rows, 222 SeaweedFS objects (Iceberg Silver/Gold data and metadata, Gold manifest), 11,192 Kafka records, 153 epoch files: identical in every section across replacement of the five stateful pods |

**B2 acceptance evidence**, read independently from the epoch volume and control state,
not from Job status:

- **Every selected source complete:** 6/6 `complete_versions`.
- **Offsets, checkpoints and receipts agree:** the processed offsets equal B1's
  `end_exclusive` on all 9 partitions; 6 intent and 6 completion micro-batch records.
- **Final Gold accepted:** Gold generation `d03ffbf2…` (windows 50,991, baselines
  32,880, bursts 32,880), manifest SHA-256 `c4ddbf67…`; M06 scope clock
  `2026-12-07T12:15:00Z`; all 12 operations COMPLETE.
- **Repairs settled:**
  - 0 `requires_rebuild` markers;
  - 0 non-COMPLETE markers for this epoch;
  - batch plans and completions 6/6 COMPLETE;
  - the one repair COMPLETE.

  The 6 `silver-input-change` records are stateless lineage markers.
- **Owner stopped:** the canonical owner is `STOPPED` (claimed 12:05:45, released
  12:06:55).
- **Workers on distinct hosts:** executors on `10.116.0.85` and `10.116.1.66` (one per
  worker node).
- **"Canonical facts correct": not yet shown.** This needs B3's independent
  Bronze-to-canonical and Gold comparison (`reference` Job).

**Evidence:**
- `.local-data/deployment/stage-b-canary-20261208-run3/` (42 files with checksums: logs,
  comparisons, inspection scripts and outputs, `collect`);
- `.local-data/deployment/stage-a-live-20261208-attempt6/` (bring-up, T2).

### B3 reference attempt (attempt 6) — stopped on open policy item R03

The `reference` Job (an independent rebuild from frozen Bronze into `p3_ref_ecdaff8f21a2`)
**failed** with `AssertionError` after about 2.3 min. Read-only diagnosis:

- **Matching:** the canonical counts are identical (events 2,121 VALID; mentions 4,742
  VALID; GKG 3,367 VALID + 481 DISPUTED; 0 duplicates). Iceberg snapshot totals match
  for events, GKG, mentions and observations (11,192).
- **Quarantine differs:** stream **0** against reference **14**. The 14 rows are the
  GKG translingual parser rejects (`INVALID_UTF8`). The B1 publisher rejected them
  before Kafka, so the stream records them only as `parser_rejections`; the archive
  reference quarantines them. The strict `exceptAll` over every relation in
  `processing/batch/reference.py` therefore raises `Canonical mismatch: quarantine`.
  No reference Gold generation was written.
- **This is the documented semantic:** "the archive reference has one additional
  quarantine row" (local E2E dirty fixture; `module_findings.md` F02). The
  archive/transport rejected-row evidence-equivalence rule is still the **unresolved
  R03** (`module_reassessment.md`). The local primary fixture was parser-clean, which
  hid this; real GDELT slots have parser rejects.
- **No rule was relaxed.** The decision is the owner's.
- **Blocking state:** the failed `gdelt-reference` Job remains and blocks further
  epoch Jobs until it is reviewed and retired.

Evidence: `stage-b-canary-20261208-run3/20–24-*`, `23-iceberg-counts.json` (62 files with
checksums).

## Attempts 7–8: ADR-004 implementation and B1–B4 — 2026-12-09

**Implementation** (`9ae3ffe`, ADR-004 D1–D3) and fix (`47368fe`):
- Full suite: 329 tests OK (37 opt-in skipped).
- `RUN_ADR004_SPARK=1` ADR tests: 8 OK.
- Hand-check suites: 8 + 11 OK.
- M07 publication fixtures: 7 OK.
- Images are recorded in [A1 qualification](a1_image_qualification.md). Processing
  artifact `a758851f…`.

**Expectations were fixed before execution.** `b3-expectations-m04-v2.json` (SHA-256
`6e61008e…`, written 2026-12-09T04:51Z) was derived from the frozen Bronze archives by
the production normalizer plus an independent Python cross-check:
- GKG: 4,329 canonical rows, 0 disputed, 481 reused record IDs (962 rows);
- events: 2,121; mentions: 4,742;
- 14 `INVALID_UTF8` parser rejects in GKG translingual.

The file was not modified after any cloud output was observed.

### Attempt 7 (image `499503b5…`, config `8e778825…`)

- **Retiring attempt 6:** owner-approved; final `collect`, checksums, then deletion of
  only the 6 inventoried PVCs, PVs and disks.
- **Bring-up:** 8/8 Ready; initialize READY; health HEALTHY with 8333 `BLOCKED`; probe
  PASS on two hosts.
- **B1 run 4:** epoch `198431f5bf76`, staged contract `d7721e43…`. Identical to runs 1
  and 3; EXCLUSIVE 11,192.
- **B2:** driver 05:20:56–05:31:27; Gold `6218cc45…`.
- **B3:** reference PASS on all six checks; all actuals equal the expectations.
  Publication `cd0d5b1e…`.
- **Verify failed twice** with `TypeError`, in about 4 s.
  - **Cause:** a function-local `from deployment.runtime import verify` in `node.main`
    shadowed `node.verify`. It is a dispatcher defect predating ADR-004, and no local
    test drove `verify` through `main()`.
  - **Diagnosis:** a throwaway pod with the verify Job's spec ran `node.verify`
    directly and completed, which isolated the dispatcher.
  - **Fix:** `47368fe`, with a red-green regression test.
- **Why the namespace was retired:**
  - `apply` refuses an in-place config change ("explicit reviewed update required").
    The owner chose a fresh deployment over adding an update path.
  - Before retirement: two collects; the epoch volume's evidence copied off-cluster as
    `epoch-volume-evidence.tar.gz`, with acquisition archives listed by SHA-256; 33 +
    218 files checksummed.
  - Then deletion of only the 6 inventoried PVCs, PVs and disks; no unexpected disks
    were found.

### Attempt 8 (image `ecce9688…`, config `deb8eca7…`)

| Task | Live evidence | Result |
|---|---|---|
| Bring-up | 8/8 Ready; every application pod on `ecce9688…`; initialize READY; health HEALTHY with 8333 `BLOCKED`; probe PASS (`spark-workers-0`, `spark-workers-1`) | PASS |
| **B1 run 5** | Epoch `3c94976d5be9`, staged contract `fd8843a1…`. Archives, publications and per-partition end offsets identical across runs 1/3/4/5; EXCLUSIVE 11,192 = 11,192; the 14 GKG-translingual rejects persisted by row number (85 … 2527), all `INVALID_UTF8` | PASS |
| **B2** | See below | PASS |
| **B3** | Reference PASS on all six checks; all actuals equal the pre-execution expectations (see below) | PASS |
| **B4** | Verify PASS; identical completed retry UNCHANGED (see below) | PASS (API and owner browser check) |

**B2 detail:**
- Driver Job 09:22:19–09:33:27, run 621 s, exit 0, Spark stopped.
- Executors on `10.116.0.28` and `10.116.1.51`.
- 6/6 sources complete; processed offsets equal B1's end offsets on all 9 partitions.
- Silver: GKG 4,329 VALID with 962 `RECORD_ID_REUSED` rows; events 2,121; mentions
  4,742; 0 duplicates.
- Gold `3d582aea…` (windows 56,910, baselines 38,799, bursts 38,799), manifest
  `25687b4e…`.
- Owner STOPPED; 6 + 6 operations COMPLETE; repair COMPLETE; 0 rebuild or pending
  markers; 6/6 micro-batches.

**B3 detail:**
- Accounting: 6 sources, 0 violations.
- Re-normalization: 11,192 rows, 0 mismatches.
- Canonical recompute: 0 differences in either direction; the occurrence invariant
  holds.
- Identity: 481 reused IDs / 962 rows, 0 disputed.
- Batch Gold `3a414eb9…` against stream Gold: 0 mismatches on windows, baselines and
  bursts (atol 1e-10, rtol 1e-9; only `generation_id` excluded).
- `serving publish`: active publication `b97337cf…`.

**B4 detail:**
- **Verifier account:** Viewer only (`isGrafanaAdmin` false; admin-only API 403, while
  the admin control call gives 200).
- **Verify:**
  - datasource OK;
  - 22 panel and filter queries against publication `b97337cf…`, median 0.09 s, max
    2.28 s;
  - empty-filter and unavailable-scope checks;
  - 134 evidence files, manifest `834a9618…`.
- **Identical completed retry** (`serving publish` again, then `verify -- retry`):
  - `retry-comparison.json` gives `UNCHANGED` (publication ID, source generation,
    counts, canonical counts and scope);
  - the control-store serving sequence stays 1, with a single ACTIVE publication
    record;
  - 138 evidence files, manifest `a6d18c8a…`.
- **"Incomplete staging cannot become active": live fault-injection PASS**
  (2026-12-09, 10:15–10:24 UTC; local fixtures in `serving/tests/test_publication.py`
  also pass).

  **Method:**
  - **Candidate:** a separate publication from the B3 reference Gold, namespace
    `p4_refgold_3c94976d5be9`, generation `3a414eb9…`. It is ACCEPTED and COMPLETE, with
    no open repairs. It has its own scope and sequence, and becomes publication
    `35a3a8c0…`.
  - **Execution:** each step ran the unmodified `serving publish` CLI and its existing
    `--fault` option. Each ran in a one-off pod built from the `gdelt-serving` Job spec:
    same image `ecce9688…`, roles and NetworkPolicy, and the same runtime identity
    check.
  - **Evidence after every transition:**
    - publisher-side control records, sequence heads, activations and raw staging
      counts;
    - row digests of the active `b97337cf…`;
    - the reader view through the Grafana datasource API as the Viewer verifier.

  | Step | Candidate `35a3a8c0…` | Reader view | Active `b97337cf…` |
  |---|---|---|---|
  | S0 baseline | Absent; no sequence | Only `p4_real` scope; candidate 0 rows; raw table denied (`497`) | ACTIVE seq 1; digests windows `f585bde4…` 56,910, baselines `dd8e29a5…` 38,799, bursts `96557ac7…` 38,799 |
  | T1 `--fault STAGED:windows` | `InterruptedError`; PLANNED; windows staged (56,910), baselines and bursts not; no sequence; no activation | Unchanged: candidate 0 rows in `released_*`/`active_*`; dashboard scope list `p4_real` only; raw table denied | Unchanged (control record, sequence head, digests) |
  | T2 `--fault VALIDATED` | `InterruptedError`; fully staged and digest-checked, VALIDATED 10:20:39; no sequence; no activation | Unchanged, as T1 | Unchanged |
  | T3 retry, no fault | Contract completion: AUTHORIZED, then ACTIVE seq 1 in its own scope (10:23:35); distinct keys equal the inventory; retry inserts deduplicated | Candidate exactly 56,910 / 38,799 / 38,799; scope list `p4_real` first (dashboard default unchanged), then `p4_refgold` | Unchanged |

  **Consequence:** the dashboard scope list now offers a second entry, `p4_refgold_…`.
  The default is still `p4_real_…`, and the dashboard itself was not altered.
  Evidence is in `stage-b-canary-20261209-run5/b4-fault/` (28 files, including
  `step.py`, `reader_view.py`, the per-step JSON, the CLI's own failure and success
  records, and a `collect`).
- **Visible dashboard: owner browser check PASS** (2026-12-09, about 10:00–10:15 UTC).
  - **Method:** Firefox through `kubectl port-forward svc/grafana`, logged in as the
    Viewer verifier account, dashboard `gdelt-phase4`.
  - **Result:** the A01–A07 panels rendered against publication `b97337cf…`.
  - **A02:** once stayed on "loading". The Grafana log shows a browser-cancelled query
    (`status=499`, 09:58:57). Replaying the panel query through the same API and account
    gave 19 rows in 0.9 s with no error, and A02 rendered after a dashboard refresh.
  - **Known cosmetic limitation:** the A05 geomap's default CARTO basemap is fetched by
    the browser from the internet and shows "API key required". The coordinate points
    themselves render. A basemap change is deferred to a later deployment (owner
    decision).

**Not claimed:**
- Stage A stays OPEN (T3 deferred; A6 failed-driver blocking and stop proof).
- No task is marked ACCEPTED here; acceptance is the owner's decision.
- One-slot data has no eligible history, so ranked bursts are empty by design
  (`expect_ranked=False`).

**Evidence:**
- `.local-data/deployment/stage-b-canary-20261209-run4/` (attempt 7, 218 files);
- `.local-data/deployment/stage-b-canary-20261209-run5/` (attempt 8, 265 files including
  `b4-fault/`; `EVIDENCE-SHA256SUMS` SHA-256 `c7d1cfd8…`);
- `.local-data/deployment/stage-a-live-20261209-attempt7/` and `-attempt8/`;
- `.local-data/audits/r03-identity-audit-20261208/`.

## Stage A closeout on attempt 8 — 2026-12-09

Scope: close the remaining Stage A gaps on the existing deployment (image
`ecce9688…`, config `deb8eca7…`) without rerunning B1–B4.
- Live constraints: two e2-standard-4 nodes, no new VMs, no change to processing
  behavior.
- Earlier live evidence is reused where it already meets a criterion.
- Every service and Spark pod has the same UID, 0 restarts and the same node before
  and after all the tests below.

### A2: live resource snapshot (attempt 8)

`a2-live-summary.txt`:
- **Placement** follows the documented cordon procedure: the services and
  `spark-workers-0` are on `d6bx`; `spark-workers-1` and the Job slot are on `q4f2`.
  Workers are on distinct nodes.
- **Jobs:** all 10 use `backoffLimit 0` with `restartPolicy Never` and no TTL.
- **Volumes and exposure:** 0 hostPath volumes; ClusterIP Services only; 6
  `gdelt-retain` PVCs, all bound.
- **Containers:** every one has requests, limits and a digest-pinned image.
- **Fit:** requests are 3.00 / 3.92 vCPU on `d6bx` and 2.00 / 3.92 on `q4f2`.

### A3: cross-node shuffle and scratch, from B2's executor logs (no new run)

The executor `stderr` files of B2 application `app-20261209092255-0001` were read
from the worker work directories (`a3-shuffle/`).
- **One executor per node:** executor 1 on `spark-workers-0` and executor 0 on
  `spark-workers-1`.
- **Remote shuffle:** `ShuffleBlockFetcherIterator` reports remote blocks, which can
  only come from the other node: 296 of 678 fetches (1,455 blocks) and 273 of 610
  (1,176 blocks).
- **Scratch:** block managers created their directories under `/work/spark/…`, the
  worker scratch volume.
- **Driver address:** both executors registered with the driver by Service name,
  `spark-driver.gdelt-cloud.svc.cluster.local:7090`.

### A5 / T3: live initializer fail-closed tests (disposable namespace)

**Setup** (`stage-a-t3-20261209/`):
- Namespace `gdelt-t3`, test config `ecb4b7dc…` (deployment `gdelt-t3-01`), fresh
  material from `deployment.material` (validated).
- Rendered resources only: the namespace, all NetworkPolicies, PostgreSQL's
  ConfigMaps, StatefulSet and Services. PostgreSQL data used `emptyDir`, so no
  retained disk was created.
- Secrets came from the toolkit's `install-secrets`.

**Method:**
- Each case started from a fresh PostgreSQL and seeded its state with `psql`.
- The real `initialize` Job ran on image `ecce9688…`, followed by a pod from the
  same Job spec that prints the exception message. The messages are fixed strings
  in `deployment/initialize.py`.

| Case | Seeded state | Initializer result | Job | State after |
|---|---|---|---|---|
| C0 control | Empty | SQL check passed; stopped at the absent object service (`EndpointConnectionError`) before any claim | Failed once, `backoffLimit 0`, exit 1 | Byte-identical; no marker, schema or lock |
| F1 foreign state | `control` database | `ValueError`: "Existing SQL state is not a fresh installation" | As C0 | Byte-identical; foreign DB preserved |
| P1 partial marker | `installation` row (`gdelt-t3-01`, own config, `INITIALIZING`) | `ValueError`: "Interrupted initialization requires operator reconciliation; no automatic adoption" | As C0 | Byte-identical; marker still INITIALIZING |
| X1 foreign marker | `installation` row (other identity, READY) | `ValueError`: "Foreign installation or changed configuration" | As C0 | Byte-identical |

- **State fingerprints:** databases, roles, schemas, marker and advisory locks. In C0
  and F1 the marker field holds psql's "relation does not exist" error, which itself
  shows the marker is absent.
- **Cleanup:** the namespace was deleted after the 39 evidence files were
  checksummed; there were no PVCs or PVs.
- **Other live refusals during this work:**
  - `apply` against a namespace whose config fingerprint differs: "Namespace
    configuration differs; explicit reviewed update required" (attempt 7);
  - preflight with a cordoned node: "Two distinct Ready untainted compute nodes
    required";
  - `install-secrets` with a wrong material path: "Missing/unsafe Secret input".

### A6: controlled live driver failure (same frozen epoch, new run)

**Design:**
- The toolkit holds one frozen epoch per namespace. A second epoch needs a second
  full stack, which exceeds the 8-vCPU limit.
- A rerun of the complete epoch `3c94976d5be9` claims no canonical owner and writes
  no canonical state: its timer tick returns IDLE and there are no new offsets. This
  was shown live, below.
- The failure was therefore injected into such a run. All control tables (payload
  digests) and all epoch-volume file hashes were fingerprinted at every step.

**Steps** (`stage-a-a6-20261209/`, 98 files):

1. **Before:** owner STOPPED; operations 6 Silver + 7 Gold, all COMPLETE; 0 pending
   dirty markers; repair COMPLETE; checkpoint `e5049704…`. The completed
   `gdelt-driver` Job was retired only after its log was collected.
2. **Unplanned run.** The first injection attempt missed: the watcher polled
   `localhost`, but the Spark UIs bind to the pod IP. The driver completed normally
   (run `692c60fe`).
   - Fingerprint: no control-table row changed, the checkpoint was unchanged, and
     only its own run and evidence files were added.
   - This shows a rerun of the same contract has no duplicate effects.
3. **Injected crash.**
   - Application `app-20261209105743-0009` was RUNNING with 4 cores and one executor
     on each worker.
   - At 10:57:55.9 UTC the driver's Spark JVM (pid 71; PID 1 is the Python wrapper)
     received SIGKILL, the signal the kernel OOM killer sends.
   - The driver pod exited 1 (`ConnectionRefusedError` at the wrapper).
4. **Failed driver blocked, no automatic retry:**
   - Job Failed (`PodFailurePolicy`), `failed 1`, `active 0`, no completion time;
     still one pod after 60 s; 0 restarts.
   - A new `serving` Job is refused: "Another epoch-volume operation is unresolved".
   - A second `driver` create is refused because the failed Job still exists.
   - `recovery-assessment`: `MANUAL_FENCING_REVIEW_REQUIRED`, owner release
     `NEVER_AUTOMATIC`.
5. **Stop proof:**
   - The master shows no active applications; the application is FINISHED.
   - Both workers moved their executor from running to finished.
   - A process scan of both worker pods finds only the Worker daemon JVM and 0
     executor JVMs. An earlier scan miscounted its own command line; it was
     corrected and both outputs are kept.
6. **Unresolved-operation state:** none was created. The owner stayed STOPPED and
   every operation COMPLETE; heads and checkpoint were unchanged. The only new file is
   the driver's pre-run identity record.
7. **Recovery per the runbook.** After the stop proof and `collect`, the failed Job
   was retired and the same contract and image resumed: run `f59a82c4`, Complete,
   executors on both hosts.
   - Against the original "before" fingerprint: 0 control-table changes, checkpoint
     unchanged, only run and evidence files added.
   - Downstream prerequisites are restored.

**Findings and limits:**
- **Abrupt crash leaves no run record.** The driver's `finally` block never ran, so
  the volume's latest run record stays the earlier successful run. Between failure
  and operator review, the only thing blocking epoch Jobs is the retained failed
  Kubernetes Job. The runbook already requires stop proof before removing it. No code
  was changed in this scope; a volume-level "attempt started" marker would close the
  gap.
- **Failure while holding the owner:** covered live only by attempt 5's real B2
  failure (older image): owner left RUNNING and unresolved, stop proof recorded,
  epoch Jobs refused.
- **Node loss and fencing** were not exercised, since that would disrupt one of the
  deployment's two nodes.

### A1–A6 acceptance matrix (as proposed before reconciliation)

Superseded by the final matrix in [Stage A acceptance reconciliation](#stage-a-acceptance-reconciliation--2026-12-09); kept unchanged as history.

| Task | Criterion (roadmap §4) | Live evidence | Proposed status | Remaining gaps |
|---|---|---|---|---|
| A1 | Same image path for driver and workers; pins and bridge/JAR hashes verified; Python task imports project, boto3, pyspark; no host dependency | Kits PASS for every image ([A1 record](a1_image_qualification.md)); attempt 8: all application pods on `ecce9688…`; probe PASS on both workers; B2 executors on both nodes | ACCEPTED (proposed) | — |
| A2 | Explicit images, requests/limits, mounts, DNS, anti-affinity; no hostPath or public DB listeners; no automatic driver retries; resource sums fit | Attempt-8 snapshot above; 8333 `BLOCKED`; live A6 failure: 1 pod, no retry | ACCEPTED (proposed) | Placement needs the documented cordon step (limitation, not a gap) |
| A3 | Driver host/bind/ports, Python paths, scratch, cores/memory and shuffle resolve consistently; malformed settings reject; no contract or identity overrides | B2 executors registered by driver Service name; cross-node remote shuffle; scratch on `/work/spark`; driver validates artifact, Kafka binding and contract (B2, A6 runs); malformed-setting rejection by local unit tests | ACCEPTED (proposed) | Malformed-setting rejection is local-only (configuration validation, not cluster behavior) |
| A4 | Producer, metadata IDs, offset probes and Spark reader on one principal policy; denied credentials and certificates fail; no passwords in logs | B1 producer, topic-ID binding and end offsets (runs 1–5); B2 executors read every offset; attempt-3 TLS and role negatives (governing code and material unchanged since; enforcement re-shown by attempt-8 `health`); secret scans 0 | ACCEPTED (proposed) | — |
| A5 | Refuses wrong cluster/namespace, nonempty foreign state, missing secret/mount/runtime or insufficient resources; creates only new resources; rerun verifies without reset | T3 above (foreign state, partial and foreign markers, empty control); refusals of namespace config drift, node count and missing Secret input; READY rerun and T2 persistence (attempts 3–6) | ACCEPTED (proposed) | Missing-mount and runtime refusal shown by kits and local tests, not as a live negative |
| A6 | Captures identities, source/binding hashes, checkpoints and results; failed driver stays blocked; operator can prove stop or leave unresolved safely | Live A6 test above; attempt-5 owner-held failure; `collect` at every step; driver identity records; executor placement; B4 evidence manifests | ACCEPTED (proposed) | Abrupt-crash run-record gap (documented); node-loss fencing not exercised |

**Stage A exit** (roadmap): the exact image runs on two independent workers;
S3/JDBC/Kafka/ClickHouse semantic health and the TLS and role negatives pass;
persistent paths and locks survive ordinary pod replacement (T2, attempts 4–6,
including B1 and B2 data); identities and raw evidence are recorded.

**Recommendation:** Stage A meets its acceptance criteria and can be formally
accepted, with the limitations listed above. Stage A stays OPEN until the owner
decides.

## Stage A acceptance reconciliation — 2026-12-09

**Decision:** Stage A **ACCEPTED** by the owner on 2026-12-09. The owner agreed to
formal acceptance subject to this reconciliation. No new deployment, destructive
operation, code change or test rerun was needed. The original criteria (roadmap §4)
are unchanged.

### A2 placement: requirement and procedure are separate

- **What A2 requires:** "anti-affinity", plus resource sums that fit the selected
  nodes. Worker separation is a **scheduler-enforced** requirement. The rendered
  and live `spark-workers` StatefulSet has a *required* `podAntiAffinity` on
  `kubernetes.io/hostname` (`a2-live-objects.json`), so Kubernetes cannot co-locate
  the two workers.
- **Existing evidence already proves the separation; no test was run:**
  - **Live placement:** `spark-workers-0` on `d6bx` (pod IP 10.116.0.28, node pod
    range 10.116.0.0/24) and `spark-workers-1` on `q4f2` (10.116.1.51, range
    10.116.1.0/24). These are the same pod UIDs, with 0 restarts, as during B2.
  - **B2's executor record** (`executors-432d0885….json`): executors on hosts
    10.116.0.28 and 10.116.1.51, one in each node's range.
  - **B2's executor logs:** remote shuffle fetches between the two.
  - **The attempt-8 probe:** tasks observed on both workers.
- **The cordon procedure is an operational limitation of this two-node profile,
  not an A2 requirement.** It keeps the stateful services on one node, leaving the
  Job node headroom for driver and Job pods (500m CPU, 4 GiB). Requests fit either
  way: 3.00 and 2.00 of 3.92 vCPU. Without the step, Job pods could become
  unschedulable through fragmentation; worker separation would be unaffected. The
  limitation is preserved.

### Final A1–A6 matrix: original criterion, live evidence, local-only verification

| Task | Original criterion (§4) | Live evidence (GKE) | Local-only verification | Status | Preserved limitations |
|---|---|---|---|---|---|
| A1 | Same image path for driver and workers; all pins and bridge/JAR hashes verified; actual Python task imports project, boto3 and pyspark; no host `.venv`, `.local-data` or private-config dependency | Every application pod on digest `ecce9688…` (registry digest = qualified ID). Attempt-8 probe: 16 worker tasks on `spark-workers-0`/`-1` import boto3 1.40.61 and pyspark 4.1.3 and report artifact `a758851f…`; Python, packages, revision, Java runtime and JVM hash equal the driver's. Every Job re-checks the installed runtime (incl. files and build-manifest digest) before running | Image kits: storage, Spark, initializer, incl. offline connector cache and bridge JAR ([A1 record](a1_image_qualification.md)); packaging tests | **ACCEPTED** | — |
| A2 | Explicit images, requests/limits, mounts, DNS and anti-affinity; no hostPath or public DB listeners; no automatic driver retries; resource sums fit selected nodes | Attempt-8 snapshot: digest-pinned images, requests and limits on every container, required worker anti-affinity with workers on distinct nodes, 0 hostPath, ClusterIP only, 6 Retain PVCs bound, `seaweedfs_plaintext_8333: BLOCKED`. All 10 Jobs `backoffLimit 0` / `Never`; the live A6 failure produced one pod and no retry. Requests 3.00 and 2.00 of 3.92 vCPU | Rendering tests; kubeconform | **ACCEPTED** | Cordon step for Job-node headroom (operational, above) |
| A3 | Default behavior unchanged; driver host/bind/ports, Python paths, scratch, cores/memory and shuffle settings resolve consistently; malformed settings reject; no contract or identity-check overrides | B2: executors registered with `spark-driver.gdelt-cloud.svc…:7090`; one executor per node with cross-node remote shuffle; block managers on `/work/spark`. Driver Jobs (B2 and A6) validate artifact, Kafka binding and contract before running | Default-unchanged and malformed-setting rejection (`test_deployment_foundation`: defaults and protected keys, plaintext rejected, missing keystore rejected; Spark option tests); full suite 329 OK | **ACCEPTED** | Malformed-setting rejection is local-only (configuration validation) |
| A4 | Producer, metadata IDs, offset probes and Spark reader connect with the same principal policy; denied credentials and certificates fail; passwords absent from logs, manifests and command previews | B1 runs 1–5: producer publishes; topic IDs bound in the contract; end offsets captured; EXCLUSIVE checks. B2: executors read every offset over mTLS. Attempt 3: TLS and role negatives (`BAD_CERTIFICATE`, wrong CA and name, `AccessDenied`, `TOPIC_AUTHORIZATION_FAILED`, `497`, `42501`); governing code and material unchanged since, enforcement re-shown by attempt-8 `health`. Secret scans of every evidence set: 0 | Command-preview and report redaction tests; Spark kit `wrong_secret_refused` | **ACCEPTED** | — |
| A5 | Refuses wrong cluster/namespace, nonempty foreign state, missing secret/mount/runtime or insufficient resources; creates only explicitly new resources; rerun verifies state without resetting credentials or data | T3: foreign SQL state, partial INITIALIZING marker and foreign marker refused; state byte-identical; the empty control claims nothing before checks. Live refusals: namespace config drift, too few Ready nodes, missing Secret input. Positive `preflight --cluster` at every bring-up; READY rerun read-only and T2 persistence (attempts 3–6) | Wrong provider version and build drift, preflight resource accounting and overlap, Secret rotation refusal (`test_deployment_guards`); material and Secret-input safety (`test_deployment_material`); runtime fingerprint mismatch (packaging tests) | **ACCEPTED** | Wrong-cluster, missing-mount and insufficient-resource refusals are local-only negatives |
| A6 | Captures application, worker, pod and node identities, source/binding hashes, checkpoints and result evidence; failed driver remains blocked; operator can prove stop or leave unresolved safely | Live A6: controlled JVM crash. Job Failed with no retry; epoch Jobs refused; `recovery-assessment` manual and never automatic; stop proof from master, workers and processes; no canonical change; duplicate-free recovery. Attempt 5: real failure with the owner left RUNNING and unresolved. `collect` throughout; driver identity records; executor placement; checkpoint and contract digests; B4 evidence manifests | `collect`, evidence-manifest and recovery-assessment unit tests | **ACCEPTED** | No volume record of an abruptly crashed attempt; node-loss fencing not exercised. Both are deferred to Stage C (C5) as **H1** and **H2**; they are not completed capabilities |

**Stage A exit** (roadmap): the exact image runs on two independent workers (A1, A2);
S3/JDBC/Kafka/ClickHouse semantic health and the TLS and role negatives pass (A4, A5);
persistent paths and locks survive ordinary pod replacement (T2, attempts 4–6,
including B1 and B2 data); identities and raw evidence are recorded (A6). **Met.**

**Deferred to Stage C (C5), recorded in roadmap §4 Stage C:**
- **H1:** a durable attempt-start marker so the volume-level check fails closed after
  an abrupt driver crash;
- **H2:** a live node-loss fencing qualification.

Neither is a completed capability.

