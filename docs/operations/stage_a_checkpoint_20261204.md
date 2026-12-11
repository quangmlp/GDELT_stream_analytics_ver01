# Stage A continuation checkpoint — 2026-12-04

**Latest execution 2026-12-05:** the owner explicitly authorized assistant Docker
execution. The corrected **v7 native test PASSED**, with acknowledged publication,
actual topic IDs/offset preflight, exact Spark payload, checkpoint retry and all four
negative security cases. Evidence:
`.local-data/deployment/stage-a-native-20261205-v7/results/result.json`.
New Stage A overlay image ID:
`sha256:8d500cc61ce93cac0ad6a32b8fe24c5208bd5eaedf6b0577f13a4ad2b57acad4`.
A1 remains `sha256:b81f6334839c1c6adee7a69217d1174483548acf57c2bfbf40e42a1d959bc3e8`.
All v4-v7 test containers/networks were confirmed removed; images and logs retained.
Do not rerun v2-v6: failures remain evidence. Local build now uses the cached dated
tag guarded by exact image-ID and layer-ancestry checks, not an unpublished remote
FROM digest. Broker-visible ACL readiness and async AdminClient lifetime were fixed;
44 deployment tests pass. See the final execution section of the evidence report
for precise failure history, commands, scope and next gates. The earlier Docker
permission blocker no longer applies to the authorized isolated test. **Remaining:**
actual Kubernetes/two-node Spark RPC, SQL/S3/ClickHouse/Grafana initialization,
persistence/recovery/restore qualification; no registry/cloud/Phase 6 execution.

**Continuation 2026-12-05:** the local gaps below have been addressed: ingestion
argument binding, full contract admission, Secret reuse/rotation guards, preflight
rerun accounting and staging-resource schema validation. Current execution:
**52 tests passed**, including 40 deployment tests; **71 resources schema-valid**.
See the dated continuation in [foundation evidence](../verification/stage_a_foundation.md).
The owner explicitly directed that A1 remain unchanged and already qualified;
registry/provider selection and publication are deferred. A new registry-free
`deployment.stage_image snapshot` command freezes only Stage A source and records
the existing local A1 identities. Native container/cluster tests are still pending.
Do not treat the original registry-first instructions below as a new prerequisite
for continuing local Stage A work. The next native step requires owner-approved read-only
inspection of available images, followed by isolated Stage A connectivity tests;
the earlier Docker approval-review rejection still needs explicit owner handling.

**Latest native preparation:** the owner supplied exact local A1/Kafka RepoDigests.
The current owner-run kit is `.local-data/deployment/stage-a-native-20261205-v2/`;
run `bash .../run-native.sh` only after >=3 GiB MemAvailable (observed ~2 GiB).
It builds a NEW source overlay, not A1, and uses only an isolated disposable broker.
Do not run the earlier non-v2 kit, which predates the memory guard. Native tests
have NOT run. The latest deployment suite has 41 passes. Preparation exposed and
fixed a real initializer API error (`ResourceType.CLUSTER` missing in the installed
client); the wire-value regression passes, broker acceptance is still pending.
See the final dated section of the evidence report for exact commands and scope.

**Resume here next session.** Owner requested this checkpoint after implementation,
before completing native/container/cluster qualification. Do not start Stage B,
Stage C orchestration, cloud provisioning or Phase 6 automatically.

## Current objective and authorization

Complete Stage A A2–A6 of
[minimum_cloud_implementation.md](../planning/minimum_cloud_implementation.md),
building on qualified A1. The owner approved application integration, Kubernetes
resources, operational tooling and focused tests. Security is supporting scope:
existing Kubernetes Secrets, private endpoints, ordinary TLS, authenticated Kafka
and basic role separation. No Vault, mesh, enterprise IAM/SSO or custom framework.

Preserve exact runtime pins, immutable Bronze, M05 definitions, frozen M06 source/
checkpoint/clock identities, canonical ownership and unfinished-operation guards,
and M07's separate acceptance/export/authorization/activation/visibility steps.
M06's 30-minute claim has no renewal; expiry never proves an old driver stopped.
No automatic canonical driver retry, owner release or dynamic source admission.

Do not provision/pay/deploy without approval; no Phase 6, unrelated refactors,
commits/pushes or edits to existing datasets/checkpoints/serving releases.
The owner can manually run commands that are rejected. A read-only Docker image
inspection was rejected by automatic approval review citing the earlier Docker
restriction. Ask for the exact required action or explicit revised permission;
do not bypass that rejection. The owner explicitly offered manual help.

## Repository state and what has been done

Workspace:
`/home/canh/code/Big_data_store_processing/GDELT_stream_analytics`.
HEAD: `d6d092d9dfc6e017af96612df25764d231c39f86`; working tree has uncommitted A1
and new A2–A6 changes. **No commit/push**. Inspect `git status --short` first;
do not discard untracked `deployment/` or earlier A1 documentation/tests.

Read these first, in order:

1. This checkpoint and [foundation evidence](../verification/stage_a_foundation.md).
2. [Foundation operational guide](deployment_foundation.md).
3. Stage A in [minimum cloud roadmap](../planning/minimum_cloud_implementation.md).
4. [A1 packaging](deployment_packaging.md), [qualification](../verification/a1_image_qualification.md),
   `deployment/images/a1-qualified-inputs.json`.
5. `AGENTS.md`, `lessons.md`, accepted ADR-001/002 and proposed ADR-003/design as
   needed. Keep the current task implementation-focused.

### New A2–A6 files and responsibilities

| File | Purpose / important boundary |
|---|---|
| `deployment/settings.py` | Exact public config keys, service versions, immutable image requirements, Secret file contract, resource quantities and placeholder example |
| `deployment/kubernetes.py` | Standard JSON renderer: namespace/SA/Role, retained separate PVC resources, private Services, PostgreSQL/SeaweedFS/Kafka/ClickHouse/Grafana, Spark master/two workers, seven controlled Jobs and NetworkPolicies |
| `deployment/kubernetes/config.example.json` | Public provider-fillable example; REQUIRED values deliberately block execution |
| `deployment/__main__.py` | Single control-machine CLI; plan-first, explicit context, namespace/config ownership, preflight, render, apply, immutable Secret install, initialization/health/workload Jobs, staging, status/log/evidence |
| `deployment/node.py` | Container runtime entry points; pinned image check, mounted secret configuration, daemon/driver start, existing ingestion/storage/serving CLI wrappers, worker probe, contract staging |
| `deployment/initialize.py` | Fresh-only initialization under SQL advisory lock and installation marker; reuse SQL/schema contracts; Kafka ACL/bootstrap; READY rerun reads only; interrupted install blocks |
| `deployment/contract.py` | Shape and target-binding checks for an already-created M06 contract; does not plan epochs or invent sources |
| `deployment/certificates.py` | OpenSSL checks on owner/provider TLS files; does not issue production certificates |
| `deployment/stage_image.py` | Source-only derivative context/reseal recipe on exact qualified A1; verifies protected pin/bridge files and installed runtime hashes |
| `ingestion/publisher/security.py` | TLS/mTLS and SASL_SSL configuration shared by native Python clients and Spark; secrets stay outside persisted KafkaSettings |
| `storage/spark_config.py` | Narrow external Spark resource/network/auth allowlist; protects catalogs, timezone and analytical settings |
| `tests/test_deployment_foundation.py` | Config/manifest/security/source-overlay tests and real OpenSSL temporary-certificate checks |
| `tests/test_deployment_guards.py` | Synthetic API/SQL guard tests, no native qualification claim |
| `docs/operations/deployment_foundation.md` | Target prerequisites, images/config/secrets, exact operational commands, failure/ownership handling and remaining deployment gates |
| `docs/verification/stage_a_foundation.md` | Exact executed tests, schema result, evidence identity, skips and limitations |

### Modified existing application files

- `ingestion/publisher/kafka.py`: shared client configuration, preserved KafkaSettings
  serialized fields and reliability options.
- `storage/publication.py`: same authenticated configuration for topic identities
  and retained-offset checks.
- `processing/streaming/runtime.py`: same authenticated metadata/offset client;
  topic-ID/epoch and ownership semantics unchanged.
- `processing/streaming/job.py`: security options passed to actual Spark reader.
- `storage/spark.py`: external allowlisted deployment settings applied after local
  defaults, plus JAAS/key redaction. Existing defaults/pins remain unchanged.
- `storage/prepare.py`: existing object policies extracted as reusable `SCOPES`;
  policy values unchanged.
- `processing/{demo,experiments,spike,verify_control,verify_silver}.py` and
  `serving/real.py`: their native Kafka clients also use the common security input.
- `deployment/package.py`: source export also includes public A1 qualification JSON,
  needed by derivative resealing. This was an uncommitted A1 file before this task.
- Existing packaging guide/roadmap now link approved foundation work and retain
  historical A1 evidence. `lessons.md` records credential serialization, exact
  publisher topic naming and whole-image source identity lessons.

### A1 files that predate A2–A6 — preserve

`deployment/{__init__,package,runtime}.py`, `deployment/images/` A1 recipes and
qualified-input JSON, `tests/test_deployment_packaging.py`, packaging guide and
A1 qualification report. Their being untracked does not make them disposable.

## Architecture actually implemented

Provider-independent **self-hosted first profile**: Spark Standalone master +
two workers on two distinct compute nodes; separate controlled client-mode Python
Job on service nodes; one private instance each of PostgreSQL, SeaweedFS, Kafka,
ClickHouse and Grafana. No public DBs, hostPath or replacement query engine.
Managed-service endpoint integration is not implemented by this first profile.

- Explicit context/namespace/config hash, registry digests, labels/selectors,
  storage class, resource envelopes, region and Kafka cluster/topic configuration.
- Namespace default-deny network policy, explicit DNS/dependency ports and bounded
  public HTTP(S) acquisition/plugin access; requires actual enforcing IPv4 CNI.
- Kafka mTLS with CN principals and ACLs; Spark shared-secret AES RPC. Source IDs
  remain independent of credentials. TLS certificate SANs and CA trust must be real.
- Six separate RWO PVCs (default aggregate 235 GiB); POSIX epoch paths preserved.
- Jobs use `backoffLimit:0`, `restartPolicy:Never`, `podReplacementPolicy:Failed`,
  explicit failure policy, fixed names, no TTL; `create`, not apply/restart.
- Existing Job blocks another same-name execution; unresolved other epoch-volume
  Jobs block launch. SQL/native runtime guards remain the final canonical fence.
- An initializer READY rerun verifies, never resets. A partial INITIALIZING marker
  blocks until operator reconciliation; no blind password reset/adoption.
- App startup verifies packaged fingerprint before configuring runtime secrets.
- Driver drains a frozen availableNow input; success is **not** source-completion,
  accepted-Gold or independent-reference certification. Serving runs only after
  completed driver and still performs existing M07 publication gates.

Estimated starting nodes: service 8 vCPU/32 GiB + two compute nodes 4 vCPU/16 GiB
(each), plus control plane. Requests while driver runs: 11 CPU/27 GiB overall.
These are estimates, not capacity/throughput guarantees. No provider selected,
cluster provisioned or deployment qualified.

## A1 image and source identity

Original shared local driver/worker image/index:
`sha256:b81f6334839c1c6adee7a69217d1174483548acf57c2bfbf40e42a1d959bc3e8`.
Aliases: `gdelt-driver:a1-qualification-20261204`,
`gdelt-worker:a1-qualification-20261204`.
Qualified build manifest SHA:
`f60e3160fd0b0cc70c08d24f72171f08a0f9a3a37c9d903e94e90dddb7c8dc50`.
Bridge SHA:
`ccf38a253097d8e191d7ecbc55f9ee86a44f3d70ab1ebe09827c8d8ef1726314`.

Python 3.14.4; Java exact `17.0.21.0.3+1-1-26.04.1-Ubuntu`; Spark 4.1.3;
Scala 2.13.17; Iceberg 1.12.0; JDBC 42.7.8; confluent-kafka 2.16.1.
Do not substitute a Java build or alter pins. A1 qualification predates new source.

Current processing artifact (recompute if code changes):
`8ed97716ff36188a8f74e946a8b4bf8f2f50399bc792ef16f347eddd66314575`.
It is **not a Stage A image digest**. Deployment/serving code also needs full image
source inventory. No derived image has been built. The derivative tool requires
a real immutable registry parent; do not invent a digest or pretend a local image
ID is already a registry artifact. See runbook commands.

## Completed verification and retained evidence

`.local-data/deployment/stage-a-foundation/` contains public offline fixtures,
69-resource bundle, schema result, test logs, CLI plans, local environment and
SHA-256 inventory. See the evidence report for exact commands and per-suite counts.
Latest completed suites: **85 pass, 5 skip, 0 failures** (90 discovered).
Five skips are four actual Kafka integration tests and one native Spark worker
case; they are not passes. New foundation/packaging/guard suite: **33 pass**.

Other checks: compileall, `git diff --check`, CLI help/plan/render/local preflight.
Strict kubeconform v0.7.0 validation against Kubernetes 1.34.1: **69 valid, zero
invalid/errors/skipped**. Official release checksum verified before execution.
Tool binary: `/tmp/gdelt-kubeconform-0.7.0/kubeconform`; may not persist next session.
The tool fetched public schemas, not a cluster. The separately composed contract
staging Job/ConfigMap still needs its own strict schema check.

Actual OpenSSL checks used temporary test-only certificates, removed afterward.
No actual Kafka mTLS handshake, distributed Spark job, SQL initializer/native
service deployment, cloud persistence or restore was run. Do not substitute mocked
guard tests for those results. Two earlier network-disabled SeaweedFS `server -h`
probes inspected supported TLS flags only. A subsequent Docker image inspection
was rejected; pinned upstream ClickHouse source was read instead.

**Last small change after the 33-test run:** CLI now requires the ingestion
subcommand first, preventing global-option placement from skipping deployment
Kafka destination injection. Compilation/diff checks are repeated before handoff;
add a focused test and rerun the deployment suite next session.

## Next actions, in order

1. **Read/review before additional changes.** Inspect git status/diff and all new
   deployment files, not only tracked diffs. Review startup/initialization paths
   that have not executed against actual services. Focus on pinned Kafka KRaft
   PEM/ACL startup, Spark properties/daemon/client networking, Java public truststore,
   nonroot/fsGroup mounts, ClickHouse entrypoint and Grafana TLS/plugin substitution.
   Do not assume schema validity proves runnable images.
2. **Close small local test gaps.** Add the ingestion-option regression noted
   above; test idempotent preflight with already-owned resources (avoid double
   counting while rejecting overlaps), successful full contract shape/changed
   binding rejection, and Secret no-op/differing-value rejection. Review guard
   behavior before extending coverage. Native tests remain separately required.
   Rerun focused commands from the evidence report and validate the final staging
   Job/ConfigMap schemas. Preserve prior logs under a new evidence subdirectory.
3. **Build source-only derivative, with owner cooperation.** Choose a registry,
   publish/resolve verified A1 parent, run `deployment.stage_image prepare` into
   a new context, build one child using its Dockerfile, verify runtime/imports/JAR
   and source fingerprints, then record registry/platform/config digest. Do not
   rebuild the large A1 dependency image unnecessarily. Ask owner to run rejected
   commands with the exact effects, or obtain explicit approval. No credentials
   in previews, files under Git or logs.
4. **Run focused native A4 connectivity qualification.** Prepare only isolated
   test resources. Test acknowledged production-format publication, actual topic-ID
   metadata/offset probes and Spark reads with real mTLS; negative CA/untrusted cert/
   unauthorized principal cases. No native TLS-specific harness has been added
   yet; existing `test_kafka.py` was skipped and its default local-broker setup
   alone does not qualify the new secured profile. Keep each result honest.
   Do not start/alter the owner's entire existing stack or datasets for this.
5. **Owner decisions before any cloud command:** provider/account/region and cost
   approval; cluster exact patch, network policy CNI/DNS, Retain CSI storage and
   node pools; registry and verified service digests; provider-issued certs and
   private Secret directory; trusted operator context/RBAC. `kubectl` is absent
   locally. No default live target or credentials are available.
6. **Actual cluster gates only after authorization:** execute the runbook's
   preflight/apply/Secret/initialization/health sequence; require both-worker probe
   with pod→node evidence, native role/transport checks, ordinary stateful pod
   replacement persistence, POSIX lock durability and controlled driver stop/resume.
   Verify Gold/M07/ClickHouse/Grafana boundaries with a bounded source selection,
   independent reference and complete source/claim state. This is a first-deployment
   qualification gate, not blanket authorization for Stage B or experiments.
7. Update evidence/status after execution. Keep A1/local E2E historical evidence;
   do not promote reassessment/Phase 6 status based on foundation unit tests.

## Remaining limitations and owner actions

- The supplied configuration is intentionally nondeployable until owner values,
  verified registry digests and real Secrets/certificates are provided.
- New image build, installed-image service startup, native TLS/ACL and distributed
  execution remain **NOT VERIFIED**, not confirmed defects.
- Initializer partial failure is safe/fail-closed but requires manual reconciliation;
  no automatic bootstrap recovery or password rotation exists.
- No claim renewal, automatic epoch planner, automatic historical completeness
  carry-forward, checkpoint migration or successor cutover exists (Stage C/review).
- Client-mode Pod networking/Java trust/mount behavior must pass on selected CNI/CSI.
- Grafana installs exact plugin 4.10.0 at start; requires public HTTPS availability.
- First profile is single Kafka/PG/Seaweed/CH/Grafana; no HA/infra-loss qualification.
  Seaweed's initial volume configuration has 32 volumes with 1024 MB target size;
  PVC size is not proof that all its space is usable for a large replay.
- Ordinary restart and backup/restore are documented gates, not executed evidence.
  Restore uses an owner-approved coordinated quiescent state set; RTO/RPO unmeasured.
- Native qualification must not overwrite old Bronze, bindings, accepted heads,
  checkpoints or serving state. Each test needs identifiable isolated resources.

No service was started for long-running Stage A execution, and no service shutdown
is needed because of this checkpoint. Existing owner-managed services were left
alone; their current running state was not re-inspected after the Docker rejection.
Temporary command sessions were test/schema/help commands, not new daemons.
