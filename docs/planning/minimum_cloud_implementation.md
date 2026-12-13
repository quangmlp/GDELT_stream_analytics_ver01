# Minimum deployable cloud implementation roadmap

Status: **Proposed implementation sequence; awaiting approval**, 2026-12-04.
This assessment changes documentation only. No image build, infrastructure command,
service mutation, application test, deployment or experiment ran during assessment.

**A1 follow-up:** the owner subsequently approved A1 packaging. Its implementation
and repository checks are recorded in the [A1 packaging guide](../operations/deployment_packaging.md).
The subsequently authorized [local image qualification](../verification/a1_image_qualification.md)
concludes **QUALIFIED WITH LIMITATIONS**: exact runtime, bridge/JAR fingerprints,
offline Python tasks and fresh-container host isolation pass; the offline local
launcher needs explicit loopback configuration. The owner subsequently approved
A2–A6 implementation; deployment execution and Stages B–E remain separate gates.
The [foundation toolkit](../operations/deployment_foundation.md) is implemented
with [local verification](../verification/stage_a_foundation.md); actual cluster
qualification is outstanding. The assessment and recommendations below remain the planning
record, rather than evidence that later stages have been executed.

## 1. Decision and first milestone

**Build the deployment foundation, then prove one bounded epoch on two independent
compute nodes before building production orchestration.** Reuse existing ingestion,
canonicalization, M05/M06 and M07/M08 paths. The first deployment can use manually
triggered acquisition and publication; it does not need an acquisition daemon,
automatic successor epochs, HA or a general workflow framework.

Use [D01](../architecture/deployment_design.md) and proposed
[ADR-003](../architecture/adr/ADR-003-frozen-epoch-kubernetes-deployment.md) as design
references, not proof of implementation or approval. Preserve accepted
[ADR-001](../architecture/adr/ADR-001-spark-hybrid-baseline.md) and
[ADR-002](../architecture/adr/ADR-002-prototype-bronze-append-only.md).
This roadmap refines the execution order of the
[D01–D04 program](deployment_readiness_program.md); it does not replace its design.
In particular, a **first successful deployment** precedes qualification for
**repeated operational use**. Not every D01 recovery/observability gate blocks
the first controlled run.

**Recommend approving A1 first:** package the exact application/runtime and prove
portable driver/worker identities. A1 excludes service deployment, Kafka security
changes, epoch orchestration and provisioning. Its concrete scope and acceptance
are specified below; another architecture study is not a prerequisite.

## 2. Current implementation and evidence

Assessment inspected the root instructions, [problem](../../problem.md), ADRs,
D01/program, module guides, implementation and tests, plus the
[module reassessment](../verification/module_reassessment.md),
[execution evidence](../verification/module_reassessment_evidence.md),
[local E2E report](../verification/local_e2e_verification.md) and
[Phase 6 specifications](../modules/phase6.md). The pre-existing working tree
includes application, verification and design changes; preserve those changes.
No module status is upgraded by this roadmap.

| Component / actual interface | Reusable and locally evidenced | Configuration / packaging work | Application or tooling gap | Cloud evidence still required |
|---|---|---|---|---|
| M01 [acquisition CLI](../../ingestion/cli.py) | Bounded historical acquisition, validation, saved reports, retry and resume | Writable landing/manifests/log paths, HTTP egress, pinned dependencies | None for manual bounded acquisition; durable polling supervision later | Actual acquisition/resume and registration on target |
| M02 parsing / M03 Kafka [publisher](../../ingestion/publisher/kafka.py) | Identity-preserving envelopes, acknowledgements, retries; actual topic IDs available | Broker DNS, pre-created topics, partitions and retention | Security options are not wired through all producer/admin clients | TLS/ACLs, advertised addresses, metadata identity and retry |
| M04 [Bronze](../../storage/bronze/remote.py), [CLI](../../storage/cli.py) | Verified remote registration, freeze, coverage ledger and publication receipts | S3 endpoint/credentials, PostgreSQL roles, buckets and paths | Fresh initialization wrapper and guarded topic setup; no Bronze redesign | GET/checksum, repeat registration, catalog/S3 persistence |
| M04 [Silver](../../storage/silver.py) | Frozen snapshot vectors, occurrence conflict rejection, canonical owner and native MERGE evidence | Remote Spark master, JDBC catalog, identical worker imports and bridge | No established need to change canonical logic for first epoch | Remote executor reads/writes, exact reference comparison |
| M05 [Gold](../../storage/gold.py) | All three widths, coverage/quality, historical support, accepted generations and repairs | Explicit endpoints/as-of and bounded input | No analytical change for first epoch | Accepted remote generation versus frozen Bronze reference |
| M06 [runtime](../../processing/streaming/runtime.py), [factory](../../processing/streaming/job.py) | Frozen run, checkpoint binding, preflight, serialized timer and controlled recovery | Driver reachability, POSIX PVC, resource configuration | Deployment-safe configurable factory/security; production planner and cross-node recovery wrapper later | Distributed Python tasks, checkpoint continuity, claim validity and safe failure behavior |
| M07 [CLI](../../serving/__main__.py), [publisher](../../serving/publisher.py) | Pinned accepted reads, verified export, persisted authorization, resume and activation | HTTPS/CA, role secrets, stable target/database, evidence path | No publication redesign; reuse existing initialization with identity checks | Fresh-process export/resume, activation and actual reader results |
| M08 [dashboard](../../serving/dashboard/build.py), [verification](../../serving/dashboard/verify.py) | Read-only pinned-publication panels; earlier real API/browser evidence | Provision existing dashboard/plugin and datasource; keep `gdelt_serving` initially | No query rewrite required for a dedicated fresh instance; other database names need narrow parameterization later | Fresh deployed datasource, panel values and visible dashboard |
| M09 / M10 | Partial runtime evidence and local Compose profiles | Turn service definitions into private, persistent cluster resources | Images, deployment entry point and cloud gate harness missing; continuous collection incomplete | Actual host placement, persistence, resource and recovery qualification |

The local E2E gate is **PASS WITH QUALIFICATIONS**, on one host using `local[1]`.
It compared canonical/analytical/serving results and exercised controlled faults,
corrections and empty baseline/burst activation. It did not qualify fresh HTTP,
Grafana, remote workers, successive operational epochs or infrastructure restore.
Most of its 1,542 primary archives were valid empty fixtures; archive count is not
a representative historical load or cloud capacity estimate.

### Concrete deployment obstacles, not hypothetical redesigns

- [Runtime pins](../../storage/runtime-versions.json) require Python 3.14.4,
  Ubuntu OpenJDK `17.0.21.0.3+1-1-26.04.1-Ubuntu`, Spark 4.1.3, Scala 2.13.17,
  Iceberg 1.12.0 and JDBC 42.7.8. The restored host environment is not a portable
  image. Preserve localized JDK configuration links and effective file hashes.
- [Artifact calculation](../../storage/manifests.py) hashes source bytes and calls
  `git rev-parse HEAD`. Copying source without self-contained Git metadata fails.
  [Bridge build](../../storage/build.py) requires verified local JARs; Spark still
  requests Maven coordinates. Capture/preload the complete dependency closure.
- Existing Compose profiles use host loopback bindings, local mounts and plaintext
  development listeners. They are reusable service definitions, not deployable
  cluster resources. Do not copy development passwords or the local Kafka cluster
  ID into a new cloud deployment.
- [Spark settings](../../storage/config.py) already expose master/endpoints;
  [session construction](../../storage/spark.py) and the M06 factory override local
  shuffle/memory settings. Remote driver addressing is largely deployment
  configuration; overwritten resource settings need a narrow configuration change.
- [Kafka destination/preflight](../../storage/publication.py) instantiate additional
  AdminClients with bootstrap only. Configuring TLS on the producer alone fails
  the native publication/restart path. Spark Kafka options also need propagation.
- [Fixture recovery](../../processing/streaming/runtime.py) uses a local PID check
  and permits only `p3_` namespaces. It is not a cloud stopped-owner proof.
  Never generalize it by deleting its guards.
- The [real-data harness](../../serving/real.py) already prepares and runs six
  registered HTTP archives for one slot through M06/M07/Grafana. It needs the same
  secure-client wiring, explicit resource/time budgets and supplementary independent
  reference checks; a new pipeline implementation is unnecessary.

## 3. Minimum target and safe operating envelope

Recommend the D01 candidate: **Spark Standalone on Kubernetes, Python client-mode
driver inside the cluster**, one application at a time, two workers on distinct
compute hosts. Standalone Python cluster deploy mode is unsupported; client mode
is supported. Native Spark Kubernetes is also Python-compatible, but does not
remove the application's state/recovery requirements. Use one launcher initially.
[Spark Standalone](https://spark.apache.org/docs/4.1.3/spark-standalone.html),
[native Spark Kubernetes](https://spark.apache.org/docs/4.1.3/running-on-kubernetes.html).

Choose self-hosted pinned Kafka/KRaft, PostgreSQL, SeaweedFS, ClickHouse and Grafana
for the first profile; none requires a managed service to prove this milestone.
A managed Kubernetes control plane is preferable if affordable. Managed PostgreSQL
is optional if version, roles, TLS and backup interfaces qualify. Avoid a managed
Kafka/S3/Spark migration during the first deployment. No provider is selected.

Use one service host and two compute hosts as a starting topology. D01 estimates
are 8–16 vCPU / 32–64 GiB for the service pool and 4–8 vCPU / 16–32 GiB per compute
host, including a separately accounted driver reservation. These are estimates,
not minimum guarantees; total pod requests, overhead and disk budgets must fit
before deployment. Single Kafka/SeaweedFS/PostgreSQL/ClickHouse instances are
acceptable for bounded correctness, with explicit downtime risk. This demonstrates
distributed **compute**, not distributed-storage redundancy or HA.

Persist PostgreSQL, Kafka logs/controller state, SeaweedFS data/filer state and
ClickHouse on retained volumes. Use one RWO POSIX PVC for epoch contract,
checkpoints and evidence, mounted by one driver/helper at a time; a separate
landing PVC can be the same controlled Job's working volume for this first run.
Executors need S3 data access and disposable local spill, not a shared checkpoint
mount. Grafana uses versioned provisioning; persist its state if retaining UI
configuration/users. No RWX filesystem is required initially. RWO alone does not
prove locking or ownership; verify selected CSI filesystem/rename semantics.
[Kubernetes persistent volumes](https://kubernetes.io/docs/concepts/storage/persistent-volumes/).

Private DNS, routable driver RPC/block-manager endpoints, broker advertised DNS,
TLS/CA distribution and service accounts are first-deployment requirements under
the proposed D01 security profile. A driver Service must select exactly its pod;
bind to pod IP, advertise reachable in-cluster DNS, never `127.0.0.1`. Do not expose
Spark, Kafka, databases or S3 publicly. Keep Grafana private or behind authenticated
HTTPS. Do not silently substitute plaintext cloud transport for missing wiring.

First-run limits: one closed source selection, fresh control/catalog/data state,
fresh topic IDs and checkpoint, finite endpoints/clock, no concurrent acquisition
promotion or competing canonical work, no source-resolution changes and no
automatic restart/takeover. Failures retain evidence and block dependent stages.

## 4. Stages, changes and acceptance

Each task has one primary classification below. **Required for first deployment**
means required to claim the bounded cloud E2E milestone, not a claim that it has
already been implemented. Suggested new paths are proposals, not existing commands.
Reuse existing Python CLIs; add one small `deployment/` toolkit with a single
entry point, rather than separate overlapping frameworks.

### Stage A — Deployment foundation

| Task | Classification | Concrete change / likely files | Acceptance |
|---|---|---|---|
| A1 Pinned runtime package | Required for first deployment | New `deployment/images/` recipes, explicit build context and dependency manifest; reuse requirements, runtime pins, `storage/build.py`, `processing/evidence.py`; add focused image/runtime checks | Same image path for driver/workers; all pins and bridge/JAR hashes verified; actual Python task imports project, boto3 and pyspark; no host `.venv`, `.local-data` or private config dependency |
| A2 Minimal cluster resources | Required for first deployment | New `deployment/kubernetes/` resources for namespace, service accounts, retained PVCs, private Services, stateful services, master, two workers, driver Job and existing Grafana provisioning | Resources have explicit images, requests/limits, mounts, DNS and anti-affinity; no hostPath or public DB listeners; no automatic driver retries; resource sums fit selected nodes |
| A3 Deployment configuration | Required for first deployment | Narrow changes in `storage/config.py`, `storage/spark.py`, `processing/streaming/job.py` only where current explicit defaults prevent external settings; existing environment mappings reused | Default behavior unchanged; driver host/bind/ports, Python paths, scratch, cores/memory and shuffle settings resolve consistently; malformed settings reject; no contract or identity-check overrides |
| A4 Private authenticated connectivity | Required for first deployment | Extend existing Kafka settings with validated security input reused by producer/AdminClient call sites in `storage/publication.py`, M06 runtime and selected preparation harness; Spark Kafka options in `job.py`; TLS/service/secret templates | Producer, metadata IDs, offset probes and Spark reader all connect with same principal policy; denied credentials/certificates fail; passwords absent from logs, manifests and command previews |
| A5 Guarded initialize/preflight/health | Required for first deployment | One `deployment/` entry point wrapping existing SQL/CLIs and read-only probes; reuse `storage/sql/`, `storage/prepare.py`, serving schema initializer | Refuses wrong cluster/namespace, nonempty foreign state, missing secret/mount/runtime or insufficient resources; creates only explicitly new resources; rerun verifies state without resetting credentials/data |
| A6 Basic failure/evidence procedure | Required for first deployment | Short deployment runbook and immutable execution manifest/log export in toolkit | Captures application/worker/pod/node identities, source/binding hashes, checkpoints and result evidence; failed driver remains blocked; operator can prove stop or leave unresolved safely |

**A1 implementation boundary:** package one consistent Linux/amd64 application
environment at fixed paths. Include a sanitized, self-contained Git snapshot for
the real source revision, without remotes/credentials or host-linked worktree
metadata, and overlay the reviewed source bytes. Verify existing `artifact()`
inside the image against the build manifest; do not replace it with a supplied
unchecked hash. Include serving/dashboard source in the image inventory too.
No provenance-contract change is needed for this first packaging approach.

Pre-resolve pinned connector dependencies, including Kafka and transitive JARs,
and compile the existing commit bridge. Verify the frozen cache supports session
startup with runtime Maven network access disabled. If cache packaging is
insufficient, propose a narrow verified JAR-loading adjustment rather than silently
enabling unrecorded dependency downloads. Package the restored exact JDK from
trusted, checksum-recorded inputs; do not relax the pin or guard.

**A1 checks:** local import/configuration and package-inventory tests first; then
owner-executed image build/start checks. After A2, run one application with tasks
observed on **both** workers and record interpreter/library/JVM identities. The
existing `tests/test_worker_runtime_native.py` proves a launcher on one task; its
host-local wrapper and single-partition probe do not prove both remote workers.
Add a dedicated multi-worker probe with executor/node evidence, not a fabricated
two-worker pass from two replicas merely existing.

A2–A6 depend on A1; secure Kafka wiring can be implemented in parallel with
resource preparation after approval. Initialization must distinguish the
fresh-only `bootstrap.sql` from additive prerequisites and grants/RLS reconciliation.
Do not run fresh role/database creation blindly against an existing service, or
replace initialized passwords through retries. Keep initialization credentials
separate from ingestion/canonical/publisher/reader identities.

**Stage A exit:** exact image runs on two independent workers; S3/JDBC/Kafka/CH
semantic health and TLS/role negative checks pass; persistent paths/locks survive
ordinary pod replacement; all identities and raw evidence are recorded. Local
manifest/unit checks alone cannot satisfy this exit.

### Stage B — First deployed pipeline execution

| Task | Classification | Reuse / smallest change | Acceptance |
|---|---|---|---|
| B1 Freeze bounded cloud inputs | Required for first deployment | Existing historical acquisition, `storage promote/freeze/coverage-*`; adapt `serving.real.prepare` for explicit cloud configuration and guarded one-shot use | Remote registered archive/manifests verified; actual source versions, coverage, artifact, topic IDs/managed epoch, initial offsets, namespaces, endpoints/as-of and PVC bindings frozen before processing; per-source parser-reject identities `(row_number, reason)` persisted in the publication binding (ADR-004 D1) |
| B2 Execute existing pipeline | Required for first deployment | Existing `processing run`, M06 factory and pipeline; no alternate Silver or analytics path | Every selected source complete; offsets/checkpoints/receipts agree; completion-time source-row accounting passes for every selected source (ADR-004 D1.4); canonical facts correct (established in B3); final Gold accepted, repairs settled, owner stopped; worker execution observed on distinct hosts |
| B3 Independent correctness and publication | Required for first deployment | Bounded batch Gold reference, canonical self-consistency audits and audit-time source-row accounting (ADR-004 D3); hand checks; local archive/transport parity qualification; existing `serving publish/resume` and reader client | (1) Audit-time source-row accounting passes for every selected source: Bronze row recount, exactly one disposition per row, every parser reject re-derived from Bronze with the same reason; (2) canonical self-consistency passes: observations re-normalize from `source_fields`, canonical relations equal their recomputation, occurrence invariant holds; (3) bounded batch Gold over the pinned accepted canonical Silver equals the accepted generation within approved tolerances, all differences reported; (4) hand-calculated fixture checks pass and local archive/transport parity qualification (ADR-004 V5) passes for the image's processing artifact; approved eligibility/tolerances unchanged; pinned export matches accepted generation; persisted SQL authorization/activation and fresh-process reader digest agree |
| B4 Grafana and repeated read/retry | Required for first deployment | Existing provisioning, `serving.dashboard.verify`, real-data harness and browser smoke procedure | Fresh deployed datasource and panel results match same publication; visible dashboard; identical completed retry changes no logical facts or serving sequence; incomplete staging cannot become active |

**Revision note (ADR-004, accepted 2026-12-09).** The B1, B2 and B3 acceptance text
above was revised. The superseded B3 criterion, preserved verbatim:
*"Bronze-to-canonical multiset comparison and Gold comparison pass; approved
eligibility/tolerances unchanged; pinned export matches accepted generation; persisted
SQL authorization/activation and fresh-process reader digest agree."*

The per-epoch cloud Bronze-to-Silver re-ingest is replaced; no correctness requirement
is dropped:
- **Source-row integrity:** loss, duplication and rejects are proven per row (D1),
  with mandatory Bronze re-derivation.
- **Canonical correctness:** self-consistency audits, plus the local archive/transport
  parity qualification.
- **Streaming Gold correctness:** the bounded batch Gold reference.
- **Shared-code bugs:** hand-calculated fixtures.

The GKG identity policy changes to `m04-v2` (ADR-004 D2), so epochs and evidence
before and after the change are compared only within one policy version.

Start from one explicit real GDELT slot already supported by `serving.real`: all
three datasets and both feeds, six verified HTTP archives, on a dedicated
`gdelt_serving` database instance. This reuses the existing concrete harness
instead of creating a general planner before the first run. Manually acquire or
import the exact retained original archives and register them through M04.
If the six-archive workload does not fit available resources/claim budgets, stop
and approve a smaller explicit fixture; do not silently omit files or claim
six-source completeness. Preserve that failed attempt's state.

The one-slot real fixture intentionally lacks eligible historical training;
unranked/unsupported results are correct. It proves dashboard visibility of
accepted values, not emerging-burst quality or full 24h source coverage. A
separate labelled deterministic positive-history fixture can reuse the local E2E
hand checks when needed; it must not masquerade as real historical capacity.

Use the current CLI sequence below **after implementation, separate execution
approval and owner infrastructure setup**. These are existing application
entry points, not commands executed by this assessment:

| Step inside the prepared application environment | Existing entry point |
|---|---|
| Bounded acquisition / registration | `python -m ingestion --root <landing> historical --start <UTC> --end <UTC>` then `python -m storage promote --root <landing>`; constrain the selected datasets/feeds explicitly |
| New real-slot execution binding | `python -m serving.real prepare --directory <new-epoch-directory> --slot <YYYYMMDDhhmmss>` after configuration/security adaptation; it prepares topics, freezes and publishes selected registered input |
| M06 drain | `python -m processing run --contract <contract.json> --directory <runtime> --available-now --ivy <frozen-cache>` |
| Independent validation (ADR-004 D3, to be implemented) | `python -m processing reference …` becomes the bounded Gold reference plus self-consistency audits and audit-time source-row accounting; exact interface is defined in implementation |
| M07 accepted-generation export/activation | `python -m serving publish --gold-namespace <frozen-gold> --directory <publication-evidence> --ivy <frozen-cache>` |
| Resume already authorized serving intent | `python -m serving resume --gold-namespace <frozen-gold> --directory <publication-evidence>` |
| Existing integrated real-slot verification | `python -m serving.real verify --directory <new-epoch-directory>` after its expected command/evidence records have been produced by the adapted harness |

The toolkit must record the actual sequence and compatible harness evidence;
the table is not a claim that separately invoked commands already populate every
file expected by `serving.real verify`. Preserve each subprocess's timeout,
exit status, runtime and binding identity. Run reference/export Spark sessions
serially after M06 completes. An `available-now` exit alone is not evidence that
every frozen source, scheduled endpoint or repair completed.

Before ADR-004, `processing reference` re-read Bronze, rebuilt Silver and compared
every relation exactly. That stopped on parser-only archive quarantine, R03, in the
first cloud run. Under ADR-004 the reference reuses M05 definitions over the
**accepted canonical Silver**, so it checks incremental-versus-batch Gold and is not an
independently implemented analytical engine. Hand-calculated checks therefore remain
mandatory. Parser rejects are reconciled by persisted identity and Bronze
re-derivation. Never remove dirty rows after observing a mismatch merely to obtain
PASS.

**Stage B exit:** a cloud execution report records frozen identities, source
provenance, actual tasks on both hosts, expected-versus-actual canonical/Gold/CH
results and Grafana evidence. Test completed producer/publication retry and a
controlled partial serving stage in isolated fixtures. Do not make a hard-driver
failure or disaster-restore claim to pass this milestone. Outcome is a deployed
correctness prototype, not operational reliability or Phase 6 readiness.

### Stage C — Safe repeated operational use

| Task | Classification | Concrete work / likely files | Acceptance |
|---|---|---|---|
| C1 Supervised acquisition | Required for operational use | Thin supervisor around `ingestion.coordinator` and Bronze promotion; durable cursor/lookback/backoff/backlog and safe stop in `deployment/` | Poll/restart/retry preserves registered bytes and provenance; incomplete/unverified input never eligible; conflicting logical-source versions raise visible blocked work |
| C2 Frozen planner/admission | Required for operational use | Domain/epoch manifest and validation wrapper over coverage, freeze, destination and existing M06 contract; no replacement scheduler | Rejects missing manifests/dependencies, unresolved work, reused bindings and mismatched predecessor; post-cutoff files stay excluded; inputs immutable |
| C3 Successor continuity qualification | Required for operational use | Two-epoch native fixture and resource/I/O accounting; reuse Silver/M06/Gold APIs | Fresh Silver successor reconstructs the approved complete population, retains identity disputes and prior endpoint corrections, preserves old snapshots and matches reference; cost and maximum admitted scope recorded |
| C4 Serialized completion/publication | Required for operational use | Durable wrapper state for one domain; compose existing canonical/M07 gates | Only complete final scope can authorize serving; retry reconciles accepted/authorized/active states; no concurrent canonical writer or implicit scope cutover |
| C5 Deployment-aware recovery | Required for operational use | Wrapper records pod/application/executor identity, explicit stopped-work proof and guarded invocation of existing release/retry APIs; focused tests | Ambiguous driver loss remains blocked; proved stop permits same-binding retry; stale identity/expired claim/missing offsets refuse; remote PID alone never authorizes takeover |

**Deferred from Stage A acceptance (2026-12-09).** These inputs belong to C5. The
C5 acceptance criterion above is unchanged. They are not completed capabilities.

- **H1. Attempt-start marker.** An abrupt driver crash (live A6 test: JVM SIGKILL)
  writes no run record, because the driver's `finally` block never runs. The epoch
  volume's latest run record then still shows the previous successful run, so only
  the retained failed Kubernetes Job blocks further epoch Jobs. A durable
  per-attempt marker, written before native work and resolved only by a completed
  run record or an explicit stop proof, would make the volume-level check fail
  closed by itself.
- **H2. Node-loss fencing qualification.** The documented procedure — fence an
  unreachable node before any manual release, otherwise leave ownership unresolved —
  has not been exercised live. Qualify it on a disposable or explicitly approved
  target. The A6 evidence covers process death on a reachable node only.

This is the point to investigate **rather than assume** permanent cumulative
reconstruction. D01 recommends it conservatively; it is not already supported by
a production controller or qualified across successive runs. First measure
sources/bytes replayed, retained namespace growth and claimed compute durations
for representative approved coverage. These are admission/capacity diagnostics,
not Phase 6 experiments. Compare reuse strategies only if this cost is unacceptable;
do not introduce delta completeness or checkpoint migration implicitly.

Required successor input includes prior canonical evidence plus admitted new
versions, not just recently acquired files. M05 dependency intervals extend to
`T − 28 days − 24h`, and retained Gold endpoints can extend the scope farther
back. Older occurrences may affect a current business-key dispute even outside
those analytical intervals. Missing historical coverage remains explicit; it is
not filled by pretending unobserved files are empty. Source-version resolution
requires the existing reviewed isolated rebuild/activation path.

### Stage D — Operational qualification

| Task | Classification | Minimal implementation | Acceptance |
|---|---|---|---|
| D1 Progress/health evidence | Required for operational use | Existing platform logs/metrics plus small collectors for committed offsets, query/completion, owner, repair and publication state | Counts and committed lag reconcile on a fixture; failed scrape/query is unknown/error, not zero; source/epoch/generation correlation retained |
| D2 Resource and storage observation | Required for operational use | Node/pod CPU, RAM, disk and network; Spark event/progress logs; no new telemetry database unless needed | Node placement and resource/time evidence exportable; quota/spill/full-disk failure visible; ordinary persistent-service restart preserves reference results |
| D3 Backup/restore | Required for operational use | D01 quiescent completed-epoch bundle and runbook, using selected platform snapshots/backups | Isolated restore of control/catalog, referenced objects, execution state and serving/configuration reproduces reference results; observed backup age/RTO reported, no assumed SLO |
| D4 Run/restart procedures | Required for operational use | Small operator interface for status, logs, stopped-work evidence, resume and safe stop; prohibit destructive default teardown | Ordinary restart and all four M06 controlled boundaries pass remotely with correct ownership; failed/uncertain work remains inspectable and blocks unsafe continuation |

First-deployment minimum recovery boundary is retained persistent state, immutable
inputs/run artifacts, exported evidence and an explicit stop/block procedure.
Record a quiescent completed-run inventory and take the platform's coordinated
backup where available. If backup/restore is not qualified, mark the deployment
**reproducible but not restore-qualified** and use only approved test data. A
separate restore test is not a prerequisite to observing the first successful
bounded cloud run; it is required before relying on repeated operation or recovery
objectives. Database-only copies are not a whole-pipeline backup.

Reuse cloud/platform logging and metrics first. Prometheus/exporters are a fallback,
not a mandatory comprehensive observability platform. Infrastructure-loss restore,
HA and multi-zone failover remain distinct from ordinary persistent-service restart.

### Stage E — Separate Phase 6 readiness

| Task | Classification | Additional requirement / owning specification | Acceptance before experiment execution |
|---|---|---|---|
| E1 Throughput preparation | Required for Phase 6 | [E01](phase6/E01-input-throughput.md): global pacing, offered/ack/committed/completed cohorts, calibrated clocks and continuous lag/resources | Generator and counters reconcile; approved finite scope, repetitions and drain/reference procedure |
| E2 Width measurement | Required for Phase 6 | [E02](phase6/E02-window-size.md): separately reviewed M05 diagnostic boundary; current computation covers all widths | Isolated diagnostic output agrees with all-width reference; never published as a complete production generation |
| E3 Scale-out preparation | Required for Phase 6 | [E03](phase6/E03-scale-out.md): feasible independent equal hosts, partitions, fixed stateful resources and placement proof | Real one-worker baseline and each admitted multi-host level recorded; no pod-count-only scale claim |
| E4 Volume preparation | Required for Phase 6 | [E04](phase6/E04-data-volume.md): genuine checksum-bound source-growth ladder, storage/claim budgets | Unique coverage growth proved; repeating records does not count as new coverage; each cell correctness-qualified |
| E5 Reproducibility/fault preparation | Required for Phase 6 | Existing [methodology](phase6/methodology.md), raw artifact export and separately required coursework worker-fault protocol | Frozen deployment/dataset/configuration and raw measurements; lost/duplicate/recovery analysis; E04 volume never substitutes for fault qualification |

No experiments run under this roadmap assessment. Phase 6 execution requires a
separate readiness decision on the deployed infrastructure, including any gaps
relevant to the claims of a particular campaign.

## 5. Answers to deployment-critical questions

| Question | Evidence-based answer and initial decision |
|---|---|
| Can Python run with this launcher? | Supported in Standalone client mode; actual application has a configurable master. Pod DNS/RPC ports, Python paths, dependencies and both-worker task execution remain unverified. A1–A3 establish them; do not infer them from a local session. |
| Which services need no application rewrite? | PostgreSQL, SeaweedFS, Kafka broker, ClickHouse and Grafana can reuse pinned servers/schema/provisioning. Cluster packaging/security are missing; Kafka clients need narrow code configuration. No analytical/canonical rewrite is justified. |
| Smallest safe filesystem? | Retained service disks plus single-holder driver RWO POSIX PVC; executor spill disposable. Test actual locks/rename/mount behavior. No object-URI checkpoint substitution. |
| Can acquisition register during an active epoch? | New unrelated logical files can be candidates without dynamic admission. Another version of a selected logical file can change quality revision/invalidate pending work. First run pauses concurrent promotion; C1/C2 handle conflict/blocking explicitly. Independence does not mean revision isolation. |
| Can M06 use fresh successor Silver? | Contract/settings select Silver namespace, and Gold pins the passed Silver head; primitives permit it. Completion scans need manifests for all accumulated occurrences, so delta selection is unsafe. Full-population successor with stable Gold scope still requires C3 native qualification. |
| Minimum failed-worker procedure? | Spark may replace executors and retry tasks; monitor receipts and task completion. Do not clear canonical ownership from a worker event. If outcome is uncertain, stop/drain or fence the application and block. Record what actually survived before retry. |
| Minimum failed-driver procedure? | Disable automatic Job retry; retain owner/checkpoint evidence. Prove old driver and remote application/executors stopped, or fence their write authority, before existing explicit release/retry. Otherwise remain blocked. The local fixture helper is insufficient. |
| Does one epoch fit 30 minutes? | Not yet established on cloud. The bound applies to each claimed Gold computation from claim issuance through validation/acceptance, not total acquisition/runtime duration. Record SQL claim timestamps and computation boundaries in B; even a short whole run does not qualify larger workloads. |
| What if a claim expires? | Preserve failure/receipts and stop admission. Re-running with the frozen stale claim is not proven recovery. Review a narrow fresh-claim/recovery protocol for unfinished work separately if needed; do not extend, renew, edit or bypass current guards. |
| Are managed services essential? | No. A self-hosted pinned service profile is sufficient for the first bounded gate. Managed control plane and compatible PostgreSQL reduce duties but require budget/account decisions and their own connectivity/restore checks. |

## 6. Dependencies, tests and evidence

```mermaid
flowchart LR
  A1[A1 pinned package] --> A[Other Stage A foundation tasks]
  O[Owner target and infrastructure access] --> A
  A --> B[Stage B first deployed E2E]
  B --> C[Stage C repeated-use orchestration]
  B --> D[Stage D operational qualification]
  C --> R[Operational-use acceptance]
  D --> R
  R --> E[Stage E separate Phase 6 readiness]
```

Local work can implement image recipes, resource/configuration validation, client
option tests, safe initialization checks, manifests, CLI composition and negative
admission tests before cloud provisioning. Actual image builds/startup, remote
tasks, service TLS/ACLs, CSI behavior, E2E/Grafana, driver recovery and restore need
owner-authorized execution in their respective environments. A local mock is not
equivalent evidence. During implementation, run only tests relevant to each change.

Focused existing tests to reuse after authorized code changes include
`tests/test_storage_runtime.py`, `tests/test_runtime.py`, `tests/test_topic_ids.py`,
`tests/test_processing_checkpoints.py`, `tests/test_processing_control.py`,
`tests/test_publication.py` and `serving/tests/test_publication.py`. Add tests for
new deployment configuration, denied security options, initialization guards and
remote-worker probes. Opt-in native occurrence/topic/recovery tests require their
documented services/fixtures; do not turn them on against existing local state.

Keep the D01 V01–V14 matrix as the detailed qualification contract. For Stage B,
require relevant runtime/security/persistence/transport/ownership/Gold/serving and
Grafana gates (V01–V07, V10–V12), bounded to the first run. Full V08/V09 recovery
and successor coverage, continuous V13 observation and V14 restore belong to
C/D. Basic raw evidence and fail-closed ownership remain mandatory from A/B.

Create one future cloud execution report under `docs/verification/`, with an
ignored run artifact root containing exact commands/exit codes, image/runtime and
source digests, topology/pod/node/executor mapping, contract bytes, offsets,
control snapshots, comparisons, Gold/publication IDs, Grafana checks and failures.
No predeclared PASS, invented execution log or claim of availability from a TCP
probe is acceptable. Update module statuses only when new native evidence warrants.

## 7. Blockers, decisions and deferrals

**First-deployment blockers today:** no reproducible application image or cluster
resources; no qualified remote worker/configuration path; incomplete secure Kafka
client propagation; no cloud namespace/PVC/network/access configuration; no
cloud-compatible one-shot binding/verification procedure. Whether the selected
fixture fits the claim/memory/disk budgets is an execution gate, not a confirmed
defect. Existing analytical functionality is not the blocker.

Owner input needed before target execution:

1. Approve A1's scope and, before A2, the single-launcher Standalone candidate.
2. Supply cloud/provider/account restrictions, region/residency and budget ceiling;
   recommend one-region private cluster and pinned self-hosted services initially.
3. Confirm access method, image registry and CSI storage class, or authorize their
   selection during A2 preparation; no resources are provisioned by this plan.
4. Accept single-instance service downtime for the prototype; choose the bounded
   six-archive real slot or approve another explicit input and capacity budget.
5. Before C/D, choose acquisition cadence, historical scope, retention and recovery
   objectives. These do not need to be solved before A1 packaging.

| Capability | Classification | Revisit condition |
|---|---|---|
| Permanent incremental Silver reuse, scope pruning or automated source-resolution rebuild | Deferred | C3 establishes cumulative replay cannot meet approved cost/cadence; review correctness/migration first |
| Claim renewal or replacement after expiry | Deferred | A required admitted workload/recovery path cannot safely complete under current lease; separate M06 proposal/regression review |
| Native Spark Kubernetes or elastic/multi-tenant scheduling | Deferred | Actual workload needs executor-level scheduling/concurrency beyond the simple trusted pool |
| HA, multi-zone replicas and automatic failover | Deferred | Owner adopts availability objectives that single instances cannot meet; qualify fencing and service-specific recovery |
| Managed backend substitutions | Deferred | Operational burden/cost justifies migration and pinned API/security compatibility is demonstrated |
| Truly continuous end-to-end source admission | Deferred | Separate architectural/contract approval; never introduced by a polling supervisor |
| General orchestration framework and comprehensive logging platform | Deferred | Thin wrappers/platform facilities demonstrably cannot meet an approved requirement |

No D01/ADR-003 inconsistency requires an architecture rewrite: their conservative
successor and recovery recommendations remain review references, while the first
bounded execution deliberately stops short of adopting a permanent successor
strategy or claiming operational/restore qualification. This plan is ready for
**A1 implementation approval**, not authorization to implement or deploy now.

## 8. Implementation status — 2026-12-07

Status record only; the task definitions and acceptance criteria above are unchanged.
Vocabulary: NOT STARTED, IMPLEMENTED, LOCALLY VERIFIED, PENDING CLOUD VERIFICATION,
ACCEPTED, BLOCKED, DEFERRED. **No task is ACCEPTED**: every Stage A/B acceptance
criterion above names cluster evidence. Earlier working labels map to these tasks:
"C4 source integrity" is part of **A1**; the earlier "B2" verify/Grafana/collect work is
**B3/B4** and **A6**.

**Current image:** `sha256:b4252303c2a6aa6ea6bf22fb1e2718ad24a140558720558bbde13abadb03f5d8`
from `1a5a537`, processing artifact `6b1dd2ba…` (the executor JAR fix changed processing code). All three kits PASS, and the registry
digest equals the local ID ([A1 record](../verification/a1_image_qualification.md#stage-a-images-after-the-live-gke-audit--2026-12-08)).
It supersedes `f5e28983…` (`2135e4b`), `bacf9adf…`, `044acfdb…`, `eee8e193…` and `fd0eebb1…`.

| Task | Status | Implementation | Local evidence | Remaining for acceptance |
|---|---|---|---|---|
| A1 Pinned runtime package | **ACCEPTED** (2026-12-09; live and local evidence per [record](../verification/stage_a_foundation.md#stage-a-acceptance-reconciliation--2026-12-09)) | `deployment/package.py`, `stage_image.py` (exact-HEAD export, digest-pinned frontend), `runtime.py` | Final image: storage `gdelt-a1s-dbee64d61a54`, initializer `gdelt-a1i-8cdaeb001271`, Spark `gdelt-a1k-09b66dc3fde6`, all PASS ([record](../verification/a1_image_qualification.md)); packaging tests | Registry digest; same digest on two independent nodes |
| A2 Minimal cluster resources | **ACCEPTED** (2026-12-09; live and local evidence per [record](../verification/stage_a_foundation.md#stage-a-acceptance-reconciliation--2026-12-09)) | `deployment/kubernetes.py` (ClickHouse now HTTPS-only) | kubeconform 1.34.1: 71/71 valid at `2135e4b`; rendering tests | Live scheduling, anti-affinity on two nodes, CSI/PVC, CNI policy enforcement |
| A3 Deployment configuration | **ACCEPTED** (2026-12-09; live and local evidence per [record](../verification/stage_a_foundation.md#stage-a-acceptance-reconciliation--2026-12-09)) | `storage/spark_config.py`, `deployment/node.py` | Option tests; Spark kit ran the rendered `spark.json` (auth, ports, driver alias) | Pod-IP binding and RPC across nodes |
| A4 Private authenticated connectivity | **ACCEPTED** (2026-12-09; live and local evidence per [record](../verification/stage_a_foundation.md#stage-a-acceptance-reconciliation--2026-12-09)) | `ingestion/publisher/security.py`, Kafka call sites, `deployment/node.py`, `deployment/material.py` (CA, eight certificate sets, trust bundle with pinned public roots, JKS) | Kafka mTLS/ACL denials by principal, PostgreSQL verify-full, S3 HTTPS and `AccessDenied`, ClickHouse HTTPS-only and `ACCESS_DENIED` (initializer run); Spark wrong-secret `Authentication failed`; material validation | In-cluster mTLS/TLS, role denials, NetworkPolicy enforcement |
| A5 Guarded initialize/preflight/health | **ACCEPTED** (2026-12-09; live and local evidence per [record](../verification/stage_a_foundation.md#stage-a-acceptance-reconciliation--2026-12-09)) | `deployment/initialize.py`, `__main__.py` preflight | Real `deployment.node initialize` natively: all four services initialized, READY rerun read-only with 11 fingerprints unchanged, changed configuration refused (`gdelt-a1i-8cdaeb001271`); guard tests | Fresh-namespace initialize in the cluster; preflight on a real context; non-admin health including the plaintext-8333 gate |
| A6 Basic failure/evidence procedure | **ACCEPTED** (2026-12-09; live and local evidence per [record](../verification/stage_a_foundation.md#stage-a-acceptance-reconciliation--2026-12-09)) | `collect` (Job/pod/container status, exit codes, timing, pod IPs, Job logs), evidence manifests, `recovery-assessment` | `tests/test_deployment_verification.py` | Live collection before Job retirement; PVC evidence export |

### Live Stage A evidence — GKE Free Trial, 2026-12-08 (owner acceptance pending)

**Environment.** GKE `1.35.8-gke.1796003`, 2 × e2-standard-4, Dataplane V2,
namespace `gdelt-cloud`, config `3864c435…`. Image `sha256:044acfdb…` (revision
`097d0f2`): the registry digest equals the qualified local ID. Live attempts 1–2
stopped on three Kubernetes-only defects, fixed in `b4d712e` and `097d0f2`; attempt 3
ran through ([record](../verification/stage_a_foundation.md#live-gke-stage-a--2026-12-08)).

| Task | Cluster evidence against the acceptance criterion | Not yet shown live |
|---|---|---|
| A1 | `probe`: PASS, tasks on `spark-workers-0` and `spark-workers-1` on two distinct nodes. Master, workers and every Job run `044acfdb…` | — |
| A2 | 62 resources, 6 Retain PVCs bound, required worker anti-affinity, ClusterIP only, NetworkPolicy enforced (plaintext ports unreachable) | Placement on two nodes needs the documented cordon step |
| A3 | Client-mode driver Job on one node and executors on both nodes completed the probe (RPC across nodes) | Full driver workload (B2) |
| A4 | Verified TLS logins; Kafka mTLS required; wrong CA, wrong name and plaintext refused; role denials `AccessDenied`, `TOPIC_AUTHORIZATION_FAILED`, `497 ACCESS_DENIED`, `42501` | Producer, offset probes and Spark Kafka reader under real load (B1/B2) |
| A5 | `preflight --cluster`; `initialize` READY; `health` HEALTHY with `seaweedfs_plaintext_8333: BLOCKED`; READY rerun read-only; byte-identical health after replacing all six service pods | Foreign-state and partial-marker refusals were exercised locally only |
| A6 | `collect` before and after replacement (Job logs with SHA-256, pod/node/image identities) | Failed-driver blocking and stop proof (needs a driver; B2) |

**Closeout audit (2026-12-08) corrects the summary above. Stage A stays OPEN.**

- **Earlier claims were too strong.** The table above treated health-output equality as
  persistence and missed a defect: after an ordinary spark-master replacement, both
  workers were unusable for about 14 minutes.
- **Fix:** `9e5d8f8`.
- **Live retests on `eee8e193…` (attempt 4):**
  - **T1:** after master replacement, both workers re-registered through the DNS
    master address in 36.6 s, with 0 restarts, and the probe PASSED afterwards.
  - **T2:** data-level fingerprints were identical across replacement of the five
    stateful pods.

Proposed status per task:

- **A1:** ACCEPTED, pending owner decision.
- **A2–A6:** PENDING CLOUD VERIFICATION. What remains:
  - **A3:** cross-node shuffle and scratch (B2).
  - **A4:** producer, offsets and Spark Kafka reader (B1/B2).
  - **A5:** live foreign-state and partial-marker refusal (T3, deferred by the owner).
  - **A6:** failed-driver blocking and stop proof (T4, to be folded into a controlled
    B2 failure test).
- **A2:** no remaining gap. It still awaits the owner decision.

Evidence: [record](../verification/stage_a_foundation.md#stage-a-closeout-audit-t1-and-t2--2026-12-08).

**Stage B canary (2026-12-08, attempt 6).** See
[record](../verification/stage_a_foundation.md#attempt-6-b1-run-3-and-first-successful-b2--2026-12-08).

- **B1:** every acceptance item is shown live, across 3 reproducible runs on slot
  `20261207120000`. Proposed status: ACCEPTED, pending the owner.
- **B2:** PENDING CLOUD VERIFICATION. Every criterion has live evidence except
  "canonical facts correct", which needs the B3 independent comparison.
- **A4:** the producer, offsets and the Spark Kafka reader on remote executors are now
  shown live.
- **A3:** cross-node execution is shown live.
- **Stage A remains OPEN** (T3 deferred; A6 release path).

**Stage A: ACCEPTED (owner decision, 2026-12-09).**

- **Basis:** every original A1–A6 criterion (§4, unchanged) is supported. Each
  clause is mapped to live or local-only evidence in the [record](../verification/stage_a_foundation.md#stage-a-acceptance-reconciliation--2026-12-09).
- **Limitations preserved:**
  - **Placement:** the operator cordon step keeps the Job-node headroom on this
    two-node profile. Worker separation itself is enforced by required
    anti-affinity.
  - **A6:** no volume-level record of an abruptly crashed driver attempt.
  - **A6:** node-loss fencing has not been exercised.
- **Deferred to Stage C (C5) as operational hardening, not completed
  capabilities:**
  - **H1:** an attempt-start marker;
  - **H2:** a node-loss fencing qualification.

The earlier dated "Stage A stays OPEN" notes are kept as history.

**Stage A closeout (2026-12-09, attempt 8).** See
[record](../verification/stage_a_foundation.md#stage-a-closeout-on-attempt-8--2026-12-09).

- New live evidence:
  - A2: resource snapshot;
  - A3: cross-node shuffle and scratch, from B2's executor logs;
  - A5 / T3: foreign-state, partial-marker and foreign-marker refusals in a
    disposable namespace;
  - A6: controlled driver JVM crash. The Job failed without retry, epoch Jobs were
    refused, stop was proven, no canonical state changed, and recovery had no
    duplicate effects.
- A1–A6 are all proposed ACCEPTED, with recorded limitations: the abrupt-crash
  run-record gap, node-loss fencing not exercised, and the cordon-based placement
  step.
- **Stage A stays OPEN pending the owner's acceptance decision.**

**Stage B on `m04-v2` (2026-12-09, attempts 7–8).** See [record](../verification/stage_a_foundation.md#attempts-78-adr-004-implementation-and-b1b4--2026-12-09).

- B1–B3 pass live on attempt 8, image `ecce9688…`. B3 actuals equal the expectations
  fixed before execution.
- B4: verify PASS, and the identical completed retry is UNCHANGED (serving sequence
  stays 1).
- Owner browser check PASS. The A05 CARTO basemap needs an API key, a cosmetic
  limitation that is deferred.
- "Incomplete staging cannot become active" is shown live: a separate candidate was
  interrupted at `STAGED:windows` and at `VALIDATED`, stayed invisible to readers, and
  activated only on the contract retry. Active `b97337cf…` was unchanged throughout.
- Stage A remains OPEN; Stage B results do not change that.
| B1 Freeze bounded cloud inputs | CLOUD VERIFIED (runs 1, 3, 4, 5 identical); owner acceptance pending | `serving/real.py` `prepare_deployment`, `prepare -- real-slot`, `contract-from-logs`, prepared-contract staging | `tests/test_real_prepare.py`; native broker offset check | Real-slot acquisition, prepare and staging in the cluster |
| B2 Execute existing pipeline | CLOUD VERIFIED (attempt 8; canonical facts confirmed by B3); owner acceptance pending | Driver Job (existing M06) plus executor-placement evidence | Canonical M06 path: earlier local E2E and real-slot evidence; placement reader validated on real Spark JSON in the Spark kit | Completed driver; all sources complete; executors on two distinct nodes |
| B3 Independent correctness and publication | CLOUD VERIFIED (ADR-004 reference PASS; actuals equal pre-execution expectations); owner acceptance pending | `reference` Job (ADR-004 D3 bounded reference, `processing.batch.reference`), M07 `serving` Job, verify Job reader digests | Reference/M07 local evidence; Job ordering and access tests | Reference PASS and verified publication in the cluster |
| B4 Grafana and repeated read/retry | CLOUD VERIFIED (verify PASS; owner browser check PASS; retry UNCHANGED; live staging fault test PASS); owner acceptance pending | Verify Job (Grafana API panels via verifier account), `verify -- retry` comparison | M07 partial-staging/resume fixtures (`serving/tests/test_publication.py`); retry-comparison tests | Deployed Grafana panels, browser check via port-forward, retry UNCHANGED |
| C1 Supervised acquisition | IMPLEMENTED; live window verified (conflict path local-only); see [Stage C record](../verification/stage_c_operational.md#c1--supervised-acquisition) | `deployment/supervisor.py`, `ingestion -- supervise`; prerequisite `update-image` (ADR-003 amendment 1) | `tests/test_supervisor.py`, `tests/test_deployment_update.py` | Note: the deployment `ingestion` Job's `incremental`/`replay` publish directly to the topics, outside Bronze/B1; do not use them for Stage B (B1 exclusivity would fail closed) |
| C2 Frozen planner/admission | IMPLEMENTED; live two-epoch admission and refusals; see [Stage C record](../verification/stage_c_operational.md#stage-c-acceptance-matrix-proposed-owner-decision) | B1 is single-slot only | — | — |
| C3 Successor continuity qualification | LIVE-QUALIFIED (two cumulative epochs; disputes count-level only); see [Stage C record](../verification/stage_c_operational.md#stage-c-acceptance-matrix-proposed-owner-decision) | — | — | — |
| C4 Serialized completion/publication | IMPLEMENTED; live gate, retry and cutover 1 → 2; see [Stage C record](../verification/stage_c_operational.md#stage-c-acceptance-matrix-proposed-owner-decision) | Epoch-volume Job serialization exists for one epoch only | — | — |
| C5 Deployment-aware recovery | IMPLEMENTED; live hung-driver recovery and same-binding retry (H2 local-only); see [Stage C record](../verification/stage_c_operational.md#stage-c-acceptance-matrix-proposed-owner-decision) | `recovery-assessment` only (manual fencing); `recover-fixture` is not cloud recovery | — | — |
| D1 Progress/health evidence | NOT STARTED | Groundwork: run records, batch evidence, `collect` | — | — |
| D2 Resource and storage observation | NOT STARTED | — | — | — |
| D3 Backup/restore | NOT STARTED | — | — | — |
| D4 Run/restart procedures | NOT STARTED | Partial operator commands (`status`, `logs`, `collect`) | — | — |
| E1–E5 Phase 6 readiness | NOT STARTED | Specifications only (`docs/planning/phase6/`) | — | Separate readiness decision after Stage B–D |

Open hardening item, not a Stage B blocker unless the live gate fails: the rendered
SeaweedFS arguments open plaintext S3 port 8333 in the pod (observed LISTENING
locally). No Service or NetworkPolicy exposes it, but that is protection only under
an enforcing CNI, which the `health` Job's `seaweedfs_plaintext_8333: BLOCKED` gate
must show in the cluster.

**Readiness:** local preparation for Stage A and the first Stage B execution is
complete. Remaining work is cloud-only: provisioning (separate approval), registry
publication of this image, then the Stage A gates and Stage B tasks in their order.

## 9. ADR-004 implementation plan (2026-12-09; implemented and executed)

Status: ADR-004 is accepted (direction) and implemented (`9ae3ffe`; dispatcher fix
`47368fe`). Steps 1–7 below ran with owner approval on 2026-12-09: attempt 7 then,
after the `verify` dispatcher defect, attempt 8. Results: [record](../verification/stage_a_foundation.md#attempts-78-adr-004-implementation-and-b1b4--2026-12-09).
The plan text below is kept as approved.

**Affected modules**

| Module / file | Change | Decision |
|---|---|---|
| `storage/normalize.py` | `POLICY = 'm04-v2'`; GKG `business_key = identity('gkg-v2', record_id, collection_id, document_identifier)` | D2 |
| `storage/silver.py` | Canonical rule: deterministic displayed variant `(observed_at, feed, file_version_id, row_number)`; `RECORD_ID_REUSED` into `quality_flags`; uses the `POLICY` constant | D2 |
| `storage/bronze/remote.py` | Batch binding policy versions from `POLICY` (no literal) | D2.5 |
| `processing/streaming/pipeline.py` | Batch policy check from `POLICY` (no literal) | D2.5 |
| `storage/publication.py` | Persist `rejected: [[row_number, reason], …]` in `bound` | D1.3 |
| `processing/streaming/control.py` | Completion-time accounting alongside the existing digest | D1.4 |
| `processing/batch/reference.py`, `processing/comparison.py` | Replace with V1 bounded Gold reference, V2 audits, V3 audit-time accounting, V6 all-difference reporting | D3 |
| `storage/gold.py` | Report `RECORD_ID_REUSED` count and eligibility exclusion counts (no formula change) | D2.2 |
| `deployment/node.py`, `deployment/kubernetes.py`, `deployment/__main__.py` | Reference Job runs the new validation; role access narrows to canonical and catalog read plus isolated Gold write and Bronze read; `verify` consumes the new result | D3 |
| `serving/real.py` | Contract and evidence unchanged except the new validation result reference | D3 |
| Docs | Data model (identity, dispositions), module docs, deployment guide, verification records, when implemented | all |

**Required tests:** as listed in ADR-004, "Required fixtures and tests" (items 1–9).
They are written with the implementation, red before green.

**Artifact, image and data impact**
- **New processing artifact:** `storage/` and `processing/` change. That means a new
  image, all three kits, a push, and a new `cloud.json`. The material is unaffected.
- **No in-place migration.** Bronze is unchanged and reused. Every new epoch freezes a
  new batch under `m04-v2` and builds fresh namespaces; mixed policies are refused.
  `m04-v1` local and cloud evidence is retained as historical record.
- **Kafka:** the topics and data contract are unchanged.

**Minimum deployment and reprocessing plan,** each cloud step with owner approval:
1. Implement D1, D2 and D3 with tests. Run the full suite and the extended local
   qualification (V4 and V5).
2. Rebuild the image and run the storage, Spark and initializer kits. Push, and update
   the configuration.
3. Retire the attempt-6 namespace with the existing safeguards: final collect,
   fingerprint, checksums, then deletion of only the inventoried PVCs, PVs and disks.
4. Bring up a fresh deployment, then run initialize, health and probe.
5. Run B1 on slot `20261207120000`, which contains the serial restart and 14 parser
   rejects, so it exercises D1 and D2. Then stage the contract and run B2.
6. Run the new B3 (V1–V3 and V6), then `serving publish`. Compare with the `m04-v2`
   expectations from the audit (GKG: 4,329 canonical rows, 0 disputed, 481 IDs
   flagged).
7. Run B4 (Grafana, retry) as already defined.


## 10. Attempt 9 (C1 GCS Bronze + C3 + C4) — status 2026-12-10

Attempt 9 (`gdelt-a9-01`) runs image `sha256:95a1ca1c…` (revision `b86dd21`, artifact `ed2d3faa…`): Bronze in GCS
through Workload Identity (ADR-005, still Proposed) and Silver/Gold Iceberg on SeaweedFS. Steps P1–P10 of the
[attempt-9 plan](../operations/attempt9_deployment_plan.md) are complete; evidence is in the
[hardening log](../verification/stage_c_hardening_log.md).

- **P10 canary** (slot `20261207120000`): GCS Bronze, Kafka exclusivity, B2, Iceberg, B3 and B4 passed. The values
  equal the pre-execution expectations and attempt 8's B1 run 5.
- **Attempt 8** is preserved, scaled to zero, with all volumes and publications intact.
- **Not yet qualified on attempt 9:**
  - supervised acquisition (C1 index cache and prune);
  - planner domain epochs with C3 batching;
  - successor continuity;
  - C5 node loss (H2);
  - continuous operation (P11 / soak).

- **P11** (2026-12-10, bounded, 9 slots, two cumulative epochs): supervised acquisition with the index cache (206 appends,
  674 bytes) and landing prune; C3 batching exercised (49,996 + 5,821); predecessor binding; both references PASS
  (batch = stream Gold); both epochs COMPLETE. **Stopped** at the epoch-2 serving retry: `completion.published()` refuses a
  COMPLETE epoch (defect; owner decision on the fix). See the hardening log.
- **R1 / R2** (2026-12-10): the COMPLETE-epoch serving-retry fix is live (pass with qualification: M07 physically re-inserts
  rows on retry). Option A (one Gold per frozen epoch) is live in domain `cdayb` through the scoped artifact transition:
  Gold and Silver equal P11, both references 6/6, epoch-2 Gold 189.6 s → 100.9 s, P10/P11 state unchanged.
- **Continuous-operation readiness: not accepted** (no sustained soak).

Nothing here is marked ACCEPTED; acceptance is the owner's decision.
