# D01 — Kubernetes deployment and frozen-epoch operations design

> **Architecture status (2026-12-11).** The frozen-epoch operating model in this design (§4, successive frozen epochs; Gold and serving cutover) is **superseded as the live processing model** by [ADR-008](adr/ADR-008-continuous-slot-incremental-spark.md). It remains in use for the legacy attempt-9 deployment, migration and experiments only. The Spark Standalone on Kubernetes topology, security and network boundaries remain relevant. SeaweedFS is not target storage under ADR-008. The target architecture is in the [architecture baseline](recommended_architecture.md).

Status: **Proposed; ready for owner review**, 2026-12-04. D01 authorizes design,
not adoption, packaging, provisioning, deployment or experiments. Decision record:
[ADR-003](adr/ADR-003-frozen-epoch-kubernetes-deployment.md). Program:
[D01–D04 plan](../planning/deployment_readiness_program.md).

## 1. Recommendation and evidence boundary

**Recommend Spark Standalone on Kubernetes, with Python client-mode drivers,
continuous acquisition, and serialized, explicitly frozen processing epochs.**
Retain the existing SeaweedFS, PostgreSQL/Iceberg, Kafka, ClickHouse and Grafana
boundaries. Use a managed Kubernetes control plane where budget permits; select
no cloud provider yet. Prefer managed PostgreSQL only after compatibility checks.

This design preserves [ADR-001](adr/ADR-001-spark-hybrid-baseline.md) and
[ADR-002](adr/ADR-002-prototype-bronze-append-only.md). Bronze is application
append-only, not WORM. It does not introduce dynamic source admission, a second
analytical engine, automatic retention/pruning or automatic ownership takeover.

The [local E2E gate](../verification/local_e2e_verification.md) passed with
qualifications: 1,542 primary sources, exact canonical comparison, 132 window
rows, 24 baseline rows and 24 burst rows; controlled interruptions, corrections,
authorization and empty baseline/burst activation were exercised. It did not
qualify remote acquisition, a fresh Grafana gate, multi-node execution,
cross-epoch handoff, service loss or backup/restore. See also the
[module assessments](../verification/module_reassessment.md) and
[execution evidence](../verification/module_reassessment_evidence.md).

### Repository facts that constrain deployment

| Evidence | Consequence |
|---|---|
| [Runtime pins](../../storage/runtime-versions.json), [storage requirements](../../storage/requirements.txt), [root requirements](../../requirements.txt) | Preserve Python 3.14.4, exact Java `17.0.21.0.3+1-1-26.04.1-Ubuntu`, Spark 4.1.3, Scala 2.13.17, Iceberg 1.12.0, JDBC 42.7.8, PostgreSQL 16.10, SeaweedFS 4.53 and confluent-kafka 2.16.1. Capture image digests; tags alone are insufficient. |
| Existing Compose profiles and [M06 factory](../../processing/streaming/job.py) | M10 has local service packaging, no distributed deployment toolkit. Driver memory is currently 768 MiB and shuffle partitions are 2; these are not cloud sizing recommendations. |
| [Spark construction](../../storage/spark.py) and E2E worker regression | Package identical Python, JVM, bridge, application and dependency paths on drivers/workers. The Python worker executable must resolve inside both images. |
| [Checkpoint code](../../processing/streaming/checkpoints.py), [local locking](../../storage/local.py) | Bindings and checkpoints require POSIX paths, locks and rename semantics. An `s3://` checkpoint URI is not a configuration-only substitution. |
| [Pipeline](../../processing/streaming/pipeline.py), [consumer/claims](../../processing/streaming/control.py) | Sources, artifacts, offsets, publication identities, endpoints and clocks are frozen. Completion checks scan Silver occurrences using the frozen manifest map. Claims expire after 30 minutes and have no renewal path. |
| [Gold](../../storage/gold.py), [repairs](../../storage/repairs.py) | Training uses up to 28 daily historical endpoints; retained Gold endpoints accumulate. There is no automatic bounded retention scope. |
| [Canonical ownership](../../storage/control.py), [Silver](../../storage/silver.py) | The canonical owner and unfinished-operation guards span a control domain; namespaces alone do not authorize concurrent canonical writers. |
| [M07 publisher](../../serving/publisher.py), [source reads](../../serving/source.py) | Accepted Gold, verified export, SQL authorization and serving activation are separate durable steps. Target identity includes endpoint and database. |

Kafka 3.9.1, ClickHouse 25.8.4.13, Grafana 12.2.0 and its ClickHouse plugin
4.10.0 remain the existing service baseline. D02 must record the complete image,
OS/architecture, library and configuration inventory, including existing working
tree changes; a Git commit alone does not identify an uncommitted artifact.
Start with the reference Linux/amd64 environment; ARM and managed Spark are not
implicitly compatible with the exact runtime.

## 2. Spark deployment choice

Both choices support the existing Python/DataFrame application model. Native
Kubernetes supports Python client and cluster modes. Standalone does **not**
support Python cluster deploy mode; its client mode is the proposed route.
[Spark Standalone 4.1.3](https://spark.apache.org/docs/4.1.3/spark-standalone.html),
[Spark Kubernetes 4.1.3](https://spark.apache.org/docs/4.1.3/running-on-kubernetes.html).

| Concern | Standalone daemons on Kubernetes | Native Spark on Kubernetes |
|---|---|---|
| Driver lifecycle | Explicit driver Job runs current Python entry points; Standalone schedules executors inside worker pods | Submission creates driver pod in cluster mode; driver requests executor pods, or client driver does so directly |
| Python/runtime compatibility | Identical driver/worker images and file paths; use client mode | Identical driver/executor images and dependency distribution; Python is supported |
| Resources | Kubernetes reserves worker pod envelopes; Spark assigns executor cores/memory within them | Kubernetes schedules each executor pod directly; better integration with per-application quotas and placement |
| Persistence | Driver PVC holds frozen bindings/checkpoints; remote Iceberg data remains independent of daemons | Same durable application state is still required; executor pods do not make control/checkpoint state durable |
| Recovery | Explicit driver restart with existing recovery procedure; worker replacement does not settle canonical ownership | Pod replacement/garbage collection is integrated, but application ownership and ambiguous commits still require the existing recovery protocol |
| Security/operations | Extra master/worker daemons and two resource schedulers; application driver needs no executor-pod creation privilege | Fewer Spark daemons; driver needs scoped Kubernetes RBAC, executor pod lifecycle, volumes and cleanup integration |
| Current fit | Configurable Spark master already exists; fixed workers suit controlled scale-out experiments | Viable future launcher, but introduces unqualified pod-management and packaging paths now |

**Select Standalone for the first deployment profile**, because it minimizes
launcher changes and makes fixed worker counts explicit. This is a fit decision,
not a performance claim. Reject dual launchers for D02. Reconsider native
Kubernetes if concurrent applications, elastic allocation or executor-level
scheduling justify its integration cost; that is a separate reviewed launcher
qualification, not a change to M05 analytics.

Use one private master, one worker pod per compute host with required hostname
anti-affinity, and initially one executor per worker pod. Disable dynamic worker
changes during experiments. Run one Spark application at a time in the initial
shared pool, including M07 Spark export and reference work. Keep driver capacity
separate from worker capacity. A driver Job must not automatically retry after
an ambiguous failure; recovery first proves the previous owner stopped. A
single master is an availability limitation, not an HA claim.

## 3. Topology and service placement

```mermaid
flowchart LR
  G[GDELT endpoints] --> A[Acquisition supervisor]
  A --> B[SeaweedFS Bronze]
  A --> P[PostgreSQL registry and control]
  O[Operator and epoch controller] --> D[Python driver Job and epoch PVC]
  B --> D
  D --> K[Kafka epoch topics]
  K --> D
  D --> M[Spark Standalone master]
  M --> W[Spark workers on separate compute hosts]
  W --> I[SeaweedFS Iceberg Silver and Gold]
  D --> P
  D --> C[PostgreSQL JDBC catalog]
  I --> E[M07 pinned export and authorization]
  P --> E
  E --> H[ClickHouse complete serving publications]
  H --> F[Grafana read-only dashboards]
  D -. logs and metrics .-> V[Central observability and evidence]
  W -. logs and metrics .-> V
  A -. logs and metrics .-> V
```

All data services stay on private networks. The diagram shows logical roles;
control and catalog databases may share one PostgreSQL service with distinct
databases/roles. The epoch publisher uses existing M04 publication, not a second
ingestion transport. Acquisition does not publish arbitrary new files into an
active epoch's topics.

| Component | Initial responsibility and placement | Managed/self-hosted recommendation |
|---|---|---|
| Kubernetes control plane | Private cluster administration, scheduling and policy | Managed preferred; self-managed adds control-plane backup/upgrade duties |
| Acquisition | Poll, download, validate, register; persistent landing/progress | Application service, independent of Spark |
| Epoch controller/driver | Plan, admit, serialize, execute and close approved epochs | Application jobs with persistent execution state; controller separate from canonical commit authority |
| Spark | Fixed workers on dedicated compute nodes, disposable spill | Self-host exact pinned runtime |
| PostgreSQL | Control, catalog, registry, authorization and ownership | Managed if exact version, roles, TLS and restore requirements qualify; otherwise self-host pinned 16.10 |
| Kafka | Transport, publication barriers and bounded replay | Self-host pinned baseline first; managed alternative requires end-to-end authentication/API qualification |
| SeaweedFS | Existing S3-compatible Bronze and Iceberg files | Retain self-hosted backend under ADR-002; managed S3 substitution requires separate approval and native compatibility evidence |
| ClickHouse | Durable publication payloads, activation markers and reader views | Self-host pinned baseline; managed alternative only after M07 schema/authorization/query qualification |
| Grafana | Read-only analytics and operational dashboards | Self-host pinned provisioning initially; private authenticated ingress |
| Metrics/logs | Central collection and exportable evidence | Reuse platform facilities; otherwise minimal Prometheus-compatible collection and one log collector |

Do not add ZooKeeper, a Spark operator, another catalog or a general workflow
platform just to package the first profile. Kafka remains KRaft. Multi-region
operation, automatic database failover and replicated ClickHouse are not assumed.

## 4. Successive frozen epochs

### 4.1 Admission and continuity policy

Define a **publication domain** as one canonical/control authority, analytical
scope, stable Gold namespace and serving target. Real-time epochs and historical
experiment runs have distinct identities and measurements. Independent concurrent
experiments require isolated control/catalog state, object prefixes, topics,
checkpoints and serving scopes; topic prefixes alone do not isolate ownership.

For the first production workflow, recommend **cumulative reconstruction into a
fresh Silver namespace for every new epoch**, followed by a complete replacement
publication within the domain's stable Gold/serving scope. Preserve original
Bronze and all previously accepted generations. This is an orchestration policy
using existing paths, not a change to M06. Its cross-epoch integration remains
to be qualified in D03 and on deployed infrastructure.

1. Acquisition may register new logical files while an epoch runs. Persist
   discovery, validation, retry and remote-registration state. Registration is
   eligible only after remote bytes/checksum verification. Newly discovered
   sources do not enter an existing contract.
2. The next epoch freezes all previously admitted source versions in its domain
   plus explicitly selected new candidates, including rejected/disputed evidence.
   Record source coverage and missing slots, cutoff, availability clock, parser
   and identity policies, processing/serving artifacts and expected predecessor.
3. Validate the full historical dependency inventory, budgets and unresolved
   work. Freeze a new Bronze batch, Silver namespace, query epoch, Kafka topics,
   actual topic IDs/managed epochs, publication IDs, initial offsets, checkpoint
   path, endpoints and Gold namespace. Never rebind a previous checkpoint.
4. Replay that complete population through existing publication/Kafka/M06 into
   empty Silver. Canonical identity and payload equality rules stay unchanged;
   matching occurrences deduplicate, conflicting occurrences reject, and
   conflicting business identities retain the documented disputed status.
5. Finish sources and repairs, settle checkpoints/control receipts, stop the
   canonical owner, verify final accepted Gold, then perform M07 export,
   authorization and activation. Record completion only after reader verification.
6. New files acquired after the cutoff remain candidates for a subsequent epoch.
   A retry uses the original envelope and availability clock; a new cutoff or
   new source version requires a new epoch, not a retry with edited metadata.

```mermaid
flowchart TD
  A[Independent acquisition and verified registration] --> Q[Candidate inventory]
  Q --> P[Plan cumulative sources and retained dependencies]
  P --> F[Freeze new epoch and expected predecessor]
  F --> V{Admission checks pass?}
  V -->|No| X[Blocked with evidence; preserve current serving]
  V -->|Yes| R[Replay into fresh Silver and existing Gold scope]
  R --> C[Completion, repairs and checkpoint gates]
  C --> G[Final accepted Gold and stopped canonical owner]
  G --> E[Verified M07 export and persisted authorization]
  E --> H[Activate complete publication and verify readers]
  H --> N[Record completion; admit next epoch]
  R -->|Interruption| S[Freeze admissions; prove stopped; recover same bindings]
  S --> R
```

The minimal new orchestration envelope references rather than replaces the M06
contract. It records domain/epoch/predecessor, mode, source ledger and dependency
inventory digests, immutable artifact/configuration identities, resource bounds,
transport/checkpoint identities, expected output scope, deployment/driver IDs and
completion evidence. Proposed controller states are `PLANNED`, `FROZEN`,
`RUNNING`, `RECOVERY_REQUIRED`, `GOLD_ACCEPTED`, `AUTHORIZED`, `ACTIVE`,
`COMPLETE` or `BLOCKED`; these are future controller states, not new M06 states.
`ACTIVE` without a returned response is reconciled through existing receipts.

### 4.2 Silver strategy alternatives

| Strategy | Benefits | Correctness/operational limits | Decision |
|---|---|---|---|
| Full cumulative replay, fresh Silver | Frozen population contains every occurrence; independent reconstruction and clean rollback evidence | Replays old bytes, duplicates storage and grows compute cost; successor handoff needs native qualification | Initial default |
| Full cumulative replay into existing Silver | Reuses existing rows and tests MERGE idempotency | Must include manifests for old observations; preserved ingestion timestamps complicate fresh-reference equality; source replacement cannot erase old occurrences through insert-only MERGE | Defer optimization until separately qualified |
| New-files-only replay into existing Silver | Less transport/work | Consumer digests traverse old observations; delta manifest map and new completion evidence do not automatically certify them | Reject as initial handoff policy |
| Recent-window-only Silver reconstruction | Smaller computation | Can omit historical occurrences that establish current disputes, identity conflicts or retained Gold corrections | Reject as transparent successor; only a separately approved new population/domain |
| M04 batch reconstruction | Existing bulk/reference/rebuild mechanism | Does not qualify the Kafka/M06 path; requires explicit rebuild activation where source resolution demands it | Keep for existing approved rebuild/reference procedures |

Canonical population and analytical time range are different. A 29-day source
slice is not sufficient evidence of canonical completeness if older occurrences
affect the same business identity. Do not silently prune previously admitted
evidence. Each accepted Gold plan already pins a Silver head/snapshot vector;
that explicit binding is the analytical authority for the generation. Do not
invent an automatic `active-silver` alias update for normal epoch transitions.

New bytes for an already selected logical source can change quality revisions
and invalidate pending work even when they were not admitted to the epoch.
Acquisition and processing are operationally independent, not revision-isolated.
Stop/reconcile affected work; do not suppress invalidation to keep it running.
Source resolution sets `requires_rebuild`; the existing isolated rebuild and
reviewed activation procedure is required before Gold can continue. It must not
be automated as “last arrival wins,” nor clear unrelated rebuild obligations.

### 4.3 M05 historical range and correction scope

For each requested endpoint `T`, M05 computes widths `W ∈ {15m, 1h, 24h}` and
daily training endpoints `T − k days`, `k = 1..28`. Relevant intervals are
`[T − k days − W, T − k days)`, including `k = 0` for the current window.
Thus the longest dependency starts at `T − 29 days`, not `T − 28 days`.
For multiple retained endpoints, validate the union of those intervals and
coverage for both feeds and all applicable datasets. Preserve missingness,
quality, dispute and availability eligibility; do not manufacture complete
coverage. The existing minimum training support is 7 eligible days, not a
requirement to invent 28 complete days. M05 remains the definition authority.

The stable Gold namespace retains all accepted endpoints through existing
`Pipeline.ends` and `dependency_inventory`. A successor declares that complete
scope plus new endpoints and pins a new Silver input. Corrections recompute its
dependent windows, baselines and scores, preserving revision bindings and prior
generations. No history pruning, scope shrinking or automatic completeness
carry-forward is introduced. This cumulative policy may eventually be expensive;
bounded-retention domains or incremental reconstruction need separate review.

### 4.4 Gold and serving cutover

M06 can accept intermediate analytical generations while processing; do not
equate each with an approved serving release. First-release orchestration must
wait for every selected source's verified completion, intended endpoint/clock
advancement, resolved repair revisions and canonical operations, and agreement
between checkpoint evidence, query head, Silver head and final Gold head. Retain
the previous complete ClickHouse release until this final gate passes.

Then use M07's pinned generation reads, complete export verification, persisted
SQL authorization and activation marker. All three relations, including valid
empty outputs, belong to one complete publication. Never authorize from file
presence, elapsed time or a successful process exit alone. New authorization
must still reject pending corrections, superseded inputs and unresolved owners.

Keep the serving endpoint/database identity stable for a domain. M07 sequences
are scoped by target and Gold namespace; restoring to a different target must
use a fresh ClickHouse database, not mix old activation markers with a new
sequence space. Readers use released views and pin the publication for a
multi-query dashboard refresh. Individual queries may observe old or new
complete releases; there is no claim of a transaction spanning separate queries.
Rollback is a reviewed corrective generation/publication with a new valid
authorization, not editing an old activation marker or replaying a lower sequence.

## 5. Security, networking and storage contracts

### 5.1 Network and identity boundaries

Use private node/service networks, default-deny policies with explicit role
flows, authenticated administrative access and TLS with certificate validation.
Expose only authenticated Grafana HTTPS through a private/VPN ingress initially.
Do not expose Kafka, databases, storage, Spark RPC or UIs to the public Internet.

The following are **proposed deployment ports**, not a claim that current local
configuration enables TLS. D02 must qualify every client path and rendered port.

| Flow | Port/protocol | Authentication and restriction |
|---|---|---|
| Operator → Grafana / cluster administration | HTTPS 443 | Named identities; restricted administration; Grafana anonymous access disabled |
| Acquisition → GDELT | HTTPS 443; HTTP 80 only where actual upstream source URLs require it | Restricted egress; retain original source URL provenance |
| Publisher/consumer/admin → Kafka | TLS 9093; private controller listener 9094 | SASL/SCRAM, scoped topic/group ACLs; separate initializer identity |
| Drivers → PostgreSQL | TLS 5432 | Separate control/catalog roles; verify hostname and CA, no shared superuser runtime credential |
| Acquisition/driver/executors/export → S3 gateway | HTTPS 443, protected backend 8333 | Existing BRONZE/OWNER/staging roles; no automatic admin fallback |
| M07/Grafana → ClickHouse | HTTPS 8443 | Publisher and read-only reader identities; no native 9000 listener needed for current HTTP application path |
| Driver/workers → Spark master | RPC 7077 | Spark authentication and encrypted transport; private dedicated trust domain |
| Master ↔ workers / executors ↔ driver | Fixed worker RPC 7078, driver RPC 7090, block-manager 7091 | Explicit pod-to-pod rules; fixed ports qualified with one executor per worker pod |
| Operators → Spark UIs/history | 4040/8080/8081/18080, private only if enabled | Authenticated proxy or controlled access; no unauthenticated public UI |
| Collectors → metrics | Prometheus 9090, node exporter 9100; other exporter ports explicitly configured | Private, no database/control secrets in labels |
| Cluster services | DNS TCP/UDP 53; approved time service; registry HTTPS | Narrow egress and recorded clock synchronization/error |

SeaweedFS master/filer/volume RPC and metrics ports must be explicitly rendered
for pinned 4.53 and allowed only between their designated pods. They are not S3
client endpoints. No broad node-port range is an acceptable substitute.

Spark security is not enabled by default. Use shared-secret RPC authentication
within this single trusted Spark domain and qualify Spark 4.1.3 RPC TLS, including
driver/executor traffic, independently of UI HTTPS. Do not silently fall back to
plaintext if a required path fails. Standalone shared-secret isolation is
unsuitable for mutually untrusted tenants.
[Spark 4.1.3 security](https://spark.apache.org/docs/4.1.3/security.html).

D02 must propagate Kafka security consistently through producer, metadata/topic
identity probes, replay, Spark Kafka options and health checks. Current bootstrap
configuration alone is insufficient. PostgreSQL JDBC and Python clients must
use equivalent verified TLS settings. TLS changes require deployment integration
tests; local plaintext evidence does not qualify this profile.

Separate service accounts for deployment initialization, acquisition, epoch
controller, driver, workers, publisher, reader and observability. Drivers retain
control/catalog authority; worker tasks receive no control DSN/catalog password.
Managed Spark executors legitimately need OWNER curated FileIO access under the
existing protocol; do not claim all executors are read-only. Staging workers
retain their separate restricted role. Runtime identities cannot create cloud
resources, administer the cluster or delete unrelated releases.

Use platform secret references and encryption at rest, or the provider's secret
manager if selected. Mount credentials read-only; do not put them in committed
configuration, manifests, run evidence, log output or rendered command previews.
Restrict pod exec and process inspection. Record secret references/versions, not
secret values. Rotate credentials at a controlled boundary and verify ongoing
frozen bindings before resuming; endpoint/configuration changes must not silently
reidentify a publication target. D02 adds non-root identities and volume
permissions compatible with the reference image, not privileged containers.

### 5.2 Persistent state and ownership

| State | Required durable boundary | Restart rule |
|---|---|---|
| Bronze bytes/manifests | SeaweedFS volumes plus filer metadata and registry binding | Read/checksum before reuse; no overwrite/delete cleanup |
| Iceberg Silver/Gold | All referenced data/metadata objects plus JDBC catalog | Preserve snapshot vector; per-table commits alone do not establish accepted generation |
| Registry/control/authorization | PostgreSQL durable volume or qualified managed service | Preserve ownership, intent, revisions, publication receipts and sequences |
| Acquisition landing/progress | Dedicated persistent volume and durable registration evidence | Resume bounded acquisition; don't reclassify incomplete download as registered |
| Epoch contracts/checkpoints | Per-epoch POSIX RWO PVC, one holder at a time | Same mount path/binding; sequential recovery helper may mount after driver stops |
| Kafka | Broker log/controller state on persistent volumes | Validate actual topic identity and offset availability; no reset-to-latest recovery |
| ClickHouse | Serving payloads, verification/activation tables and schema | Reconcile persisted authorization and marker; incomplete staging remains invisible |
| Grafana/configuration/evidence | Provisioning artifacts and required Grafana state; central logs/metrics | Reapply versioned dashboards without changing analytical definitions |
| Spark spill/executor files | Local disposable disk with measured limits | Never treat spill or worker-local files as accepted durable data |

RWO does not itself prove exclusive application ownership or correct locks.
Qualify cross-process locking, rename, attachment and recovery behavior for the
selected CSI driver. RWX is optional only if genuinely required and tested;
do not use hostPath for authoritative epoch state.
[Kubernetes persistent volumes](https://kubernetes.io/docs/concepts/storage/persistent-volumes/).

The controller records deployment UID, driver pod UID, Spark application and
executor identities and the existing owner token. A missing pod or expired claim
does not prove remote executors stopped. Before recovery/takeover, establish
stopped work and fence any surviving writer's network/storage authority. If that
cannot be proved, remain blocked. Neither automatic Job retries nor PVC detach
may fabricate a stopped-owner proof.

**Capacity admission limitation:** M06 claims currently expire after 30 minutes,
without renewal. Every admitted claimed computation must fit that boundary;
failure must remain fail-closed. A large historical workload that cannot fit is
blocked pending a separately reviewed M06 claim/recovery enhancement. D01 does
not change the lease or promise arbitrary-scale replay.

## 6. Backup, restore and recovery objectives

Propose the following **pilot objectives for approval**, not measured service
guarantees: PostgreSQL WAL RPO ≤15 minutes and service RTO ≤4 hours; object/filer
backup age ≤1 hour; coherent whole-pipeline recovery to the last verified
completed-epoch bundle; small-fixture restore-to-serving RTO ≤4 hours. The last
coherent bundle, not the PostgreSQL WAL interval, determines whole-pipeline RPO.
If a business requirement needs a tighter active-epoch RPO, redesign the backup
procedure explicitly before deployment approval.

Ordinary backups do not add Object Lock, retention enforcement or versioning
excluded by ADR-002. Retention periods and storage budget require owner input.
PostgreSQL base backups and WAL permit point-in-time database recovery; they
do not back up external Iceberg/S3 files.
[PostgreSQL 16 continuous archiving](https://www.postgresql.org/docs/16/continuous-archiving.html).

The first supported recoverable bundle is deliberately quiescent:

1. Pause epoch admission, registration promotion and serving changes; drain
   existing canonical/publication work. Verify completed operations, stopped
   owners and no uncertain producer/activation outcomes.
2. Back up control and catalog consistently, preferably as one PostgreSQL cluster
   backup, retaining the required WAL. Record all source selections, snapshots,
   accepted generations and authorization/activation identities.
3. Copy every referenced object and SeaweedFS filer metadata/volume state using
   coordinated storage snapshots while writers are quiescent. If the selected
   storage cannot produce a consistent set, stop the affected storage services
   during the backup window; do not copy changing volume files and call them a
   consistent backup. Back up closed POSIX execution state, configuration,
   image/dependency identities, evidence and recoverable secret references.
4. Verify checksums, catalog-to-object reachability and manifest closure before
   labelling the bundle recoverable. Record excluded active work and timestamps.

Restore into an isolated namespace and fresh serving database; never overwrite
the live environment as a test. Preserve bucket/key and catalog locations through
an isolated compatible endpoint; changing embedded object locations requires its
own reviewed migration. Verify canonical facts and Gold against the frozen
Bronze reference before export. Rebuild serving from accepted Gold using normal
authorization, not manual marker insertion. Reapply Grafana configuration.

If Kafka identity changed or retained offsets were lost, an old checkpoint must
fail. Recovery then requires the existing unfinished-work reconciliation or a
coherent completed bundle, followed by a newly bound transport/replay epoch.
Do not mark old work complete to bypass it. Restoring a database alone and
pointing it at arbitrary current object files is unsupported.

Ordinary service restart with intact volumes, controlled driver interruption,
broker/node loss, multi-zone failure and disaster restore are distinct claims.
Only tests actually executed may qualify each. Spark master HA, SeaweedFS filer
HA and replicated ClickHouse require additional qualification, not replica-count
changes presented as recovery evidence.

## 7. Capacity and cost profiles

These are **planning estimates**, not measured requirements or purchase advice.
The small E2E fixture does not establish historical capacity. Its ClickHouse
memory-limit error also prevents adopting local limits as cloud defaults.

| Profile | Starting envelope | Limits and purpose |
|---|---|---|
| Minimum distributed correctness | Managed control plane; one service node 8–16 vCPU / 32–64 GiB; two compute hosts each 4–8 vCPU / 16–32 GiB | Separate worker hosts; single Kafka, PostgreSQL, SeaweedFS and ClickHouse can share service pool for smoke tests. No service HA or distributed-storage durability claim. |
| Driver reservation | 2–4 vCPU / 4–8 GiB within service pool, or a separately budgeted driver node | Count once in total capacity; reserve before allocating database/serving memory. Validate Python/JVM overhead. |
| Experiment profile | Fixed independent service/storage resources; equal compute hosts at feasible 1/2/4/8-worker levels | Only run levels supported by real independent hosts, source partitions and resource budgets. Keep storage/serving allocation stable during E03. |
| Distributed stateful variant | Three Kafka brokers with declared replication/min-ISR; SeaweedFS master quorum and volume replication on at least three storage hosts | Requires actual replication placement and failure tests. A single filer metadata authority remains an availability limit until separately qualified. Extra hosts may share fixed stateful roles only with explicit interference budgets. |

For the experiment profile, separate ClickHouse and driver resources from
worker nodes. Provision node OS, daemon, monitoring and memory overhead before
summing pod requests; leave measured headroom for merges, downloads and spill.
Do not claim the lower service-node estimate fits every role without resource
arithmetic and load validation. A managed PostgreSQL service removes its compute
from that pool but adds an independent capacity/cost item.

Derive disk reservations from the selected workload before provisioning:

- Kafka bytes ≈ serialized input bytes/s × retained seconds × replication,
  plus indexes, replay overlap and headroom. Retention must exceed the declared
  interruption/recovery interval; partitions/IDs freeze before epoch admission.
- Object bytes include all original versions, retained Silver reconstructions,
  Gold generations, Iceberg metadata, backups, reference outputs and evidence.
  Full cumulative reconstruction increases both retained bytes and repeated I/O.
- ClickHouse bytes include retained publication payloads, active/previous copies,
  merge headroom and backups. Bound its working set using representative queries.
- Worker local disks must fit measured shuffle/spill peaks; acquisition landing
  must fit in-progress downloads and registration backlog.
- Network must sustain acquisition, Kafka, repeated object reads and shuffle;
  choose same-region private endpoints. Record observed bandwidth and cross-zone
  traffic rather than promising a throughput from interface speed.

Main cost drivers are worker-hours, repeated cumulative replay, persistent
volumes/IOPS, object copies/backups, Kafka replication, serving memory, private
network/cross-zone transfer, telemetry retention and managed-service fees.
There is no defensible precise cost or records/s guarantee yet. Before provider
selection obtain region/residency, currency/monthly budget, permitted interruption,
historical duration/feed selection, compressed and normalized byte samples,
daily archive growth, epoch cadence, retention and feasible experiment levels.
Repeated replay changes workload volume, not unique source coverage.

## 8. Observability contract for D04

Reuse platform logs/Prometheus where present. Otherwise prepare one
Prometheus-compatible collector stack with node/cgroup and Kubernetes state
metrics, existing Spark metrics/event logs and M09 pipeline collection. Use one
platform log agent; a pinned Fluent Bit-to-object-storage path is a fallback,
subject to backend qualification. Do not add a logging database by default.

Every run manifest carries deployment/epoch/domain IDs, mode, artifact and
configuration digests, UTC times, source coverage, topic IDs, worker placement
and resource limits. Correlate logs through source/batch/generation/publication
IDs. Keep high-cardinality per-source evidence in run files, not metric labels.

Collect acquisition discovery/registration lag, retry backlog and failures;
producer counts/barriers; **committed M06 offsets** versus Kafka high watermarks
(not just Kafka consumer-group offsets); source-completion progress; Spark
batch/stage durations; repair revision/backlog; Gold acceptance; authorization;
activation and first observed reader/Grafana freshness. Retain CPU, memory, disk,
network, pod placement, counter resets and scrape gaps. Failed reads are errors,
not zero lag or empty successful outputs.

Freshness distinguishes source event time, acquisition/registration time,
availability clock, processing time and first observed serving visibility.
Record clock error, polling intervals and measurement uncertainty. Do not claim
per-record end-to-end latency until identifiers/timestamps actually support it.
Export raw logs, metrics, manifests and query results for E01–E04; do not execute
the experiments during D01–D04 preparation.

## 9. Deployment validation contract

All infrastructure cases use identifiable, isolated resources and frozen
Bronze-reference fixtures; cleanup touches only resources they created. A
deployment qualifies only after recorded expected/actual comparisons pass.
Readiness means semantic connectivity and correct identities, not open TCP ports.

| Gate | Measurable acceptance | Repository preparation vs infrastructure evidence |
|---|---|---|
| V01 Runtime/configuration | Exact driver and remote worker Java/Python/dependency/artifact identities agree; incompatible bindings reject; image digests recorded | D02 local configuration tests; actual image startup and remote tasks on cluster |
| V02 Security | Valid identities connect over verified TLS; wrong role, invalid certificate and disallowed network paths fail; no secret appears in evidence | Local redaction/option tests; deployed positive/negative connectivity |
| V03 Persistence | Fixture hashes, catalog snapshots, topic IDs and accepted heads survive ordinary service/driver reschedule with preserved volumes; locks refuse concurrent holders | Local filesystem tests insufficient; selected CSI and actual services required |
| V04 Acquisition resume | Interrupt inside/between archives, restart from durable progress, and obtain exactly the frozen expected registrations; incomplete bytes remain unregistered; conflicts block admission | D03 supervised-state tests; deployed HTTP-to-Bronze execution |
| V05 Epoch admission | New candidate remains absent from running contract; successor includes cumulative canonical evidence and all retained M05 dependencies; changed topic/checkpoint/artifact rejects | Local planner rejection tests; native successor/recreation cases |
| V06 Transport/completeness | Duplicate delivery and producer retry preserve expected occurrence counts, cursor/barriers and completion digests; offset gaps fail | Existing native regressions reused, then deployed Kafka/Silver checks |
| V07 Ownership/recovery | Competing canonical writer refuses; ambiguous driver death never auto-releases ownership; recovery records stopped driver/executor proof | Local guard tests plus deployed process/remote-executor fencing evidence |
| V08 Frozen resume | Interrupt after Silver, during completion, partial Gold and accepted Gold before acknowledgement; recover same bindings with exact final facts/revisions and no duplicate effects | Existing M06 cases reused on cluster; ordinary restart does not establish infrastructure-loss resilience |
| V09 Successor continuity | Two cumulative epochs with new files and identity conflicts preserve prior snapshots, recompute retained endpoints and match independent reconstruction; no implicit alias/CP migration | New D03 integration gate; actual deployed sequential epochs required |
| V10 Gold/reference | Pinned Silver vector, complete generation, dependency revisions and all three Gold relations match Bronze reference using existing eligibility and tolerances | Existing canonical/M05 reference reused; deployed full-row/multiplicity comparison, including dirty and missing sources |
| V11 M07 cutover | Partial staging stays invisible; persisted authorization resumes in a fresh process; lost activation response retries preserve sequence; readers see only a complete old/new publication | Existing M07 native tests reused; actual deployed ClickHouse, empty baseline/burst case and superseded-input rejection |
| V12 Grafana | Datasource health, dashboard/API queries and visible fixture values resolve selected active scope/publication; successful empty output differs from unavailable/failed query | Existing M08 checks adapted to target; fresh deployed API/browser evidence required |
| V13 Monitoring | Known fixture counts reconcile with transport/completion/serving metrics; failed scrapes and counter resets are identifiable; timestamps and first-visibility observation interval recorded | Local collection/label tests; deployed service/node/resource samples and exported raw artifacts |
| V14 Backup/restore | Verified quiescent bundle restores into isolated storage/control/serving; full canonical/Gold/reader results match reference and missing objects fail closed; measured age/RTO meet approved pilot objectives | Manifest checks locally; real backups, new volumes/database and end-to-end restore required |

V10 uses the existing eligibility policy and numerical tolerances; disputed facts
and parser-only versus typed quarantine representations remain explicitly
reconciled, not silently excluded. V11's supported empty fixture has zero
baseline/burst rows and valid zero-population window rows; it does not invent an
all-three-relations-empty M05 contract. V12 must pin a publication across panel
queries or explicitly show the recorded refresh boundary.

Persistence and restart gates precede deployment correctness. Backup/restore is
a separate gate, not inferred from V03. Full broker/node/zone loss and the
separately specified coursework fault experiments require subsequent isolated
authorization and execution.
No performance, distributed HA or Phase 6 readiness follows from repository tests.

## 10. Decisions, dependencies and review checklist

### Proposed decisions for owner approval

1. Standalone-on-Kubernetes client-mode Python drivers, one trusted Spark domain,
   fixed workers and serialized applications initially.
2. Keep SeaweedFS and the exact reference runtime; conditionally managed
   PostgreSQL; no provider or replacement storage/service selected.
3. Full cumulative Silver reconstruction per epoch, retained Gold endpoint scope,
   stable serving domain and explicit final-generation cutover.
4. Single-holder persistent POSIX epoch state; no automatic owner takeover or
   checkpoint reuse across epochs. Security failures block deployment.
5. Quiescent recoverable bundles and the proposed pilot recovery objectives,
   subject to budget and retention approval.

### Questions requiring owner input

| Decision | Recommendation / impact |
|---|---|
| Budget, region/residency, cloud account/provider restrictions | Supply constraints before provider selection; compare managed Kubernetes/PostgreSQL offerings within them |
| Availability and recovery needs | Accept minimum profile's downtime for initial qualification, or fund separated/replicated stateful services; approve or revise pilot RPO/RTO |
| Source coverage, historical duration and epoch cadence | Start with bounded cumulative epochs and measured admission budgets; no promise of 15-minute processing cadence |
| Retention and scope growth | Retain admitted evidence/endpoints initially; choose storage/evidence/backup retention budgets without silently pruning analytical history |
| Experiment scale | Choose feasible host counts after budget; genuine 1/2/4/8 comparisons require those independent worker hosts |
| Access and credentials | Private/VPN Grafana initially; decide organizational identity provider, secret manager and administrator access |

The cumulative strategy and 30-minute claim bound are the principal deployment
risks. If desired coverage/cadence cannot fit them, stop admission and review the
specific contract/capacity limitation; do not quietly implement incremental
completeness carry-forward, scope pruning or a longer lease.

### D02–D04 implementation dependencies and acceptance

| Milestone | Essential work unlocked by approved D01 | Completion evidence |
|---|---|---|
| D02 packaging | One pinned driver/worker image path; service manifests/configuration; TLS/roles; port matrix; PVCs; initialization and resource validation | Repository validation/redaction tests plus explicitly pending image/cluster qualification; no claimed live deployment |
| D03 orchestration | Acquisition supervision; cumulative planner; immutable envelope; domain serialization; predecessor/completion checks; existing M06/M07 wrappers; explicit recovery and blocked-state reporting | Focused failure/admission tests; native two-epoch handoff/reference comparison and publication resume before operational use |
| D04 observability/recovery | Correlated metrics/log export, deployed-owner proof, coherent backup/restore procedures and V01–V14 evidence collection | Repository tests for collection/manifest logic; target infrastructure persistence, TLS, visibility and restore evidence |

Order: **owner reviews D01 → D02 reproducible runtime/security/storage packaging
→ D03 safe acquisition and epoch lifecycle → D04 observation/recovery integration
→ separate provisioning and deployment validation → separate Phase 6 readiness
assessment**. D03 planning can use approved interfaces before provisioning, but
cannot be called deployment-qualified until V01–V14's relevant native gates run.

Phase 6 still needs calibrated input pacing for E01, a reviewed measurement
boundary for E02 (M05 currently computes all three widths together), independent
worker placement for E03, and genuinely increasing source coverage for E04 data
volume. This deployment design does not resolve those experiment-specific gates
or substitute E04 for the mandatory fault/recovery experiments.

D01 is review-ready when its architecture alternative, continuity policy,
security/persistence boundaries, estimates, recovery objectives and validation
gates have explicit review outcomes. No approval of D02–D04 or infrastructure
execution is implied by this document. Truly continuous processing, historical
scope pruning, automatic source-resolution rebuilds, claim renewal, elastic
multi-tenant scheduling and infrastructure-loss HA remain separately reviewed
extensions, not hidden prerequisites implemented during D01.
