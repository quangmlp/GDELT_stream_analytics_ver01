# GDELT deployment readiness program — D01–D04

Status: **proposed implementation plan, awaiting approval**, 2026-12-04.
Transferred from the consolidated planning response at the owner's request. Saving
this plan does not approve implementation, provisioning, deployment or experiments.

**Recommendation: proceed with D01–D04 as a deployment-preparation program, with D01 approved first.** The application has a qualified local correctness baseline, but packaging, production epoch orchestration, monitoring, and multi-node operation remain incomplete.

This plan preserves continuous acquisition as a separate service and keeps M06 executions explicitly frozen. No application files or infrastructure were changed during the assessment.

For the proposed implementation order targeting the **first bounded multi-node
cloud execution**, see the [minimum cloud implementation roadmap](minimum_cloud_implementation.md).
It sequences foundation → first deployed pipeline → repeated operations →
operational qualification → Phase 6 readiness, and identifies A1 packaging as the
first approval unit. It does not approve implementation or replace the D01 design.

## 1. Current readiness and consolidated gaps

The [local E2E report](../verification/local_e2e_verification.md) establishes **PASS WITH QUALIFICATIONS** for the tested Bronze-to-ClickHouse lifecycle. It includes independent reference comparison, controlled recovery, dirty-row handling and empty-output activation. It does not establish deployment qualification, representative historical capacity, infrastructure-loss recovery, or fresh Grafana validation.

| Capability | Current classification | Required deployment work |
|---|---|---|
| Source acquisition and parsing | Implemented; scoped local verification | Supervised polling, durable scheduling, retry/backlog management |
| Remote Bronze registration | Implemented; locally verified | Persistent landing state, deployed credentials and storage qualification |
| Production epoch planning | Missing general operational interface | Validated selection, dependencies, identities and immutable execution envelope |
| Serialized canonical execution | Ownership/fencing implemented and locally verified | Deployment scheduler, admission checks and completion gates |
| Acquisition-to-epoch handoff | Primitives implemented; orchestration missing | Explicit eligibility cutoff and subsequent-epoch admission |
| Silver continuity and historical coverage | Existing mechanisms; handoff policy requires a decision | Define permitted reuse, reconstruction and cutover procedures |
| Kafka/checkpoint binding | Implemented; locally verified | Persistent paths, retention budgets, authentication and deployed restart verification |
| Gold dependencies and scope | Implemented for bounded executions | Validate every epoch against retained endpoints and training dependencies |
| M07 activation and ClickHouse consistency | Native local evidence exists | Deployed export, authorization, query and resource qualification |
| Deployment-aware recovery | Partially implemented | Driver/executor identity and stopped-work proof across nodes |
| Continuous operational measurements | Partial component evidence | Continuous collection, correlation, gap detection and central retention |
| M10 distributed deployment | Local Compose profiles exist; distributed packaging missing | Images, manifests, placement, persistent storage and operational controls |
| Deployment E2E through Grafana | Requires infrastructure | Repeatable deployed correctness, persistence and restart gate |
| Dynamic source admission into running M06 | Explicitly deferred | Separate architectural and execution-contract review |

Two implementation details materially affect the plan:

- [M06 freezes its inventory, clock and endpoints](../../processing/streaming/pipeline.py). A long-running process does not make those inputs dynamically extensible.
- Current processing uses a configurable Spark master, but still supplies local-oriented driver-memory, shuffle and UI settings. These require deployment configuration, not analytical changes. [Current factory](../../processing/streaming/job.py)

## 2. Recommended deployment architecture

Use **Kubernetes as the target infrastructure**, with separate service, driver and compute placement.

My initial recommendation is:

- Spark Standalone master/workers hosted on Kubernetes.
- Existing Python applications running in client mode from controlled driver jobs.
- Identical application/runtime images on drivers and workers.
- Private Kafka, PostgreSQL, object-storage and ClickHouse endpoints.
- Persistent POSIX execution state for current checkpoint/binding operations.
- Grafana consuming the existing read-only serving interfaces.

This is a recommended deployment profile, pending D01 approval. Spark Standalone provides explicit worker resource controls; Python applications require the appropriate supported deployment mode. Native Spark-on-Kubernetes is also viable, but introduces executor-pod/RBAC lifecycle integration that should be compared in D01 rather than implemented alongside a second launcher. [Spark Standalone documentation](https://spark.apache.org/docs/4.1.3/spark-standalone.html), [native Kubernetes deployment](https://spark.apache.org/docs/4.1.3/running-on-kubernetes.html).

| Component | Initial placement | Scaling and persistence |
|---|---|---|
| Acquisition supervisor | Small application service | Independent of Spark; persistent acquisition progress and landing state |
| Epoch controller/driver | Dedicated job placement | One canonical execution authority per control domain; persistent epoch state |
| Spark workers | Separate compute nodes | Independently scalable, with fixed resources for experiments |
| Kafka | Stateful service or compatible managed service | Persistent logs; partitions and retention chosen before epochs |
| PostgreSQL | Prefer managed where compatible | Separate control/catalog databases and roles; coordinated backups |
| Object storage | Managed S3-compatible service or existing SeaweedFS | Durable Bronze, curated files, metadata and evidence |
| ClickHouse | Separate stateful service | Persistent serving data; independent resource budget |
| Grafana | Application service | Persistent provisioning/state; read-only analytical credentials |
| Monitoring/logging | Existing platform facilities where available | Central collection plus portable raw evidence export |

Managed PostgreSQL and object storage can reduce operational work. Managed Kafka requires compatible authentication across Python producers, metadata clients and Spark; it is not currently a drop-in configuration. Managed Spark should not be assumed compatible with the exact runtime pins.

Compose remains a development profile, not distributed qualification.

### Infrastructure profiles

These are **initial planning estimates**, not measured capacity requirements.

| Profile | Suggested starting envelope | Purpose |
|---|---|---|
| Minimum distributed validation | Kubernetes control plane; one infrastructure pool around 8–16 vCPU and 32–64 GiB RAM; two independent compute nodes around 4–8 vCPU and 16–32 GiB each | Deployment smoke, correctness and two-node execution |
| Driver allocation | Initially reserve roughly 2–4 vCPU and 4–8 GiB, then validate | Avoid carrying the local 768 MiB driver setting into larger workloads |
| Scalable experiment profile | Separate storage/serving resources; equal compute nodes at feasible 1/2/4/8-worker levels | Controlled E03 comparisons after placement and resource qualification |

The minimum profile may share infrastructure services for cost reasons. It is **not an HA profile**, and shared services can become measurement bottlenecks.

Capacity must be calculated from workload profiles:

- **Kafka:** serialized input rate × retention duration × replication, plus overhead.
- **Object storage:** original archives, curated outputs, retained snapshots, repairs, references and evidence.
- **Worker disks:** measured spill, shuffle and temporary-file peaks.
- **ClickHouse:** projected rows, retained publications, merges and query working sets.
- **Network:** acquisition, Kafka transfer, object reads/writes and Spark shuffle.

The observed ClickHouse memory-limit incident means the small local service limits are not a deployment-sizing baseline. No defensible records/s or dataset-capacity promise exists yet.

For genuine multi-node experiments, workers must occupy independent hosts with recorded placement, equal resource envelopes, fixed worker counts and sufficient source/task parallelism. Merely increasing pod replicas is insufficient.

## 3. D01 — Deployment Design

**Objective:** settle deployment and operational decisions before packaging.

**Design deliverable:** [D01 deployment design](../architecture/deployment_design.md)
and proposed [ADR-003](../architecture/adr/ADR-003-frozen-epoch-kubernetes-deployment.md),
prepared on 2026-12-04 for owner review. D01 documentation was authorized;
architecture acceptance, D02–D04 implementation and infrastructure execution
remain separate decisions. The detailed D01 recommendations govern review of
the preliminary options in section 2; no proposed choice is accepted yet.

The design recommends Standalone-on-Kubernetes Python client drivers, retaining
SeaweedFS under ADR-002, cumulative reconstruction into fresh Silver per epoch,
retained Gold endpoint scope and explicit M07 final-generation cutover. It adds
security/persistence boundaries, proposed recovery objectives and deployment
validation gates V01–V14. It records the existing unrenewed 30-minute M06 claim
as an admission constraint, not an implementation change.

**Reuse:** accepted ADRs, current service versions, role separation, storage contracts, frozen M06 execution and existing Phase 6 specifications.

**Proposed work:**

- Select the initial Kubernetes/Spark launcher profile.
- Define service placement, private networking, authentication and access paths.
- Select managed versus self-hosted stateful services.
- Specify persistent volumes, checkpoint paths, backup boundaries and retention.
- Establish infrastructure estimates and workload-profiling prerequisites.
- Define the epoch handoff policy: Silver reuse, historical dependency coverage, Gold namespace and serving scope.
- Select central metrics/log destinations.
- Align future Phase 6 instructions with the requirement that experiments run on deployed infrastructure.

**Documentation scope:** D01 uses the architecture design and proposed ADR linked
above. M10 operational guides, deployment runbooks and Phase 6 preparation
updates belong to approved later milestones, not this design-only stage.

**Acceptance criteria:**

- Topology, responsibilities, ports, secrets and persistence are explicit.
- Estimates are separated from measurements.
- Every stateful component has an identified backup/recovery boundary.
- No implicit checkpoint migration, completeness carry-forward or automatic serving cutover.
- Essential decisions are approved; optional improvements are identified separately.

**Local validation:** configuration review, resource arithmetic, contract compatibility and threat/failure review.

**Infrastructure validation later:** storage semantics, network connectivity, actual versions, placement and capacity.

## 4. D02 — Deployment Packaging

**Objective:** package the existing modules into reproducible deployable artifacts.

**Reuse:** existing dependency pins, SQL initialization, service configurations, dashboard provisioning and module CLIs.

**Proposed changes:**

- Add application image recipes and immutable image/artifact manifests.
- Preserve the exact reference Java, Python, Spark, Scala and connector identities.
- Package application code and dependencies consistently for drivers and workers.
- Avoid runtime dependency downloads where practical.
- Add deployment manifests and a small configuration schema.
- Externalize endpoints, resource settings and local filesystem assumptions.
- Separate initialization credentials from runtime identities.
- Prepare idempotent initialization checks without silently resetting existing roles, passwords or data.
- Add readiness checks and persistence-preserving service lifecycle procedures.

Likely affected areas include a new `deployment/` package/assets directory, narrow configuration changes in `storage/spark.py` and `processing/streaming/job.py`, and generated provisioning based on existing serving files.

The current checkpoint implementation uses `Path`, file locks and local binding files. It cannot simply be pointed at an S3 URI. The selected persistent filesystem must support the required operations and access pattern. Kubernetes storage access modes alone do not establish application locking correctness. [Current locking](../../storage/local.py), [Kubernetes persistent volumes](https://kubernetes.io/docs/concepts/storage/persistent-volumes/).

**Acceptance criteria:**

- Rendered configuration contains no embedded secrets.
- Images and configuration have immutable identities.
- Driver/worker runtime and import checks are defined.
- Missing dependencies, invalid mounts and incompatible runtime settings fail clearly.
- Applying service updates does not implicitly delete persistent storage.

**Local tests:** configuration rejection cases, secret redaction, generated-resource checks, command construction, runtime-bundle integrity and preservation guards.

**Later execution:** image builds, image startup, cluster schema validation, mounted-volume tests and remote worker imports. Prepared recipes must not be labelled runtime-qualified before those checks run.

## 5. D03 — Operational Orchestration

**Objective:** provide continuous acquisition and controlled frozen-epoch execution without changing M06 semantics.

### Continuous acquisition

Add a supervisor around existing acquisition and registration:

- Persist polling intervals, attempts, source dispositions and restart position.
- Use bounded requests with retry/backoff and a declared delayed-source lookback.
- Validate and promote archives before declaring remote registration.
- Track discovered, registered, failed, conflicting and pending files.
- Stop safely and resume without resetting existing progress.
- Leave publication eligibility to the epoch planner.

The standalone incremental command includes publication behavior. The durable deployment path must deliberately use acquisition followed by M04 registration/publication rather than accidentally bypassing remote registration.

### Frozen processing/replay epochs

Add an operational envelope referencing the unchanged M06 contract:

- Epoch identity, mode and deployment identity.
- Explicit source versions and cutoff.
- Historical and correction dependencies.
- Artifact/runtime identities.
- Topic identities, publication epoch and initial offsets.
- Checkpoint path, clocks and window endpoints.
- Silver continuity policy.
- Gold/serving scope and publication policy.
- Completion evidence and recovery state.

The sequence should be:

```text
Acquire/register → select candidates → validate dependencies → freeze epoch
→ publish selected sources → execute M06 → verify accepted Gold
→ M07 verify/authorize/activate → verify serving → record completion
```

New files remain candidates for later epochs.

**Essential safeguards:**

- Reject delta-only plans that incorrectly reuse accumulated Silver.
- Derive history from M05 dependencies; a 24-hour training window can extend the dependency range beyond a simple “last 28 days” selection.
- Preserve explicit missing/degraded coverage rather than inventing completeness.
- Serialize canonical execution and reject unresolved owners or operations.
- Freeze partition policy before execution.
- Distinguish publication completion from committed consumption and accepted output.
- Define campaign-wide replay pacing using existing rate-control primitives; do not present per-file pacing as calibrated global offered load.

**Acceptance criteria:**

- Repeating preparation preserves immutable identities or rejects incompatible reuse.
- Failed, duplicate, delayed and conflicting inputs receive the documented dispositions.
- Existing epochs cannot be modified by newly acquired files.
- A successor epoch either satisfies its declared continuity policy or is rejected.
- Completion requires processing, Gold and serving evidence—not process exit alone.

**Local tests:** planner/state-transition tests, duplicate scheduling, interrupted acquisition, conflict rejection, clock validation, deterministic pacing tests and resume guards.

**Deployment tests later:** real acquisition, durable publication, multi-node processing, repeated epochs and approved handoff through ClickHouse/Grafana.

Automatic cross-epoch cutover and historical pruning remain excluded unless separately specified and approved.

## 6. D04 — Observability and Recovery

**Objective:** make deployed operation inspectable and recovery deliberate.

**Reuse:** existing SQL state, publication receipts, checkpoint logs, dispatcher records, Gold revisions and M07 authorization records.

**Proposed work:**

- Continuous acquisition/backlog and committed-offset sampling.
- Spark progress/event-log retention.
- Resource collection with pod/node/executor identities.
- Repair backlog and ownership status.
- Accepted-versus-active generation monitoring.
- Freshness and cohort/window latency with explicit clock definitions.
- Central logs and portable raw evidence export.
- Collector health, reset and missing-sample detection.

Use existing platform monitoring where available. A new monitoring stack is a D01 choice, not an assumed dependency.

**Recovery procedures must distinguish:**

- Ordinary restart of a stateless or stateful service.
- Resuming the same frozen epoch.
- Resolving an uncertain canonical owner.
- Rolling back application configuration.
- Restoring coordinated control/catalog/object/checkpoint state.

A local PID or lost connection is insufficient proof that remote executors stopped. Automatic owner release remains prohibited. ClickHouse serving can be rebuilt from accepted Gold, but that does not replace backups of canonical state.

**Acceptance criteria:**

- Measurements correlate deployment → epoch → source/publication → batch → generation → serving release.
- Kafka lag uses committed checkpoint offsets.
- Missing measurements produce explicit gaps, not zeros.
- Recovery cannot bypass owner, artifact or binding checks.
- Restart/restore procedures identify prerequisites, protected data and verification steps.

**Local tests:** offset decoding fixtures, counter/reset cases, redaction, collector failures, manifest validation and refusal of unsafe recovery.

**Deployment tests later:** continuous collection, clock uncertainty, observer overhead, restart continuation, coherent backup/restore exercises and separate infrastructure-loss qualification.

## 7. Sequence and approval gates

```mermaid
flowchart TD
    A[D01: Approve topology and operational contracts]
    B[D02: Packaging and configuration]
    C[D03: Acquisition and frozen-epoch orchestration]
    D[D04: Observability and recovery tooling]
    E[Pre-provisioning preparation review]
    F[User provisions target infrastructure]
    G[Deployed persistence, multi-node and E2E validation]
    H[Separate Phase 6 readiness assessment]

    A --> B --> C --> D --> E --> F --> G --> H
```

Metric and epoch schemas should be agreed during D01; D04 collector work can develop alongside D03 once those interfaces are stable.

Prefer one operational entry point, provisionally `python -m deployment`, with grouped deployment, acquisition, epoch, replay, inspection and evidence commands. Names remain proposed. Dry-run/plan behavior should precede mutating actions, and destructive cleanup should not be part of ordinary operation.

## 8. Essential decisions, deferred work and readiness

**Decisions required in D01:**

- Infrastructure/provider, region, budget and available independent nodes.
- Spark launcher and supported node architecture.
- Stateful-service ownership and compatible versions.
- Persistent execution-state filesystem.
- Silver continuity and Gold/serving handoff policy.
- Retention, backup, recovery objectives and monitoring destination.
- Isolation of live acquisition from controlled experiments.

**Deferred:** dynamic source admission, checkpoint migration, automatic completeness carry-forward, rolling historical pruning, automatic canonical failover, new analytical semantics and unrelated infrastructure replacements.

| Experiment | Readiness after preparation |
|---|---|
| E01 throughput | Prepared only after global pacing and collection exist; deployed calibration and correctness gates still required |
| E02 window size | Remains blocked for isolated-width claims until the separately reviewed M05 diagnostic boundary exists |
| E03 scale-out | Requires actual independent-node placement, matched resources, suitable parallelism and distributed correctness evidence |
| E04 volume | Requires profiled, genuinely distinct real inventories, storage budgets and deployed reference comparisons |

Before provisioning, the repository can contain the packaging, templates, operational CLI, planners, collectors, runbooks and validation procedures. It cannot yet contain evidence that the target deployment works.

**Recommended next approval: D01 only.** Its output should settle the deployment profile and epoch handoff policy before D02–D04 implementation begins. No provisioning, deployment, Phase 6 execution, commit or push is authorized by this plan.
