# ADR-003: Kubernetes deployment with explicit frozen epochs

- Status: **Superseded as the live processing model** by
  [ADR-008](ADR-008-continuous-slot-incremental-spark.md) (2026-12-11). Accepted 2026-12-09.
  - **No longer normative for live processing:**
    - frozen cumulative epochs;
    - per-epoch Silver namespaces;
    - the epoch chain of manual Jobs;
    - in-line reference rebuilds;
    - whole-generation serving.
  - Frozen epochs stay available for migration, experiments and the legacy attempt-9 deployment until B′ passes
    qualification (ADR-008 A2).
  - **Still valid as deployment facts:** GKE, Spark Standalone on Kubernetes, and Amendment 1 (guarded image update).
  - The original text below is unchanged, and the heading "Proposed decision" is kept for history.
- Date: 2026-12-04 (proposed); 2026-12-09 (accepted).
- Decision owner: project owner/user.
- Approval evidence: in the 2026-12-07/08 sessions the owner approved cloud provisioning
  and the live Stage A deployment that implements this architecture. On 2026-12-09 the
  owner explicitly asked to mark this ADR Accepted if its content matches the approved
  deployment. See "Acceptance record" below.

## Context

The local E2E gate passed within its documented scope. M10 still supplies local
Compose services, not distributed packaging or production epoch supervision.
M06 freezes sources, clocks, artifacts and transport/checkpoint identities.
Its completion map cannot implicitly certify old Silver from a delta-only source
selection. Canonical ownership spans the control domain. Gold dependency scope
retains accepted endpoints; M07 separates acceptance, verification, authorization
and activation. ADR-001 and ADR-002 remain authoritative.

Evidence, topology, security, capacity estimates and acceptance gates are in the
[D01 design](../deployment_design.md), especially sections 1, 4, 5 and 9.

## Proposed decision

Use Spark Standalone on Kubernetes with client-mode Python driver jobs and
identical pinned driver/worker runtime images. Place workers on independent
compute hosts, initially serialize Spark applications, and retain the current
SeaweedFS/PostgreSQL/Iceberg/Kafka/ClickHouse/Grafana boundaries. Prefer a managed
Kubernetes control plane and conditionally managed PostgreSQL; select no provider.

Supervise acquisition independently. Each subsequent processing epoch freezes
the domain's cumulative admitted canonical population, reconstructs a fresh
Silver namespace, preserves retained Gold endpoints in its stable Gold namespace,
and publishes only its final verified generation through existing M07 steps.
Do not migrate checkpoints, infer completeness or dynamically admit files.

Persist POSIX execution state on single-holder volumes. Recovery requires proof
that prior writers stopped, not automatic pod retries. Back up a verified
quiescent cross-system bundle; do not equate database recovery with recovery of
Iceberg objects or serving state. Require private authenticated/TLS service paths.

## Alternatives

- **Native Spark Kubernetes:** Python-compatible and useful for executor-level
  scheduling; defer because pod/RBAC/dependency lifecycle adds a second new
  integration boundary without resolving application recovery by itself.
- **Compose-only:** retain for local development; insufficient for multi-node
  deployment qualification.
- **Delta-only shared Silver:** does not establish old source manifests and
  completion evidence under the existing consumer contract; reject as default.
- **Cumulative replay into shared Silver:** possible optimization, but requires
  separate timestamp/reference, source-resolution and handoff qualification.
- **Recent-history-only rebuild:** may lose identity/conflict context and retained
  corrections; not a transparent successor population.
- **Managed S3/managed Spark replacement:** not presumed compatible or approved;
  SeaweedFS retention follows ADR-002 and exact runtime remains unchanged.

## Consequences and limits

The first profile favors reproducibility and explicit recovery over elastic
multi-tenancy. Cumulative replay and endpoint retention grow storage and compute
cost. M06's unrenewed 30-minute claims limit admissible claimed computations;
large workloads may require a separate contract review. Single service/master
instances are not HA. Cross-epoch handoff, TLS, remote workers, persistent volumes
and restore must pass the design's deployment gates before operational claims.

Provider, budget, coverage/cadence, retention, availability/recovery objectives
and access policy require owner input. This proposal does not supersede accepted
ADRs, change analytical definitions or authorize dynamic source admission.

## Acceptance record (2026-12-09)

The decision matches the deployed and approved architecture:
- Spark Standalone on GKE with client-mode Python driver Jobs;
- identical digest-pinned driver/worker images;
- two worker hosts with required anti-affinity, and serialized Spark applications;
- the unchanged SeaweedFS/PostgreSQL/Iceberg/Kafka/ClickHouse/Grafana boundaries;
- a managed Kubernetes control plane;
- frozen epochs with a fresh Silver namespace per epoch, publication only through M07,
  and no checkpoint migration;
- single-holder (RWO) execution volumes, no automatic retries (`backoffLimit 0`), and
  private TLS/mTLS service paths.

Notes, none of which changes the decision:
- **Provider:** "select no provider" was superseded by the owner's later, separate
  choice of the GCP Free Trial two-node profile, recorded in
  `docs/planning/gcp_feasibility_assessment.md` and the deployment foundation guide.
- **PostgreSQL:** it is in-cluster, as the proposal allowed ("conditionally managed").
- **Backups:** the quiescent cross-system backup bundle is **not implemented**
  (roadmap D3, out of the current scope). No backup or restore capability is claimed.

**ADR acceptance is not task acceptance.** Accepting this ADR accepts the
architecture. It does **not** accept any roadmap task. The Stage A tasks (A1 to A6)
remain governed by their own acceptance criteria and status in
`docs/planning/minimum_cloud_implementation.md` §8, where Stage A is still **OPEN**.
ADR-004 changes the validation and identity contracts used within this architecture.


## Amendment 1 — guarded in-place application-image update (accepted 2026-12-09)

**Context.** Stage C needs new deployment code on the live deployment (attempt 8). `apply`
refuses any change to the namespace's configuration fingerprint ("explicit reviewed
update required"). The only previous path was retiring the deployment, which would
delete its volumes and active publication.

**Decision.** Add one narrow, reviewed update path: `deployment update-image`.
- **What may change:** only `images.application`. The processing artifact
  (`application_artifact`) must stay equal, so every frozen epoch's contract remains
  valid under the new image. Any other configuration change still requires a new
  deployment.
- **Proof of what is running:** the live configuration record (ConfigMap
  `gdelt-config`) must match the namespace fingerprint and deployment label.
- **Rendered change:** limited to the namespace annotation, `gdelt-config`,
  `spark-master` and `spark-workers`.
- **Quiescence:** no unresolved Job and no running Job pod.
- **Execution:** apply only those objects; the master recreates; workers (OnDelete)
  are replaced one at a time, and required anti-affinity keeps them on separate
  nodes. Worker registration is confirmed afterwards with the probe Job.

**Consequences.**
- Services, volumes, data, topics, checkpoints and publications are untouched.
- Evidence of earlier runs records the earlier image; later runs record the new one.
  `collect` shows both.
- Frozen epochs stay bound to their processing artifact, never to an image tag.

**Approval evidence.** Owner choice "Add guarded image update" during Stage C planning
(2026-12-09), with the bounded live acquisition window for C1.
