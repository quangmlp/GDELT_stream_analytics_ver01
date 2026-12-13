# Project Goals — Global News Event Stream Analytics with GDELT

## 1. Purpose

Build a reproducible distributed Big Data platform that uses GDELT global-news data to identify emerging events and significant changes in global news attention with low processing latency and correct recovery behavior.

The project is primarily about **streaming, event-time windows, latency, processing semantics, and recovery**. It is not a general-purpose data platform and should not grow beyond what is needed to demonstrate those goals.

The authoritative coursework problem statement defines the assignment requirements. This file is a concise project-level north star; it does not replace the problem statement, accepted ADRs, or detailed architecture documentation.

## 2. Required Outcomes

The finished system must demonstrate the following capabilities:

1. **Reproducible data acquisition**
   - Acquire a meaningful historical GDELT dataset.
   - Continue with incremental updates or replayed updates representing a stream.
   - Preserve source provenance and make inputs reproducible.

2. **Layered data management**
   - Preserve received raw input in an immutable Bronze lifecycle.
   - Normalize and validate data in Silver.
   - Produce versioned analytical outputs in Gold.
   - Preserve lineage between source files, ingestion runs, processing versions, and analytical outputs.

3. **Windowed analytics**
   - Support 15-minute, 1-hour, and 24-hour analytical views.
   - Provide event counts by country and time, event-category distribution, emerging themes/entities, media-attention trends, and geographical concentration.
   - Detect bursts relative to historical baselines.
   - Answer the central analytical question: **Which topics increased most strongly in the latest window relative to historical behavior?**

4. **Serving and demonstration**
   - Serve historical and near-real-time analytical results through the accepted serving layer.
   - Provide a Grafana dashboard that presents computed results without redefining analytical logic.
   - Demonstrate an emerging event becoming visible during a replay or incremental run.

5. **Correctness and recovery**
   - Define event-time, window, late-data, replay, duplicate, offset, checkpoint, and recovery behavior.
   - Measure end-to-end latency and input freshness.
   - Run fault-injection experiments and report observed loss, duplication, recovery time, and processing semantics.
   - Do not claim exactly-once behavior solely because checkpoints are enabled; evaluate the complete source-to-sink path.

6. **Distributed deployment and measurable performance**
   - Deploy and qualify the system on Kubernetes or cloud. A single-machine Docker Compose deployment is not sufficient evidence of the assignment's distributed deployment requirement.
   - Measure throughput, processing latency, Kafka lag, resource use, window-size effects, and scale-out behavior.
   - Demonstrate scale-out using genuinely independent nodes when making multi-node claims.

Aim for a representative workload, preferably within the coursework's suggested 20–100 GB range where feasible. If resource or time constraints require a smaller workload, justify it using the actual dataset characteristics, record volume, ingestion rate, processing complexity, joins, and experiment design. Do not inflate or invent workload measurements.

## 3. Accepted Architecture Direction

Follow the repository's accepted ADRs and architecture documents. The current approved direction is B′, continuous slot-incremental Spark
([ADR-008](docs/architecture/adr/ADR-008-continuous-slot-incremental-spark.md), accepted 2026-12-11, not yet
implemented):

```text
GDELT acquisition (lastupdate polling, masterfilelist gap recovery)
                 |
     Immutable Bronze (GCS)  ───────────────► Spark batch (historical bootstrap, reconciliation)
                 |                                         |
               Kafka                                       |
                 |                                         v
   One long-running Spark Structured Streaming ──► Iceberg Silver / Gold (GCS)
                                                           |
                                                  ClickHouse serving
                                                           |
                                                        Grafana
```

Supporting components are PostgreSQL (Iceberg JDBC catalog and the slot ledger) and GKE. SeaweedFS serves only the
legacy frozen-epoch path. It is retired after GCS Iceberg qualification and migration.

Architecture boundaries:

- Historical bootstrap reads Bronze directly and completes before live streaming starts. Incremental data travels
  through Kafka. Both use the same Spark transformation code and the same Silver/Gold tables, with a serialized writer.
- Near-real-time is an end-to-end pipeline property. The project-level objective is source-ready-to-dashboard
  p95 ≤ 120 s; it is not demonstrated yet. Do not create a separate real-time path: no Flink, no dual-sink, no Gold
  logic in ClickHouse.
- Frozen processing epochs (ADR-003) remain only for migration and experiments.
- Bronze preserves original received input. Silver and Gold are derived, versioned data with their own correction and
  recovery rules.
- The assignment's reference architecture is not a mandate to use every named technology. Follow accepted ADRs rather
  than adding alternatives for appearance.

This summary is intentionally high-level. Concrete interfaces, configuration, data contracts, and operational behavior belong in the relevant architecture and module documentation.

## 4. Definition of Project Completion

The project is complete only when all applicable outcomes below are supported by reproducible evidence:

- [ ] Historical and incremental/replay acquisition work and preserve provenance.
- [ ] Bronze, Silver, and Gold lifecycle and data contracts are verified.
- [ ] Required 15m/1h/24h analytics and baseline-relative burst/topic ranking are validated against a correctness reference.
- [ ] ClickHouse serving and Grafana dashboard demonstrate the required analytical views.
- [ ] End-to-end latency and freshness are measured under a documented workload.
- [ ] Kubernetes/cloud deployment runs the intended distributed components; multi-node claims are backed by independent-node evidence.
- [ ] Throughput, window-size, and scale-out experiments are complete and reproducible.
- [ ] At least one meaningful fault-injection/recovery experiment is complete, with loss/duplication and recovery semantics analyzed.
- [ ] A report and demonstration distinguish measured facts, interpretation, estimates, and limitations.
- [ ] Operational instructions, architecture decisions, and verification evidence are maintained in the repository.

A local happy-path run is useful development evidence, but it does not by itself prove cloud readiness, distributed scalability, or fault tolerance.

## 5. Execution Roadmap and Cloud Boundary

Work in this order unless repository evidence or an explicitly approved decision establishes a reason to change it.

### A. Local correctness and deployment integration

- Preserve and verify the existing local prototype through the serving/dashboard path.
- Complete source integrity and reproducible application-image qualification (C4/A1), including actual Bronze-to-Silver-to-Gold storage writes and read-back from the application image.
- Complete and locally qualify the deployment preparation/contract, reference-processing, verification, and evidence-collection paths (B1/B3/B2).
- Keep integration tests targeted; do not run every local service when a test needs only a subset.

### B. Cloud foundation — first cloud provisioning stage

Only after the local integration gates above are ready should the project move to cloud infrastructure qualification (Stage A): registry, Kubernetes cluster, networking, persistent storage, service deployment, TLS, Spark connectivity/security, and multi-node placement.

Cloud resource creation, paid services, image publication, and other externally visible or cost-incurring actions require explicit owner approval. Do not provision cloud resources as an incidental part of local implementation.

### C. Cloud end-to-end qualification

After the cloud foundation passes, run a controlled historical end-to-end workload and verify ingestion, storage, Spark processing, reference results, Gold publication, ClickHouse serving, Grafana, and retained evidence. Then qualify continued incremental acquisition and successive frozen processing epochs.

### D. Experiments and final report

Once correctness and deployment readiness are established, run the quantitative experiments: throughput, data volume, worker count, window size, latency, resource utilization, and fault injection/recovery. Keep experiment manifests, commands, configuration, dataset checksums, topology, and raw results.

**Current boundary:** work is still in local qualification. Do not assume that the project has been deployed to cloud. Do not start cloud setup until the local gates are ready and the owner authorizes it.

## 6. Scope Boundaries — Avoid Overthinking

Use this rule:

> **Build what is required to demonstrate the project goals. Do not build what is merely interesting to have.**

- Prioritize correctness and recovery before performance tuning and scale-out claims.
- Do not reopen an accepted architecture decision without concrete implementation evidence, an unmet requirement, or a material operational risk.
- Do not add a technology, service, abstraction, security mechanism, or deployment layer solely because it is popular or theoretically attractive.
- Do not create parallel pipelines or duplicate implementations when the accepted architecture already provides the required behavior.
- Machine learning is optional/stretch work. It must not displace mandatory ingestion, analytics, distributed deployment, experiments, or recovery evidence.
- Do not split ordinary implementation into excessive subphases or produce architecture documents that do not resolve a real decision.
- Prefer a working implementation and measurable evidence over repeated planning, speculative optimization, or documentation expansion.
- Once a scoped milestone meets its acceptance criteria, record its evidence and move forward. Reopen it only when new evidence justifies doing so.

## 7. Document Authority and Change Control

Use the documents for distinct purposes:

| Document | Authority / purpose |
|---|---|
| Coursework problem statement | Authoritative assignment scope, mandatory requirements, evaluation criteria, and stated clarifications. |
| `GOALS.md` | Concise project outcomes, completion boundary, roadmap, and non-goals. It summarizes but does not override other authorities. |
| `AGENTS.md` | Shared working instructions for coding agents that support this convention, including Codex. |
| `CLAUDE.md` | Claude Code entry point; imports the shared `AGENTS.md` and adds only Claude-specific guidance. |
| Accepted ADRs and architecture documents | Authoritative technical decisions, architecture, contracts, and component responsibilities. |
| Module and operations documents | Implementation behavior, interfaces, configuration, and runbooks. |
| `lessons.md` | Short, evidence-backed reusable lessons learned during implementation and verification. It is not a task log or a substitute for ADRs. |

If documents conflict, do not silently choose one or rewrite the others. Identify the conflict and recommend an explicit resolution. Approved ADRs govern technical choices unless formally superseded. The problem statement governs coursework requirements.
