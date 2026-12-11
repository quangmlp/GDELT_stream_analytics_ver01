# Problem Statement — Global News Event Stream Analytics with GDELT

> **Purpose:** This document is the authoritative coursework problem statement and scope reference for the project. Use it alongside the repository's architecture decisions, component responsibilities, roadmap, and module documentation. If an implementation choice is not specified here, consult the existing approved architecture rather than inventing a new requirement.

## 1. Project Overview

**Project:** Global News Event Stream Analytics with GDELT  
**Focus:** Streaming, window processing, latency, and processing semantics  
**Recommended level:** Advanced

### Background

Global news is a high-velocity, heterogeneous stream in which events, organizations, locations, and themes change continuously. GDELT provides event, mention, and knowledge-graph data in frequent updates, making it suitable for studying stream ingestion, time windows, incremental computation, and near-real-time serving.

### Business Question

How can a distributed streaming platform identify emerging events and significant changes in global news attention with low processing latency and correct recovery behavior?

## 2. Dataset

Use **GDELT 2.0 Events** and optionally **Mentions** and/or the **Global Knowledge Graph (GKG)**.

The project should use:
- A historical period large enough to support batch analysis and historical baselines.
- Newly ingested or replayed updates to represent a stream.

Official source: [GDELT Data Portal](https://www.gdeltproject.org/data.html)

The selected feeds, historical coverage, dataset snapshots, and limitations must be documented. Do not imply that optional feeds are mandatory unless the project architecture explicitly adopts them.

## 3. Minimum System Requirements

The system must provide:

1. **Automated ingestion:** Retrieve GDELT files and publish their records into Kafka or an equivalent message system.
2. **Storage layers:** Maintain immutable raw data, normalized Silver/curated data, and aggregate Gold data.
3. **Streaming processing:** Use Spark Structured Streaming, Flink, or an equivalent framework, with multiple time windows.
4. **Analytical storage and serving:** Support historical analytical storage and a near-real-time query/serving layer.
5. **Dashboard and operational qualification:** Provide a live or replay-driven dashboard, end-to-end latency measurement, and failure/recovery testing.

These are system-level requirements. The implementation may divide them across modules and services according to the approved architecture.

## 4. Reference Architecture

The assignment's reference baseline is:

**GDELT → Kafka → Spark Structured Streaming/Flink → Iceberg → ClickHouse/Druid → Grafana/Superset**

The system combines historical data with simulated live updates.

This is a reference architecture, not a requirement to use every named technology. Follow the repository's accepted architecture decisions and record any approved substitutions. Do not introduce alternative infrastructure solely to imitate the reference diagram.

## 5. Mandatory Analytics

The analytical system must support:

1. Event counts by country and time, plus event-category distribution.
2. Top emerging themes/entities and media-attention trends.
3. Geographical concentration and rolling views over:
   - 15 minutes
   - 1 hour
   - 24 hours
4. Burst detection relative to a historical baseline.
5. A function answering:

   **Which topics increased most strongly in the latest window relative to historical behavior?**

The definition of each metric, its grain, time semantics, denominator, baseline, and treatment of missing/zero values must be documented. Dashboard components should present computed results rather than silently redefining analytical logic.

## 6. System Experiments

The assignment identifies the following experiment areas.

### 6.1 Throughput

Increase replay/input rate and measure:
- Input records/s.
- Processing rate.
- Kafka lag.
- Resource utilization.

### 6.2 Window Size

Compare short, medium, and long windows and quantify:
- Processing latency.
- Resource trade-offs.

The required analytical windows include 15-minute, 1-hour, and 24-hour views.

### 6.3 Scale-out

Run the same stream workload with different worker counts and measure the effect on throughput and processing latency.

A scale-out claim must identify what counts as a worker and establish whether workers execute on genuinely independent nodes. Multiple processes or containers on one host alone do not demonstrate multi-node scalability.

### 6.4 Failure and Recovery

Terminate a stream worker or consumer and investigate:
- Lost records.
- Duplicate records.
- Checkpoint restoration.
- Offset behavior.
- Recovery time.

Explicitly discuss the observed processing semantics. Do not claim exactly-once behavior merely because checkpointing is enabled; describe the guarantees and limitations of the complete source-to-sink path.

## 7. Stretch Goals

Where time and resources permit, investigate:

- Spark Structured Streaming versus Flink.
- Exactly-once versus at-least-once behavior.
- Event time versus processing time.
- Watermarks and late data.
- Automated topic-burst alerts.

Stretch goals must not displace the minimum requirements without an explicit scope decision.

## 8. Deliverables

The project must provide the common project deliverables, including:

- A streaming throughput/latency report.
- Checkpoint and recovery evidence.
- A demonstration in which an emerging event becomes visible on the dashboard during replay.

The report should distinguish measured evidence from interpretation, state the workload and environment, and disclose limitations.

## 9. Evaluation Criteria

| Criterion | Weight |
|---|---:|
| Architecture and streaming design | 15% |
| Ingestion pipeline | 15% |
| Storage and data model | 10% |
| Streaming processing correctness | 20% |
| Analytics | 10% |
| Throughput and scalability experiments | 15% |
| Fault tolerance and recovery analysis | 10% |
| Dashboard, report, and presentation | 5% |
| **Total** | **100%** |

## 10. Clarification: What “Immutable Raw Storage” Means

For this project, **immutable describes the data-management behavior of the raw/Bronze layer**. It does not, by itself, require a complex worker-to-worker permission system, nor does it mean that every file in the entire platform can never be deleted under any circumstances.

The intended principle is:

- Preserve ingested source data as the original evidence of what was received.
- Do not routinely edit raw records in place to correct parsing, normalization, or analytical errors.
- If parsing rules or downstream logic change, reprocess the preserved raw input and write a new or explicitly versioned derived result.
- Keep provenance that connects derived Silver/Gold outputs to their source files, ingestion runs, and relevant processing versions.
- Treat Silver and Gold as derived datasets with their own commit, replacement, correction, retention, and recovery rules. Their lifecycle is not identical to Bronze.

### What immutability does not automatically require

Unless a separate security, governance, or operational requirement says otherwise, this coursework requirement does **not** automatically imply:

- Per-worker ACLs preventing workers from modifying one another's files.
- A special distributed locking system for every raw object.
- WORM hardware or object-lock retention.
- A rule that administrators can never delete data.
- Applying the same append-only rule to every derived table and every storage layer.

Access control is a separate concern: permissions determine **who is allowed to perform an operation**; immutability determines **which data-management operations are part of the normal lifecycle**.

Deletion may still be needed for retention policies, legal obligations, security incidents, or storage administration. Such deletion should be an explicit, controlled lifecycle operation, not an ordinary way to revise ingested source records.

### Relationship to Lambda architecture

Immutable raw storage is **not exclusive to Lambda architecture**. It is a general data-engineering principle used in data lakes, lakehouse/medallion designs, replayable ingestion pipelines, and event-oriented systems.

For this project, the practical interpretation is simply:

**Bronze preserves source input; Silver normalizes and deduplicates it; Gold contains versioned analytical outputs.**

This does not require adopting Lambda architecture or maintaining separate batch and speed implementations. The project can use its approved Spark-hybrid architecture while preserving raw input for replay, audit, and reproducible rebuilds.

## 11. Guidance for Repository Work and Codex

When using this document:

1. Treat Sections 1–9 as the coursework problem and evaluation scope.
2. Treat Section 10 as the project's clarification of the immutable raw-storage requirement.
3. Use the repository's accepted ADRs, `docs/architecture/component_responsibilities.md`, and `docs/planning/development_roadmap.md` to determine implementation ownership and sequencing.
4. Do not reinterpret a minimum requirement as a mandate for a particular technology when the assignment allows equivalents.
5. Do not claim a requirement is fully satisfied solely because a local happy-path demonstration works. Record the scope and evidence of each acceptance.
6. Keep deferred qualification gaps visible; do not silently mark them complete.
7. Do not add architecture, security, or infrastructure complexity unless it is justified by a stated requirement, a concrete correctness dependency, or an approved design decision.
8. If this document and an accepted architecture decision appear inconsistent, report the discrepancy and request/recommend an explicit resolution. Do not silently rewrite either source.

---

**End of problem statement.**
