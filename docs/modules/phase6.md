# Phase 6 — Scalability experiments

Status: **design/documentation only, 2026-11-29**. No Phase 6 runner, monitoring
deployment, benchmark or distributed placement is implemented by this package.
M09 and M10 are incomplete. Existing local tests/timings are evidence of runnable
boundaries, not systematic scalability results. The [coursework problem](../../problem.md)
defines assignment scope alongside accepted repository decisions. Its mandatory fault
experiment and replay-visible emerging-event demonstration remain separate closure
requirements; the additional E04 volume experiment does not replace either.

## Scope and ownership

Measure input-rate, analytical-width, compute-worker and data-volume effects on the
accepted Spark hybrid system. Preserve [ADR-001](../architecture/adr/ADR-001-spark-hybrid-baseline.md),
[ADR-002](../architecture/adr/ADR-002-prototype-bronze-append-only.md),
[responsibilities](../architecture/component_responsibilities.md),
[publication/ownership](../architecture/data_flow.md) and
[analytical definitions](../project/business_problem.md). M05 remains metric authority;
M06 owns incremental/recovery execution; M07 owns accepted export; M08 reads serving
views. M09 collects evidence/audits without accepting canonical output. M10 provides
placement, resources, configuration and distributed execution evidence.

| Experiment | Primary question | Readiness prerequisite |
| --- | --- | --- |
| [E01 input throughput](../planning/phase6/E01-input-throughput.md) | Where does achieved progress stop keeping up with acknowledged input? | Calibrated pacing, continuous offset/resource and acceptance telemetry |
| [E02 window size](../planning/phase6/E02-window-size.md) | What does 15m/1h/24h exact computation cost? | Reviewed isolated-width measurement boundary and controlled history |
| [E03 scale-out](../planning/phase6/E03-scale-out.md) | How do independent workers change throughput/time? | M10 multi-node topology and placement proof; local containers insufficient |
| [E04 data volume](../planning/phase6/E04-data-volume.md) | How does genuine data growth change elapsed time/resources/storage? | Profiled, checksum-bound real data ladder and capacity budget |

No numeric throughput/latency/SLO target is adopted. A negative scaling result or
correctly observed saturation is valid evidence. Completion means reproducible,
correctness-qualified comparisons and honest limits, not an expected speedup.

The [2026-11-29 correctness audit](../verification/end_to_end_correctness_audit.md)
is PARTIALLY VERIFIED: independent retained-data/analytical/serving checks pass, but
installed Java differs from the native runtime pin and blocks fresh full-chain
verification. Resolve that gate and its scoped findings before benchmark admission.

## Authoritative documentation map

| Document | Owns | Depends on |
| --- | --- | --- |
| This overview | Scope, navigation, closure | Architecture, roadmap |
| [Methodology](../planning/phase6/methodology.md) | All common clocks, metrics, repetitions, validity and correctness rules | Existing contracts and official measurement references |
| [Artifacts](../planning/phase6/artifacts.md) | Proposed configuration/manifest/raw/results schemas and storage conventions | Methodology |
| [Instrumentation gaps](../planning/phase6/instrumentation.md) | Source-by-source existing/proposed collection and blockers | Actual M01–M08 source and verification reports |
| E01–E04 above | Independent experiment protocols; common rules incorporated by reference | Methodology, artifacts, relevant instrumentation |
| [Implementation roadmap](../planning/phase6/implementation-roadmap.md) | Dependency gates and unresolved decisions | All four specifications, M09/M10 |
| [Operations](../operations/phase6.md) | Future engineer workflow and known current commands | All package documents; no fictitious CLI |
| [Legacy experiment plan](../planning/experiment_plan.md) | Original H1–H7, optimization, fault and usefulness proposals | Preserved historical anchors |
| [Workload profiling](../planning/gdelt_workload_profiling.md) | Real-corpus selection/profile method | Source manifests and data model |
| [Coursework statement](../../problem.md) | Assignment scope, evaluation and Bronze clarification | Accepted ADRs determine implementation choices |
| [Working lessons](../../lessons.md) | Concise reminders from repository evidence | Authoritative documents above; no new requirements |

The new **E04 means data volume**. Legacy “Experiment 4” means fault recovery and
remains a separate preserved protocol for requirement R21. Legacy Experiment 2A is
an optional optimization investigation, not permission to replace bounded computation.
H1–H7 remain hypotheses and are not automatic Phase 6 acceptance thresholds.

## Existing evidence and limits

[Phase 3](phase3-verification.md) demonstrated bounded streaming/recovery/reference
parity. [Phase 4 real verification](phase4-real-verification-20261127.md) served 100,296
analytical rows from 8,559 real input occurrences in one quarter-hour. These are
different units: output rows are not input volume. Real baseline support was zero;
the separate deterministic corpus proved numerical scoring with eligible history.
Earlier [Phase 2 gaps](../../storage/docs/phase2-final-verification.md) remain recorded.
No representative historical qualification, multi-node scale or complete restore
claim follows. M07's real-data memory and Float64 failures inform controls, not a
performance extrapolation.

## Completion criteria

Each feasible experiment has frozen configuration/data/topology, complete raw telemetry,
declared repetitions, independent correctness PASS, reproducible derived tables and
a limitations-aware report. Missing worker levels or history are marked NOT_RUN or
qualified partial coverage, never fabricated. Final distributed E03 conclusions wait
for M10. A documentation-ready package does not make execution ready. Full coursework
closure also requires the separately documented recovery/deployment requirements.
