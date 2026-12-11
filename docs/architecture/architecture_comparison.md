# Architecture comparison

Status: **historical Phase 0 comparison; the owner has accepted Candidate A in [ADR-001](adr/ADR-001-spark-hybrid-baseline.md)**. Retained trade-offs and possible future reconsideration conditions are not an active implementation plan or a request to reopen the comparison. Candidate B is reference only. This is qualitative assessment, not benchmark evidence; resource ranges remain [provisional](recommended_architecture.md#provisional-resource-estimates).

| Criterion | A: Spark hybrid + lakehouse | B: Flink speed + Spark history | Assessment for this workload |
| --- | --- | --- | --- |
| Functional coverage | All R01–R22 covered by design, subject to tests | All R01–R22 covered by design, subject to tests | Tie on required functions |
| Streaming capabilities | Micro-batch arrival processing; exact bounded recomputation; more scan work | Native keyed state, timers/watermarks and incremental windows | B stronger for fine latency/state control |
| Historical analytics | Snapshot-addressed Silver/Gold and shared Spark functions | Efficient Spark scans of immutable committed generations | A simplifies correction/input-version management; B avoids table-format service |
| Processing correctness | Shared metrics, pinned input vectors, one canonical commit owner and conditional whole-window acceptance; implementation/tests pending | Two implementations and historical/live authority handoff; exact distinct state needs care | A reduces drift; fencing and unknown-commit recovery are explicit validation gates |
| Scalability | Repeated 24h scans and serial commits may dominate; exact 15m-cell optimization is a future measured path | Streaming state scales independently from batch; skew and checkpoint I/O remain limits | Relative capacity unmeasured; compare all windows at fixed resources |
| Fault tolerance | Checkpoints + canonical facts + durable Gold; idempotent custom sink required | Checkpointed state + Kafka transactional boundary; external serving still requires idempotency | Neither automatically guarantees end-to-end exactly once |
| Operational complexity | Kafka, Spark, object storage, catalog/ledger, serving, monitoring | Kafka, Flink, Spark, object storage, ledger/manifests, serving, monitoring | A one compute runtime; B one fewer catalog interface but extra engine |
| Development complexity | Shared batch functions inside micro-batches; publication and late repair | Cross-engine parity, state handling, baseline activation and handoff | A lower initial cost |
| Resource requirements | Repeated I/O and transient shuffle, persistent metadata/services | Resident Flink state plus Spark batch capacity | A easier to stage locally; both need larger final environment |
| Local feasibility | Small Spark batches and boundary tests in sequential sessions | Small Flink and Spark sessions separately; full parity tests more demanding | A better on 6.6 GiB RAM; neither full stack is assumed to fit |
| Kubernetes/cloud feasibility | Native Spark driver/executor deployment, stateful services and external storage | Flink lifecycle/state deployment plus Spark jobs and stateful services | Both feasible; availability and budget unconfirmed |
| Extensibility | New bounded metrics/history/backfills straightforward; native state optimization later | Complex event patterns and richer streaming joins/timers | Favor A for current analytics; B for stronger stream-specific requirements |

## Why not pure Kappa initially?

Replaying every historical rebuild through Kafka would exercise the same stream code but add broker traffic and state-bootstrap cost to a source already available as immutable files. Historical baseline calculation benefits from bounded scans. The coursework also explicitly requires distributed batch processing. A Kappa-oriented Flink design with bounded execution could satisfy that, but it would still need a credible historical analytical store, versioned baselines and replay-isolation design; it is not inherently simpler for this workload.

## Why retain a lakehouse option?

Versioned tables help identify exactly which cleaned input produced a baseline or corrected window. Plain Parquet with committed manifests is a credible simpler storage alternative, represented in B. The choice is not “Parquet versus Iceberg”: Iceberg typically organizes Parquet files and metadata. A table format does not replace an object store, a catalog, or a serving database.

## Preferred baseline after review

The owner has accepted A as the working baseline. Keep bounded recomputation initially, Iceberg subject to implementation-time compatibility validation, Kafka as transport and Bronze as archive. [Window computation](window_computation.md), [writer/publication coordination](data_flow.md) and [H1–H7 measurement hypotheses](../planning/experiment_plan.md#provisional-numerical-targets) retain the technical rationale. Acceptance is not measured proof of performance superiority.

## Flink reconsideration criteria

Open a Candidate B/Flink proof-of-concept proposal if either condition is evidenced:

1. With agreed distributed resources and complete representative inputs, **three matched runs** of A miss H2's p95 120s ready-to-query budget or H3's sustained 10× replay/lag budget because window recomputation/exact membership work is the measured bottleneck. First evaluate projection/pruning/compaction, intake/dirty-key batching and bounded repair scheduling (B1); assess whether exact 15m cells can meet the need within memory/storage/recovery limits. Record why those remedies failed or why a cell prototype would not address the bottleneck. Laptop OOM, insufficient source partitions or an underprovisioned object store alone do not satisfy this criterion.
2. A newly approved requirement needs native continuous timers, complex event patterns or a materially tighter per-record latency budget that the approved Spark micro-batch approach cannot demonstrate. Name the concrete operation/SLO and why the source cadence still makes it useful; richer features by themselves are not a migration requirement.

Reconsideration is not automatic adoption. Any Flink prototype must compare the same exact metrics, window endpoints, duplicate/late-data schedule, baseline versions and declared resource budget; meet the missed target and H1/recovery requirements; include historical/live reconciliation and external serving consistency; and justify the added engine, state operations and development burden. Adopt it only through a reviewed follow-on ADR. No such comparison has run.

Object-store/catalog compatibility failure triggers a storage/version review, not a Flink decision. Lack of multi-host access blocks distributed evidence and does not justify shrinking the architecture to a laptop-only system. No evidence currently satisfies a Flink reconsideration trigger.

Do not assign numerical weighted scores until the team agrees weights and gathers evidence. No measured throughput, cost advantage or recovery-time comparison exists yet.
