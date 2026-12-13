# Architecture patterns and candidates — Phase 0.2

Status: retained Phase 0 design history and diagrams. **Candidate A is now the accepted working baseline** under [ADR-001](adr/ADR-001-spark-hybrid-baseline.md). Candidate B remains a documented alternative only; no parallel implementation or new comparison is planned. The current [baseline summary](recommended_architecture.md), [data contracts](../data/preliminary_data_model.md) and [roadmap](../planning/development_roadmap.md) take precedence over discovery-era proposal wording below.

## Patterns considered

Lambda and Kappa describe computation/reprocessing paths; lakehouse describes durable table/storage organization. They are not mutually exclusive categories.

| Pattern | Components, historical path and storage | Streaming path and serving |
| --- | --- | --- |
| Lambda | Immutable archive → separate distributed batch computation → authoritative historical views | Broker → speed processor → provisional views; serving selects/merges historical and recent coverage |
| Kappa | Durable replayable log → same stream computation for historical rebuild; object archive can replenish the log | One stream processing model, versioned output stores and serving-generation switch after replay |
| Lakehouse-oriented | Object storage + table metadata/catalog + distributed compute; bounded scans for history/baselines/corrections | Streaming ingestion/processing updates tables; low-latency OLAP projection may serve dashboard |
| Hybrid sharing transformations | Archive and broker coexist; bounded history and repair jobs share parsing/metrics with incremental jobs | Stream transport triggers incremental work; explicit publication policy selects repaired versus provisional outputs |

| Pattern | Consistency and shared logic | Operations and scaling | Fit for this project |
| --- | --- | --- | --- |
| Lambda | Correct historical/speed overlap and handoff are essential. Separate engines often duplicate logic; contracts and parity fixtures reduce drift. | Two compute runtimes, two schedules and reconciliation. Stream and batch scale independently, but compete for storage and serving capacity. | Strong independent latency tuning and bounded history; more development and failure modes than currently justified. |
| Kappa | Replay must use original event time, isolated state, historical baseline versions and deterministic code. Share stream logic, not necessarily the operational replay job. | Large rebuilds traverse broker and state; require log retention or archive-to-log replay, spare capacity and isolated generations. | Attractive for sophisticated continuous state; full-history baselines and mandatory distributed batch still need bounded execution. A pure stream-only solution leaves that requirement unmet. |
| Lakehouse-oriented | Table snapshots provide stable input versions; they do not atomically commit multiple tables, Kafka offsets and an OLAP database together. | Compute/storage scale separately; catalog, compaction, snapshot retention and file sizing add work. | Useful for repeatable historical baselines and recovery; unnecessary if only immutable files and simple scans are required. |
| Hybrid sharing transformations | Same metric definitions in bounded and incremental modes; runtime control, publication and late-data repair still differ. | One engine can reduce operations; repeated bounded scans may cost more than incremental state. Separate workloads require quotas. | Matches 15-minute source updates and historical emphasis; needs measurement to establish acceptable scan/latency cost. |

Pattern references: [original Lambda description](https://nathanmarz.com/blog/how-to-beat-the-cap-theorem.html), [Kreps's replay-based alternative](https://www.oreilly.com/radar/questioning-the-lambda-architecture/), and [lakehouse research paper](https://www.cidrdb.org/cidr2021/papers/cidr2021_paper17.pdf). The project-specific trade-offs in these tables are our assessment, not reported benchmark results.

## Candidate A — Spark hybrid with versioned lakehouse tables

The preferred proposal uses Spark Structured Streaming to consume Kafka in micro-batches and distributed Spark batch operations to maintain canonical facts and recompute affected observation-time windows. Historical jobs use the same parser, validation rules and bounded aggregate functions. Keep bounded recomputation initially; [window computation](window_computation.md) defines 15m/1h/24h processing, repeated scan cost and the future exact 15m-cell path. Native streaming states or scalar sums of bucket-level distinct counts are not part of the initial design.

```mermaid
flowchart LR
    G[GDELT main and translingual files] --> I[Discovery and download workers]
    I --> B[Bronze immutable ZIPs and manifests]
    I --> L[PostgreSQL ingestion ledger]
    B --> P[Row publisher or isolated replay]
    P --> K[Kafka dataset topics]
    K --> S[Spark Structured Streaming micro-batches]
    S --> X[Canonical commit owner]
    B --> H[Spark bounded historical jobs]
    H --> X
    X --> V[Silver canonical Iceberg tables]
    V --> W[Shared Spark window and baseline functions]
    S --> W
    H --> W
    W --> X
    X --> O[Gold Iceberg publications and baselines]
    L -. ownership and publication control .-> X
    O --> E[Retryable serving publisher]
    E --> C[ClickHouse complete generations]
    C --> D[Grafana analytics]
    J[Iceberg JDBC catalog in PostgreSQL] -. table metadata .-> V
    J -. table metadata .-> O
    M[Prometheus and Grafana monitoring] -. metrics .-> S
    M -. metrics .-> K
    M -. metrics .-> E
```

**Responsibilities and end-to-end flow.** Downloader owns file completeness and original bytes; publisher converts verified files into row envelopes; Kafka provides buffering and replay. Spark owns validation, canonical deduplication, event-time aggregates and baselines. Iceberg stores reproducible analytical history; its JDBC catalog holds table metadata pointers in PostgreSQL. Gold is authoritative analytical output; ClickHouse is a rebuildable serving projection. Grafana queries approved views and Prometheus metrics. [Responsibility boundaries](component_responsibilities.md) separate these modules even if local tests execute them sequentially.

**Historical ingestion and batch.** Freeze a dataset/feed/date-range manifest and checksums, download to Bronze, then let Spark read those files in bounded mode. ZIP is not assumed splittable: distribute across archives and extract/parse on workers; avoid collecting all decompressed rows on the driver. Stage typed facts and assigned window results; the single canonical commit owner applies Silver changes and accepts Gold using pinned snapshots/epoch/revision checks. Historical workers cannot directly overwrite live tables or heads. Backfill bypasses Kafka for efficiency; a separate replay tool routes the same Bronze rows through Kafka for streaming experiments. Bronze is the durable archive even after Kafka retention expires.

**Incremental ingestion and streaming.** Poll latest manifests but periodically reconcile missed intervals against history. Files become publishable only after size/checksum validation. A long-running Structured Streaming query runs shared bounded Spark functions inside `foreachBatch`: submit fact changes to the canonical commit owner, compute assigned windows and request validated Gold acceptance. A proposed 60-second trigger checks for input; skip scans unless facts or due window boundaries change. Source cadence normally means new data every 15 minutes, not every trigger. [Writer coordination](data_flow.md#12-legacy-frozen-epoch-path-migration-and-experiments-only) serializes authoritative mutations and rejects old staged work; owner failover requires confirmed termination and uncertain-commit reconciliation.

**Windows and lateness.** Compute `[T-W,T)` windows for W=15m/1h/24h, step=15m, over observation timestamps. Recompute complete group results for affected window ends from canonical Silver snapshots; use bounded `countDistinct` for documents and explicit event-document grain. Include denominator/empty-window metadata. Initially hot-recompute window ends within a proposed two-hour correction horizon; older inputs still enter Silver and enqueue historical repair. This is an application-level event-time cutoff and completeness policy, **not a claim that Spark watermarks establish source completeness**. Durable Silver is analytical state; Kafka checkpoints retain stream progress. Native stateful window operators are a later optimization requiring review and parity tests, not an implicit feature of this first design.

**Bronze/Silver/Gold.** Bronze keeps original ZIP bytes and discovery evidence. Silver holds typed canonical facts and byte-preserving quarantine in Parquet-backed Iceberg. Gold holds full metric/window generations, baseline versions and burst results. Daily partitioning and scheduled compaction avoid one partition/file per entity or window. Keep publication metadata separate from raw-data immutability.

**Serving and consistency.** A retryable publisher copies only accepted Gold generations to ClickHouse, verifies the whole payload, then mirrors an authorized monotonic activation sequence. Dashboard views select one active generation per whole metric/window, never revisions summed together. Unaccepted/incomplete/wrong-revision candidates remain invisible; a delayed older activation cannot displace a newer visible one. The last good accepted as-of result may remain visible while correction/export is pending. No distributed transaction across Kafka, Iceberg and ClickHouse is assumed. See [failure flow](data_flow.md).

**Recovery.** Producer delivery is at least once across file replays; stable row and business keys make retries detectable. `foreachBatch` must be made retry-safe through deterministic Silver upserts, durable batch plans and publication identities. Restart with the same checkpoint and offsets; a lost checkpoint requires replay into a new generation and reconciliation. ClickHouse outages do not invalidate already committed Gold. History and late-data repair remain possible after Kafka retention expires because Bronze is retained.

**Local strategy.** On the reported 6.6 GiB machine, run parser/Spark batch tests without services, broker/producer tests separately, then small Kafka+Spark+catalog/storage boundary tests and serving/dashboard tests. Full-stack integration and 20–100 GB performance claims are deferred to larger infrastructure. All storage and checkpoint locations are configured.

**Distributed strategy.** Multi-node Kubernetes schedules a Spark driver and multiple executors, replicated Kafka, durable catalog/ledger and distributed object storage. Prefer university resources; evaluate SeaweedFS or existing Ceph rather than assuming paid S3. Kafka replicas and storage replicas reside on separate hosts. An initial single ClickHouse serving node is rebuildable; replication is optional unless serving availability is required. Scheduled Jobs/CronJobs handle gap scans, baselines, repairs and maintenance.

**Main trade-off.** Repeated 24h scans, distinct shuffles and serial canonical commit work may limit replay/repair throughput. [Experiment 2A](../planning/experiment_plan.md#experiment-2a--bounded-recomputation-cost-and-15m-optimization) compares the initial exact computation with tuned bounded work and any future exact 15m-cell/membership optimization. [H1–H7](../planning/experiment_plan.md#provisional-numerical-targets) are provisional numerical hypotheses; no capacity or exactly-once result is claimed. Iceberg stays preferred subject to the [storage prototype](../planning/storage_compatibility_prototype.md).

## Candidate B — Flink speed path and separate Spark historical path

This conditional Lambda-style alternative has continuous stateful streaming, independent bounded history, and an explicit authority handoff. It uses immutable Parquet generations with manifests rather than requiring a lakehouse catalog. The two runtimes can be tuned independently; schema and analytical meaning are shared, while execution implementations may differ. It is retained for the [Flink reconsideration criteria](architecture_comparison.md#flink-reconsideration-criteria), not for parallel implementation now.

```mermaid
flowchart LR
    G[GDELT files] --> I[Discovery and download workers]
    I --> B[Bronze immutable ZIPs and manifests]
    I --> L[PostgreSQL control ledger]
    B --> P[Row publisher or replay]
    P --> K[Kafka dataset topics]
    K --> F[Flink event-time processing]
    F --> Q[Checkpointed state on durable storage]
    F --> R[Kafka transactional result changelog]
    R --> E[Idempotent serving publisher]
    E --> C[ClickHouse provisional windows]
    B --> S[Spark bounded historical pipeline]
    S --> V[Silver Parquet generations and manifests]
    V --> H[Gold historical windows and baselines]
    H --> E
    H --> T[Versioned baseline distribution]
    T --> F
    C --> D[Grafana analytics]
    M[Prometheus monitoring] -. metrics .-> F
    M -. metrics .-> S
    M -. metrics .-> K
```

**Responsibilities and flow.** Ingestion, Kafka and serving responsibilities match A. Flink adds keyed state, event-time timers, watermarks and checkpointed result publication. Spark owns canonical historical normalization, baseline computation and full-window repair. PostgreSQL owns ingestion/publication authority and Parquet manifest metadata; there is no Iceberg catalog. Batch and stream correctness require cross-engine fixtures.

**Historical ingestion/batch.** Spark processes fixed Bronze manifests, deduplicates canonical facts into immutable Silver generations, writes complete Gold generations and prior-period baseline snapshots. Upload files under a new run prefix, validate counts/hashes, then atomically register the manifest in the control ledger. Readers use that committed manifest, never an arbitrary directory listing. Failed or incomplete generations remain invisible and can be cleaned after retention checks.

**Incremental/streaming path.** Kafka row envelopes feed Flink parsing and canonical contribution deduplication. Key by document-dimension or event-document identity before repartitioning by aggregate key; track membership/reference counts for exact distinct metrics where needed. Flink maintains 15m/1h/24h windows sliding by 15m. Late contributions inside the configured horizon revise results; beyond-horizon records remain in Bronze and are marked for batch repair. Invalid rows go to durable quarantine. Watermarks and idle partitions must be configured per source; missing files remain a separate completeness issue.

**Baselines.** Spark produces versioned complete baseline sets; Flink activates one at a declared event-time boundary only after loading and validating the full set. Stamp every score with its version and training cutoff. Delayed baseline delivery marks rankings unavailable or uses a disclosed older compatible version; it must not silently apply future baselines to old replay data.

**Storage layers.** Bronze is original source evidence. Silver is canonical historical Parquet plus quarantine; near-real-time Flink state is not the sole historical store. Gold is immutable historical aggregates/baselines and durable streaming result changelog. Archive result changelogs into Gold files if needed for audit; checkpoint state is operational recovery data, not a substitute for an analytical layer.

**Serving/handoff.** Flink emits absolute aggregate revisions to a Kafka transactional sink consumed with `read_committed`; a retryable publisher materializes these in ClickHouse. Spark publishes authoritative complete windows, taking ownership of sealed window ranges in the control ledger. For any selected window, choose either the historical generation or the latest valid provisional generation, never add them. Rolling windows crossing a history boundary are rebuilt as whole windows; do not add distinct counts from overlapping fragments. Late repairs create new authoritative generations, with old stream writers fenced out.

**Recovery.** Restore Flink operators and Kafka source positions from durable checkpoints; preserve stable operator IDs and use savepoints for compatible upgrades. Kafka transactions protect only the configured Kafka result boundary. ClickHouse requires independent idempotent materialization and full-window correction. Spark retries immutable generation creation and manifest registration. If Kafka or checkpoint retention is exhausted, rebuild isolated state from Bronze, compare with the reference, then switch publication generation.

**Local strategy.** Test Flink with very small state and a single TaskManager separately from Spark. Reuse a broker test environment in stages. Do not attempt simultaneous Flink+Spark+all serving/storage on the reported laptop. Cross-engine fixture tests and distributed end-to-end tests require additional capacity.

**Distributed strategy.** Kubernetes hosts Flink JobManager/TaskManagers, Spark jobs, replicated Kafka, distributed storage, PostgreSQL and serving components. Set separate quotas for history versus streaming; add Flink operator/HA metadata only when needed. Resource estimates are higher than A because streaming state remains resident while batch runs. Prefer university hardware; credit-funded cloud is conditional.

**Main trade-off.** Finer event-time/state control and lower engine latency are plausible advantages. Maintaining two runtimes, distinct-count state, baseline distribution and historical/live handoff creates more code and failure modes. This additional capability may be justified if A fails the agreed latency/replay goals.

## Coursework coverage for both candidates

| Requirement | Candidate A mechanism | Candidate B mechanism |
| --- | --- | --- |
| R01, R04 distributed deployment/messaging | Multi-host Spark executors, replicated Kafka and distributed object storage on Kubernetes | Multi-host Flink TaskManagers, Spark batch workers, replicated Kafka and distributed storage on Kubernetes |
| R02–R03 reproducible history/increments | Checksummed Bronze + ledger + polling/gap scan | Same ingestion contract |
| R05–R06 layers/history/updates | Bronze ZIP; canonical Iceberg Silver; Gold generations and serving projection | Bronze ZIP; canonical Parquet Silver manifests; historical Gold + stream changelog and serving |
| R07 batch | Spark historical rebuilds/baselines | Spark historical rebuilds/baselines |
| R08–R09 stream/windows/late data | Structured Streaming trigger + distributed bounded event-time recomputation, checkpoint offsets, hot horizon and repair | Flink native event-time state/windows, watermarks/checkpoints and batch repair |
| R10 baseline/bursts | Shared bounded score functions and versioned baselines | Spark baseline generation + versioned Flink score activation |
| R11–R12 country/categories | Events at explicit event/country/category grain | Same contracts implemented in both engines |
| R13 themes/entities | GKG distinct-document windows | GKG keyed contribution/window state |
| R14 attention | Mentions event-document metrics and GKG coverage shares | Same logical metrics in Flink/Spark |
| R15 geography | Action-country shares/HHI and coordinates; separate document geography | Same definitions |
| R16–R17 serving/dashboard/monitoring | ClickHouse + Grafana; Prometheus and pipeline/control metrics | Same plus Flink state/checkpoint metrics |
| R18–R20 experiments | Replay rates, window scan widths, executor counts and resource measurements | Replay rates, state/window widths, TaskManager/slot counts and resource measurements |
| R21 recovery | Kill executor/driver/publisher; inspect checkpoints, retries and canonical outputs | Kill TaskManager/JobManager/publisher; inspect checkpoints/transactions and canonical outputs |
| R22 volume | Profile selected feeds and measure canonical size before interval commitment | Same data selection and accounting |

These mechanisms describe coverage by design. None has yet been implemented or demonstrated. Primary runtime references: [Spark Structured Streaming](https://spark.apache.org/docs/latest/streaming/index.html), [foreachBatch and supported operations](https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html), [Flink state and recovery](https://nightlies.apache.org/flink/flink-docs-stable/docs/concepts/stateful-stream-processing/), and [Flink Kafka guarantees](https://nightlies.apache.org/flink/flink-docs-stable/docs/connectors/datastream/kafka/).
