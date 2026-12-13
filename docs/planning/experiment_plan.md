# System experiment plan

Status: original implementation/evaluation plan for Candidate A under [accepted ADR-001](../architecture/adr/ADR-001-spark-hybrid-baseline.md). Systematic Phase 6 scalability experiments remain unexecuted. Local compatibility, recovery and small timing evidence now exists in [Phase 2](../../storage/docs/phase2-final-verification.md), [Phase 3](../modules/phase3-verification.md) and [Phase 4](../modules/phase4-real-verification-20261127.md); the former blanket statement that none had executed was outdated. Small source diagnostics remain in [dataset analysis](../data/gdelt_dataset_analysis.md). Targets/topology remain provisional. Candidate B is historical reference, not an experiment workstream. This plan does not reopen Phase 0.

## Current Phase 6 design package

Use the [Phase 6 overview and cross-reference map](../modules/phase6.md) for the current
E01 input-throughput, E02 width, E03 scale-out and E04 data-volume specifications,
common methodology, artifact schemas, instrumentation gaps and execution gates.
These documents are design only; M09/M10 remain incomplete. Preserve the original
sections/anchors below for architecture references. **E04 data volume is additional;
legacy Experiment 4 is mandatory fault/recovery qualification**, retained under
[coursework section 6.4](../../problem.md). Legacy Experiment 5 covers analytical
usefulness separately. H1–H7 and the earlier timings/repetition/float-tolerance proposals
below are historical hypotheses, not current performance acceptance gates. New campaigns
use the Phase 6 methodology and approved `atol=1e-10`, `rtol=1e-9`; review any numerical
SLO explicitly before execution. Do not conflate documentation readiness with results.

## B′ latency and qualification protocol

Accepted with [ADR-008](../architecture/adr/ADR-008-continuous-slot-incremental-spark.md) (A19). This section governs
B′ latency claims. The H1–H7 table below is retained as earlier hypotheses. H2's "ready-to-query ≤ 120 s" corresponds
to the B′ SLO; H4's 20-minute source freshness is a different boundary (event-to-dashboard).

**Project SLO:** source-ready-to-dashboard visibility **p95 ≤ 120 s**, measured separately per width (15 min, 1 h,
24 h).
- It is a project-level objective. The coursework sets no numeric latency SLA.
- **It is not demonstrated.** The withdrawn 102-second engineering budget is not evidence, and no claim may be made
  before measurement.

### Timestamps per endpoint `(E, w)` and source version

| Mark | Event |
|---|---|
| t0 | The last required source file version for the result's newest quarter becomes available. Observed as its first appearance in `lastupdate*.txt`, with HTTP `Last-Modified` recorded as a bound |
| t1 | Detection by the ingest service |
| t2 | Bronze object committed |
| t3 | Kafka acknowledgement of the last row, and the completion marker written |
| t4 | Spark batch start (`batchId`) |
| t5 / t6 | Silver / Gold Iceberg snapshot commit times |
| t7 | ClickHouse release row inserted |
| t8 | First successful query through the Grafana datasource returning the complete released endpoint |

### Reported latencies

Each is reported with p50, p95, p99 and maximum:
- first-to-last required source publication delay (GDELT side, including the translingual lag);
- source detection latency (t1 − t0);
- Bronze commit latency (t2 − t1);
- Kafka publication latency (t3 − t2);
- Kafka acknowledgement to dashboard (t8 − t3);
- **source-ready to dashboard (t8 − t0): the SLO;**
- event-to-dashboard, where event time is available (reported separately; it includes GDELT's cadence).

### Acceptance protocol

- At least **96 consecutive live slots** for the initial p95 qualification.
- At least **300 samples** before any p99 acceptance claim. Use additional live days, or a replay at real cadence of
  recorded Bronze slots.
- Record:
  - workload size (records and bytes per slot);
  - the actual infrastructure (nodes, cores, memory limits, image digests, Git revision);
  - CPU, memory, Kafka lag, storage bytes, Iceberg commits per hour and ClickHouse active parts.
- Report 15 min and 1 h endpoints independently of 24 h.
- **The exact 24 h distinct computation is a specific gate:** time per endpoint, rows per revision, occurrence repeat
  rate and successor fan-out.
- **Historical/live isolation test:** live p95 while a permitted historical operation runs (stopped-stream extension or
  Kafka replay), reported against the baseline.
- **Recovery tests:**
  - kill the driver, an executor and the serving step (ClickHouse insert);
  - restart Kafka, PostgreSQL and ClickHouse;
  - report recovery time, affected-endpoint latency, and loss or duplication against the reconciliation oracle.

### Workloads

| Workload | Definition |
|---|---|
| Minimum coursework qualification | Live GDELT after a 28-day bootstrap (Bronze bytes measured at selection; about 40 GB is only an estimate) |
| Scalability experiments (separate) | Bootstrap throughput at 1 / 2 / 4 executors; accelerated replay for headroom |

## Goals, workloads and evidence

Answer four engineering questions: what sustainable input rate is achievable; what window width costs; how workers affect capacity/latency; and whether failures preserve correct output after recovery. Separately inspect whether burst rankings are useful and stable.

Choose a fixed real-source manifest across main/translingual feeds, record checksums/row counts and split baseline training from evaluation in time. Use the [seven-day profiling protocol/output tables](gdelt_workload_profiling.md) for workload evidence and r_ref inputs, not a second profiling specification. It remains unexecuted. Prefer 28 days of training and a later evaluation interval if available; the seven-day profile is not that baseline. A smaller local fixture is only for correctness/smoke work. Do not call replaying one file repeatedly a 20–100 GB unique processed dataset.

Workload modes:

- Faithful replay preserves inter-slot timing and publishes each file's rows as a burst, approximating the upstream delivery shape.
- Accelerated replay preserves event-time values and relative arrival/disorder while compressing wall-clock intervals; use an isolated namespace and a virtual observation frontier. Do not let today's wall clock reject historical rows as beyond the hot horizon.
- Adversarial replay injects known duplicate IDs, delayed files, out-of-order slots, invalid rows and a hot theme/source partition. Tag injections in the manifest so the expected result is known.

Record both source rows/s and bytes/s, plus normalized contribution count/fan-out. Equal row rates can represent very different GKG loads. Never multiply timestamps or IDs merely to avoid duplicates without documenting a separate synthetic workload and its expected semantics.

## Measurement definitions

| Measure | Definition / collection |
| --- | --- |
| Offered input | Producer attempted rows/bytes per second |
| Accepted input | Kafka-acknowledged rows/bytes per second; report retries separately |
| Processing rate | Unique canonical facts and source rows completed per second; include expanded dimension contributions separately |
| Kafka lag | Per-partition log-end offset minus engine-processed offset; do not sum opaque “consumer lag” without defining offsets |
| Transport-to-Gold latency | Time from Kafka acknowledgement/ingestion timestamp to durable analytical publication, p50/p95/p99 |
| Transport-to-query latency | Time from ingestion timestamp to first correct query-visible publication, p50/p95/p99; report normal wait for a window to close separately |
| Ready-window latency | Ready instant → accepted Gold / query-visible publication, p50/p95/p99; readiness is defined independently of consumer progress below |
| Source freshness | Query time minus latest complete source observation cutoff; distinct from processor latency |
| Batch/trigger work | Duration, scheduling delay, input size, Silver writes, window scans, shuffle, commit-owner wait, publication/export duration |
| Resource use | CPU, peak/steady RSS, swap, disk bytes/IOPS, network, executor/task use, GC; record sampling interval |
| Analytical state | Canonical tables, affected ranges, checkpoint metadata, read/shuffle bytes and restoration behavior |
| Query performance | Fixed serving queries' latency and concurrency with output/publication identity |
| Recovery | Failure time → first restored output and → correct caught-up output, with lag and reference comparison |

Spark Structured Streaming progress/checkpoint offsets, rather than an assumed Kafka consumer-group commit position, define processed offsets for A. Query-visible latency includes export backlog; a healthy processor with a stalled publisher is not a healthy serving pipeline. Use monotonic timing inside a process and synchronized UTC clocks across hosts; document synchronization uncertainty. Replay event times may be months old, so event-time-to-now is not a valid processor-latency measure.

For a scheduled end, define `ready_at=max(window_end_wall_clock,last_required_input_ack_at)`: all selected file rows have been Kafka-acknowledged, including completion/offset barriers, but need **not** yet be consumed. For a correction also include its input acknowledgement time. In bounded prototypes substitute verified Bronze readiness. Use the replay scheduler's mapped wall-clock end for accelerated input. Record source retrieval/publisher delay independently; never start this timer after computation/consumer catch-up, which would hide backlog. Revisions caused only by a completeness/baseline change use its control-event readiness time.

### Provisional numerical targets

These are measurable **hypotheses for review**, not achieved results or promises for the 6.6 GiB laptop. Use the fixed declared distributed topology/resource envelope, all mandatory window widths and exact metrics. Define `r_ref=N_raw / observation_duration_seconds` and the corresponding bytes/s from the frozen representative feed/date manifest, preserving dataset mix and burst timing. Profile r_ref rather than adopting the earlier one-slot extrapolation as truth.

| ID | Proposed target | Measurement/conditions |
| --- | --- | --- |
| H1 correctness | Zero unexplained canonical loss/excess counts; exact integer window/reference agreement | Same validated input population/policies, including duplicates, conflicts, late repairs and empty windows; declared floating tolerance for scores |
| H2 publication latency | p95 ready-to-Gold <=90s and ready-to-query <=120s at r_ref | Steady operation on eligible windows; per-record end-to-end latency still includes natural window-close wait |
| H3 replay capacity | Sustain 10× r_ref and its representative byte rate for >=30 measured minutes after >=5 warm-up minutes, with all requested endpoints | Three repetitions; accepted/processed rates balance, no persistent upward processed-offset lag trend; p95 oldest unprocessed acknowledgement age <=120s; drain and verify all inputs |
| H4 end-to-end freshness | p95 live source-observation freshness <=20 minutes | Complete/quality-eligible intervals, upstream files available within 3 minutes of their scheduled boundary and ingestion healthy; report availability/polling uncertainty and failures separately, not as excluded successes |
| H5 recovery | Correct catch-up <=300s after a compute-worker termination at r_ref | Checkpoint/offset evidence, full output comparison and publication audit; driver/network-partition recovery measured separately, no five-minute promise while the old owner cannot be fenced |
| H6 serving | p95 standard dashboard query <=3s | Fixed query suite and provisionally two concurrent analyst sessions, declared corpus/cache/serving node |
| H7 late repair | p95 dirty-window completion <=15 minutes at r_ref for the declared injected late-data schedule | Include commit-owner wait, complete-window replacement and dependent version invalidation; report repair backlog age and fairness |

H3 also reports H2 latency under accelerated load; its latency pass criterion is proposed as the same 120s query budget, to expose unsustainable endpoint backlogs. Keep CPU/RSS, spill, object I/O, Kafka lag and recovery measurements for each target. No hidden extra workers or omission of 24h views is permitted to claim a pass. If capacity is unavailable, mark targets untested; if targets fail, document the bottleneck and revisit tuning/targets through review rather than retroactively declaring success. Replay freshness uses the recorded virtual observation clock and is reported separately from live H4.

For every run preserve run ID, Git revision and dirty diff/hash, source manifests and checksums, parser/metric/baseline versions, image digests, all commands/configuration, host/CPU/RAM/disk/network details, node/pod/worker placement, Kafka partitions/replication/retention, checkpoint identity, start/end offsets, replay seed/rate/disorder, input cutoff and publication IDs. Export raw telemetry before resetting services. Store large evidence outside Git with versioned manifests and checksums.

## Correctness reference and accounting

Build a bounded batch reference from the exact selected Bronze inputs using canonical deduplication, agreed validation and the same as-of baseline schedule. In addition, verify a small hand-calculated fixture so shared-code agreement does not conceal a shared bug. Compare every mandatory metric for selected windows, not only row totals; integer counts should match exactly. Agree floating-score tolerance explicitly, provisionally `1e-6` absolute for deterministic fixture calculations, with deterministic tie ordering.

Maintain sets/counts at each boundary: selected raw row identities = valid accepted + quarantined + explicitly rejected/conflicting records, with duplicate transport occurrences tracked separately. Reconcile each transport identity to a canonical fact or a documented duplicate/conflict outcome. For fault runs, “lost” means an expected validated canonical identity is missing after catch-up/correction; “duplicate” means an extra visible canonical fact or excess aggregate, not simply an intentional broker redelivery.

Verify distinct event counts, distinct event-document attention, distinct-document theme/entity membership and denominators separately. Include time-boundary facts, missing countries, zero-document windows, zero-baseline topics, unseen topics, incomplete source files and corrected dimensions disappearing from a window. A result matching the reference after scheduled repair differs from immediate exactly-once visibility; report both.

## Experiment 1 — input rate and throughput

Fix dataset, topology, partition count, windows, per-worker resources and serving query mix. First establish the profiled natural/replay rate `r_ref` defined above; then test candidate multipliers 1×, 10×, 50× and 100× until saturation, adjusting after a small pilot. These are planned levels, not supported capacity claims. Preserve dataset mix and file-burst shape. Include one rate-limited smooth input run to separate burst sensitivity from average rate.

Provisional protocol: at least five-minute warm-up followed by at least thirty minutes measured operation per level, three independent repetitions, then drain to verify correctness. Extend runs if they do not cover enough source slots, GC cycles or backlog behavior; record actual durations. Randomize level order where practical and report cache conditions. Define sustainable rate as accepted input matched by processing with no persistent upward lag slope over the measured interval, stable resource use and correct final results. Report all failed/OOM/backpressure runs, not only successful maxima.

## Experiment 2 — window processing

Hold input and worker limits constant; run W=15m, 1h and 24h separately with slide=15m, then all three simultaneously. Keep equivalent populated historical context available before measurement. Compare processing/query-visible latency, CPU/RSS, scan/shuffle bytes, checkpoint/state size, export volume and query latency.

The initial design reads/recomputes bounded canonical ranges, so measure scan amplification and distinct-count shuffle rather than claiming native window-state size. Evaluate intermediate cells only as the conditional optimization in Experiment 2A. Summing per-cell distinct counts is incorrect when a document appears in multiple cells; exact union/membership semantics must be preserved.

Sweep late arrival at 0, 15m, 1h and beyond the proposed two-hour hot horizon; test duplicates after state/cutoff expiry. Compare immediate provisional output, repaired output and time to convergence. Also test missing files and idle partitions; a watermark or clock tick must not label missing coverage as zero news.

## Experiment 2A — bounded recomputation cost and 15m optimization

This is a required Candidate A experiment before deciding whether intermediate cells are worthwhile. Use the [window algorithm/cost model](../architecture/window_computation.md), all exact grains and the same pinned logical Silver inputs, baseline versions, source coverage and observation/replay clock for each variant. Preload at least 24h of preceding context without future evaluation data; baseline training is separate and as-of. Choose low/median/high-volume actual source periods from the profiling manifest rather than manufacturing size by repeating IDs.

| Variant | Computation | Purpose |
| --- | --- | --- |
| B0: initial comparison baseline | Exact bounded Silver recomputation for every requested 15m/1h/24h endpoint | Correctness and performance reference; record this first |
| B1: tuned bounded, optional | Same function/outputs with projection, file pruning/compaction and coalesced dirty keys/range scans | Establish whether ordinary Spark/I/O tuning is enough before materialized cells |
| O1: future cell optimization | Rebuild affected 15m cells, then exact additive sums or membership unions over coherent 1/4/96-cell manifests | Evaluate saved work against cell storage/maintenance, union, correction and publication overhead |

O1 is not implemented or authorized by this plan. It must not approximate distinct counts, skip requested endpoints, use fewer fields/feeds, omit repair/export work or reuse warmed state unavailable to B0 without disclosure. Read-only shared snapshots or isolated warehouses with equivalent canonical-content hashes and matching cutoff traces are acceptable; record the input-vector mapping. Hand-calculated fixtures supplement B0 so common-code agreement cannot hide a shared error.

Sweep widths separately then together, r_ref and 10× r_ref, cold versus warm cache, normal one-update-per-end versus 5/15 sub-batch revisions per slot, and late-file repairs. Hold total input identities fixed when changing batch fragmentation. Seed enough historical context for every measured 24h endpoint. Include documents recurring in multiple cells/feeds, same-ID conflicts, corrections moving time/country/theme, removed dimensions, empty cells, missing files recovered later, and an interrupted partial-cell/window publication.

For each run collect actual Silver physical bytes scanned, object GET/request bytes where available, files/row groups read, projected input size D, dirty-end count, cell/member cardinalities and fan-out, shuffle/spill, CPU-seconds, peak RSS/GC, task and commit-owner queue times, Gold/export bytes, Kafka rate/processed-offset lag, ready-to-query latency and source freshness. Report `scan_amplification=Silver_physical_bytes_read / newly_changed_canonical_bytes`; when the denominator is zero, report absolute work and mark the ratio undefined. Keep logical estimates distinct from actual filesystem/object bytes and warm-cache reads.

Use H3's >=5-minute warm-up and >=30-minute measurement, three repetitions, or longer when too few full endpoints/corrections are exercised. Record total elapsed and steady-state cost separately. For O1 include bootstrap/rebuild cost, cell and membership storage, dependent-window invalidation, and repair/recovery time. Kill a compute worker during 24h recomputation and interrupt publication; compare loss/duplication, time to correct catch-up, reference parity and stale-candidate rejection across variants.

Publish a table by width/rate/revision count with physical read amplification, p95 ready latency, throughput, lag slope/age, CPU/RSS/spill, repair age and recovery. Validate the analytical `96D`/day estimate against observed scan behavior; do not report that estimate as measured I/O. Suggested optimization adoption threshold is exact parity plus >=30% less steady-state compute duration or physical read bytes than B0, with H2/H3/H5/H7 and the resource envelope preserved. Compare against B1 too and prefer the simpler approach when benefits are marginal. Failure to improve is a valid result; O1 does not become the default merely because it was designed.

## Experiment 3 — scale-out

Compare 1, 2 and 4 equal-sized Spark workers/executors, subject to verified cluster capacity. Record actual processes, cores and physical host distribution; two workers sharing one host do not equal two independent hosts. Keep Kafka partitions sufficient for tested source parallelism, with stable partition keys and broker/storage topology.

Use both a fixed moderate rate (latency comparison) and a saturation sweep (maximum sustainable throughput). Freeze per-worker resources; this measures adding resources. Where feasible add a fixed-total-CPU/RAM comparison to distinguish parallelism efficiency from added hardware. Disable adaptive worker allocation for the controlled comparison.

Report throughput scaling `S(n)=throughput(n)/throughput(1)` and efficiency `S(n)/n`, plus p95 latency, lag, CPU/RSS, shuffle/state I/O and costs if known. Investigate serialization, source partitioning, ZIP granularity, skew, storage bandwidth and sink limits before attributing a plateau to the compute engine. Multiple executor pods on one laptop cannot substantiate a final horizontal-scaling conclusion.

## Experiment 4 — fault tolerance and recovery

Run a stable paced replay below measured saturation with complete expected IDs and a no-fault control. Capture checkpoint/offset/publication identities immediately before failure. Inject one failure at a time and repeat at least three times at recorded points:

1. Terminate a Spark executor while input continues.
2. Terminate the Spark driver; test the configured restart procedure and durable checkpoint.
3. Terminate the row publisher after a known partial file acknowledgement to exercise transport duplicates.
4. Stop the serving publisher/ClickHouse during output, including after staging rows but before the visibility marker; verify export retry and hidden partial publications.
5. Optional distributed-storage/broker node loss after compute-worker semantics are understood. This expands the failure model and needs planned node placement/replication; it does not replace the mandatory streaming-worker test.

Candidate A must also exercise competing historical/live/repair jobs for the same key and the [writer protocol](../architecture/data_flow.md#12-legacy-frozen-epoch-path-migration-and-experiments-only): expire a staging worker's lease, transfer epoch, let its old result finish, and verify rejection; correct Silver while an older calculation is staged; fail between table commit and ledger receipt; lose an acceptance acknowledgement; retry a serving activation after a newer one is visible. Assert that incomplete, wrong-revision and unaccepted generations never become heads and that a disappearing dimension does not survive replacement. A previously accepted as-of result may remain visible while correction/export is pending, but may not displace a newer active sequence.

For commit-owner partition/loss, prove writes stop while the previous owner might still run. Restart ownership only after confirming termination and resolving uncertain commits. Measure this availability cost; a lease-expiry-only automatic takeover is an intentional negative test, not supported operation. Validate one canonical writer's credentials and staging-only permissions in the [storage prototype](storage_compatibility_prototype.md).

At each boundary record failure, detection, restart, checkpoint restoration, first output, lag drain and correct convergence timestamps. Compare recovered source offsets and state with the last completed checkpoint; record which records re-executed, duplicate transport writes, canonical loss/duplication and visible intermediate errors. Measure time to first output separately from time to full recovery. Validate before and after late-data repair.

Add a controlled checkpoint-loss/expired-offset test only after recoverable failures pass: restore a valid backup or rebuild a new epoch from Bronze. The expected behavior is explicit recovery/reconciliation, never silently setting offsets to latest. Classify observed semantics per boundary (source publication, analytical state, Gold visibility, serving), explaining checkpoint atomicity, external sinks and deduplication limits. Do not infer exactly once from a successful restart alone.

## Experiment 5 — analytical usefulness and baseline sensitivity

For selected documented news periods, inspect top-k topics/entities, support, source diversity, evidence documents and country distributions. Compare raw-count growth with coverage-share scores; vary baseline length, minimum support, smoothing and variance floors. Check weekday/hour seasonality and publisher outages. Use held-out periods and as-of baselines. Qualitative plausibility is not a measured detection-accuracy claim; record analyst judgments and label availability honestly.

## Acceptance hypotheses and reporting

Use [H1–H7](#provisional-numerical-targets) as numerical hypotheses. The 120s publication budget starts when the window is ready, not after consumption or before normal close time. Report end-to-end freshness, upstream availability, Kafka/commit-owner lag and serving lag separately. During storage implementation, use the [integration validation](storage_compatibility_prototype.md) before claiming compatibility; use [Experiment 2A](#experiment-2a--bounded-recomputation-cost-and-15m-optimization) before adopting incremental cells. Neither is a Phase 1 entry requirement. No targets, optimization gains or processing guarantees are claimed as achieved.

Each report includes the question/hypothesis, fixed and varied variables, exact commands/configuration, data and topology identity, repetitions, plots/tables from raw results, correctness comparison, failures, uncertainty and limitations. Separate local smoke results from distributed experiments. If runs are too short or too small to establish sustainability/scaling, state that explicitly and extend the evidence rather than extrapolating performance claims.
