# Common experimental methodology

Status: proposed execution contract; implementation pending. Applies to all
[E01–E04](../../modules/phase6.md). Experiment-specific deviations must be frozen
before measurement and reported, not inferred afterward.

## Workload and correctness

Use exact registered Bronze versions/checksums, expected dataset/feed slots, parser
and identity policies, event-time intervals, target endpoints, historical training
selection and evaluation clock. Freeze arrival order/disorder seed, duplicates,
batch fragmentation settings and finite scope. Use separate namespaces/topics/query
epochs per independent run; reuse its checkpoint only for that run's declared phases.
Do not delete old data to obtain a fresh run. Canonical mutation remains serialized.

Prefer a real representative main/translingual mix, with row-size, fan-out, skew and
availability profile from the [existing profiling method](../gdelt_workload_profiling.md).
Retain a deterministic positive-baseline fixture for hand-calculated checks, separately
from real-source workload claims. Warm historical data may be replayed into the same
frozen inventory before measured evaluation inputs; record bootstrap time/bytes and
consumer completion, not a synthetic certification of unseen training sources.
Do not copy a previous run's streaming Silver to construct a correctness reference.

Every accepted result requires: source/publication count reconciliation; exact
occurrence/business identity/status/quarantine checks; expected complete source scope;
all declared endpoints/three-width outputs where production requires them; no unfinished
repairs; complete accepted Gold and, for serving scope, verified active release.
Independently read the same frozen Bronze into isolated bounded-reference Silver, then
matching M05 reference endpoints/baselines. Use Phase 3 exact integer/dimension/coverage/
eligibility/rank/training-end equality and approved `atol=1e-10`, `rtol=1e-9` for analytical
floating comparisons. Serving transport preserves typed values exactly. Operational
exclusions (currently Gold generation ID) are listed explicitly; no extra exclusions
or relaxed tolerance to force PASS. Hand expectations detect shared metric-code bugs.
The current reference path has parser-clean fixture/representation assumptions; review
raw-byte versus provenance-only quarantine and source-parser reject accounting before
claiming arbitrary dirty-corpus full-row parity. Label a comparison blocked if unresolved.

Correctness work outside the timed interval is recorded separately, not silently
included/excluded between levels. Its resource use must not overlap measured runs.
Correctness failure invalidates performance acceptance even if the system is fast.

## Clocks and measurement boundaries

Store UTC ISO-8601 timestamps with offsets and original precision; host timezone must
not alter semantics. Use monotonic nanoseconds for within-process durations, with process
instance/boot identity. Never subtract different processes' monotonic clocks. M10 must
record cross-host UTC synchronization method and maximum observed error; differences
within uncertainty are unresolved. Do not silently clamp negative cross-host durations.

Define these event fields (additional capture is proposed where absent): scheduled
offer, actual enqueue attempt, broker acknowledgement, batch planned/start/end,
Silver receipt, consumer completion, Gold acceptance, Spark checkpoint commit,
serving authorization/activation and first correct query observation. Acknowledgement
callback observation is an upper bound on broker acceptance; batch flush finish alone
cannot supply per-record acknowledgement time. Each trace links run/offset/source/batch/
generation IDs outside metric labels. Polling observations have recorded interval/error.

| Metric | Definition, unit and boundary |
| --- | --- |
| Scheduled load | Requested publication slots/s from the frozen pacing schedule; not a measurement of success |
| Offered input throughput | Actual first enqueue attempts/s and serialized payload bytes/s during `[t0,t1)`; retry attempts separate |
| Acknowledged input throughput | Successful Kafka deliveries/s in the interval, with replay duplicates and retry provenance separated; payload bytes exclude Kafka protocol/replication overhead |
| Consumed throughput | Newly checkpoint-committed exclusive offset distance/s for the isolated source; planned/fetched offset distance is separate and not completion |
| Processing throughput | Completed source occurrences/s and net eligible canonical identities/s, reported separately; no-op duplicates can consume work with zero net facts |
| Useful completion throughput | Fixed evaluation cohort occurrences fully processed through accepted Gold divided by declared elapsed interval; query-visible completion separately includes M07 |
| Queueing latency | Dispatcher start minus submission, seconds; canonical-lock wait separately. Record pre-queue/broker waiting separately, not all as CPU time |
| Processing latency | Handler start to successful handler completion; break out Silver, completion, M05 compute/materialize/acceptance and checkpoint overhead where instrumented |
| End-to-end latency | Per occurrence acknowledgement-observed time → first accepted correct Gold incorporating its final disposition; also acknowledgement → first correct query-visible release. Define cohort and join, not just last-file elapsed |
| Ready-window latency | `max(mapped window-close wall time, last required source ack/barrier time, required control-event ready time)` → accepted Gold / first correct query-visible release |
| Kafka lag | Broker end offset minus last Spark checkpoint-committed exclusive offset, per partition; aggregate sum and maximum. Store planned end, processed control head and committed checkpoint separately |
| Source freshness | Observation instant minus visible complete source cutoff, seconds; for historical replay report cutoff and replay-clock age, not old-event-to-now as processor latency |
| CPU utilization | `100 * delta(cpu_seconds)/(delta(wall_seconds)*allocated_cores)`; also report core-seconds and one-core-normalized utilization. Use effective quota/affinity, not host core count for a limited container |
| Peak memory | Maximum observed process RSS and cgroup memory bytes, separately, with sampling interval; sampled peak is a lower bound. JVM heap/task execution memory are not process RSS |
| Recovery time | Controlled overload/failure event → first restored correct output, and → reference-correct caught-up output with stable lag; both timestamps and right-censored timeout recorded |

Offset distance counts log positions, not guaranteed unique facts or business messages.
For clean dedicated non-compacted fixture topics reconcile distances against delivered
records; flag gaps/control records and never infer semantic completeness from subtraction
alone. Spark consumer-group committed offsets are not this application's progress authority.
Gold completion may precede Spark checkpoint commit slightly; both are measured. A
superseding accepted release can cover a cohort if its bound source/revision scope proves it.
For all-rejected/empty sources, completion/control-event latency is measurable despite
zero Kafka records. Natural close wait is not processing delay. Late corrections need
the corrected publication, not an older accepted generation. Missing inputs never become
ready; report right-censored windows and incomplete counts instead of zero latency.

Use `[t0,t1)` bins (proposed 1s resource/offset sampling; calibrate observer overhead
before freezing). Counter resets start a new process series; unavailable samples are
null with reason, not zero. Collect a post-input drain phase, first-correct-output and
full catch-up timestamps. Empty-input Gold scans and repairs still count resource cost.
Aggregate fleet memory from simultaneous samples at the declared interval, not the
sum of peaks reached at different times. Retain per-worker peaks and sampling skew.
Sum CPU-seconds only across disjoint process/cgroup accounting scopes.

## Warm-up, repetitions and controls

1. Run an untimed capacity/instrumentation pilot after implementation. Freeze practical
   levels, durations, warm-up endpoint/batch counts, sampling, drain timeout, memory/disk
   stop thresholds and interference budget in the campaign configuration. No selected
   numbers are claimed as current capability.
2. Default to **five independent measured runs per cell**, each with an excluded warm-up
   run/phase and fresh isolation. A predeclared three-run budget is exploratory and must
   be labeled; one run is diagnostic. Do not add repetitions only to favorable cells.
3. Cold-start runs include startup and declared cache conditions. Warm-path runs exclude
   a separately recorded bootstrap and require at least five completed nonempty callbacks
   for streaming before steady measurement. If a finite corpus cannot support that,
   classify it as a finite-job/cold diagnostic, not sustainable streaming capacity.
4. Freeze measurement length after pilot so it spans multiple completion bins and at
   least three due endpoints when claiming scheduled-stream behavior. Record scope
   growth; full-range recomputation is nonstationary. Never cherry-pick the fastest tail
   or count idle triggers as warm-up progress. Full finite-cohort results remain primary
   until a stationary workload is demonstrated.
5. Randomize level order with a recorded seed and block by host/session/cache policy.
   Recheck a baseline at block boundaries. Hold code, policies, topic partitions,
   batch cap, trigger/timer, endpoint trace, dataset mix, storage/sink topology and
   resource allocation fixed unless the experiment names them as variables.
6. Run only one canonical mutation workload and one measurement cell at a time. Disable
   unrelated benchmarks, downloads/reference jobs and optional dashboard load, or declare
   their fixed load. Capture background/host CPU, swap/throttle and co-tenant interference.

## Failures, aggregation and interpretation

Retain all attempts, timeouts, OOMs, observer gaps and correctness failures. A failed
run is not a zero-latency success or a silently replaced repetition. Reruns get new
IDs and reference the failed attempt. Keep original outliers; exclude only documented
predeclared invalidation conditions (wrong config, missing telemetry, interference or
wrong dataset), with counts/reasons and an all-attempt summary. Genuine overload/OOM
is an experimental outcome, not removable interference. Resource stops retain partial
data and censored duration and require orderly owner recovery before another cell.

Report per-run counts, durations, rates, lag curves/slopes, per-run p50/p95/p99 and
resource summaries; compare independent-run medians with min/max and IQR. For finite
jobs use completed cohort / full declared duration, not average batch-rate counters.
Never average percentiles into a pooled percentile. Retain samples, quantile method
(nearest-rank, `ceil(q*n)`) and count; fewer than 20 samples cannot substantiate a p95
tail and fewer than 100 cannot substantiate p99. Clock/observer uncertainty and cohort
coverage accompany latency summaries. Optional confidence intervals resample runs,
not correlated 1s samples; five runs do not justify broad significance claims.

Plot acknowledged/offered/committed rates together, lag and age over time, phase
durations, per-worker load and failed-run rates. Saturation requires repeated backlog
growth plus completion/resource evidence, not high CPU alone. Low producer throughput
can mean an input bottleneck, not Spark saturation. A scaling plateau may reflect the
single canonical owner, JDBC/S3, source partitions, shuffle or serving; do not infer
that adding executors changes serialized coordination. Report throughput, correctness
and latency trade-offs together. No output count, dashboard sort or graph alone proves
correctness, scale-out or detection quality.

## Measurement references

Use the pinned runtime's [Spark 4.1.3 monitoring](https://downloads.apache.org/spark/docs/4.1.3/monitoring.html)
and [Structured Streaming guide](https://dist.apache.org/repos/dist/release/spark/docs/4.1.3/streaming/apis-on-dataframes-and-datasets.html).
They describe task/event/progress metrics; their availability still requires capture
in this application. [Kafka monitoring](https://kafka.apache.org/38/operations/monitoring/)
distinguishes client-position lag from committed offsets; use this repository's Spark
checkpoint authority for acceptance. Detailed sources/gaps are in [instrumentation](instrumentation.md).
