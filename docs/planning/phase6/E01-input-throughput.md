# E01 — Input throughput

Status: specified, not executed. Requires the [common methodology](methodology.md),
[artifact contract](artifacts.md) and [instrumentation gate](instrumentation.md).

## Experimental contract

| Item | Specification |
| --- | --- |
| Objective | Measure useful progress, queue growth and catch-up as Kafka input rate varies |
| Research question | Which offered rates can the fixed declared pipeline trace keep up with, and where is the limiting stage? |
| Hypothesis | Above a workload-specific knee, acknowledged rate exceeds completed progress and lag/latency grow; source or canonical coordination may limit capacity before executor CPU saturates |
| Independent variable | Global scheduled first-attempt replay records/s; actual offered/acknowledged rates are outcomes |
| Candidate levels | Calibrate `r0` conservatively from a correctness-valid producer/consumer pilot; propose 0.25r0, 0.5r0, r0, 1.5r0, 2r0, deduplicated after rounding. 100/500/1000/5000 are optional later levels only if pilots/corpus/resources justify them |
| Controlled variables | Frozen corpus and feed mix, row-size/fan-out distribution, source order, topic/partition count and routing, producer batching, maxOffsetsPerTrigger, trigger/timer, fixed endpoint/evaluation-clock trace, training, all three widths, initial state/cache, CPU/RAM and storage/sink configuration |
| Dependent variables | Scheduled/offered/acknowledged/committed/completed rows and payload bytes/s; per-partition lag and oldest outstanding age; queue/processing/ready/end-to-end latency; CPU/RSS, GC/spill, owner wait, export backlog and failure rate |
| Workload | Primary: fixed closed-endpoint finite incremental replay into an isolated M06 scope, warm training first if used. Gold-only and Gold→M07 serving completion reported separately. Scheduled live-like trace is a separately named variant, not a silent replacement |
| Dataset/provenance | Same checksum-bound Bronze inventory for every rate; enough distinct evaluation occurrences for warm-up, measured load and drain. Preserve event timestamps and identities, not repeated copies masquerading as new data |
| Infrastructure | First instrumented local diagnostic; final claims name actual M10 deployment. Freeze broker/catalog/S3/ClickHouse resources and consistent serving node; M08 off or fixed read workload |
| Measurement boundaries | Phase clock: bootstrap/warm-up → measured offered load → producer stopped → drain → reference validation. Use acknowledgement-cohort completion latency and fixed total elapsed as well as interval rates |
| Warm-up | Common policy; replay same training/bootstrap inputs per run outside timing. No partial source can establish baseline readiness. Freeze warm-up rule before rates are tested |
| Repetitions | Five independent runs/level, randomized blocked order; declared three-run fallback exploratory only |
| Collection | M03 attempt/ack traces; M06 live progress and checkpoint joins; dispatcher/owner spans; M07 visibility probes; M10 process/cgroup resources at calibrated interval |
| Raw artifacts | Source/pacing schedule, delivery receipts, offsets, all progress events, stage spans, checkpoint references, SQL acceptance/repair snapshots, serving receipts/probes, resource samples and errors |
| Aggregation | Common cohort rates, per-run latency quantiles, lag slope/age, run medians/IQR and all-attempt failure table; separate transport duplicates from net canonical facts |
| Interpretation | A sustainable designation applies only to the tested trace/scope and durations. Distinguish sender-limited, intake-cap-limited, compute/owner-limited and export-limited cells |
| Threats | Small corpus, large GKG envelopes, burst shape, rate reset per file, producer backpressure, source pre-parsing, variable batch fragmentation, increasing canonical size/scope, clock error and co-location |
| Acceptance | Correctness PASS; offered/ack/committed accounting reconciles; complete synchronized sampling and phase boundaries; repetitions complete or explicit failures; classification supported by measured backlog/drain, with no target speed required |

## Procedure and saturation decision

1. Freeze dataset manifests, initial empty isolated namespaces and endpoint set. Record
   historical bootstrap separately. Current M06 freezes source inventory; do not add
   unregistered files mid-run. Limit primary E01 to a declared finite scope so growth
   in endpoint count is not confused with a rate effect.
2. Pilot the producer alone and the integrated pipeline without changing message
   schema. Record time spent reading/verifying/parsing each archive before sends.
   `storage/publication.py:publish(rate=...)` already paces, but creates a limiter
   per source. A future M03-compatible pacing orchestration must preserve one global
   schedule (or explicitly reconcile per-file idle gaps). M09 measures, not replaces,
   publication/registration/barrier authority.
3. Replay the same evaluation trace at each selected rate. Rate limiter settings do
   not prove achieved load: record scheduled versus actual enqueue times and broker
   acknowledgements. Delivery retry attempts cannot inflate unique offered throughput.
   `rate=0` is unpaced maximum, a separately labeled endpoint, not zero load.
4. Sample broker end offsets and completed Spark checkpoints concurrently. For each
   measured run fit an ordinary least-squares lag-versus-time slope and compare first/
   last-third median lag, age and queue wait. Freeze the practical no-growth tolerance
   in the pilot (based on batch sawtooth and sampling uncertainty), not after outcomes.
5. Repeat load/drain: stop input at the declared cohort boundary, wait for every source
   complete and all required repairs/Gold/serving acceptance. Measure catch-up from
   producer stop to correct convergence. Timeout is right-censored saturation evidence.
6. Call a level **keeping up** only when acknowledged load tracks offered load within
   the predeclared generator tolerance, lag/age have no persistent positive trend beyond
   that tolerance, drain succeeds and correctness passes across repetitions. Call a
   repeated growth case overloaded; otherwise mark inconclusive. High CPU alone is
   insufficient. Record coefficient/tolerance/raw samples, not just a boolean verdict.

Scheduled live-like runs also need a frozen externally supplied replay-clock mapping,
due endpoint list and disorder policy independent of consumer progress. Freeze that
mapping per level and explain rate-dependent arrival lateness; these are trace-specific
results, not a stationary capacity claim. Today's growing full-generation range and
bounded scans prevent an unqualified infinite-stream throughput extrapolation.

## Output and blockers

Table by rate: requested/actual/ack/committed/completed rates, bytes/s, batch distribution,
lag slope/max/age, p95 latency, peak resources, drain time, correctness/status and
bottleneck. Plot time-aligned rates/lag/queue and saturation versus rate. Do not report
Spark's repeated-action row counter as newly consumed input. Missing global pacing,
continuous offset capture, timestamp cohort joins or adequate corpus blocks final E01;
see [implementation dependencies](implementation-roadmap.md). No E01 CLI exists yet.
