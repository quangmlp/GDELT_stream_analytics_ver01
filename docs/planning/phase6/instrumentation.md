# Phase 6 instrumentation inventory and gaps

Status: source inspection, 2026-11-29; no new instrumentation implemented. The
[minimal observability contract](../../architecture/component_responsibilities.md#minimal-observability-contract)
is normative. Existing fields/logs are groundwork, not a complete M09 collector.
All proposed collection below is gated by [implementation milestones](implementation-roadmap.md).

## Existing evidence versus required collection

| Boundary | Existing implementation/evidence | Gap and smallest proposed collection; owner |
| --- | --- | --- |
| Acquisition and source coverage | [M04 handoff](../../../storage/publication.py), [Bronze](../../../storage/bronze/remote.py), ingestion ledger and [Phase 2 verification](../../../storage/docs/phase2-final-verification.md) preserve source versions, expected coverage and publication state | M09 joins existing expected/verified/missing slots and retrieval/check timestamps; first-observed availability is polling-bounded, not exact upstream creation time. Do not create a second ledger |
| Parsed/valid/invalid/duplicate counts | [Silver](../../../storage/silver.py), [normalization](../../../storage/normalize.py), [Gold](../../../storage/gold.py) retain typed facts, observations/quarantine, parser and identity provenance | Snapshot/control counts are not continuous counters. M09 reconciles occurrence versus distinct fact counts, parser rejects/conflicts and retries at each boundary; specify representations before arbitrary dirty-corpus parity |
| Input bytes | [Publication](../../../storage/publication.py) verifies Bronze archive/checksum and spools parsed envelopes; parser/envelope fields retain source context | Distinguish ZIP bytes, expanded rows, serialized Kafka payload, physical network and dimension contributions. Capture each measured denominator without multiplying output rows into input volume |
| Pacing/publication | [RateLimiter](../../../ingestion/replay/rate.py), [Kafka publisher](../../../ingestion/publisher/kafka.py) delivery callbacks and [archive progress](../../../ingestion/publisher/archives.py) provide rate control, offsets and local durations | `storage.publication.publish(..., rate=...)` already supports per-file pacing; it builds a limiter per source and parses/spools before send. M03/M09 need a campaign-wide schedule plus first-attempt/ack-observation clocks and queue/backpressure spans. Delivery callbacks currently do not timestamp each acknowledgement |
| Durable publication barriers | [Publication](../../../storage/publication.py) persists destination, epoch, attempts, cursor and partition bounds in existing control records | Reuse barriers/source counts for completeness. Do not infer consumption from producer completion or reset completed publication identities to change rate |
| Streaming batches | [Job](../../../processing/streaming/job.py) persists batch intent/completion evidence with offsets and handler duration; [runtime](../../../processing/streaming/runtime.py) writes run timestamps and `query.recentProgress` at shutdown | Recent progress is bounded history, not continuous capture. M09 needs lossless progress sampling/listener capture, batch/SQL/receipt associations, checkpoint completion distinction and collector gap counters |
| Kafka offsets/lag | Query checkpoint plus batch boundaries; startup checks validate broker identity/retention in [streaming code](../../../processing/streaming/job.py) | Sample broker log ends and **checkpoint-committed** exclusive offsets together. Spark group commits/client fetched positions are not accepted progress. Verify the pinned Spark checkpoint-reader interpretation in a small correctness fixture before measurement |
| Processing rate | Spark progress rates and input rows; M06 receipt/source completion and canonical counts | Repeated DataFrame actions can inflate physical Spark input counters. Record transport occurrences, offset distance, committed facts and cohort completion separately; never sum Spark rates as unique inputs |
| Task/shuffle/GC/scan metrics | Spark runtime exposes progress/task metrics; [session setup](../../../processing/streaming/job.py) uses local defaults and disables UI | No complete retained task-event collection demonstrated. M10 configures an approved event-log location/settings; M09 correlates SQL/jobs/stages/tasks, shuffle/spill/GC/scan metrics. UI availability alone is not retained evidence |
| State/checkpoints | Persistent checkpoint binding and restart evidence in [Phase 3 report](../../modules/phase3-verification.md) | This hybrid pipeline uses bounded canonical scans, not assumed native stateful window operators. Empty `stateOperators` means N/A, not zero total state. Collect checkpoint bytes/write/commit/restore spans plus canonical table metadata/state; account snapshots once |
| Dispatch/owner wait | [Dispatcher](../../../processing/streaming/dispatcher.py) records submit/start/finish events using wall time; [pipeline](../../../processing/streaming/pipeline.py) serializes canonical work | Add monotonic queue/lock/compute/acceptance spans to existing boundaries, retaining correlated identities. Do not create a competing scheduler or change owner guarantees for telemetry |
| Windows/baselines/repairs | [Gold](../../../storage/gold.py) computes all widths; [repairs](../../../storage/repairs.py) and M06 heads/plans persist revisions, scope, dirty/complete states | Sample backlog count/oldest age and acceptance readiness from existing records. Separate full-range recomputation, incremental revisions and repairs. Isolated E02 width cost is unavailable until its reviewed M05 diagnostic boundary exists |
| Serving publication/freshness | [Publisher](../../../serving/publisher.py), [CLI receipts](../../../serving/__main__.py) retain accepted/active generation, row counts, start/finish/duration, correction/cutoff status | Existing receipts do not provide continuous backlog-age/query-visible-latency series. M09 observes existing heads/status/read-only queries; timestamp first correct visibility with polling uncertainty. Keep stable endpoint/database identity and canonical-owner authorization |
| Dashboard/query latency | [Serving verification](../../../serving/verify.py), [dashboard verification](../../../serving/dashboard/verify.py) exercise real queries, labels/time series/filters and collect query timings | Small fixed-query local samples are not representative load/scalability evidence. Reuse the query definitions, declare concurrency/cache/query mix and retain each latency, errors, result/generation bindings; M08 must not calculate metrics |
| CPU/memory/disk/network | Local runtime limits and errors appear in [Phase 4 real evidence](../../modules/phase4-real-verification-20261127.md); no complete resource time series demonstrated | M09 samples existing OS `/proc`/cgroup interfaces or available M10 platform metrics; include process trees, effective quota, throttle/swap, host context, reset identity and sampling gaps. M10 provides permissions and process-to-node mapping |
| Failures/retries/run IDs | Component exceptions, operation/publication/query IDs and structured receipts exist across modules | Standard run correlation, retry/failure taxonomy and collector health are incomplete. M09 links existing detailed identifiers in manifests/logs, not metric labels; retain original failed attempts |

## Collection design limits

Prefer existing structured receipts, PostgreSQL read-only inspection, Spark progress/
event logs and OS/platform counters. No new monitoring stack is required by this
design. Grafana already serves M08 analytics; that does not demonstrate a complete
infrastructure observability deployment. No Prometheus collector or M09 experiment
runner is assumed. `processing/experiments.py` supplies existing fixture/replay helpers,
not the four Phase 6 benchmark protocols.

Use bounded low-cardinality metric dimensions such as module/dataset/feed/status.
Keep run/host/task/offset/source/checksum/generation detail in raw logs and manifests;
do not export those as unbounded Prometheus labels. Proposed 1s sampling is a pilot
starting point, not a proven zero-overhead interval. Measure collector overhead with
observer-on/off diagnostic trials; freeze the accepted overhead/error budget before
admitting experiment results. Collector failures cannot fail open into fabricated zeros.

Spark logical input bytes, filesystem scan bytes and storage-service wire bytes are
different. Capture available FileIO/service counters only where their scope can be
proved; otherwise mark network/object request attribution unavailable. Host network
bytes include other applications. Task peaks and JVM heap are not RSS/cgroup memory.
The [methodology](methodology.md) and [schemas](artifacts.md) preserve those distinctions.

## Readiness conclusions

- Existing local correctness/recovery/reference execution is reusable; it is not a
  continuous measurement pipeline. Preserve [Phase 3](../../modules/phase3-verification.md)
  and [Phase 4](../../modules/phase4-verification.md) historical evidence unchanged.
- E01 needs calibrated global load/ack clocks, live lag and monotonic phase/correctness
  joins. `maxOffsetsPerTrigger` is a batch cap, not an offered-rate controller.
- E02 needs width isolation and representative history; all-width totals already have
  an executable path but cannot identify separate width costs.
- E04 needs a profiled real corpus ladder, per-layer byte accounting and budget checks.
- E03 additionally needs M10 independent placement, fixed resources, synchronized clocks,
  accessible persistent state and distributed smoke/reference tests. No local timing
  establishes any of those properties.

The retained real serving run's 100,296 rows are analytical output, not 100,296 input
records. Its 8,559 source occurrences and absent real eligible baseline support constrain
all sizing/interpretation. The unexecuted seven-day source profile also does not supply
the preceding 28 daily comparison windows. Complete missing metrics incrementally at
their existing owning boundaries; M09 owns evidence assembly, not analytical truth.
