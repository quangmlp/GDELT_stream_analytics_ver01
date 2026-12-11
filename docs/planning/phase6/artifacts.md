# Phase 6 artifacts and schema contract

Status: proposed **documentation schemas**, not implemented validators, application
configuration keys or CLI options. [Methodology](methodology.md) defines meaning;
[instrumentation](instrumentation.md) defines available and missing sources.

## Storage and naming

Reuse the repository's ignored `.local-data/` convention. Proposed layout:

```text
.local-data/phase6/<campaign-id>/
  campaign.json
  E01/<run-id>/
    config.json
    manifest.json
    metrics.csv
    resource_metrics.csv
    events.jsonl
    spark-progress.jsonl
    logs/<component-instance>.log
    correctness.json
    results.json
    artifact-index.json
  E02/<run-id>/...
  E03/<run-id>/...
  E04/<run-id>/...
  analysis/<analysis-id>/
    inputs.json
    comparison.csv
    report.md
```

Run IDs: UTC start plus collision-resistant suffix, for example
`YYYYMMDDTHHMMSSffffffZ-<random-suffix>`; campaign and analysis IDs are stable safe
slugs. Every attempt gets a new run ID, including retries. Artifact filenames are
proposed, not outputs of a currently available runner. Never reuse a Phase 3/4
verification directory for new evidence.

Raw evidence belongs outside Git. Version only small reviewed report/manifest
summaries and retrieval instructions under `docs/`, without credentials or large
data. Keep portable object references plus checksums, not a laptop path alone.
Retain raw artifacts for accepted and failed runs under an owner-approved retention
budget. Do not delete old checkpoints/data to implement this layout.

## Configuration: `phase6-config-v1`

JSON object; required fields below. Null is allowed only where explicitly noted.
Reject unknown measurement units/experiment IDs and contradictory controls before
execution. The future validator must check references, not merely JSON syntax.

| Field | Type / constraint |
| --- | --- |
| `schema_version`, `campaign_id`, `experiment_id`, `run_id` | Strings; version above, experiment E01–E04, unique run identity |
| `cell`, `repetition`, `order_seed` | Object of independent variables, positive integer, integer; actual randomized/block order recorded |
| `workload` | Object: mode, stage scope, required output families, measured cohort, warm-up cohort, finite inventory, arrival/disorder/duplicate schedule, cache policy, cutoffs and evaluation-clock mapping |
| `dataset` | Inventory reference + SHA-256, feed/slot selection, source versions/archive checksums, parser/policy versions, actual compressed/expanded bytes, rows, unique identities and coverage/support profile |
| `analytics` | Exact UTC target/training endpoints, widths, baseline/policy versions, completeness requirements and full declared generation scope |
| `infrastructure` | Versioned profile reference/hash; driver/workers/nodes/resources, partitions/replication/retention, storage/catalog/serving identity, software/image versions and placement proof requirements |
| `controls` | Fixed trigger/batch cap/timer/pacing settings, services/query load and interference policy; distinguish fixed controls from cell variables |
| `measurement` | Explicit start/stop events, sampling intervals, clock error budget, warm-up exit, duration, drain timeout, repetition policy and acceptance/invalidation rules |
| `safety` | Owner-approved memory/disk/time bounds and orderly stop/recovery procedure reference |
| `correctness` | Independent reference input binding and namespace, comparison fields/exclusions, approved `atol=1e-10`, `rtol=1e-9`, hand-expectation reference and serving checks if applicable |
| `secrets` | References to existing secret interfaces only; never values, DSNs with passwords or tokens |

Freeze and hash this configuration before measurement. Pilots have separate IDs and
status; freeze selected levels/durations in a new campaign revision. No retrospective
threshold/configuration edits after seeing measured outcomes.

## Run manifest: `phase6-run-v1`

Required top-level object fields (proposed names/types):

| Field | Type / contents |
| --- | --- |
| `schema_version` | String `phase6-run-v1` |
| `run_id`, `campaign_id`, `experiment_id` | Strings matching frozen configuration |
| `cell`, `repetition` | Object of realized variables, positive integer |
| `config` | Artifact reference/hash object |
| `code` | Object with `commit` string, `dirty` boolean, `diff_sha256` and `patch_ref` nullable strings |
| `commands` | Array of objects with sanitized `argv` string array, `started_at_utc` string, nullable `finished_at_utc` and integer `exit_status` |
| `software` | Object of actual package/JVM/Spark/Scala/connector/storage/database versions and loaded artifact/image hashes; unknown values null with reasons |
| `infrastructure` | Object with profile reference/hash, node/worker/process/resource inventory and actual placement references |
| `dataset` | Object with inventory reference/hash, realized integer byte/row/identity counts and coverage qualification |
| `workload` | Object of resolved workload parameters, endpoints, training selection and evaluation clock |
| `timing` | Object with UTC start/end, monotonic duration/clock identity and phase boundary event references; end/duration null before termination |
| `bindings` | Object with source/publication/topic-partition offsets/query epoch/checkpoint/Silver/Gold/serving identities; inapplicable entries null with reason |
| `status` | Execution-state string defined below |
| `correctness_status`, `telemetry_status` | Independent enums below |
| `reasons` | Array of failure, invalidation or unavailability strings; empty on unqualified success |
| `retry_of` | Previous attempt run ID string or null |
| `results_ref`, `correctness_ref`, `artifact_index_ref` | Artifact reference/hash objects; null until produced, absence reason in `reasons` on final failure |
| `revision` | Nonnegative integer for atomic manifest lifecycle updates |

Record actual settings and loaded artifacts, not just defaults or Git commit. Preserve
the command environment's relevant nonsecret overrides and existing dependency lock/
JAR hashes. Record missing digests explicitly rather than claiming immutable images.
Dataset size distinguishes unique raw input from Kafka duplicates and Gold row counts.

Status transitions: `PLANNED -> RUNNING -> COMPLETED | FAILED | ABORTED`; `NOT_RUN`
records unavailable cells without pretending they started. Correctness is independently
`PASS | FAIL | NOT_RUN`; telemetry validity is independently `VALID | INVALID | PARTIAL`.
An admitted performance result requires COMPLETED + PASS + VALID and all common gates.
An eligible-history qualification flag remains separate: exact partial-window parity
does not establish historical scoring quality. Failed or partial runs remain reportable
as failure/censoring evidence, never admitted success measurements.

Publish manifest updates atomically with revision/history and seal final checksums.
Do not rewrite a frozen configuration or historical result to hide failure. Results
can be reanalyzed into a new analysis ID referencing the same immutable raw inputs.

## Raw metrics: `phase6-metrics-v1`

Long CSV header (proposed):

```csv
run_id,phase,component,instance_id,host_id,sampled_at_utc,monotonic_ns,clock_id,metric,unit,kind,value,interval_start_utc,interval_end_utc,dimensions_ref,quality
```

`kind` is counter/gauge/event/duration. `value` is numeric or empty with quality reason;
empty never means zero. Counters retain raw values and reset identity; derived rates
are separate. All interval metrics use `[start,end)`; event timestamps retain original
precision. `dimensions_ref` points to structured context, including partition, task,
source, batch or generation identity as applicable. Missing clock/interval fields are
empty only where inapplicable, with documented metric definitions. Metric names/units
are registered in the campaign from [methodology](methodology.md), not guessed later.

Resource CSV uses the same identity/time fields plus CPU seconds, effective allocated
cores, RSS bytes, cgroup current/peak/limit bytes, swap/throttle, disk read/write bytes
and operations, and network receive/transmit bytes by declared accounting scope.
Store clock tick frequency if collecting raw ticks. Map process trees and cgroups to
avoid summing child processes and their parent container twice. Host network/disk
counters include unrelated traffic unless isolated; do not call them application I/O.
Sampled RSS peak, cgroup high-water mark and JVM heap peak are different fields.
Numeric counts/offsets/monotonic times are integers, sampled values are finite numbers,
timestamps are UTC strings and identity/reference fields are strings. Non-finite
numeric values are invalid, not a substitute for a missing sample.

`events.jsonl` carries correlated structured events with event type/time, clock,
component, run and relevant identity/offset/revision bindings. Spark progress/event
logs are retained losslessly with schema/version references; the common CSV does not
replace their detailed records. IDs/checksums/URLs/errors belong here or in manifests,
not high-cardinality Prometheus labels.

## Results: `phase6-results-v1`

One object per run, with required object sections below, plus `schema_version` string
`phase6-results-v1`. Metric entries contain `name`/`unit` strings, `value` finite number
or null, `reason` nullable string, `sample_count` nonnegative integer, `scope` object
and `source_refs` artifact-reference array. Latency entries also specify the quantile
method and censored/missing counts. Artifact references throughout contain `location`
and `sha256` strings; incomplete references remain null with an explicit reason.

| Section | Required content |
| --- | --- |
| `identity` | Schema/run/configuration/raw-artifact hashes and analysis code revision |
| `status` | Execution, correctness, telemetry, historical-support qualification and admission decision/reasons |
| `accounting` | Expected/offered/acknowledged/committed/complete occurrences, valid/invalid/duplicate/conflict facts, input/output bytes and identities, missing/extra sets references |
| `phases` | Start/end/elapsed for preparation, warm-up, measured input/compute, drain, acceptance, serving and reference; boundaries can overlap and are not blindly summed |
| `metrics` | Each metric's unit, value or null/reason, scope/cohort, numerator/denominator, sample count, clock/observer uncertainty and raw source references |
| `latency` | Quantile method/sample counts, p50/p95/p99 where supported, first-output/catch-up times, missing/censored cohorts and mapping coverage |
| `resources` | Per-worker and total CPU, sampled/high-water memory, I/O/network, allocation, collection interval/gaps and accounting scope |
| `correctness` | Canonical then Gold comparison results, full scope/repair/acceptance proof, reference provenance, tolerances/exclusions, hand checks and serving activation/value checks where scoped |
| `limitations` | Failures, incomplete history, interference, unsupported levels, observer overhead and threats to interpretation |

All counts are nonnegative integers; sizes bytes; durations seconds (raw monotonic
nanoseconds retained); rates state records/s or bytes/s; ratios are dimensionless.
Use null with reason for unmeasured/unavailable values; no invented zero throughput
for NOT_RUN cells. Aggregated comparison tables reference every contributing run and
every excluded/failed attempt, realized independent variables, median/min/max/IQR,
and any uncertainty method. Derived speedup uses the identified matching baseline;
raw measurements, aggregation and narrative interpretation stay separate.

The artifact index lists relative/object location, content type, byte length, SHA-256,
producer and collection time for each retained file. Final reports include retrieval
instructions, configuration/data/software bindings and the exact future execution
command once that interface exists. Missing raw inputs or unresolvable references
block reproducibility even if a summary table looks complete.
