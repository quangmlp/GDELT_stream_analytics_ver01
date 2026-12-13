# Telemetry and operational dashboards (M09)

> **Architecture status (2026-12-11).** These views instrument the legacy epoch chain. The B′ qualification protocol requires per-endpoint, per-width timestamps t0–t8 and the derived latencies defined in the [experiment plan](../planning/experiment_plan.md#b-latency-and-qualification-protocol). They extend `stage_events`; they are not implemented yet.

Operational telemetry for the deployed pipeline: the `gdelt_ops` ClickHouse database and three Grafana operational dashboards. This is separate from the **M08 analytical dashboard** in [phase 4](../modules/phase4.md). Code: `deployment/telemetry.py`, `deployment/ops_dashboards.py`; commits `459f229`, `402a014`, `c07774e`. Commands: [cluster operations](cluster_operations.md).

**Naming note (conflict):** the code, commits and dashboards call this telemetry "M09". The [development roadmap](../planning/development_roadmap.md) uses "M09" for the Phase 6 experiments. This document follows the code.

## 1. Architecture (VERIFIED from code)

- The **collector** runs as a Kubernetes Job using the application image. It is read-only over:
  - the control SQL tables `sources`, `publications`, `operations`, `dirty`, `heads`, `batches`, `repairs` (never `owners`, which hold tokens);
  - Iceberg metadata;
  - the epoch volume;
  - Kafka offsets;
  - ClickHouse system tables.

  It writes only `gdelt_ops`. It lives under `deployment/`, so the processing artifact and the serving digest are unaffected.
- **Users:**
  - ClickHouse `ops_writer`: SELECT/INSERT on `gdelt_ops`, SELECT on `gdelt_serving` and some system tables.
  - ClickHouse `ops_reader`: read-only, same profile as `m08_reader`, used by Grafana.
  - PostgreSQL role `gdelt_telemetry`: read-only on `m04`.
  - Grafana probe account `gdelt-telemetry-probe` (Viewer).
- **Grafana datasources:**
  - `gdelt-ops`: ClickHouse `gdelt_ops`.
  - `gdelt-gcm`: Cloud Monitoring through Workload Identity; the service account has only `monitoring.viewer`. Used for node and pod CPU, memory, throttling and PVC panels.
- **Idempotency:** each event has a deterministic `event_id` from its natural keys. Tables are `ReplacingMergeTree(collected_at)` and every view reads `FINAL`, so re-collecting replaces rather than duplicates.

## 2. Commands

Prefix: `$D` = `.venv/bin/python -m deployment --config <private-config.json>`. Without `--execute`, each command only plans.

| Action | Command | Effect |
|---|---|---|
| Setup (users, schema, views) | `$D telemetry setup --execute` | Job `gdelt-telemetry-setup-*`. Admin role; **needs approval**. Images 6 and later include the `ops_reader` profile fix `c07774e`; never rerun setup with image 5 or older |
| One collection | `$D telemetry collect --execute --jobs-from <dir> [--jobs-from <dir> …]` | Job `gdelt-telemetry-collect-<UTC stamp>`, TTL 6 h. `--jobs-from` adds preserved Job records (`*job*.json`, `*retired*.json`, `cluster-identities.json`) from retired Jobs |
| Historical backfill | `$D telemetry backfill --execute --jobs-from …` | Collection plus reconstruction of historical query statistics from `system.query_log` (RECONSTRUCTED) |
| Periodic sampler | `$D telemetry sample --execute --interval 60 --duration 3600 --collect-every 2` | Job `gdelt-telemetry-sampler`. Interval 30–300 s, duration ≤ 12 h; a full collection every N ticks |
| Stop the sampler | `$D telemetry stop-sampler --execute` | Graceful delete; the sampler stops between ticks on SIGTERM |

The collector's measured overhead is about 0.006 vCPU on average and 121–137 MiB (VERIFIED, 2026-12-10). `gdelt_ops` was 573 KiB at that time.

## 3. Schema

**Tables:**
- `stage_events`: one row per stage event. Fields:
  - identity: `stage`, `event_type`, `status`, `provenance`;
  - correlation keys: `domain`, `epoch`, `source_version`, `slot`, `dataset`, `feed`, `microbatch`, `operation`, `publication`, `run_id`, `attempt_id`, `job`;
  - timing: `started_at`, `finished_at`, `duration_s`;
  - counts: `input_items`, `output_items`, `accepted`, `rejected`, `quarantined`, `already_present`, `canonical_duplicates`;
  - bytes: `input_bytes`, `output_bytes`;
  - `details` (JSON).
- `samples`: `(metric, scope, ts)` values with `source` and `provenance`; TTL 180 days.

**Views:**

| View | Use |
|---|---|
| `events`, `resource_samples` | De-duplicated (`FINAL`) base data |
| `stage_throughput` | Per-event `records_per_s` and `bytes_per_s` |
| `stage_accounting` | Per domain/epoch/stage sums of items and bytes, busy seconds |
| `freshness_source` | Per source version: milestones and the intervals between them |
| `freshness_epoch` | Per epoch: newest slot to activation and to visibility, freeze to activation, p50 and max |
| `epoch_summary` | One row per epoch: admitted sources, rows, micro-batches, Silver/Gold/driver/reference/serving/verify outcomes |
| `accounting_checks` | Invariants with PASS, FAIL or UNAVAILABLE |
| `failures`, `retries` | Failed or unresolved events; units with several attempts |

Sampled metrics:
- supervisor: acquisition cursor lag;
- Kafka: high watermark, epoch records remaining;
- ClickHouse: memory tracking, merges, merge memory, memory-limit errors, active serving parts;
- epoch PVC: used and free;
- query statistics for `m08_reader`, `m07_publisher`, `ops_reader`, `ops_writer`;
- Grafana visibility probe.

## 4. Accounting rules and provenance

- **Counts are never mixed:** source rows, accepted Kafka records, Silver observations, canonical rows and Gold rows are separate columns and stages.
- **Attempts:** a failed attempt and a later success are separate rows (`event_type`), so failures stay visible.
- **Invariants** (`accounting_checks`):
  - source rows = accepted + parser rejects;
  - accepted = exclusive offset-range records;
  - consumed (checkpoint offsets) = accepted;
  - consumed = observations in + quarantined in;
  - observations in = new + already present;
  - epoch observations = sum of new;
  - canonical = observations − duplicate occurrences;
  - epoch-mode Gold accepted computations = 1.

  A side that's missing gives **UNAVAILABLE**, not PASS.
- **Provenance:**

  | Class | Meaning |
  |---|---|
  | `OBSERVED` | Collected while, or shortly after, it happened (live collection window or sampler) |
  | `RECONSTRUCTED` | Rebuilt afterwards from authoritative records |
  | `INFERRED` | Derived from indirect evidence |
  | `UNAVAILABLE` | Not determinable |

  A later reconstruction never downgrades an OBSERVED event.

## 5. End-to-end freshness

Milestones per source version, for the first epoch that admitted it (`freshness_events`):

| Milestone | Source |
|---|---|
| `slot_end` | GDELT file timestamp |
| `discovered` | First supervisor observation; bounded by the polling interval |
| `bronze_registered` | Source registered |
| `epoch_frozen` | Epoch admitted |
| `kafka_published` | Publication completed |
| `silver_committed` | First COMPLETE micro-batch whose end offsets cover the source's publication limits |
| `gold_accepted` | Gold operation completed |
| `clickhouse_activated` | Activation `exported_at` |
| `grafana_visible` | The probe saw the release through Grafana's datasource API; `details.uncertainty_s` = probe interval |

Intervals: `discovery_s`, `acquisition_s`, `wait_for_epoch_cutoff_s`, `kafka_publish_s`, `silver_s`, `gold_s`, `serving_s`, `visibility_s`, `slot_to_activation_s`, `slot_to_visible_s`.

Under frozen epochs, the wait for the epoch cutoff usually dominates (INFERRED from the design; measure per epoch).

## 6. Dashboards and how to read them

Access: `kubectl port-forward` to the `grafana` service, HTTPS on 3000 ([foundation](deployment_foundation.md)). There is no LoadBalancer.

| UID | Title | Use |
|---|---|---|
| `gdelt-ops-overview` | A. Pipeline Overview | Stage accounting, throughput, stage duration, freshness waterfall, acquisition backlog, Kafka epoch backlog, failing invariants, failed attempts |
| `gdelt-ops-epoch` | B. Epoch & Processing Details (variables: domain, epoch) | Epoch summary, invariants, state transitions, admitted slots, **micro-batch sequence (Silver)**, Silver outcome, Gold computations, reference, publication and verification, driver attempts and Jobs, per-source freshness |
| `gdelt-ops-infra` | C. Infrastructure & Reliability | Node and pod CPU/memory against allocatable, CPU throttling, Spark worker CPU (executors run inside worker pods), PVC free and growth, Kafka watermark, ClickHouse memory/merges/parts/errors, query latency, restarts, failed Jobs, collector health |

Finding a bottleneck:
1. **Overview:** stage duration shows the dominant stage, and throughput shows rate changes between epochs.
2. **Epoch details:** the micro-batch sequence shows per-batch Silver time. Growth on later batches points to accumulated work (see [Silver performance](../../storage/docs/silver-performance.md)).
3. **Infrastructure:** check worker CPU saturation or throttling, memory near the limits (workers 8Gi, Jobs 6Gi, ClickHouse 3Gi) and PVC headroom during the same window.

Per-step Silver timings (commit intervals) are **not** in `gdelt_ops`. Use the method in [`logs/silver-performance/`](../../logs/silver-performance/README.md).

**Correlating:** every event carries `domain`, `epoch`, `microbatch`, `operation`, `publication`, `run_id`, `attempt_id` and `job`. Filter `gdelt_ops.events` on them. Domain epoch keys match `/work/epochs/<key>`. Operation ids match `m04.operations.id`. Publication ids match the M07 head ids.

## 7. Known gaps

| Gap | Status |
|---|---|
| Spark task metrics (CPU, shuffle, spill, GC, skew) | Not collected: Spark UI disabled, no event logs. See [E-S4](../planning/phase6/performance-optimization.md) |
| Per-step Silver timings | Not in `gdelt_ops`; recovered from Iceberg metadata outside telemetry |
| Kafka payload bytes | `UNAVAILABLE`: serialized payload bytes aren't recorded |
| `discovered` milestone | Accurate only to the supervisor polling interval |
| Cloud Monitoring | 60 s sampling; short peaks can be missed |
| Experiment domains `smoa`, `smob`, `smoc` | Not collected into `gdelt_ops` (NOT TESTED) |
