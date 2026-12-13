"""M09 operational Grafana dashboards (folder "GDELT Operations"); separate from the M08 analytics dashboard.

Every panel reads persisted telemetry (`gdelt_ops` views in ClickHouse) or Google Cloud Monitoring
(Managed Prometheus / GKE system metrics through PromQL). No values are hard-coded. UTC everywhere;
units are set per field; missing data shows "No data for selection", never a silent zero.
"""
OPS = {'type': 'grafana-clickhouse-datasource', 'uid': 'gdelt-ops'}
GCM = {'type': 'stackdriver', 'uid': 'gdelt-gcm'}
NO_DATA = 'No data for selection'
DOMAIN = "domain = ${domain:sqlstring}"
EPOCH = "domain = ${domain:sqlstring} AND epoch = ${epoch:sqlstring}"
UIDS = ('gdelt-ops-overview', 'gdelt-ops-epoch', 'gdelt-ops-infra')


def sql_target(sql, timeseries=False):
    return {'refId': 'A', 'datasource': OPS, 'editorType': 'sql', 'queryType': 'timeseries' if timeseries else 'table',
            'rawSql': sql, 'format': 0 if timeseries else 1}


def promql_target(expr, project, ref='A', legend=''):
    # Grafana 12.2 migrates a query without timeSeriesList/timeSeriesQuery/sloQuery/metricQuery as "legacy" and drops
    # promQLQuery (nil dereference in cloud-monitoring promql_query.go); an empty timeSeriesList keeps it (verified live).
    return {'refId': ref, 'datasource': GCM, 'queryType': 'promQL', 'timeSeriesList': {},
            'promQLQuery': {'projectName': project, 'expr': expr, 'step': '60s'}, 'legendFormat': legend}


class Board:
    def __init__(self, uid, title, description, variables=()):
        self.panels, self.y = [], 0
        self.value = {'uid': uid, 'title': title, 'description': description, 'tags': ['gdelt', 'operations', 'm09'],
                      'timezone': 'utc', 'refresh': '1m', 'schemaVersion': 41, 'editable': False, 'graphTooltip': 1,
                      'time': {'from': 'now-24h', 'to': 'now'}, 'timepicker': {'refresh_intervals': ['1m', '5m', '15m']},
                      'templating': {'list': list(variables)}, 'panels': self.panels}

    def add(self, title, targets, description, kind='table', unit=None, w=12, h=8, overrides=()):
        x = 0 if not self.panels or self.panels[-1]['gridPos']['x'] + self.panels[-1]['gridPos']['w'] + w > 24 else \
            self.panels[-1]['gridPos']['x'] + self.panels[-1]['gridPos']['w']
        if x == 0 and self.panels:
            self.y = max(p['gridPos']['y'] + p['gridPos']['h'] for p in self.panels)
        defaults = {'noValue': NO_DATA}
        if unit:
            defaults['unit'] = unit
        panel = {'id': len(self.panels) + 1, 'type': kind, 'title': title, 'description': description,
                 'datasource': targets[0]['datasource'], 'gridPos': {'x': x, 'y': self.y, 'w': w, 'h': h}, 'targets': targets,
                 'fieldConfig': {'defaults': defaults, 'overrides': list(overrides)}}
        if kind == 'table':
            panel['options'] = {'showHeader': True, 'cellHeight': 'sm', 'footer': {'show': False}}
        if kind == 'timeseries':
            panel['options'] = {'legend': {'displayMode': 'table', 'placement': 'bottom', 'calcs': ['lastNotNull', 'max']},
                                'tooltip': {'mode': 'multi'}}
        self.panels.append(panel)
        return panel


def unit(field, value):
    return {'matcher': {'id': 'byRegexp', 'options': field}, 'properties': [{'id': 'unit', 'value': value}]}


def variable(name, sql, label):
    return {'name': name, 'label': label, 'type': 'query', 'datasource': OPS, 'query': sql, 'definition': sql,
            'refresh': 2, 'sort': 0, 'includeAll': False, 'multi': False}


DOMAIN_VAR = variable('domain', "SELECT DISTINCT domain FROM gdelt_ops.events WHERE domain != '' ORDER BY domain", 'Domain')
EPOCH_VAR = variable('epoch', "SELECT epoch FROM (SELECT epoch, min(coalesce(started_at, finished_at)) AS t FROM gdelt_ops.events "
                     "WHERE domain = ${domain:sqlstring} AND epoch != '' GROUP BY epoch) ORDER BY t", 'Epoch')
SECONDS = unit('.*(_s|seconds)$', 's')
BYTES = unit('.*bytes.*', 'bytes')
RATE = unit('.*per_s$', 'short')


def overview():
    b = Board(UIDS[0], 'GDELT Operations — A. Pipeline Overview',
              'Stage accounting, throughput, durations, freshness, backlog, lag and failures from gdelt_ops (UTC).', [DOMAIN_VAR])
    b.add('Stage accounting by epoch (items and bytes)', [sql_target(
        f"SELECT epoch, stage, event_type, events, input_items, accepted, rejected, quarantined, already_present, canonical_duplicates, "
        f"output_items, input_bytes, output_bytes, round(busy_s, 1) AS busy_s FROM gdelt_ops.stage_accounting WHERE {DOMAIN} "
        f"AND stage NOT IN ('freshness', 'epoch', 'probe') ORDER BY first_started, stage")],
        'Representations differ by stage: source rows (kafka_publish input), accepted Kafka records, Silver observations, canonical rows (silver epoch_outcome accepted), Gold analytical rows. Do not compare across representations.',
        w=24, h=10, overrides=[SECONDS, BYTES])
    b.add('Throughput by stage (records/s, bytes/s)', [sql_target(
        f"SELECT epoch, stage, event_type, count() AS units, round(sum(input_items) / sum(duration_s), 1) AS records_per_s, "
        f"round(sum(input_bytes) / sum(duration_s), 0) AS bytes_per_s, round(sum(duration_s), 1) AS busy_s FROM gdelt_ops.stage_throughput "
        f"WHERE {DOMAIN} AND duration_s > 0 GROUP BY epoch, stage, event_type ORDER BY epoch, stage")],
        'Busy-time throughput: summed input over summed unit durations. NULL input means the stage has no input-record measure.',
        overrides=[SECONDS, unit('bytes_per_s', 'Bps')])
    b.add('Stage duration per epoch', [sql_target(
        f"SELECT epoch, round(sumIf(duration_s, stage = 'prepare'), 1) AS prepare_s, round(sumIf(duration_s, stage = 'driver' AND event_type = 'run' AND status = 'SUCCEEDED'), 1) AS driver_s, "
        f"round(sumIf(duration_s, stage = 'silver' AND event_type = 'microbatch'), 1) AS silver_s, round(sumIf(duration_s, stage = 'gold' AND event_type = 'computation'), 1) AS gold_s, "
        f"round(sumIf(duration_s, stage = 'reference'), 1) AS reference_s, round(sumIf(duration_s, stage = 'serving' AND event_type = 'attempt'), 1) AS serving_s, "
        f"round(sumIf(duration_s, stage = 'verify'), 1) AS verify_s FROM gdelt_ops.events WHERE {DOMAIN} GROUP BY epoch ORDER BY min(coalesce(started_at, finished_at))")],
        'Seconds of work per stage and epoch (Silver and Gold run inside the driver).', overrides=[SECONDS])
    b.add('End-to-end freshness per epoch (waterfall)', [sql_target(
        f"SELECT epoch, sources, newest_slot_end, last_registered_at, epoch_frozen_at, silver_complete_at, gold_accepted_at, activated_at, visible_at, "
        f"round(wait_for_cutoff_p50_s) AS wait_for_cutoff_p50_s, round(wait_for_cutoff_max_s) AS wait_for_cutoff_max_s, "
        f"round(freeze_to_activation_s) AS freeze_to_activation_s, round(newest_slot_to_activation_s) AS newest_slot_to_activation_s, "
        f"round(newest_slot_to_visible_s) AS newest_slot_to_visible_s FROM gdelt_ops.freshness_epoch WHERE {DOMAIN} ORDER BY epoch_frozen_at")],
        'Milestones: slot end → discovered → Bronze registered → epoch frozen → Kafka published → Silver committed → Gold accepted → ClickHouse activated → Grafana visible (probe). wait_for_cutoff is the frozen-epoch design wait, not processing.',
        w=24, overrides=[SECONDS])
    b.add('Acquisition backlog and coverage', [sql_target(
        "SELECT ts AS time, metric, value FROM gdelt_ops.resource_samples WHERE metric IN ('acquisition_backlog', 'acquisition_missing', "
        "'acquisition_blocked', 'acquisition_registered', 'acquisition_overlap') AND $__timeFilter(ts) ORDER BY time", True)],
        'Supervisor snapshot: expected = registered + missing + blocked + backlog (overlap must be 0).', kind='timeseries', unit='short')
    b.add('Kafka epoch backlog (records not yet committed by the epoch checkpoint)', [sql_target(
        "SELECT ts AS time, concat(domain, '/', epoch) AS epoch, value FROM gdelt_ops.resource_samples WHERE metric = 'kafka_epoch_records_remaining' "
        "AND $__timeFilter(ts) ORDER BY time", True)],
        'Epoch end offsets minus the latest checkpoint-committed offsets; only while an epoch is not COMPLETE.', kind='timeseries', unit='short')
    b.add('Accounting invariants (failing or unavailable)', [sql_target(
        f"SELECT epoch, check, lhs, rhs, discrepancy, result FROM gdelt_ops.accounting_checks WHERE {DOMAIN} AND result != 'PASS' ORDER BY epoch, check")],
        'Every invariant per epoch; PASS rows are hidden here (see dashboard B). UNAVAILABLE means a side has no evidence.')
    b.add('Failed attempts and retried units', [sql_target(
        f"SELECT epoch, stage, unit, attempts, failed_attempts, first_started, last_finished FROM gdelt_ops.retries WHERE {DOMAIN} OR domain = '' "
        f"ORDER BY last_finished DESC LIMIT 200")],
        'A failed attempt remains visible after a successful retry.')
    return b.value


def epoch_details():
    b = Board(UIDS[1], 'GDELT Operations — B. Epoch & Processing Details',
              'One frozen epoch: sources, micro-batches, Silver/Gold accounting, reference, publication, verification and recovery.', [DOMAIN_VAR, EPOCH_VAR])
    b.add('Epoch summary', [sql_target(f"SELECT * FROM gdelt_ops.epoch_summary WHERE {EPOCH}")],
          'Counts per representation; gold_computations under Option A should be 1 per accepted epoch.', w=24, h=6, overrides=[SECONDS])
    b.add('Accounting invariants', [sql_target(f"SELECT check, lhs, rhs, discrepancy, result FROM gdelt_ops.accounting_checks WHERE {EPOCH} ORDER BY check")],
          'Each check compares two independently recorded quantities.')
    b.add('State transitions (UTC)', [sql_target(
        f"SELECT finished_at AS at, JSONExtractString(details, 'from') AS from_state, status AS to_state FROM gdelt_ops.events "
        f"WHERE {EPOCH} AND stage = 'epoch' AND event_type IN ('transition', 'admitted') ORDER BY at")], 'Domain-epoch lifecycle.')
    b.add('Source slots admitted first by this epoch', [sql_target(
        f"SELECT slot, dataset, feed, count() AS sources FROM gdelt_ops.freshness_source WHERE {EPOCH} GROUP BY slot, dataset, feed ORDER BY slot, dataset, feed")],
        'Earlier slots belong to predecessor epochs (cumulative domain).')
    b.add('Micro-batch sequence (Silver)', [sql_target(
        f"SELECT microbatch, status, started_at, finished_at, round(duration_s, 1) AS duration_s, input_items AS records_consumed, accepted AS observations_in, "
        f"quarantined, already_present AS already_present_rows, output_items AS new_observations, output_bytes, provenance FROM gdelt_ops.events "
        f"WHERE {EPOCH} AND stage = 'silver' AND event_type = 'microbatch' ORDER BY started_at")],
        'records_consumed = checkpoint offset distance; already_present_rows = inputs whose row_id already existed (replay). Canonical duplicates are separate.',
        w=24, overrides=[SECONDS, BYTES])
    b.add('Silver outcome: observations, quarantine, canonical rows', [sql_target(
        f"SELECT output_items AS observations, quarantined, accepted AS canonical_rows, canonical_duplicates AS canonical_duplicate_occurrences, "
        f"JSONExtractRaw(details, 'canonical_by_dataset') AS canonical_by_dataset, JSONExtractRaw(details, 'duplicate_occurrences_by_dataset') AS duplicates_by_dataset "
        f"FROM gdelt_ops.events WHERE {EPOCH} AND stage = 'silver' AND event_type = 'epoch_outcome'")],
        'canonical rows = observations − canonical duplicate occurrences (shared business key).')
    b.add('Gold computations', [sql_target(
        f"SELECT stage, operation, status, started_at, finished_at, round(duration_s, 1) AS duration_s, output_items AS analytical_rows, "
        f"JSONExtractRaw(details, 'rows') AS rows_by_table, output_bytes FROM gdelt_ops.events WHERE {EPOCH} AND stage IN ('gold', 'reference_gold') "
        f"AND event_type = 'computation' ORDER BY started_at")],
        'Windows, baselines and bursts are analytical rows, not input records. reference_gold is the independent batch reference.', w=24, overrides=[SECONDS, BYTES])
    b.add('Reference result', [sql_target(
        f"SELECT status, round(duration_s, 1) AS duration_s, input_items AS source_rows, rejected AS parser_rejects, accepted AS silver_rows, "
        f"JSONExtractInt(details, 'checks_passed') AS checks_passed, JSONExtractInt(details, 'checks_total') AS checks_total, "
        f"JSONExtractRaw(details, 'gold_mismatches') AS gold_mismatches FROM gdelt_ops.events WHERE {EPOCH} AND stage = 'reference'")],
        'Independent batch reference of the same frozen input.', overrides=[SECONDS])
    b.add('Publication and verification', [sql_target(
        f"SELECT stage, event_type, status, publication, finished_at, round(duration_s, 1) AS duration_s, output_items AS logical_rows, "
        f"JSONExtractRaw(details, 'sequence') AS sequence, JSONExtractRaw(details, 'rows_reinserted_inferred') AS rows_reinserted_inferred, "
        f"JSONExtractRaw(details, 'kind') AS verify_kind FROM gdelt_ops.events WHERE {EPOCH} AND stage IN ('serving', 'verify') ORDER BY finished_at")],
        'Serving attempts (each execution), the publication outcome (logical vs inferred physical rows) and verification runs.', w=24, overrides=[SECONDS])
    b.add('Driver attempts, recovery and Jobs (UTC timeline)', [sql_target(
        f"SELECT coalesce(started_at, finished_at) AS at, stage, event_type, status, coalesce(nullIf(attempt_id, ''), nullIf(run_id, ''), job) AS unit, "
        f"finished_at, round(duration_s, 1) AS duration_s, provenance FROM gdelt_ops.events WHERE {EPOCH} AND stage IN ('driver', 'recovery', 'k8s_job') ORDER BY at")],
        'FAILED attempts, resolutions and retried Jobs stay visible.', w=24, overrides=[SECONDS])
    b.add('Per-source freshness (seconds between milestones)', [sql_target(
        f"SELECT slot, dataset, feed, round(discovery_s) AS discovery_s, round(acquisition_s) AS acquisition_s, round(wait_for_epoch_cutoff_s) AS wait_for_epoch_cutoff_s, "
        f"round(kafka_publish_s) AS kafka_publish_s, round(silver_s) AS silver_s, round(gold_s) AS gold_s, round(serving_s) AS serving_s, "
        f"round(visibility_s) AS visibility_s, grafana_probe_uncertainty_s, round(slot_to_activation_s) AS slot_to_activation_s "
        f"FROM gdelt_ops.freshness_source WHERE {EPOCH} ORDER BY slot, dataset, feed")],
        'Visibility comes from the Grafana probe; its uncertainty is the probe interval.', w=24, overrides=[SECONDS])
    return b.value


def infrastructure(project, namespace):
    b = Board(UIDS[2], 'GDELT Operations — C. Infrastructure & Reliability',
              'GKE node/pod resources from Google Cloud Monitoring (Managed Prometheus); ClickHouse, Kafka and probe samples from gdelt_ops.')
    ns = f'namespace="{namespace}"'
    b.add('Node CPU (cores) vs allocatable', [
        promql_target('sum by (node) (rate(container_cpu_usage_seconds_total{container!=""}[5m]))', project, 'A', 'used {{node}}'),
        promql_target('sum by (node_name) (kubernetes_io:node_cpu_allocatable_cores{monitored_resource="k8s_node"})', project, 'B', 'allocatable {{node_name}}')],
        'All containers on each node, including system pods.', kind='timeseries', unit='short')
    b.add('Node memory (working set) vs allocatable', [
        promql_target('sum by (node) (container_memory_working_set_bytes{container!=""})', project, 'A', 'used {{node}}'),
        promql_target('sum by (node_name) (kubernetes_io:node_memory_allocatable_bytes{monitored_resource="k8s_node"})', project, 'B', 'allocatable {{node_name}}')],
        'Working-set bytes.', kind='timeseries', unit='bytes')
    b.add('Pod CPU (cores)', [promql_target(f'sum by (pod) (rate(container_cpu_usage_seconds_total{{{ns},container!=""}}[5m]))', project, 'A', '{{pod}}')],
          'Includes Job pods (driver, telemetry) while they run.', kind='timeseries', unit='short')
    b.add('Pod memory (working set)', [promql_target(f'sum by (pod) (container_memory_working_set_bytes{{{ns},container!=""}})', project, 'A', '{{pod}}')],
          'Working-set bytes per pod.', kind='timeseries', unit='bytes')
    b.add('CPU throttling (share of CFS periods throttled)', [promql_target(
        f'sum by (pod) (rate(container_cpu_cfs_throttled_periods_total{{{ns},container!=""}}[5m])) / sum by (pod) (rate(container_cpu_cfs_periods_total{{{ns},container!=""}}[5m]))',
        project, 'A', '{{pod}}')], 'Only containers with CPU limits report CFS periods.', kind='timeseries', unit='percentunit')
    b.add('Spark worker CPU (executors run inside worker pods)', [promql_target(
        f'sum by (pod) (rate(container_cpu_usage_seconds_total{{{ns},pod=~"spark-workers-.*",container!=""}}[5m]))', project, 'A', '{{pod}}')],
        'Executor utilization as worker-pod cores; each worker offers 2 cores to Spark.', kind='timeseries', unit='short')
    b.add('PVC free space', [promql_target(f'sum by (persistentvolumeclaim) (kubelet_volume_stats_available_bytes{{{ns}}})', project, 'A', '{{persistentvolumeclaim}}')],
          'Reported only while a pod mounts the volume (the epoch PVC appears during Jobs). Abort threshold: 2 GB free.', kind='timeseries', unit='bytes')
    b.add('PVC used and growth over 1 h', [
        promql_target(f'sum by (persistentvolumeclaim) (kubelet_volume_stats_used_bytes{{{ns}}})', project, 'A', 'used {{persistentvolumeclaim}}'),
        promql_target(f'sum by (persistentvolumeclaim) (delta(kubelet_volume_stats_used_bytes{{{ns}}}[1h]))', project, 'B', 'growth/1h {{persistentvolumeclaim}}')],
        'Used bytes and their 1-hour change.', kind='timeseries', unit='bytes')
    b.add('Kafka: high watermark and epoch backlog', [sql_target(
        "SELECT ts AS time, concat(metric, ' ', scope, if(epoch != '', concat(' ', epoch), '')) AS series, value FROM gdelt_ops.resource_samples "
        "WHERE metric IN ('kafka_high_watermark', 'kafka_epoch_records_remaining') AND $__timeFilter(ts) ORDER BY time", True)],
        'Topic log ends (sum of partitions) and records an active epoch has not yet committed.', kind='timeseries', unit='short')
    b.add('ClickHouse memory and merges', [sql_target(
        "SELECT ts AS time, metric, value FROM gdelt_ops.resource_samples WHERE metric IN ('clickhouse_memory_tracking_bytes', 'clickhouse_merge_memory_bytes') "
        "AND $__timeFilter(ts) ORDER BY time", True)], 'MemoryTracking and memory used by running merges.', kind='timeseries', unit='bytes')
    b.add('ClickHouse merges, parts and memory-limit errors', [sql_target(
        "SELECT ts AS time, metric, value FROM gdelt_ops.resource_samples WHERE metric IN ('clickhouse_merges_running', 'clickhouse_serving_active_parts', "
        "'clickhouse_memory_limit_exceeded_total') AND $__timeFilter(ts) ORDER BY time", True)],
        'memory_limit_exceeded_total is cumulative since server start; any increase is an abort condition.', kind='timeseries', unit='short')
    b.add('Grafana / serving query latency (p50, p95)', [sql_target(
        "SELECT ts AS time, concat(scope, ' ', replaceOne(metric, 'clickhouse_query_', '')) AS series, value FROM gdelt_ops.resource_samples "
        "WHERE metric IN ('clickhouse_query_p50_ms', 'clickhouse_query_p95_ms') AND $__timeFilter(ts) ORDER BY time", True)],
        'From system.query_log per sampling interval; m08_reader is the Grafana analytics datasource.', kind='timeseries', unit='ms')
    b.add('Pod restarts (cumulative) and failed pods', [
        promql_target(f'sum by (pod_name) (kubernetes_io:container_restart_count{{monitored_resource="k8s_container",namespace_name="{namespace}"}})', project, 'A', 'restarts {{pod_name}}'),
        promql_target(f'sum by (pod) (kube_pod_status_phase{{{ns},phase="Failed"}})', project, 'B', 'failed {{pod}}')],
        'Restart counters per pod; Failed-phase pods (failed Job pods remain until their Job is retired).', kind='timeseries', unit='short')
    b.add('Failed Jobs (from collected Job records)', [sql_target(
        "SELECT job, epoch, status, started_at, finished_at, round(duration_s, 1) AS duration_s, provenance FROM gdelt_ops.events "
        "WHERE stage = 'k8s_job' AND status != 'SUCCEEDED' ORDER BY coalesce(finished_at, started_at) DESC LIMIT 100")],
        'Includes retired Jobs whose records were preserved.', overrides=[SECONDS])
    b.add('Telemetry collector health', [sql_target(
        "SELECT ts AS time, metric, value FROM gdelt_ops.resource_samples WHERE metric IN ('grafana_probe_ok', 'grafana_probe_latency_ms', 'acquisition_running') "
        "AND $__timeFilter(ts) ORDER BY time", True)], 'Gaps mean the sampler was not running.', kind='timeseries')
    return b.value


def build(project, namespace):
    return {'overview.json': overview(), 'epoch.json': epoch_details(), 'infrastructure.json': infrastructure(project, namespace)}


PROVIDER = """apiVersion: 1
providers:
  - name: GDELT Operations
    folder: GDELT Operations
    type: file
    disableDeletion: true
    editable: false
    updateIntervalSeconds: 30
    options:
      path: /var/lib/grafana/ops-dashboards
"""
