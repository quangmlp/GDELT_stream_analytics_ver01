# Cluster operations guide (GKE, frozen epochs)

> **Architecture status (2026-12-11).** This guide operates the **legacy frozen-epoch** deployment (attempt 9), which stays in use until the accepted B′ architecture ([ADR-008](../architecture/adr/ADR-008-continuous-slot-incremental-spark.md)) passes qualification. B′ operations (historical bootstrap, live handoff, continuous streaming, recovery and reconciliation) are specified in the [data flow](../architecture/data_flow.md) §6–§9. Their runbook will be written with the implementation.

How to run, inspect, stop and recover the deployed pipeline. The design and its rationale are in [ADR-003](../architecture/adr/ADR-003-frozen-epoch-kubernetes-deployment.md) and the [deployment design](../architecture/deployment_design.md). History and verification records are in the [Stage C record](../verification/stage_c_operational.md) and the [hardening log](../verification/stage_c_hardening_log.md). Current status: [docs index](../README.md#current-status).

All commands come from `deployment/__main__.py` (control machine) and `deployment/node.py` (in-cluster Job entry points), verified on 2026-12-11.

## 1. Architecture and responsibilities

| Service | Kind | Responsibility | Limits (requests) |
|---|---|---|---|
| postgres | StatefulSet | `control` database (`m04.*`: sources, publications, operations, heads, owners, dirty, batches, repairs) and `iceberg` JDBC catalog | 1 CPU / 1Gi (100m / 512Mi) |
| seaweedfs | StatefulSet | S3 object store: Iceberg warehouse (Silver/Gold) and curated objects | 1 / 1Gi (200m / 512Mi) |
| kafka | StatefulSet (KRaft, mTLS) | `gdelt-a9-01.{events,mentions,gkg}`, 3 partitions each | 1 / 2Gi (250m / 1536Mi) |
| clickhouse | StatefulSet | `gdelt_serving` (M07 releases), `gdelt_ops` (M09 telemetry) | 2 / 3Gi (250m / 1536Mi) |
| grafana | StatefulSet | M08 analytical dashboard, M09 operational dashboards | 500m / 512Mi |
| spark-master | Deployment | Spark Standalone master (authenticated, encrypted RPC) | 500m / 1Gi |
| spark-workers | StatefulSet ×2 | One worker per node: 2 cores, 4g; executors 3g, 2 cores, `cores.max` 4 | 2 / 8Gi (2 / 6Gi) |
| Jobs (driver, prepare, ingestion, serving, reference, verify, …) | Job, `backoffLimit` 0 | One epoch-volume operation at a time | 2 CPU / **6Gi** (500m / 4Gi) |
| telemetry Jobs | Job | `gdelt_ops` collection | 500m / 768Mi |

Other facts (VERIFIED from `deployment/kubernetes.py` and the live cluster):
- **Spark driver:** `spark.driver.memory` 3g; `spark.sql.shuffle.partitions` 8; Spark UI disabled; no event logs.
- **Volumes:** every PVC is 10Gi with a retain policy: clickhouse, epoch, grafana, kafka, postgres, seaweedfs.
- **Bronze:** on GCS through Workload Identity ([ADR-005](../architecture/adr/ADR-005-bronze-on-gcs.md)).
- **Cluster:** 2 × e2-standard-4 nodes, a hard limit of 8 vCPU. The persistent SSD quota is nearly exhausted (see the [attempt-9 plan §3.6](attempt9_deployment_plan.md)).
- **Epoch volume `/work` (RWO):**
  - `prepared/<key>/` holds `state.json`, `contract.json`, `input.json` and `checksums.json`;
  - `epochs/<key>/` holds `contract.json`, `execution/{checkpoint,runs,attempts}`, `reference/`, `serving/`, `verification/` and `evidence/`;
  - `domains/<name>.json` holds domain epoch state;
  - `acquisition/` holds the supervisor and landing area.

## 2. Prerequisites and invocation

- Use a control machine with `kubectl`, a context for the cluster, and the repository `.venv`.
- The deployment configuration is a private JSON file outside the repository (validated by `deployment/settings.py`). Never commit it.
- Secret material is installed only through `install-secrets`. Never print Secret data.

```bash
D=".venv/bin/python -m deployment --config <private-config.json>"
$D validate-config          # read-only
$D preflight --cluster      # read-only
$D status                   # read-only: pod identities and images
```

Job commands **plan only** by default; `--execute` creates the Job. Jobs are always created, never applied, deleted or retried by the CLI. A finished Job of the same name blocks a new one: save its record, then retire it (see §7).

## 3. Operation classes

| Class | Commands |
|---|---|
| Read-only | `validate-config`, `preflight`, `render`, `status`, `recovery-assessment`, `logs POD`, `collect --output DIR`, `contract-from-logs POD --output F`, any command without `--execute`, `health` Job |
| State-changing (pipeline) | `ingestion … supervise`, `prepare … epoch`, `stage-contract`, `driver`, `reference`, `serving … publish/resume/refresh`, `verify`, `telemetry collect/backfill/sample` |
| Potentially destructive or irreversible | `serving … abandon` (a publication can never be re-authorized), `apply`, `install-secrets`, `update-image` (restarts Spark pods), `stop-driver`, `recover-attempt`, deleting Jobs, ConfigMaps, PVCs, namespaces, Iceberg/ClickHouse data, or local kit volumes |
| Needs explicit owner approval | Everything in the destructive row; any GKE or IAM change; image build or push; `update-image`; new live epochs or domains; serving or activation in production scopes; data cleanup |

## 4. Pipeline stages and exact commands

The sequence for one domain epoch is supervise → prepare → contract → stage → driver → reference → serving → verify. A reference wrapper that stops on the first failure is `.local-data/a9-m09-20261210/checks/epoch_chain.sh`. It's evidence, not part of the repository CLI.

| # | Stage | Command | Effect |
|---|---|---|---|
| 1 | Acquisition (C1) | `$D ingestion --execute -- supervise --max-cycles 1` (also `--start`, `--until`, `--interval`, `--lookback-minutes`, `--delay-minutes`) | Download, validate and register Bronze; **never Kafka**. Must be bounded by `--max-cycles` or `--until` |
| 2 | Epoch freeze (C2) | `$D prepare --execute -- epoch --domain NAME --cutoff YYYYMMDDhhmmss [--create-start SLOT] [--max-offsets N]` | Admits the cumulative selection, freezes the Bronze batch, publishes to Kafka, proves an exclusive offset range, writes `contract.json`. `--create-start` creates a new domain |
| 3 | Contract extraction | `$D contract-from-logs <prepare-pod> --output <private-dir>/contract-KEY.json` | Verifies the contract digest from the Job log |
| 4 | Stage | `$D stage-contract --contract FILE --epoch KEY --execute` | Immutable ConfigMap, then `/work/epochs/KEY/contract.json` |
| 5 | Driver (M06) | `$D driver --epoch KEY --execute` | Structured Streaming `availableNow`: Silver per micro-batch, Gold once per epoch (`gold_mode='epoch'`) |
| 6 | Reference | `$D reference --epoch KEY --execute` | Independent rebuild from frozen Bronze into `p3_ref_*`/`p4_refgold_*`; result `PASS` with 6 checks |
| 7 | Serving (M07) | `$D serving --epoch KEY --execute publish` | Authorizes the epoch, stages and verifies ClickHouse, activates the next sequence |
| 8 | Verify | `$D verify --epoch KEY --execute` (or `… retry`) | Epoch verification; domain epoch becomes `COMPLETE` |

Notes:
- **`--max-offsets`:** Spark `maxOffsetsPerTrigger` in Kafka offsets. Default 50,000; allowed 1–200,000; frozen exactly as given since `2c4a751` (see [Silver performance](../../storage/docs/silver-performance.md)).
- **Job order:** `serving` and `reference` require a successful `driver` for the same epoch. `verify` requires driver, reference and serving.
- **Historical download, replay and reprocessing** use the ingestion CLI: `$D ingestion --execute -- historical|incremental|replay|reprocess|resume|summary …`. Paths and Kafka binding are fixed by the deployment (see [ingestion operations](../../ingestion/OPERATIONS.md)). The cluster's normal path is supervise (Bronze) followed by `prepare epoch` (Kafka).
- **Other source-registration commands:** `$D prepare --execute -- promote|freeze|publish|coverage-*`, and `prepare -- real-slot --slot S` (legacy B1 single slot).
- **Other serving actions:** `$D serving --epoch KEY --execute resume|refresh`. `abandon <64-hex>` supersedes a PLANNED or VALIDATED publication and needs approval.

## 5. Inspecting state

| What | Where | Read-only command |
|---|---|---|
| Domain and epoch state | `/work/domains/<name>.json` | Run a check pod with the epoch PVC mounted **read-only**, for example `.local-data/a9-m09-20261210/checks/run_check.py SCRIPT NAME "" --epoch` |
| Prepared epoch | `/work/prepared/<key>/state.json`, `input.json` (offset ranges, exclusivity, accepted records) | Same read-only check pod |
| Control heads, operations, owners, publications | `control` database, schema `m04` | `kubectl -n <ns> exec postgres-0 -- psql -U postgres -d control -Atc "select id, payload->>'state' from m04.operations …"`. Owner payloads hold tokens: select `state` only |
| M07 publications | `heads` ids `m07:<target>:<scope>:publication:<id>` | As above |
| ClickHouse releases | `gdelt_serving.active_releases`, `activations FINAL` | Admin SQL inside `clickhouse-0` (`.local-data/a9-m09-20261210/checks/chq.sh`) |
| Jobs and pod logs | Kubernetes | `$D status`, `$D logs POD`, `$D collect --output DIR` (save before retiring Jobs) |
| Operational history | `gdelt_ops` | [Telemetry guide](telemetry.md) |

### State meanings

| Record | States | Meaning and action |
|---|---|---|
| Domain epoch (`domains/*.json`) | ADMITTED → PREPARED → AUTHORIZING → ACTIVE → COMPLETE; FAILED | PREPARED: contract ready, not yet served. AUTHORIZING: serving gate passed, publication not active (a retry re-checks it and never regresses). ACTIVE: a publication is active. COMPLETE: verification passed |
| Prepared work (`prepared/*/state.json`) | PREPARING → PUBLISHING → COMPLETE; FAILED; ABANDONED | A non-terminal state blocks a new `prepare epoch` |
| Canonical operation (`m04.operations`) | PENDING, RUNNING, **UNRESOLVED**, FAILED, COMPLETE | UNRESOLVED: a commit is unknown; needs explicit repair. Any unfinished operation blocks new canonical work |
| Gold operation | COMPLETE plus `generation_state` ACCEPTED | Only ACCEPTED generations can be served |
| Owner `canonical` | RUNNING, STOPPED | RUNNING without a live driver blocks driver, reference and serving. **Lease expiry is not proof of stop** (§6) |
| Driver attempt (`execution/attempts`) | STARTED, FINISHED, FAILED (+ `.resolved.json`) | Unresolved STARTED or FAILED attempts block the next driver |
| M07 publication | PLANNED → VALIDATED → AUTHORIZED → ACTIVE; ABANDONED | One AUTHORIZED or ACTIVE publication per Gold generation. ABANDONED is final; its staged rows stay invisible |

## 6. Stop, restart and recovery (C5)

1. **Prove the driver stopped:** `$D stop-driver --record <private-dir>/stop-KEY.json` (plan), then add `--execute`. This is a graceful pod delete. It records kubelet-confirmed removal and refuses if the node isn't Ready.
2. **Resolve the attempt:** `$D recover-attempt --epoch KEY --stop-record FILE [--fenced-node NODE]`, then `--execute`. It creates the `gdelt-recover` Job. Running Job pods block it.
3. **Assess:** `$D recovery-assessment` is read-only and always reports `MANUAL_FENCING_REVIEW_REQUIRED`. A pod phase isn't proof that remote executors stopped.
4. **Prove Spark applications ended:** the master page `http://spark-master.<ns>.svc.<dns>:8080/json/` must show no `activeapps` for `gdelt-m04`. Read it from inside the cluster, for example from the master pod with Python `urllib` (the image has no `curl`). Worker pages are on `:8081/json/`.
5. **Re-run:** after resolution, re-run `driver` for the same epoch. The checkpoint is bound to the full frozen contract, and committed Silver steps are skipped through their receipts.
6. **Serving:** a failed serving Job is retried by running `serving … publish` again; the plan and publication id are immutable. Verify failures use `verify … retry`.

Never delete the epoch PVC, checkpoints or `prepared/` to "unstick" work.

## 7. Routine safeguards

- **Retiring Jobs:** save the Job JSON and its pod log, then delete the Job. A Failed Job also blocks `update-image`.
- **Image updates:** back up the private config, change only `images.application`, run `update-image` (plan) and check that `application_artifact` is unchanged, then `--execute`. A processing-artifact change needs `--artifact-transition` (new domains only).
- **Capacity:** keep SeaweedFS and the epoch PVC above 2 GiB free before a driver run. ClickHouse and Postgres have 10Gi each.
- **Local disk:** image kits need about 1.5 GB plus SeaweedFS's 1% free guard. Kit volumes are labelled `gdelt.io/qualification` and deleted only with approval.
- **Memory:** the serving container limit is 6Gi. The streaming export peaked at 3.3–3.4 GiB on 1.21M rows ([phase4](../modules/phase4.md)). Don't raise limits to fix an OOM.

## 8. Troubleshooting

| Symptom | Likely cause | Check |
|---|---|---|
| `Another epoch-volume operation is unresolved` | A previous epoch Job has no `completionTime` | `kubectl get jobs`; collect, then retire |
| `M06 must complete successfully (gdelt-driver)` | The driver Job is missing, failed, or annotated for another epoch | Job annotation `gdelt.io/epoch` |
| `Canonical owner unresolved` | Owner RUNNING after a crash | §6 |
| `Unresolved work: prepared epoch … not terminal` | Prepared `state.json` is PREPARING, PUBLISHING or FAILED | Inspect `prepared/<key>/` |
| `Frozen range holds N records but … acknowledged M` | Another producer or a duplicate send hit the topics during prepare | The epoch is unusable; prepare a new one |
| `Unresolved Jobs prevent an image update` | A Failed Job exists | Save and retire it |
| Serving OOMKilled | Images 1–5 used buffered export | Use image 6 or later (streaming export) |
| `executor_placement: UNAVAILABLE` in driver output | Spark master or worker JSON fetch failed (URLError) | Evidence gap only; read the worker pages afterwards (§6.4) |
