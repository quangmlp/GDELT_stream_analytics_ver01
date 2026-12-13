# Stage A — Kubernetes deployment foundation (A2–A6)

Status: **implemented and locally tested; NOT cluster-qualified**. This toolkit
prepares the first controlled deployment in the
[minimum cloud roadmap](../planning/minimum_cloud_implementation.md), using the
[deployment design](../architecture/deployment_design.md). It does not implement
Stage C epoch planning, continuous supervision, automatic failover or Phase 6.
[A1 qualification](../verification/a1_image_qualification.md) remains the runtime
reference; the new source requires a derivative image, not reuse of its old artifact.
See [Stage A evidence](../verification/stage_a_foundation.md) for checks actually run.

## Target and prerequisites

Use a dedicated IPv4 Kubernetes namespace on a selected **exact Kubernetes patch
version >=1.34**, an enforcing NetworkPolicy CNI, CoreDNS with the standard
`kube-system` / `k8s-app=kube-dns` labels, private pod/service routing and a CSI
StorageClass with **Retain** reclaim policy. NodeLocal DNS, proxy-only Internet
egress and nonstandard DNS labels need an owner-reviewed policy adjustment before
use; the supplied default-deny policy must not be disabled to make probes pass.
The CLI uses an explicit context and validates its actual server version; review
that context's API server/certificate/account before any mutation. No cloud
provider, account, region-specific service or paid resource is created by the tool.

A practical initial estimate is one service node with **8 vCPU / 32 GiB** and
two compute nodes each **4 vCPU / 16 GiB**, plus the cluster control plane.
These are capacity estimates, not measured throughput requirements or sufficient
Phase 6 sizing. Allocate headroom for kube-system, CSI, CNI, image extraction and
spills. Rendered application requests total **11 CPU / 27 GiB** while a driver
runs (two workers 4 CPU/12 GiB; services/master/driver 7 CPU/15 GiB).
Initialization/health/ingestion/prepare/serving/probe Jobs run sequentially; a
health Job during an active driver needs additional capacity. Stateful limits
and spills can exceed requests. Preflight subtracts existing pod requests and
uses conservative placement; CSI zone affinity and actual scheduling remain live
checks. Label two distinct compute nodes `gdelt.io/pool=compute` and service
nodes `gdelt.io/pool=services` (or supply existing provider labels).

Six separate RWO PVCs default to PostgreSQL 20 GiB, SeaweedFS 100 GiB, Kafka
50 GiB, ClickHouse 40 GiB, Grafana 5 GiB, epoch 20 GiB: **235 GiB total**.
All are separate resources, without workload owner references. The epoch PVC
holds POSIX locks, frozen contract, checkpoint, acquisition reports and evidence;
it is mounted by one controlled operation at a time. Confirm CSI fsGroup,
exclusive volume attachment, `flock`, rename and fsync behavior. RWO alone does
not prevent concurrent writers on the same node. Do not replace these paths with
object-store mounts. This profile is single-instance stateful infrastructure,
not HA or infrastructure-loss qualification. Bronze remains application append-only.

Services: PostgreSQL 5432 TLS; S3 8334 HTTPS; Kafka 9093 client mTLS / 9094 private
controller; ClickHouse 8443 HTTPS; Grafana 3000 HTTPS; Spark master 7077, worker
7078, driver 7090, block manager 7091, executor 7092. Spark web UIs 8080/8081 are
private administrative interfaces. There are no NodePorts, public load balancers
or public databases. Spark RPC uses shared-secret authentication and AES encryption
without SASL fallback. A shared worker credential for canonical object writes is
required by the existing Spark FileIO contract; workers receive no SQL/admin
credentials. Initialization alone receives admin credentials. Pod service accounts
have no mounted API tokens; the operator Role is namespace-scoped and has no
delete permission. An owner binds that Role to an existing trusted operator
identity; namespace creation and read-only nodes/StorageClass/all-namespace pod
inspection need owner-granted permissions outside that Role.

## GKE Free Trial two-node profile (candidate, offline-validated, not provisioned)

The owner keeps the Google Cloud Free Trial **without paid billing**. Its documented
limit of 8 concurrent Compute Engine vCPUs (verify the current terms at sign-up) rules
out the three-node estimate above. This profile is **configuration only**: no code
change was needed. The private candidate (placeholders for context, exact GKE version,
registry digests and Kafka cluster ID) and its offline evidence are in
`.local-data/deployment/free-trial-profile-20261207/`.

**Profile.** One zonal GKE Standard cluster with Dataplane V2, VPC-native networking,
private nodes and Private Google Access. Exactly one node pool of **2 × e2-standard-4**
(8 vCPU, 32 GB). Both nodes carry `gdelt.io/services=true` and `gdelt.io/compute=true`;
the config uses those two keys as its `services` and `compute` selectors. Required
worker anti-affinity places one Spark worker per node. There is no third node, bastion
or load balancer.

| Component | Requests (CPU / memory) | Limits | Basis |
|---|---|---|---|
| spark-worker ×2 | 2 / 6Gi | 2 / 8Gi | Validator minimum; worker registers 2 cores / 4g; executor 3g |
| driver (and every Job) | 500m / 4Gi | 2 / 6Gi | Validator minimum memory; driver heap 3g |
| kafka | 250m / 1536Mi | 1 / 2Gi | Rendered heap is fixed at 1g |
| clickhouse | 250m / 1536Mi | 2 / 3Gi | Local real-slot export needed about 1.5 GiB |
| postgres, seaweedfs | 100m and 200m / 512Mi | 1 / 1Gi | Native qualification ran within 512m / 768m caps |
| spark-master | 100m / 768Mi | 500m / 1Gi | 512m daemon heap |
| grafana | 100m / 256Mi | 500m / 512Mi | — |

**Offline placement.** The unmodified `preflight`, run over a simulated two-node cluster,
fits all of these.

- **Assumptions:** allocatable 3.92 CPU / 12.9 GiB per node from GKE's reservation
  formula, plus about 0.53–0.56 CPU and 0.63–0.72 GiB of assumed kube-system requests
  per node.
- **node A:** worker, master, PostgreSQL, SeaweedFS, Kafka, ClickHouse. Requests 3.46
  CPU / 11.45 GiB; free 0.46 CPU / 1.45 GiB.
- **node B:** worker, driver/Job slot, Grafana. Requests 3.13 CPU / 10.87 GiB; free
  0.79 CPU / 2.03 GiB.
- No pod has init containers or sidecars. kubeconform 1.34.1: 71/71 valid. Live
  `preflight --cluster` re-does this accounting with the real kube-system pods at
  Stage A.

Operating rules this profile imposes:
- **One driver-sized Job at a time, including `health` and `initialize`.** A second
  4Gi Job does not fit. The epoch Jobs are already serialized, but health and
  initialize are not, so the operator must not start them while any epoch Job runs.
- **Limits are overcommitted** (node A: 16.7 GiB of limits on 12.9 GiB allocatable).
  That is acceptable because expected working sets are about 9 GiB in total. Watch
  for memory pressure or evictions in `collect`.
- **Kafka retention** is set to 720 h in the candidate. With intermittent operation,
  a pause longer than the 168 h default would expire frozen transport records (M06
  then refuses and requires a Bronze replay).

**Upgrades and scaling.** GKE does not set these by default; set them explicitly when
creating the pool.
- Node pool `--num-nodes 2`, with autoscaling **disabled**.
- Node auto-provisioning **not enabled**.
- `--max-surge-upgrade 0 --max-unavailable-upgrade 1`. A default surge upgrade would
  try to create a third 4-vCPU node, beyond the trial limit.
- Consequence of `maxUnavailable=1`: draining node A cannot fit its services on node B,
  so **a node upgrade is a full outage until the node returns**.
- Use a release channel with a weekend maintenance window. For the Stage A/B window,
  add a **`no_upgrades` maintenance exclusion**. Current docs allow up to 90 days and recommend at most 30; the runbook uses 30.
- Why `no_upgrades` and not just node upgrades: `kubernetes_version` is part of the
  configuration fingerprint stored on the namespace. Even a control-plane **patch**
  upgrade makes `preflight` refuse, and changing the config then makes the toolkit
  refuse the namespace. A reviewed version-update procedure is a repeated-use (D4)
  follow-up.
- Auto-repair recreates a node in place rather than adding one; it can still disrupt
  one node.


**Storage.** One Retain StorageClass named `gdelt-retain`: provisioner
`pd.csi.storage.gke.io`, `reclaimPolicy: Retain`, `volumeBindingMode:
WaitForFirstConsumer`, `allowVolumeExpansion: true`. Data PVCs total **80 GiB**:

| Component | PVC | Disk type | Access | Retain | Sizing basis |
|---|---:|---|---|---|---|
| seaweedfs (Bronze archives, Iceberg data/metadata, staging) | 30Gi | pd-balanced (recommended) | RWO | Retain | Six-archive slot ≈ 12 MB ZIP; Silver/Gold and Iceberg snapshots were estimated MB-scale; **measured on attempt 8 (2026-12-10): Iceberg 2.54 GB for 36 sources**, see attempt-9 plan §3.6 |
| postgres (control + Iceberg JDBC catalog) | 10Gi | same | RWO | Retain | Small metadata; 10 GiB is the practical PD minimum |
| kafka (log, 720 h retention) | 10Gi | same | RWO | Retain | 8,559 records per epoch, a few MB |
| clickhouse (serving data and logs) | 10Gi | same | RWO | Retain | About 100k serving rows locally |
| grafana | 10Gi | same | RWO | Retain | Minimum size; dashboards are provisioned from config |
| epoch (contract, checkpoints, evidence, acquisition landing) | 10Gi | same | RWO | Retain | Single-slot acquisition and evidence; expand before larger windows |

- **Limitations:** Phase 6 volume work (E04) and multi-day acquisitions need expansion,
  which `allowVolumeExpansion` permits without recreating volumes. No backup volume
  exists; D3 is out of scope.
- **Disk type:** recalled Google documentation (verify at sign-up) scales `pd-standard`
  performance with size: roughly 0.75 read IOPS and 0.12 MB/s per GB. A 10 GB volume
  gets only a few IOPS, which is too slow for PostgreSQL, Kafka and ClickHouse.
  `pd-balanced` keeps a per-VM baseline (about 3,000 IOPS / 140 MB/s) and costs about
  $0.06/GB-month more. **Recommendation: pd-balanced** for data, if the trial project's
  SSD quota allows; fall back to `pd-standard` only as an explicit, slower choice.
- **Boot disks: 50 GB each.** A 30 GB boot disk leaves roughly 20 GB after the OS for:
  the 4.3 GB application image (compressed layers plus unpacked snapshot), about 2 GB of
  service images, logs, and up to 8 GiB of `emptyDir` scratch per Spark pod. Kubelet
  disk-pressure eviction would be likely; 50 GB leaves workable headroom.
- **SSD quota:** all pd-balanced is about 180 GB of SSD quota (80 data + 2 × 50 boot).
  The owner's quota is 250 GB, which leaves about 70 GB for volume expansion. Standard
  boot disks would free another 100 GB.

**Network and NAT.** Nodes have no external IPs. Image pulls from Artifact Registry and
Google API calls use Private Google Access and need no NAT. Cloud NAT (one Cloud
Router, one NAT gateway, one auto-allocated IP, covering the subnet primary and pod
ranges) is needed only for:
- HTTPS GDELT acquisition (`data.gdeltproject.org`);
- Grafana's start-up download of the ClickHouse plugin;
- Docker Hub service images, unless they are mirrored by digest into Artifact Registry.
  **Mirroring is recommended**: it avoids Docker Hub rate limits and NAT traffic.

The pod NetworkPolicy already limits public egress to the ingestion and Grafana pods.
Operators reach the control plane through its authorized-network public endpoint, and
Grafana through `kubectl port-forward`; there is no LoadBalancer.

**Indicative cost.** us-central1, estimates to verify in the pricing calculator.
- **Prices used:** e2-standard-4 about $0.134/h (third-party calculators); pd-balanced
  about $0.10/GB-month and pd-standard about $0.04 (recalled); Cloud NAT
  $0.0014/VM-hour, $0.005/IP-hour and $0.045/GiB (official page read); Artifact
  Registry about $0.10/GB-month beyond 0.5 GB.
- **GKE cluster fee:** the zonal Standard fee of $0.10/h is expected to be covered by
  GKE's $74.40/month free-tier credit. Confirm that it applies to a trial billing
  account; otherwise add about $2.40/day.
- **Running** (2 nodes, 2 × 50 GB pd-balanced boot, NAT per-VM fee): about **$0.284/h**.
  Boot disks are deleted with the nodes when the pool is resized to 0.
- **Always on:** 80 GiB data PVCs about $8.00/month, NAT IP about $3.65/month, Artifact
  Registry about $0.45/month. That is about **$0.40/day** even while scaled to zero.
- **Egress and NAT data** for the bounded workload: under $1.

| Nodes running | Per day | 30 days | 90 days | $300 credit lasts |
|---|---:|---:|---:|---|
| 8 h/day | ≈ $2.67 | ≈ $80 | ≈ $240 | the 90-day trial |
| 12 h/day | ≈ $3.81 | ≈ $114 | ≈ $343 | about 79 days |
| 24 h/day | ≈ $7.22 | ≈ $217 | ≈ $650 | about 41 days |

The $300 does **not** cover 90 days of continuous operation. Scale to zero whenever
idle.

### Provisioning runbook (owner-reviewed; blocks 1–10 executed 2026-12-08)

**Execution record (2026-12-08, owner-approved per block; private values and full
evidence are kept in the git-ignored profile directory).**
- **Blocks 1–3:** APIs enabled; Private Google Access on `default` (10.128.0.0/20);
  node service account granted `roles/container.defaultNodeServiceAccount`.
- **Block 4:** `gdelt-router` and `gdelt-nat` (AUTO_ONLY IP, all subnet ranges).
- **Block 5:** `gdelt-trial` RUNNING. Before creation, stable's default was
  1.35.8-gke.1796003, within kubectl 1.36's skew; the candidate config validated
  with that version.
- **Constraints as reported by the cluster:** STABLE channel, ADVANCED_DATAPATH
  (Dataplane V2), private nodes over PSC (no peering), one authorized /32, one pool
  of 2 × e2-standard-4 with pd-balanced 50 GB boot disks, autoscaling and NAP off,
  maxSurge 0 / maxUnavailable 1, Saturday window.
- **Block 6:** `stage-ab` exclusion 2026-12-08 → 2027-01-07. Its options are empty
  because `no_upgrades` is the default scope.
- **Block 7:** server `v1.35.8-gke.1796003`; both nodes Ready with both labels and no
  external IPs; allocatable 3920m / 13,591,680 Ki (≈ 12.96 GiB) each, matching the
  offline 3.92 CPU / 12.9 GiB assumption.
- **Block 8:** `gdelt-retain` as specified.
- **Block 9:** repository `gdelt` (us-central1, Docker), node reader binding, Docker
  credential helper configured.
- **Block 10:** six images pushed. The application's registry digest is the
  qualified A1 image `sha256:f5e28983…` itself: an OCI index of one `linux/amd64`
  manifest plus a build attestation. The five service mirrors received new registry
  digests (single-platform manifests).
- **Private config:** `/PRIVATE/cloud.json` filled in. Only `context`,
  `kubernetes_version`, the six registry references and a fresh Kafka cluster ID
  differ from the candidate. `validate-config` reports VALID.
- **Live `preflight --cluster`:** passes (cluster `1.35.8-gke.1796003`, one worker per
  node). Real kube-system requests exceed the offline assumption: 0.87 CPU / 1,324 Mi
  on one node and 0.67 / 984 Mi on the other, against about 0.55 / 700 Mi assumed. The
  extra comes from cluster singletons (kube-state-metrics, Managed Prometheus, event
  exporter). The services node therefore has only about 0.14 CPU and 0.9 GiB of
  request headroom.
- **Stage A material:** generated fresh by the owner; `validate` VALID (25 Secrets +
  `gdelt-s3-server`, 144 public roots, owner-only).
- **Live Stage A attempt 1 (namespace `gdelt-cloud`, image `f5e28983…`):**
  `apply` (62 resources, 6 PVCs bound) and `install-secrets` (26) succeeded. Stopped
  before `initialize` at the first failure:
  - **Placement.** The scheduler spread the services across both nodes, leaving no
    node with 4 GiB for a Job. The `gdelt.io/services` label was removed from one node
    so that every service schedules on the other. The config is unchanged. If GKE
    recreates that node, it gets the pool label back, so re-check.
  - **spark-master** crashed on the injected `SPARK_MASTER_PORT=tcp://IP:7077`
    (Service links).
  - **grafana** crashed with `argument list too long`: the Stage A trust bundle
    (217,278 bytes) passed as an environment variable.
  - **Fix:** `b4d712e`. New image `sha256:bacf9adf…`, with storage, Spark and
    initializer kits PASS; its registry digest equals the local ID. Only
    `images.application` changes in the config; the existing material still
    validates. The attempt-1 namespace carries the old config fingerprint and must be
    replaced (owner approval) before retrying from `apply`.
- **Attempt 2** (`bacf9adf…`): spark-master fixed. Every DNS lookup in the namespace
  failed because NodeLocal DNSCache answers from `node-local-dns` pods; Grafana's
  plugin download was the first symptom. Fixed in `097d0f2` (`sha256:044acfdb…`).
  The label removal from attempt 1 was **wrong**: Jobs share the services selector,
  and `preflight` refused. The label was restored.
- **Attempt 3** (`044acfdb…`, config `3864c435…`): every Stage A check ran
  ([record](../verification/stage_a_foundation.md#live-gke-stage-a--2026-12-08)). The
  closeout audit then found the Spark master-replacement defect and weaker persistence
  evidence than claimed. Stage A stays open.
- **Attempt 4** (`eee8e193…`, config `989459a7…`): fix `9e5d8f8`. T1 recovery took
  36.6 s and T2 fingerprints were identical
  ([record](../verification/stage_a_foundation.md#stage-a-closeout-audit-t1-and-t2--2026-12-08)).
  Bring-up uses the scripted placement step. **After replacing any Spark pod, confirm
  in the master and worker logs that both workers are registered.** Readiness probes
  only check TCP.

**Placement procedure (this two-node profile).** Both nodes keep both labels. After
`apply --execute` and **before** `install-secrets`, every pod is bound but not
started:
1. If any service pod is on the node that should hold the Job slot, cordon that node.
2. Delete those unstarted pods so they reschedule onto the services node.
3. Uncordon.
4. Worker-1 is created only after worker-0 is Ready, and anti-affinity places it on
   the free node.

Repeat the cordon whenever service pods are replaced.

**Owner-confirmed inputs (2026-12-08):**
- **Project:** Free Trial, no paid billing.
- **Location:** region `us-central1`, single zone `us-central1-a`.
- **Quotas:** 32 regional CPUs, 250 GB Persistent Disk SSD, 4 in-use external IPv4
  addresses.
- **Budget alerts:** $50 and $100. Alerts only notify; they do not stop charges.
- **CPU cap:** the regional CPU quota does not lift the trial's 8 concurrent vCPU
  limit. This profile uses exactly 8.

**Run order.** Run the blocks in order and stop at the first error. Each block is
idempotent only where noted. Costs start at block 4 (the NAT IP) and block 5 (the
nodes).

```bash
# 0. Variables (fill in; keep this file out of Git once it holds real values)
PROJECT_ID=REPLACE_ME            # gcloud projects list
OPERATOR_IP=REPLACE_ME           # curl -4 ifconfig.me ; control plane accepts only this /32
REGION=us-central1 ; ZONE=us-central1-a ; CLUSTER=gdelt-trial ; REPO=gdelt
REG=$REGION-docker.pkg.dev/$PROJECT_ID/$REPO
gcloud config set project $PROJECT_ID
gcloud config set compute/region $REGION ; gcloud config set compute/zone $ZONE

# 1. APIs (free; idempotent)
gcloud services enable compute.googleapis.com container.googleapis.com artifactregistry.googleapis.com

# 2. Private Google Access on the default subnet (free; idempotent).
#    Image pulls from Artifact Registry and Google API calls need no NAT.
gcloud compute networks subnets update default --region $REGION --enable-private-ip-google-access

# 3. Node service account: least-privilege node role + read access to the image repository
PROJECT_NUMBER=$(gcloud projects describe $PROJECT_ID --format='value(projectNumber)')
NODE_SA=$PROJECT_NUMBER-compute@developer.gserviceaccount.com
gcloud projects add-iam-policy-binding $PROJECT_ID \
  --member serviceAccount:$NODE_SA --role roles/container.defaultNodeServiceAccount

# 4. Cloud NAT: one router, one auto-allocated IP (≈ $0.005/h from here on)
gcloud compute routers create gdelt-router --network default --region $REGION
gcloud compute routers nats create gdelt-nat --router gdelt-router --region $REGION \
  --auto-allocate-nat-external-ips --nat-all-subnet-ip-ranges

# 5. Cluster (nodes bill from here, ≈ $0.284/h). Private nodes over Private Service Connect:
#    no --master-ipv4-cidr, which would select legacy VPC peering.
gcloud container clusters create $CLUSTER --zone $ZONE --release-channel stable \
  --enable-dataplane-v2 --enable-ip-alias --enable-private-nodes \
  --enable-master-authorized-networks --master-authorized-networks $OPERATOR_IP/32 \
  --num-nodes 2 --machine-type e2-standard-4 --disk-type pd-balanced --disk-size 50 \
  --service-account $NODE_SA \
  --node-labels gdelt.io/services=true,gdelt.io/compute=true \
  --no-enable-autoscaling --max-surge-upgrade 0 --max-unavailable-upgrade 1 \
  --maintenance-window-start 2026-12-12T01:00:00Z --maintenance-window-end 2026-12-12T05:00:00Z \
  --maintenance-window-recurrence 'FREQ=WEEKLY;BYDAY=SA'

# 6. Freeze versions for the Stage A/B window, immediately after creation.
#    Docs allow up to 90 days and recommend ≤ 30; set END to today + 30 days.
gcloud container clusters update $CLUSTER --zone $ZONE \
  --add-maintenance-exclusion-name stage-ab \
  --add-maintenance-exclusion-start $(date -u +%Y-%m-%dT%H:%M:%SZ) \
  --add-maintenance-exclusion-end $(date -u -d '+30 days' +%Y-%m-%dT%H:%M:%SZ) \
  --add-maintenance-exclusion-scope no_upgrades

# 7. Credentials and checks (record: context name, exact server version, 2 Ready nodes)
gcloud components install gke-gcloud-auth-plugin   # skip if installed via apt
gcloud container clusters get-credentials $CLUSTER --zone $ZONE
kubectl config current-context
kubectl version -o json | python3 -c 'import json,sys;print(json.load(sys.stdin)["serverVersion"]["gitVersion"])'
kubectl get nodes -L gdelt.io/services,gdelt.io/compute
kubectl get nodes -o custom-columns=NAME:.metadata.name,CPU:.status.allocatable.cpu,MEM:.status.allocatable.memory

# 8. Retain StorageClass (idempotent)
kubectl apply -f - <<'YAML'
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata: {name: gdelt-retain}
provisioner: pd.csi.storage.gke.io
parameters: {type: pd-balanced}
reclaimPolicy: Retain
volumeBindingMode: WaitForFirstConsumer
allowVolumeExpansion: true
YAML

# 9. Artifact Registry repository + node read access (≈ $0.10/GB-month beyond 0.5 GB)
gcloud artifacts repositories create $REPO --repository-format docker --location $REGION
gcloud artifacts repositories add-iam-policy-binding $REPO --location $REGION \
  --member serviceAccount:$NODE_SA --role roles/artifactregistry.reader
gcloud auth configure-docker $REGION-docker.pkg.dev

# 10. Push the qualified application image and mirror the five service images by local digest.
#     Owner-run (Docker push is never automated). Record each "digest: sha256:…" line that
#     push prints; those registry digests, not local IDs, go into /PRIVATE/cloud.json.
docker tag sha256:f5e289838a5f58b530fe45118670a8900471c1f024e836342da13efecec735d6 $REG/application:2135e4b
docker tag apache/kafka@sha256:4ceccc577f03f51f6af8dbfda55194d0d892f4fa7913ffbded567ce3895622ed $REG/kafka:3.9.1
docker tag clickhouse/clickhouse-server@sha256:c48c1ed0a54e6e9fde03750860aa86de1e6f40b6fe33c6df540738867b4f6809 $REG/clickhouse:25.8.4.13
docker tag postgres@sha256:38471f330eb885e04de130b768d6db4e10469e2311879c7e5c699f6d2d8a1c74 $REG/postgres:16.10-bookworm
docker tag grafana/grafana@sha256:74144189b38447facf737dfd0f3906e42e0776212bf575dc3334c3609183adf7 $REG/grafana:12.2.0
docker tag chrislusf/seaweedfs@sha256:ccad23e18639c8b98cee17e7100b95830a06077b56d8e5b006d6dcf8ec5e94a0 $REG/seaweedfs:4.53
for i in application:2135e4b kafka:3.9.1 clickhouse:25.8.4.13 postgres:16.10-bookworm grafana:12.2.0 seaweedfs:4.53; do
  docker push $REG/$i | tee -a push-digests.log; done
grep -E 'digest: sha256' push-digests.log
```

**After block 10.**
- **Fill in `/PRIVATE/cloud.json`** from the candidate: context, exact server
  version, the six `$REG/…@sha256:` references from the push log, and a freshly
  generated Kafka cluster ID.
- **Generate the Stage A material** fresh with `deployment.material` against that
  config (L-009: never reuse the rehearsal material).
- **Then begin live Stage A.**

**Shutdown (keeps PVC data and evidence):**
1. `status`: no epoch Job may be unresolved.
2. `collect --output …`: keep the Job logs.
3. `kubectl scale statefulset/postgres statefulset/seaweedfs statefulset/kafka
   statefulset/clickhouse statefulset/grafana statefulset/spark-workers
   deployment/spark-master --replicas 0 -n gdelt-cloud`, then wait until no pods
   remain.
4. `gcloud container clusters resize gdelt-trial --node-pool default-pool --num-nodes 0
   --zone ZONE`.

**Resume:**
1. Resize the pool back to 2 and wait for both nodes to be Ready.
2. Scale the StatefulSets back to 1, `spark-workers` to 2 and `spark-master` to 1.
3. Run `health --execute` before any Job.

Never delete the PVCs or the cluster while evidence is needed. With Retain, deleting
the cluster leaves billable PDs that must be removed deliberately.

## Prepare immutable images and configuration — control machine

Commands below are **instructions, not evidence of execution**. Run from the
repository root with its pinned Python environment. Registry push and all
cluster operations require the owner's authorization. Keep generated artifacts
under ignored `.local-data/` or a private external evidence directory.

The qualified A1 images and their recorded identities are retained. Do not rebuild
or repeat their qualification. Registry/provider selection and publication are
separate, pending deployment steps; they are not prerequisites for local source
preparation or toolkit tests. Freeze the Stage A source without a registry:

```bash
.venv/bin/python -m deployment.stage_image snapshot \
  --output .local-data/deployment/stage-a-source-UNIQUE
```

This writes a source inventory and the existing qualified local parent identities.
It does not invoke Docker, create an image or produce a buildable Dockerfile.
It explicitly reports `SOURCE_FROZEN_IMAGE_BUILD_PENDING`. Like every export, it
refuses a dirty, untracked or ignored allowlisted source tree: commit first
([source integrity](deployment_packaging.md#source-integrity-exported-bytes-must-be-exactly-head-a1-2026-12-07)).

**Later, after registry selection/authorization:** publish the existing A1 image,
resolve its registry digest, and prepare one source-only derivative with the
following configurable reference. An unpushed local image ID is not a cluster
registry reference. This recipe packages changed Stage A application code while
retaining A1 runtimes/dependencies/JARs; it is not a rebuild of A1:

```bash
.venv/bin/python -m deployment.stage_image prepare \
  --parent REGISTRY/gdelt-a1@sha256:VERIFIED_PARENT_DIGEST \
  --output .local-data/deployment/stage-a-context
# Owner/build machine: creates a NEW image and runs network-disabled runtime checks.
docker build --platform linux/amd64 \
  -t REGISTRY/gdelt:stage-a .local-data/deployment/stage-a-context
docker push REGISTRY/gdelt:stage-a
```

The builder verifies the parent's recorded A1 build-manifest hash, preserves its
runtime/bridge hashes, refuses pin/JVM bridge changes and records the new source
inventory/artifact. The same derivative digest is used by master, workers and
Jobs. Its local Spark probe does **not** establish multi-node execution. Capture
build logs, image index/platform/config digests and runtime verification output.
Rebuild the small overlay after source changes; never point an old checkpoint at
a new artifact. A1's large dependency/base build is not repeated.

```bash
.venv/bin/python -m deployment example > /PRIVATE/cloud.json
.venv/bin/python -m deployment secret-contract
.venv/bin/python -m deployment --config /PRIVATE/cloud.json validate-config
.venv/bin/python -m deployment --config /PRIVATE/cloud.json render \
  --output .local-data/deployment/cloud-resources
.venv/bin/python -m deployment --config /PRIVATE/cloud.json preflight
```

Fill **all REQUIRED** fields in the template, including explicit context, exact
server version (including any vendor/build suffix), storage class, public region identifier, fresh Kafka cluster ID,
application artifact returned by `stage_image prepare`, and every immutable image
reference. Preserve service versions from the template contract: Kafka 3.9.1,
PostgreSQL 16.10-bookworm, SeaweedFS 4.53, ClickHouse 25.8.4.13, Grafana 12.2.0.
Resolve official registry digests for those exact tags; none are guessed or
silently pulled as latest. Use Linux/amd64 nodes. Registry auth uses existing
`image_pull_secrets` names, installed by the owner without writing credentials
into this repository. Review generated JSON with standard Kubernetes tooling.
The deployment file contains public configuration only; do not add credentials.
Preflight compares the complete server version, including build metadata; it does
not discard a vendor suffix to make a version match. The schema validator uses
the corresponding upstream Kubernetes patch version separately.
The namespace freezes its configuration hash. Changed configuration or adoption
of foreign resources is refused; resource/credential rotation needs explicit
review, not an automatic apply workaround.

## Provider-issued secrets and TLS

Use existing provider/organization mechanisms to supply certificates; no CA
service, mesh or custom secret platform is required. Prepare a private directory
outside Git with subdirectories and files listed by `secret-contract`, e.g.
`/PRIVATE/secrets/gdelt-canonical/password`. Private inputs must be owner-readable
only (`0600`, directory `0700`); never paste their contents into commands or logs.
Passwords are passed through files/Secret references and process environment,
never command arguments. Grafana's secret substitution should use credentials
without `$`, which Grafana interprets during environment expansion.

`gdelt-trust/ca-bundle.crt` must include public roots (for acquisition/plugin
retrieval) and all internal issuers. `gdelt-trust/cacerts` is a **public-CA-only
JKS truststore**, not a keystore containing private keys. Import each required CA
with the pinned JDK's `keytool`, using a temporary build directory and an
owner-controlled public truststore password; Java loads the mounted CA store
without a password. Verify its aliases/CA fingerprints independently. Python and
JDBC verify hostnames; the JVM trusts the mounted CA store.

Each TLS Secret supplies `ca.crt`, `tls.crt` (certificate/chain) and `tls.key`.
Server SANs must cover full service DNS names derived from configuration:
`postgres`, `seaweedfs`, `clickhouse`, `grafana` under
`NAMESPACE.svc.CLUSTER_DNS`; Kafka must cover both
`kafka.NAMESPACE.svc.CLUSTER_DNS` and
`kafka-0.kafka-headless.NAMESPACE.svc.CLUSTER_DNS`.
Kafka certificates need **CN-only subjects**:

| Secret suffix | CN / Kafka principal | Access |
|---|---|---|
| kafka-server-tls | gdelt-kafka | Broker/controller superuser, server and client EKUs |
| kafka-initializer-tls | gdelt-initializer | Bootstrap admin; initialization Job only |
| kafka-producer-tls | gdelt-producer | Write/describe selected topics; idempotent producer |
| kafka-consumer-tls | gdelt-consumer | Read/describe selected topics; Spark source groups |

The Kafka issuer must trust all four certificates; client CA files must trust
the broker. Use unencrypted **PKCS8 PEM** private keys for Kafka's Java clients.
The CLI checks certificate/key match, validity >24 hours, CA chain, server SANs,
Kafka subjects and PKCS8 format using OpenSSL. It cannot prove Java truststore
contents or a broker handshake; these are mandatory native gates.

`gdelt-spark/auth-secret` is 32–256 random alphanumeric/underscore/hyphen
characters. Five separate object identities preserve the existing
[storage role policy](../../storage/prepare.py). The CLI derives the SeaweedFS
server identity Secret in memory; it never prints or writes Secret manifests.
Secrets are immutable: identical installation is a no-op, differing existing
bytes/ownership are rejected. Rotation is a manual reviewed operation.
Do not collect `/run/credentials`, `/run/kafka`, `/run/gdelt`, environments or
raw Kubernetes Secrets in execution evidence.

### Generating Stage A material (`deployment.material`)

The manual preparation above is automated and checked by `deployment.material`. It
only writes local files; it never contacts a cluster.

```bash
# 1. Derive the exact inventory from the rendered resources (no values involved).
.venv/bin/python -B -m deployment.material --config /PRIVATE/cloud.json inventory
# 2. Generate into a NEW owner-only directory outside Git (refuses a non-empty target).
.venv/bin/python -B -m deployment.material --config /PRIVATE/cloud.json generate \
  --output /PRIVATE/stage-a-material
# 3. Re-validate at any time (exact layout, permissions, install-time TLS checks, Stage A checks, truststore).
.venv/bin/python -B -m deployment.material --config /PRIVATE/cloud.json validate --directory /PRIVATE/stage-a-material
# 4. Later, against the cluster (plan first, then --execute):
.venv/bin/python -m deployment --config /PRIVATE/cloud.json install-secrets --directory /PRIVATE/stage-a-material/secrets
```

Use the **same** `cloud.json` as the deployment: certificate names derive from its
`namespace` and `cluster_dns`. Without `--config` the template names (`gdelt-cloud`,
`cluster.local`) are used, and `install-secrets` will reject them if the real
configuration differs.

Inventory, derived from the rendered workloads (volume `secretName`, `secretKeyRef`,
`envFrom`): **26 Kubernetes Secrets**. 25 are generated; `gdelt-s3-server` is derived
by `install-secrets` from the five object identities.

| Kubernetes Secret | Keys | Consumers | Material |
|---|---|---|---|
| gdelt-trust | ca-bundle.crt, cacerts | all application pods, Grafana env | 144 pinned public roots (A1 `ca-certificates` 20260223, SHA-256 `f7025ab9…`) + internal CA; JKS with only the internal CA |
| gdelt-{postgres,s3,clickhouse,grafana}-tls | ca.crt, tls.crt, tls.key | the matching service | EC P-256 leaf, `CN` = service name, SANs service + headless, serverAuth |
| gdelt-kafka-server-tls | same | Kafka | `CN=gdelt-kafka` only; SANs `kafka-0.kafka-headless…`, `kafka…`; serverAuth+clientAuth |
| gdelt-kafka-{producer,consumer,initializer}-tls | same | prepare/ingestion; driver/workers/serving/probe/health; initializer | CN-only `gdelt-producer` / `gdelt-consumer` / `gdelt-initializer`; clientAuth; no SAN |
| gdelt-postgres-admin, control-owner, ingestion, canonical, catalog, clickhouse-{admin,publisher,reader}, grafana | password | per role (see `role_secrets`) | 32-character random, unique |
| gdelt-grafana-verifier | username, password | verify Job | `gdelt-verifier` + random password; create this Grafana Viewer account |
| gdelt-spark | auth-secret | master, workers, Spark-driving Jobs | 48-character random |
| gdelt-object-{admin,bronze,owner,worker,reader} | access-key, secret-key | admin: initializer; bronze: ingestion/prepare; owner: driver, workers, reference, serving, probe, health; **worker, reader: no workload mounts them**, used only in SeaweedFS identities (`storage.prepare.SCOPES`) | random 20/40 characters |
| gdelt-s3-server | s3.json | SeaweedFS | derived at install time |

Observed least-privilege follow-ups (not changed here): the `canonical` role gives the
driver and probe Jobs ClickHouse publisher credentials that only the serving Job uses,
and two object identities exist only for the storage role policy.

Three kinds of material must not be confused:
- **test-only kit material**: profile `test`, 3-day validity, internal CA only, inside
  each kit directory;
- **Stage A deployment material**: profile `stage-a`, 365-day CA, 90-day leaves,
  public roots, generated by the owner under `/PRIVATE`;
- **installed Kubernetes Secrets**: created later and immutably by `install-secrets`.

The output directory holds `secrets/` (the install layout), `authority/` (CA key,
truststore password; never installed) and a value-free `manifest.json`. Everything is
mode `0700`/`0600`. Never commit or paste these files.

## Apply, initialize and check — owner-controlled target

The following commands contact the selected cluster. `apply`, `install-secrets`
and Job commands **plan/validate only unless `--execute` is supplied**. No command
provisions a cluster or managed cloud service.

```bash
.venv/bin/python -m deployment --config /PRIVATE/cloud.json preflight --cluster
.venv/bin/python -m deployment --config /PRIVATE/cloud.json apply
.venv/bin/python -m deployment --config /PRIVATE/cloud.json apply --execute
.venv/bin/python -m deployment --config /PRIVATE/cloud.json install-secrets \
  --directory /PRIVATE/secrets
.venv/bin/python -m deployment --config /PRIVATE/cloud.json install-secrets \
  --directory /PRIVATE/secrets --execute
.venv/bin/python -m deployment --config /PRIVATE/cloud.json initialize --execute
.venv/bin/python -m deployment --config /PRIVATE/cloud.json status
```

Workloads can remain Pending until Secrets are installed. Wait for the
`gdelt-initialize` Job to report Complete and its log to report READY, then:

```bash
.venv/bin/python -m deployment --config /PRIVATE/cloud.json health --execute
.venv/bin/python -m deployment --config /PRIVATE/cloud.json logs ACTUAL_HEALTH_POD
```

Readiness TCP probes are intentionally separate from semantic health. The health
Job checks verified SQL/catalog logins, bucket access, actual Kafka cluster/topic
IDs, ClickHouse identities and Grafana database health. It does not prove Gold
correctness, JDBC/FileIO writes, consumer offsets or dashboard query results.
Use the live qualification table below to establish those behaviors.

Initialization holds an SQL advisory lock and refuses existing databases/roles,
buckets, noninternal topics or nonstandard ClickHouse databases before bootstrap.
It reuses control/grant SQL and M07 schema initialization, creates the frozen
three dataset topics and least-privilege ACLs, then records READY in PostgreSQL.
A READY rerun performs health checks without resetting passwords, schema, source
state or serving releases. A partial INITIALIZING marker blocks automatic rerun:
inspect and reconcile the individually committed boundaries with the owner;
do not delete the marker to force adoption. Unknown state remains blocked.

All Jobs have fixed names, backoffLimit 0, restartPolicy Never and no TTL.
A second `create` refuses an existing Job, including a failed or completed one.
Contract staging also refuses unresolved prepare/serving/probe Jobs and foreign or
mutable existing contract ConfigMaps, even when their contract bytes match.
Completed Job removal for another operation is **manual**, only after preserving
logs/UIDs and proving its pods/tasks have stopped. No toolkit command deletes a
Job, checkpoint, PVC, topic or publication. Stateful updates are OnDelete;
`apply` does not automatically roll the databases/workers.

## Controlled acquisition, frozen epoch and serving

This is a Stage A launcher for existing module CLIs, not an epoch planner.
Stage B must provide a source selection and `m06-checkpoint-v1` contract using
the **new** packaged artifact, exact Kafka topic IDs/managed epoch, frozen source
versions/publications, coverage, clocks and endpoints. No old local contract or
checkpoint is imported. Refer to [M06](../modules/) and existing
[local E2E record](../verification/local_e2e_verification.md) for analytical and
completion gates; cloud evidence must be newly generated.

```bash
# Manual bounded acquisition; durable paths are fixed under /work/acquisition.
.venv/bin/python -m deployment --config /PRIVATE/cloud.json ingestion --execute -- \
  historical --start START_UTC --end END_UTC
# After completion: register local landing bytes using existing Bronze checks.
.venv/bin/python -m deployment --config /PRIVATE/cloud.json prepare --execute -- promote
# Archive (collect) and manually retire each completed fixed-name Job before ITS OWN next use only;
# never retire gdelt-driver while a later Job of the same epoch still needs it as a prerequisite.
# B1: select the real slot, freeze, publish to the PROVISIONED topics, emit the contract.
.venv/bin/python -m deployment --config /PRIVATE/cloud.json prepare --execute -- \
  real-slot --slot 20261106001500
# Recover the exact contract bytes from the prepare Job log (digest-checked, no overwrite):
.venv/bin/python -m deployment --config /PRIVATE/cloud.json contract-from-logs \
  ACTUAL_PREPARE_POD --output /PRIVATE/contract.json
.venv/bin/python -m deployment --config /PRIVATE/cloud.json stage-contract \
  --contract /PRIVATE/contract.json --execute
.venv/bin/python -m deployment --config /PRIVATE/cloud.json probe --execute
# Wait for probe completion; preserve /work/worker-probe.json and actual pod/node mapping.
.venv/bin/python -m deployment --config /PRIVATE/cloud.json driver --execute
# B3: independent reference rebuild, only after gdelt-driver SUCCEEDED.
# RETAIN the succeeded gdelt-driver Job (do not delete it) until reference, serving and verify (incl. retry)
# have succeeded and their evidence is collected: those Jobs check the live gdelt-driver Job object.
# Deleting it early forces a driver rerun (incident 2026-12-10, attempt-9 P10; see the hardening log).
.venv/bin/python -m deployment --config /PRIVATE/cloud.json reference --execute
# Only after M06 Job completion and independent completion/Gold inspection:
.venv/bin/python -m deployment --config /PRIVATE/cloud.json serving --execute -- publish
```

### B1 real-slot preparation and offset semantics

`prepare -- real-slot` runs `serving.real.prepare_deployment` in the prepare Job
(ingestion role: SQL ingestion, object BRONZE, Kafka **producer** certificate). It
selects exactly one verified HTTP archive per dataset and feed for the slot, freezes
them with the image's artifact, and publishes through the existing durable M04
publisher to the topics the initializer provisioned. It **never creates topics**:
it checks the configured cluster ID, the `topic_prefix.{events,mentions,gkg}` names
and exactly `topic_partitions` partitions, and fails otherwise. Bootstrap is
`kafka.<namespace>.svc.<cluster_dns>:9093`. The existing producer ACLs (WRITE and
DESCRIBE per topic, cluster IDEMPOTENT_WRITE) cover publishing, metadata, topic IDs
and offset queries; no ACL or NetworkPolicy change was needed.

Offsets: after freezing and binding the destination, and immediately before the first
send, the **latest** offset (high watermark: the offset the next record receives) of
**every** partition of the three topics is captured, empty partitions included. These
are the contract's `initial_offsets`, Spark's inclusive starting offsets; they are never
reset to zero. After the last acknowledgement the end offsets are captured again. Without
transactions or compaction, offsets are contiguous, and every acknowledged record of the
epoch's publications must lie in `[start, end)`. Preparation then requires the number of
records in the range to equal the number acknowledged. A mismatch means another producer
interleaved or a send was duplicated; the epoch fails closed. M06 would otherwise stop on
an envelope from an unfrozen source (`Malformed transport input; checkpoint held`) or
consume another attempt's records. Toolkit Jobs that publish are serialized; the count
check also detects producers outside the toolkit.

Epoch lifecycle, under `/work/prepared/<key>/state.json` and serialized by a
non-blocking lock: `PREPARING → PUBLISHING → COMPLETE`, or `FAILED`. Any earlier
non-COMPLETE epoch blocks preparation until the operator inspects it and reruns with
`--supersede <key>`, which records it as `ABANDONED`. A retry is always a **new** epoch
with fresh offsets, so a partial publication's records stay outside the new range; a
partial epoch is never resumed with new offsets. Abandoned publications remain recorded
in SQL control state.

Durable outputs in `/work/prepared/<key>/` on the retained epoch PVC: `contract.json`,
`input.json` (source manifests, frozen batch, publications, start/end offsets and the
exclusivity result), `artifacts/<artifact>/` (exact source bytes), `checksums.json` and
`state.json`. The contract passes `deployment.contract.validate` before the epoch is
COMPLETE. The Job prints one JSON line with the epoch, directory, contract SHA-256 and
the exact contract text, never credentials. `contract-from-logs` verifies that digest
before writing. On the volume, `stage-contract` refuses any contract whose bytes differ
from a COMPLETE prepared epoch's `contract.json`.

Evidence: `tests/test_real_prepare.py` (offset capture, partition completeness, no topic
creation, exclusivity against foreign and duplicate records, lifecycle, supersede,
concurrency, full preparation against the deployment validator, log extraction). The
opt-in `RUN_B1_KAFKA=1` class passed against a disposable local Kafka 3.9.1 broker
(see [Stage A evidence](../verification/stage_a_foundation.md)). Live in-cluster
execution is **PENDING STAGE A/B**.

`prepare` otherwise permits only existing registration/coverage/freeze/publication commands;
Kafka and landing paths are fixed to the deployment. It does not grant source
resolution, canonical mutation or ownership release. The driver validates packaged
artifact, bootstrap, selected topic prefix and native source/checkpoint binding,
then runs existing M06 `availableNow`. **Job success is not an epoch-completion
certificate**: separately verify all expected source completions, repair states,
accepted Gold head/generation and independent reference results. In particular,
late availability or missing sources must not be hidden by a drained Kafka source.
The M06 30-minute claim remains unchanged: first use a bounded fixture and measure
claim duration. An expired claim or incomplete plan is a failed/blocked execution,
not permission to renew, steal ownership or mark the epoch complete.

### B2 executor placement evidence

After a successful M06 run the driver Job records which worker hosts ran executors
for that run's Spark application. It reads the in-cluster Spark Standalone master
(`spark-master:8080/json/`) and each worker's status page (8081; Spark-private ports
already allowed between Spark components), keeping executors of `gdelt-m04`
applications that started within the run window. The result is written to
`/work/evidence/executors-<run_id>.json` and printed. A read failure is recorded as
`UNAVAILABLE` without failing the completed run, but the verify Job then refuses: the
roadmap B2 acceptance needs executors observed on **two distinct worker hosts**.
`collect` now records each pod's IP, so worker hosts map to pods and nodes. This
proves executor allocation per worker host, not per-task placement; the probe Job
separately proves Python tasks ran on both workers.

### B3 reference Job

`reference` runs the canonical `processing.batch.reference.run` on the staged epoch.
It re-ingests the frozen Bronze batch into isolated `p3_ref_<epoch>` (Silver) and
`p3_refgold_<epoch>` (Gold) namespaces with the **same** Silver/Gold implementation,
recomputes Gold for the M06-recorded scope endpoints, and compares exact canonical
multisets and Gold within the approved tolerances. It is an independent *execution
path* over the same frozen inputs, **not** an independently implemented analytics
engine. Retain separate hand checks for that.

Ordering and prerequisites:
- `job()` creates it only if `gdelt-driver` has `completionTime`, a succeeded pod and
  no failure, and no other epoch-volume Job (driver, ingestion, prepare, serving,
  probe, reference, stage-contract) is unresolved. The RWO epoch PVC is therefore
  used by one Job at a time; completed Jobs are retired manually after their logs
  are preserved.
- In the pod, `completed_execution()` requires the staged contract to be the exact
  bytes of a COMPLETE B1 epoch, and the latest M06 run record for that epoch to show
  exit 0 with Spark stopped. The canonical owner must not be RUNNING.
  `reference.run` itself requires every batch version complete and repairs COMPLETE.
- Existing `/work/reference/reference-result.json` is never overwritten.

Access: component `gdelt-reference` reaches only PostgreSQL, SeaweedFS (HTTPS 8334)
and the Spark-private ports. It mounts Spark, SQL canonical and catalog, and object
OWNER credentials: no Kafka, ClickHouse or Grafana credentials. Executors reach it
through the `spark-driver` Service, which now selects the dedicated
`gdelt.io/spark-driver=true` label carried by every Spark-driving Job (driver,
serving, probe, reference) instead of `component=driver`. Each Job therefore keeps
its own NetworkPolicy scope. The Job prints one JSON line with the result, epoch and
evidence path. Tests: `tests/test_deployment_reference.py`. Live execution is
**PENDING STAGE A/B**.

The serving Job pins the contract's Gold namespace and calls the existing M07
publish/resume/refresh interface. M07 retains export verification, SQL authorization,
activation and reader visibility checks. No direct activation insert or fabricated
Gold is introduced. Inspect its durable evidence in `/work/serving` and query the
active release using `m08_reader`; Grafana uses the existing read-only dashboard
and provisioned datasource UID `gdelt-clickhouse`. The exact 4.10.0 ClickHouse
plugin is downloaded on Grafana start; public HTTPS access and its availability
must be qualified. Offline plugin baking is deferred until required.

### B3/B4 verification Job, credential isolation and A6 evidence

```bash
# After gdelt-driver, gdelt-reference and gdelt-serving all SUCCEEDED (and are retired):
.venv/bin/python -m deployment --config /PRIVATE/cloud.json verify --execute
# Before retiring any Job: capture Job/pod status, timing, exit codes and Job logs.
.venv/bin/python -m deployment --config /PRIVATE/cloud.json collect \
  --output .local-data/deployment/cloud-evidence-UNIQUE
```

`verify` runs the canonical `serving.real.run(verify_only=True)` with explicit split
paths: contract `/work/contract.json`, input `/work/prepared/<epoch>/input.json`,
runtime `/work/execution`, publication `/work/serving`, output `/work/verification`.
Split Jobs have no `commands.json`. The pod passes execution identities read from the
actual evidence instead: driver identity records, the latest M06 run record and the
reference summary. Verification without either refuses; nothing is synthesized. It
requires a PASS `reference-result.json` and M07 serving evidence, never overwrites
`verification-result.json`, and writes `evidence-manifest.json`, the SHA-256 of
`prepared/`, `evidence/`, `execution/`, `reference/`, `serving/`, `verification/` and
`worker-probe.json`. Acquisition archives, scratch, locks and pending files are
excluded. The volume holds no credentials; they are mounted under `/run`. The Job
prints the result, publication ID and manifest digest. The probe Job now also prints
its result JSON.

Grafana: the verifier reaches `https://grafana.<namespace>.svc.<cluster_dns>:3000`
with the CA bundle. Credentials come only from the new **`gdelt-grafana-verifier`**
Secret (`username`, `password`), mounted only by the `verifier` role. That role also
holds SQL canonical (control reads) and the ClickHouse reader, and nothing else.
`install-secrets` refuses `admin` as the verifier. Create a dedicated Grafana account
with the Viewer role and these credentials after Grafana starts. No other Job mounts
Grafana credentials. NetworkPolicy lets `gdelt-verify` reach PostgreSQL, ClickHouse
and Grafana, but not Kafka or SeaweedFS. Grafana accepts only `gdelt-health` and
`gdelt-verify` on port 3000.

B4 completed-retry check: after the first verification, `collect`, then retire
`gdelt-serving` and `gdelt-verify`. Repeat the identical serving step (`serving --execute
-- publish`, or `resume`), then run `verify --execute -- retry`. The retry verification
writes `/work/verification-retry/`, compares `publication_id`, `source_generation`,
serving counts, canonical counts and scope with the first result
(`retry-comparison.json`), and fails if anything changed. The partial-staging and
lost-activation boundaries remain covered by the isolated M07 fixtures
(`serving/tests/test_publication.py` and the M06/M07 local requalification), as the
roadmap's Stage B exit specifies.

Evidence durability: Job pods and logs disappear when a Job is retired. The epoch PVC
is a separate resource with a **Retain** StorageClass, so `/work` evidence survives Job
and PVC deletion. `collect` records each pod's Job, component, node, start time and,
per container, image ID, state, start/finish times, exit code and termination reason;
it also records every Job's start, completion, success/failure counts and conditions.
It saves each Job pod's logs (which carry the prepare/probe/reference/verify result
lines and digests) under `logs/`, with SHA-256 values in `logs.json`. Environments and
Secret data are never collected. Copying PVC files off the volume remains an
owner-controlled mount/snapshot step.

### Plaintext S3 port 8333 (open hardening item)

The rendered SeaweedFS arguments open plaintext S3 on 8333 inside the pod (observed
LISTENING in the A1 storage run). No Service exposes it: `seaweedfs` and
`seaweedfs-headless` expose only 8334. No NetworkPolicy permits 8333, and the
namespace default-denies ingress and egress (rendering tests assert this). That is
enforcement only if the CNI enforces NetworkPolicy; a missing Service port does not
protect the pod IP. The semantic `health` Job (non-admin) therefore resolves the
SeaweedFS pod IPs through the headless Service and **fails** unless every connection
to 8333 fails (`seaweedfs_plaintext_8333: BLOCKED`). Application endpoints use HTTPS
8334 (`M04_S3_ENDPOINT`). Removing the plaintext listener itself is a separate
hardening decision, not made here.

## Failure handling, evidence and ordinary recovery

```bash
.venv/bin/python -m deployment --config /PRIVATE/cloud.json status
.venv/bin/python -m deployment --config /PRIVATE/cloud.json logs ACTUAL_POD --tail 200
.venv/bin/python -m deployment --config /PRIVATE/cloud.json recovery-assessment
.venv/bin/python -m deployment --config /PRIVATE/cloud.json collect \
  --output .local-data/deployment/cloud-evidence-UNIQUE
```

`collect` captures configuration hash, actual image IDs, pod UIDs/node placement
and restart counts into a new directory. It deliberately excludes Secret data,
pod environments and arbitrary annotations. Preserve separately reviewed logs,
SQL ownership/operations/completion snapshots, native offsets/topic IDs, artifact
manifests, accepted head/export/activation evidence and PVC run/checkpoint files.
The driver records contract/config/artifact/pod/node identity before native work;
M06 and M07 retain their existing detailed per-run evidence. Export evidence using
an owner-controlled PVC mount/CSI snapshot procedure only while no writer is active.
Avoid public uploading of unreviewed logs; errors at the wrapper boundary report
type only because database exceptions can contain credentials.

For a failed driver or uncertain node: **stop submissions and preserve state**.
Inspect pod UID/node, Master application/executor registrations, all involved node
reachability and process/container termination. A Job status, missing pod, expired
claim or PID on the control machine is insufficient proof. If a node is unreachable,
fence that node/its access before considering any manual release; otherwise leave
ownership unresolved. Archive evidence, then use existing reviewed ownership recovery
interfaces only after positive stopped-task proof. Never use the fixture-only
`recover-fixture` helper as a cloud proof. The toolkit offers no automatic owner
release or restart. Resume must keep the same image, contract, topics and epoch PVC;
if topic IDs/offset retention differ, stop and plan explicit Bronze replay.
Worker replacement may allow Spark to retry tasks, but canonical commit reconciliation
and absence of duplicate effects still require deployment evidence.

For ordinary stateful pod replacement retain PVCs and Secret/config identities;
do not reformat Kafka, replace the PostgreSQL catalog or clear checkpoints. The
Kafka startup checks its existing cluster ID and refuses a nonempty unformatted
data directory. For infrastructure loss, freeze all writers and restore PostgreSQL
control+catalog, object data, epoch files and serving state from a **coordinated
quiescent snapshot set**; independent volume snapshots are not a consistent backup.
Single-broker retained transport can instead be reconstructed from frozen Bronze
only through a reviewed new binding/replay. Proposed first-deployment recovery
objective is lossless restore to the last validated quiescent snapshot; RTO and
ongoing RPO are unmeasured and require actual restore qualification.

No shutdown/delete/reset command is provided. Owner shutdown stops the driver and
waits for task termination first, records the final states, then stops compute
and stateful pods while retaining their PVCs/Secrets and backups. Never scale up
a second canonical driver to work around failure.

## Mandatory real-environment qualification gates

| Gate | Procedure and required evidence |
|---|---|
| Placement/runtime | `probe --execute`; require two observed worker hostnames mapped to two distinct Kubernetes nodes, exact runtime/JAR/source fingerprints; not replicas alone |
| Auth/transport | Real producer acknowledgement, metadata topic-ID and offset probes and Spark read over mTLS; wrong CA, untrusted certificate and unauthorized principal must fail; plaintext is blocked |
| Spark/private routing | Driver/executor RPC both ways, AES/auth enabled, no public database listeners; verify NetworkPolicy enforcement and required DNS |
| Initialization | Fresh disposable namespace succeeds; READY rerun only reads; foreign state and partial marker fail closed; observe roles/ACLs and admin separation |
| Persistence | Stop all writers, capture canonical facts/control/catalog and hashes, ordinarily replace each relevant pod, verify same state/IDs/checkpoint lock behavior before resume |
| Frozen recovery | Controlled driver failure retains owner/plans/evidence; no auto-replacement; explicit stopped-task proof, compatible resume and independent result comparison |
| Publication | Actual M06 accepted Gold → M07 verified export → persisted authorization → activation → m08_reader generation/results; interrupted export preserves old complete release |
| Grafana | Exact plugin loads, datasource query succeeds, dashboard panels reflect the same active publication/clock, not merely `/api/health` |
| Plaintext S3 isolation | `health --execute` reports `seaweedfs_plaintext_8333: BLOCKED` (every pod-IP connection to 8333 fails under the enforcing CNI); application S3 traffic uses HTTPS 8334 |
| B1 preparation | `prepare -- real-slot` reaches COMPLETE under the producer principal without creating topics; `input.json` exclusivity EXCLUSIVE; contract staged from `contract-from-logs` matches the prepared bytes |
| B3 reference / B3–B4 verification | Reference Job PASS after a succeeded driver; verify Job PASS with Grafana through the dedicated verifier account; evidence manifest digest in the log matches the PVC file; `collect` captured exit codes and timing before Jobs were retired |
| Backup | Quiesce, export coordinated state and restore into another fresh namespace; verify source/checkpoint/head/serving identities and compare logical results |

These gates require target infrastructure and approval. They have **not** run in
this task. Passing them would qualify a bounded first cloud deployment, not
Phase 6, multi-node failure resilience or unattended continuous operation.

## Upstream implementation references

- [Spark 4.1.3 security](https://spark.apache.org/docs/4.1.3/security.html): authenticated encrypted RPC.
- [Kafka 3.9 TLS](https://kafka.apache.org/39/security/encryption-and-authentication-using-ssl/): PEM/mTLS configuration.
- [Kubernetes Job lifecycle](https://kubernetes.io/docs/concepts/workloads/controllers/job/): replacement/failure behavior and duplicate-execution caveats.
- [ClickHouse pinned entrypoint](https://github.com/ClickHouse/ClickHouse/blob/v25.8.4.13-lts/docker/server/entrypoint.sh): password-file setup; no inline init scripts/native plaintext port needed here.
- [Grafana ClickHouse datasource](https://grafana.com/docs/plugins/grafana-clickhouse-datasource/latest/configure/): HTTPS/CA settings. Native validation remains mandatory.

## Owner-run local A4 transport qualification

After the owner confirmed the existing local A1 and Kafka identities, a local
registry is **not** required for this isolated test. BuildKit did not resolve the
unpublished RepoDigest as a local `FROM`: the local recipe instead uses the existing
dated tag as a locator, checks its exact qualified image ID before/after building,
and verifies that the child retains every parent filesystem layer in order. The
recorded immutable parent identity remains authoritative; the tag alone is not a pin. Keep A1 unchanged. The optional
kit builds only a new Stage A source-overlay image using the already cached pinned
parent. It never pushes images or invokes the A1 dependency/base-image recipe.

```bash
# Preparation only: no Docker, broker or Spark execution.
.venv/bin/python -m deployment.qualify_kafka prepare \
  --output .local-data/deployment/stage-a-native-UNIQUE
# Owner reviews and executes the generated script, after permission/resource checks.
bash .local-data/deployment/stage-a-native-UNIQUE/run-native.sh
```

The script requires **3 GiB host MemAvailable** on Linux for the full or native
phase; `--build-only` requires 2 GiB for the single local build probe. These are
conservative local-test prerequisites, not measured production sizing or a
performance guarantee. `--native-only` reuses a successfully built overlay without
rebuilding it; always use a fresh kit after a failed native run to retain evidence. It stops before Docker if memory is insufficient. The
source overlay's local build probe runs first; then one disposable Kafka broker
(1 GiB cap, 512 MiB JVM heap) and one application container (2 GiB cap, 768 MiB
Spark driver) run on a new internal network, with no host ports or existing data.
Names are unique; existing names are rejected. Its exit cleanup removes only its
own client/broker/network, retaining the new image, test configuration, keys and
logs. Test CA private keys remain outside container bind mounts; generated leaf
keys are test-only and expire after three days. Regenerate a fresh kit after expiry
or source changes. Never reuse these certificates for deployment.

The kit reuses the actual renderer's `kafka_files` and initializer's `kafka_acls`,
the real row parser/envelope/publisher, M06 native metadata/offset preflight and
Spark Kafka source/checkpoint wrapper. It checks acknowledged byte preservation,
actual topic IDs, checkpoint reprocessing without duplicate records, wrong CA,
untrusted client, unauthorized principal and producer read denial. It ends with
a positive preflight to distinguish a dead broker from successful rejection.
This is **transport/security qualification only**: local Spark threads, no canonical
Silver/Gold/SQL/S3 writes, no serving or distributed/cloud claim.

Inspect `results/result.json` for PASS and each expected check, along with
`input-images.txt`, `application-image-id.txt`, `build.log`, `broker.log`,
`client.log` and `transport-contract.json`. A nonzero exit, missing result or
`failure.json` is not a pass. The short failure record contains only error type;
retain reviewed logs to establish root cause before changing behavior or retrying.
The build uses verified local RepoDigest references; these are not evidence that
images have been published to a registry usable by Kubernetes.

The successful native reference is the v7 run recorded in the [foundation evidence](../verification/stage_a_foundation.md).
Do not rerun its fixed output directory and overwrite evidence. Its result qualifies
only the recorded local Kafka/reader boundary. Later cloud provisioning, SQL/S3/TLS
bootstrap, Spark RPC on two nodes, persistence and recovery still require their own
qualification. ACL initialization now waits for broker-visible bindings before READY;
asynchronous admin helpers retain their client until request futures complete.
