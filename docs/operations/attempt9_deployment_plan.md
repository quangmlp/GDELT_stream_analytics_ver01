# Attempt 9 deployment plan (C1 + C3) — prepared for review, NOT executed

> **Status note (2026-12-11):** this plan has since been executed. Attempt 9 (`gdelt-a9`) is the live deployment. The text below is kept as the historical proposal. Current procedures are in the [cluster operations guide](cluster_operations.md); current status is in the [docs index](../README.md#current-status).

Status: **proposal**; readiness review 2026-12-10 (§3.2–§6). Every cloud step below needs explicit owner approval. Nothing here has
been run against GCP or the cluster except the read-only inspections cited.
Depends on: [ADR-005](../architecture/adr/ADR-005-bronze-on-gcs.md) (Proposed),
[hardening log](../verification/stage_c_hardening_log.md).

## 1. What attempt 9 changes

| Area | Attempt 8 | Attempt 9 |
|---|---|---|
| Bronze archives and manifests | SeaweedFS `s3://gdelt-bronze` (ADR-002) | GCS `gs://<bucket>` (ADR-005), create-only, Workload Identity |
| Iceberg Silver/Gold | SeaweedFS | SeaweedFS (unchanged) |
| Control and catalog | PostgreSQL | PostgreSQL (unchanged) |
| Acquisition | Full master-list download per run; landings kept | Verified append-range index cache; landings pruned after verified registration (C1) |
| Frozen-epoch micro-batch | Many small batches | Up to 50,000 offsets per batch (C3); Gold semantics unchanged |
| ClickHouse `metric_log` | Fixed live on 2026-12-09 (C4) | Same rendered configuration |
| Image | `a40f8995…` (A1 base `b81f6334…`) | New A1 base `b7674f7d…` (GCS closure) plus overlay rebuilt at the final revision; processing artifact `ed2d3faa…` |

Configuration: the attempt-8 config plus a `bronze_store` block (`529378d`):
```json
"bronze_store": {"scheme": "gs", "bucket": "<bucket>", "project": "<project-id>",
  "writer_gsa": "gdelt-bronze-writer@<project-id>.iam.gserviceaccount.com",
  "reader_gsa": "gdelt-bronze-reader@<project-id>.iam.gserviceaccount.com",
  "google_apis": "private"}
```
It also needs a new `deployment_id`, `namespace` (for example `gdelt-a9`), `topic_prefix`,
`kafka_cluster_id`, the new image digest and artifact, and `storage.seaweedfs: 10Gi`
(see §3.6). Without `bronze_store` the render is byte-identical to attempt 8's.

## 2. Read-only facts (inspected 2026-12-09; evidence `.local-data/attempt9-prep-20261209/`)

- **Cluster:** `gdelt-trial`, `us-central1-a`, GKE 1.35.8-gke.1796003 (STABLE channel),
  `ADVANCED_DATAPATH` (Dataplane V2), **private nodes without external IPs**.
- **Identity:** Workload Identity **not enabled**. Node pool `default-pool`: 2 ×
  e2-standard-4, default compute service account with `cloud-platform` scope, upgrade
  settings `maxUnavailable: 1`, no surge configured.
- **Node labels** `gdelt.io/services` and `gdelt.io/compute` are set in the node-pool
  configuration, so they survive node recreation.
- **Network:** subnet `default` has **Private Google Access enabled**; Cloud NAT
  `gdelt-nat` (all ranges); default route `0.0.0.0/0` to the internet gateway; no egress
  deny firewall; no Cloud DNS private zones.
- **Quota (region, rechecked 2026-12-10):** SSD 180 / 250 GB used (two 50 GB boot disks plus
  attempt 8's 30 + 5 × 10 GB volumes; full inventory in §3.6); CPUS 8 / 32; snapshots 0 / 1000.

## 3. Resolved design items

Sources for 3.1, 3.2, 3.4 and 3.5 are **web search result summaries of the official
Google Cloud documentation; the pages themselves could not be fetched in this session.**
Re-check the cited pages before executing.

### 3.1 Dataplane V2 metadata-server egress
Workload Identity tokens come from the GKE metadata server. The GKE network-policy
documentation lists **169.254.169.254/32 on TCP 80 and 8080** (Dataplane V2), and
**169.254.169.252/32 on TCP 987 and 988** (GKE ≥ 1.21). It advises allowing every
combination so that upgrades do not break token fetches.

- **Rendered:** NetworkPolicy `gdelt-google-apis` allows exactly these four destinations
  plus Google APIs on 443.
- **Who it applies to:**
  - Bronze writers: `gdelt-ingestion`, `gdelt-prepare`.
  - Bronze readers: `driver` (also used by serving and probe pods), `spark-worker`
    (executors read archives in `storage/silver.py`), `gdelt-reference`.
- **Unchanged:** the existing `gdelt-public-downloads` policy still excludes
  `169.254.0.0/16` for everything else.
- Sources: [network policy](https://docs.cloud.google.com/kubernetes-engine/docs/how-to/network-policy),
  [authentication troubleshooting](https://docs.cloud.google.com/kubernetes-engine/docs/troubleshooting/authentication),
  [release notes](https://docs.cloud.google.com/kubernetes-engine/docs/release-notes).

### 3.2 Private Google API access for GCS (O2 resolved 2026-12-10)
Three separate things are involved:

| Layer | Attempt-9 value | Status |
|---|---|---|
| **DNS target** (what `storage.googleapis.com` resolves to) | `private.googleapis.com` VIP **199.36.153.8–11**, served by a Cloud DNS private zone on network `default` | Zone to be created (approval) |
| **Route** (how the VPC reaches it) | Existing `0.0.0.0/0` route to `default-internet-gateway` covers 199.36.153.8/30. With Private Google Access, the traffic stays on Google's network | Present (read-only check) |
| **VPC firewall** | No egress deny rule; implied allow-egress | Present |
| **Pod NetworkPolicy destination** | `gdelt-google-apis`: 199.36.153.8/30 on TCP 443 only | Rendered (`529378d`) |

- **34.126.0.0/18 is not needed.** The search summaries of the Cloud Storage
  [gRPC direct connectivity](https://docs.cloud.google.com/storage/docs/direct-connectivity)
  page and of [Private Google Access](https://docs.cloud.google.com/vpc/docs/configure-private-google-access)
  tie that range to **DirectPath**: gRPC with ALTS that bypasses the Google Front End. It is
  needed in routes and firewalls only. It never appears in `private.googleapis.com` DNS
  answers, and no DNS records are created for it.
- **The Bronze client does not use DirectPath.** `storage/objects.py` uses
  `google.cloud.storage.Client` (JSON API over HTTPS):
  - `upload_from_string(..., if_generation_match=0, checksum='md5')`;
  - streamed reads.
  
  If a future client enables gRPC or DirectPath, revisit this. The pilot check
  `gcs_dns_answers_in_allowed_ranges` confirms the DNS answers live.
- **Zone scope.**
  - **Recommended (least blast radius):** a private zone for the single name
    `storage.googleapis.com.`, with A records 199.36.153.8–11. Only GCS traffic moves to the
    VIP; node agents (logging, monitoring, STS) and image pulls (`*-docker.pkg.dev`) are
    unaffected.
  - **Documented alternative:** the `googleapis.com.` zone (A records for
    `private.googleapis.com`, `*.googleapis.com` CNAME). It moves every Google API call in the
    VPC, including the GKE metadata server's STS calls, onto the VIP.
  
  The single-name zone is an inference from how DNS works, not a quoted Google pattern; the
  pilot's DNS check validates it.
- **Fallback `google_apis: public`:** no DNS change, but 443 to all public IPv4 for the
  Bronze reader and writer pods (including Spark executors). Not recommended.

### 3.3 Least-privilege IAM (Workload Identity)

| Identity | Grant (bucket-level only) | KSA bound through `iam.gke.io/gcp-service-account` |
|---|---|---|
| `gdelt-bronze-writer` | `roles/storage.objectCreator` + `roles/storage.objectViewer` | `gdelt-ingestion` (ingestion and prepare Jobs) |
| `gdelt-bronze-reader` | `roles/storage.objectViewer` | `gdelt-driver`, `gdelt-worker` |

- Each GSA grants `roles/iam.workloadIdentityUser` to
  `serviceAccount:<project>.svc.id.goog[gdelt-a9/<ksa>]`. No keys are created.
- **Rendered identity map** (checked 2026-12-10):

  | KSA | Used by | Network access to the metadata server |
  |---|---|---|
  | `gdelt-ingestion` | ingestion, prepare | Yes |
  | `gdelt-driver` | driver, serving, probe, reference | Yes |
  | `gdelt-driver` | verify | **No.** The verify component is not selected by `gdelt-google-apis` and `gdelt-deny-default` blocks it, so it cannot obtain a token |
  | `gdelt-worker` | Spark workers | Yes |
  | All other KSAs | — | Unannotated, and no Google API egress |

- Every pod keeps `automountServiceAccountToken: false`. This is not relaxed for Workload
  Identity (see O1 below).
- **Identity sameness:** any cluster in the project with namespace `gdelt-a9` and the same
  KSA name gets the same grant. There is one cluster.

**O1 (`automountServiceAccountToken: false`): expected compatible; proven only by the pilot.**
- According to the search summary of
  [About Workload Identity Federation for GKE](https://docs.cloud.google.com/kubernetes-engine/docs/concepts/workload-identity),
  the GKE metadata server intercepts the pod's metadata request and asks the Kubernetes API
  server for a KSA token that identifies the workload. It does not read a token mounted in
  the pod, so automount should not matter.
- No source states this explicitly for `automountServiceAccountToken: false`.
- **Pilot check:** `service_account_token_not_mounted` plus `identity` and `token`.
- **If the pilot fails only there: stop.** Do not enable automount; that would give pods
  Kubernetes API credentials and weaken isolation. Review alternatives first.

### 3.4 Workload Identity enablement: cluster and node-pool changes (O3 bounded)
1. `gcloud container clusters update gdelt-trial --zone us-central1-a --workload-pool=<project-id>.svc.id.goog`
2. `gcloud container node-pools update default-pool --cluster gdelt-trial --zone us-central1-a --workload-metadata=GKE_METADATA`

**Read-only facts (2026-12-10):**
- Node pool:
  - `upgradeSettings {strategy: SURGE, maxUnavailable: 1}`; `maxSurge` is absent, which means 0;
  - autoRepair and autoUpgrade on;
  - node service account is the Compute default with the `cloud-platform` scope;
  - `workloadMetadataConfig` unset.
- Both nodes carry both `gdelt.io/*` labels from the node-pool config.
- Maintenance:
  - exclusion `stage-ab` from 2026-12-08 to **2027-01-07**, with empty options (default scope);
  - weekly window on Saturdays 01:00–05:00 UTC.
- APIs: `iamcredentials` enabled; `sts.googleapis.com` **not enabled**. Whether Workload
  Identity on GKE needs it enabled in the project is unconfirmed; the pilot shows it, and
  enabling it needs approval.
- `kube-system` has no `gke-metadata-server` DaemonSet yet.

**Whether step 2 recreates nodes, and whether it waits for maintenance policies: not
established.**
- The search summaries of
  [managing clusters](https://cloud.google.com/kubernetes-engine/docs/concepts/managing-clusters)
  and the [gcloud reference](https://cloud.google.com/sdk/gcloud/reference/container/node-pools/update)
  did not show the table row for this setting.
- **Before step 2, the owner reads that row in a browser** (WebFetch is not permitted in
  this session).

**Bounded either way:**
- **If it recreates nodes using the upgrade strategy:**
  - one node at a time, delete then create (maxSurge 0), so **2 nodes / 8 vCPU are never
    exceeded and no extra boot disk is created**;
  - attempt 8 is already at zero, so nothing is disrupted;
  - retained PVs reattach by zone.
- **If it respects maintenance policies:** the `stage-ab` exclusion could hold it until
  2027-01-07. Detect it:
  - `gcloud container operations list` shows the operation pending; or
  - nodes lack the label `iam.gke.io/gke-metadata-server-enabled=true`; or
  - no `gke-metadata-server` pods are running.

  Owner options:
  - shorten the exclusion temporarily (it protected attempt 8, which is then at zero);
  - or trigger a manual same-version node-pool upgrade (`gcloud container clusters upgrade
    gdelt-trial --node-pool default-pool --cluster-version <current>`). This is believed to
    recreate nodes with the pending configuration regardless of maintenance policy; unverified.
- **Guard:** immediately before step 2, confirm `maxSurge` is 0. A surge node would
  temporarily add 4 vCPU and a 50 GB boot disk, giving 290 GB against the 250 GB quota.
- **After step 2:**
  - the `gke-metadata-server` DaemonSet takes allocatable capacity on each node (not
    measured); re-run `preflight`;
  - kubelet image pulls keep using the node service account; only pod metadata requests
    change.
- **Step 1 on a zonal cluster:** expected to make the control plane briefly unavailable
  (not measured). Running pods are not restarted.

### 3.5 Bucket and retention (unlocked)
- **Bucket:** `us-central1`, Standard class, uniform bucket-level access, public access
  prevention enforced, no versioning.
- **Retention:** 30 days, **not locked**, applied **after** the pilot. Pilot objects are
  then deleted by the owner and never fall under retention.
  - An unlocked policy can be removed or shortened.
  - **Locking is irreversible.** It then blocks bucket deletion until every object has met
    the period. Do not lock in the coursework timeline.
  - Objects under retention cannot be deleted or replaced. Teardown needs the policy
    removed first; soft delete (default 7 days) adds a short tail.
- Sources: [Bucket Lock](https://docs.cloud.google.com/storage/docs/bucket-lock),
  [using Bucket Lock](https://docs.cloud.google.com/storage/docs/using-bucket-lock).

### 3.6 Persistent Disk budget (measured 2026-12-10)
**Inventory** (`gcloud compute disks list`, all zones; evidence
`.local-data/a9-readiness-20261210/`): **8 disks, 180 GB, all `pd-balanced`, all in
`us-central1-a`.**
- Quota: `SSD_TOTAL_GB` **180 / 250**; `DISKS_TOTAL_GB` (pd-standard) 0 / 2048.
- No orphaned, unattached-unclaimed or retained-without-claim disks. No snapshots.
- The earlier "240 / 250" was the **projected** figure with attempt 9, not current usage.

| Disk | GB | Claim (`gdelt-cloud`, class `gdelt-retain`, reclaim **Retain**) | Attached | Used |
|---|---|---|---|---|
| boot `…-d6bx` | 50 | node | d6bx | — |
| boot `…-q4f2` | 50 | node | q4f2 | — |
| `pvc-c51bea92…` | 30 | seaweedfs | d6bx | 2.63 GB (Iceberg `gdelt-curated` 2.54 GB, Bronze 0.09 GB) |
| `pvc-5a0746d2…` | 10 | clickhouse | d6bx | 0.69 GB |
| `pvc-114183c7…` | 10 | kafka | d6bx | 0.51 GB |
| `pvc-40b7411d…` | 10 | postgres | d6bx | 0.08 GB |
| `pvc-f49c9178…` | 10 | grafana | d6bx | 0.09 GB |
| `pvc-a07a5834…` | 10 | epoch | none (Job-only volume) | — |

- **Scaling attempt 8 to zero releases no quota.** PVCs stay Bound, PVs are Retain, and
  quota counts provisioned disks whether attached or not.
- **Correction:** Iceberg on SeaweedFS is **2.54 GB, not "MB-scale"**. That is 36 sources
  (epochs 1 and 2), about 70 MB per source including accumulated Gold snapshots. Bronze is
  0.09 GB.
- **Sharing:** none is safe.
  - Every volume is RWO and holds deployment-specific state: Kafka topics and cluster ID;
    PostgreSQL control and catalog (identity and claims used by C5); ClickHouse
    publications; Iceberg tables; epoch checkpoints; Grafana state.
  - Reusing an attempt-8 volume means rebinding a Retain PV, which mutates attempt 8 and
    mixes identities. The cutover's purpose is a fresh deployment with attempt 8 intact.

**Attempt-9 requirement:** 6 PVCs at the 10 GB `pd-balanced` minimum = **60 GB**
(`seaweedfs: 10Gi`; others unchanged), giving **240 / 250 GB**, 10 GB headroom.

| Volume | Size | Attempt-8 use for the same data | Margin |
|---|---|---|---|
| seaweedfs (Iceberg only) | 10 GB | 2.54 GB for 36 sources | About 130 sources at the attempt-8 rate. Enough for the P9 replay plus successors; **not** for long continuous runs |
| clickhouse, kafka, postgres, grafana, epoch | 10 GB each | ≤ 0.7 GB | Large |

- **Recommended before long runs:** request an `SSD_TOTAL_GB` quota increase (for example
  to 500 GB; no charge for quota itself), then size SeaweedFS at 30 GB.
- Moving low-I/O volumes to `pd-standard` would need a new Retain StorageClass and a
  per-volume class in the toolkit (currently one `storage_class`). That is a code change,
  not proposed.

## 4. Safe execution sequence (attempt 8 preserved, not retired)
Two deployments cannot run at once within 8 vCPUs, so attempt 8 is **scaled to zero** with
the documented shutdown and can be resumed for audit or rollback.

| Step | Action | Approval |
|---|---|---|
| P0 | Approve ADR-005, this plan and every cloud item below | Owner |
| P1 | **Freeze and record attempt 8**, read-only: `status`; `collect`; PVC → PV → disk inventory; publication `f0cf9769…`; ClickHouse project-table checksums; Bronze registration export (file version, SHA-256, size, URI) | — |
| P2 | Optional: PD snapshots of attempt 8's 6 data disks (snapshot quota, not SSD quota) | Owner |
| P3 | **Scale attempt 8 to zero** (`deployment_foundation.md` shutdown 1–3; no node-pool resize). Verify no `gdelt-cloud` pods remain, PVCs Bound, 180 / 250 GB unchanged | Owner |
| P4 | Confirm `maxSurge` 0; owner reads the managing-clusters row (§3.4); enable Workload Identity (both commands); confirm the metadata-server label and DaemonSet on both nodes, node labels intact; re-run `preflight` | Owner (cluster) |
| P5 | Create the GSAs (no keys), the `workloadIdentityUser` bindings for `gdelt-a9/{gdelt-ingestion,gdelt-driver,gdelt-worker}`, the bucket **without retention**, the bucket role grants, and the private DNS zone (§3.2) | Owner (cloud) |
| P6 | **Pilot (§4.1)** with the attempt-8 image already in the registry: no push needed | Owner |
| P7 | Owner deletes `gs://<bucket>/pilot/**`, then sets 30-day unlocked retention | Owner |
| P8 | Push the attempt-9 image (Artifact Registry, digest-pinned; overlay `95a1ca1c…` at `b86dd21`, artifact `ed2d3faa…`); then run the GCS smoke Jobs (O10) before any deployment | Owner |
| P9 | `gdelt-a9`: `apply`, placement, `install-secrets`, `initialize`, `health`, `probe`. Bronze has no SeaweedFS bucket. Expect 240 / 250 GB | Owner |
| P10 | Qualification run: acquire the attempt-8 epoch windows again into GCS. **Cross-check** each source's SHA-256 and size against P1. Then the driver, reference, serving and verify Jobs on epoch 1 and a successor | Owner |
| P11 | Observe C1 (index-cache bytes, landing-prune receipts), C3 (batch count; runtime against epoch-2's 53 min), C4 (`metric_log` stable), SeaweedFS growth per source | — |

**Rollback:**
- Scale `gdelt-a9` to zero, then scale attempt 8 back up and run `health`.
- Workload Identity does not affect attempt 8: it uses no Google credentials, its Compute
  metadata access is already blocked by NetworkPolicy, and image pulls use the node
  service account.
- The DNS zone can be deleted.
- GCS objects stay under retention.

### 4.1 Minimum live pilot (prepared; `tests/live/`)
**Files:**
- `a9_gcs_pilot.py`: standard library only, prints no tokens. It is outside the image source
  allowlist, so the qualified artifact is unchanged. Delivered by ConfigMap.
- `a9_pilot_manifests.py`: renders the pilot from the attempt-9 configuration and the
  deployment render.
- Unit tests: `tests/test_a9_gcs_pilot.py`.
- The attempt-8 image (Python 3.14, CA store present) ran the script as uid 10001 locally.

**Objects:**
- From the render: Namespace, KSAs `gdelt-ingestion` and `gdelt-driver` (annotated),
  NetworkPolicies `gdelt-deny-default`, `gdelt-dns` and `gdelt-google-apis`.
- Added: ConfigMap `gdelt-pilot-script`, KSA `gdelt-pilot-unbound` (no annotation), and four
  pods.
- Each pod: 100m CPU / 128 Mi, run one at a time, the rendered Jobs' security contexts,
  `automountServiceAccountToken: false`, no Secret volumes.
- `gdelt-public-downloads` is deliberately absent, so the writer reaches Google APIs only
  through the VIP.

| Pod (role) | Component / KSA | Proves |
|---|---|---|
| `writer` | `gdelt-ingestion` / `gdelt-ingestion` | No mounted KSA token; metadata TCP matrix (80, 8080, 987, 988); DNS answers inside 199.36.153.8/30; identity = writer GSA (time to first answer); token; create with `ifGenerationMatch=0` and server-verified MD5; wrong MD5 rejected (400) and object absent; read-back SHA-256; second create → **412**; unconditional overwrite → **403**; delete → **403**; list; bucket IAM read → **403** |
| `reader` | `driver` / `gdelt-driver` | Identity = reader GSA; read-back SHA-256 of the writer's object; create, delete and bucket IAM → 403; list |
| `unbound` | `driver` / `gdelt-pilot-unbound` | Identity is the workload pool only; bucket read → 401/403 |
| `isolated` | `gdelt-verify` / `gdelt-driver` | The metadata server is unreachable from a component outside `gdelt-google-apis`, although its KSA is bound |

- **Pass:** all four pods print `summary: PASS`.
- **Cleanup:** delete the pods, the ConfigMap and `gdelt-pilot-unbound`. The base objects are
  reconciled by P9 `apply`. P7 removes the pilot objects.
- **Not covered by the pilot:** the real `GcsStore` path and the kits. P10 covers them with
  the attempt-9 image (O4).

## 5. Estimated incremental cost (list prices; estimates, not measured)
- GCS Bronze: under US$1/month.
- Cloud DNS private zone: about US$0.20/month.
- Attempt-9 volumes: 60 GB pd-balanced, about US$6/month, on top of attempt 8's retained
  80 GB.
- Optional snapshots: under US$1/month.
- Workload Identity: no charge. Compute unchanged (same 2 nodes).

## 6. Open items (updated after P1–P6, 2026-12-10; see the hardening log)
- **O1 (resolved, live):** Workload Identity works with `automountServiceAccountToken: false` (pilot 4/4 PASS).
- **O2 (resolved):** 34.126.0.0/18 is not required. DNS answers 199.36.153.8–11 were observed in pods.
- **O3 (resolved, live):** `--workload-metadata=GKE_METADATA` restarts VMs in place, one at a time, ignoring the
  maintenance exclusion. Reused Node objects do **not** get the protected `iam.gke.io/gke-metadata-server-enabled` label,
  so a 2 → 0 → 2 resize was needed to register fresh nodes. Any future pool on this cluster needs the same check.
- **O4:** the real `GcsStore` path through the kits is first exercised in P10.
- **O5 (superseded by O8):** the `03de84f` overlay `sha256:af5a7533…` is replaced by `sha256:95a1ca1c…` at `b86dd21`.
- **O6 (resolved):** `sts.googleapis.com` is not needed; tokens were issued with it disabled.
- **O7:** SeaweedFS at 10 GB limits run length (§3.6).
- **O8 (resolved, `c912198`):** the rendered metadata egress is `169.254.169.254/32:80` only, identical to the P6
  policy. Image re-qualified at `b86dd21` (overlay `sha256:95a1ca1c…`, artifact `ed2d3faa…` unchanged by design).
- **O9 (resolved, `2261cd9`):** the refused `verify -- retry` is the intentional create-only guard
  (`Verification evidence exists; preserve it`), established from code and pinned by a regression test. Not a defect.
- **O10 (new):** the application-level GCS smoke test (`deployment/live_checks/gcs_smoke.py`) runs first in P8, after
  the image push and before any deployment. Its objects (128 KiB under `smoke/`) stay under the 30-day retention.
- **P7 (done 2026-12-10):** pilot object deleted; bucket empty; 30-day retention, unlocked.

## 7. Post-P11 rollout plan (prepared 2026-12-10; nothing executed; each step needs owner approval)

Two qualified images, because the U0 guarded update (`deployment/update.py`) allows only an image change with an
**unchanged processing artifact** ("Processing artifact change requires a new frozen deployment").

| Image | Revision | Contains | Processing artifact | Rollout path |
|---|---|---|---|---|
| **1** | `a26d6aa` | Completion retry fix (`deployment/completion.py`) | `ed2d3faa…` (unchanged) | U0 in place on attempt 9 |
| **2** | `58d73c2` | Fix + Option A (`processing/streaming`, `gold_mode='epoch'` in the driver) | **`a1ff2707…` (new)** | New frozen deployment, or an approved U0 amendment |

### R1: completion fix on attempt 9 (image 1)
1. Push image 1 to Artifact Registry and verify the registry digest equals the local ID.
2. Collect (already in P11 `f8-collect-final`). Then retire the failed `gdelt-serving` Job, which is required: U0
   refuses while Jobs are unresolved. Its Job JSON and log are preserved in the P11 evidence.
3. `update-image` plan, then `--execute`: only `gdelt-config`, the namespace annotation and the Spark pods change;
   workers roll one at a time. Then `probe` and both workers registered.
4. Re-run the P11 retry: `serving --epoch 8bb9ab9aa30f -- publish`.
   - Expect a no-op: same publication `80676727…`, sequence 2, domain epoch still COMPLETE with unchanged history.
   - Then `verify --epoch 8bb9ab9aa30f -- retry`; expect `UNCHANGED`.
5. Acceptance: no serving sequence change, no new activation, the P10 and epoch-1 publications untouched.

### R2: Option A live (image 2)
- **Path:** U0 refuses the artifact change. The options are a new frozen deployment (attempt 10) or an owner-approved
  U0 amendment for new epochs only.
- **Disk quota blocker:** a new deployment needs 60 GB at 240 / 250 GB SSD. That requires a quota increase or retiring
  attempt 8 or attempt 9 (owner decision; not proposed here).
- **Live acceptance:** replay the P11 window with the same two cumulative epochs. GCS Bronze already holds the bytes;
  registration reuses matching objects.
  - One Gold invocation per epoch (operations and run record `epoch_gold: ACCEPTED`).
  - B3 reference PASS for both epochs.
  - Published Gold equal to P11's publications `ec3c9b84…` and `80676727…`, excluding generation and publication IDs.
  - Epoch-2 driver run below P11's 507 s.
- **Measured basis from P11** (the final invocation is exactly what Option A runs):
  - epoch 2 Gold 189.6 s → **90.3 s**;
  - epoch 1 unchanged (one batch, 66.8 s);
  - driver run 507 s → about 408 s (estimate: minus the first invocation's 99.3 s).

## 8. R2 proposal: Option A live (prepared 2026-12-10; NOT approved; nothing executed)

Image 2: revision `58d73c2`, `sha256:3ac41b0f…`, processing artifact `a1ff2707…` (≠ deployed `ed2d3faa…`). U0 correctly
refuses the artifact change.

**Measured resource position** (2026-12-10 after R1, `df` on each PVC; quota 240 / 250 GB SSD, 8 / 32 CPUS, 2 nodes):

| Volume (attempt 9) | Free now (GiB) | P11 growth for the same workload |
|---|---|---|
| SeaweedFS | 8.96 | +0.63 GB |
| ClickHouse | 8.94 | +1.26 GB (before merges) |
| Kafka | 9.18 | +0.49 GB |
| Epoch | 9.15 | +0.33 GB (mostly the index cache; already warm) |
| PostgreSQL / Grafana | 9.66 / 9.64 | negligible |

**Options:**

| | A. New frozen deployment `gdelt-a10` (strongest isolation) | B. U0 amendment: new artifact for new epochs only, on attempt 9 |
|---|---|---|
| Disk | +60 GB SSD (6 × 10 GB): **240 + 60 = 300 > 250.** Needs a quota increase to ≥ 300 GB (not certain on a Free Trial), **or** retiring attempt 8 (80 GB; holds retained data and publications), **or** a pd-standard StorageClass (toolkit change) | **0 new disks**; the P11-equivalent growth fits every PVC with ≥ 7 GB to spare |
| vCPU | 8-vCPU ceiling: attempt 9 must be scaled to zero while attempt 10 runs (as attempt 8 was in P3) | Unchanged |
| Identity / IAM | New Workload Identity bindings for `gdelt-a10/{gdelt-ingestion,gdelt-driver,gdelt-worker}` (IAM change) | None |
| Isolation | Separate namespace, control DB, Kafka, Iceberg and ClickHouse; P11 untouched by construction | Same stores; isolated by a **new domain** (e.g. `cday2`: new Silver, batch and Gold namespaces, new scope and sequence) and new topic ranges. `p5_g_cday`, P10 and P11 epochs untouched |
| Rule change | None | `deployment/update.py` must allow an artifact change. That breaks the "one frozen artifact per deployment" invariant: old epochs (bound to `ed2d3faa`) can no longer be re-run by driver or reference (they would fail closed on the artifact check), only read |
| Rollback | Scale `gdelt-a10` to zero; resume attempt 9 | U0 back to image 1 (`8057fc0d`); the new-domain epochs remain as data |

**Recommendation:** A, if an SSD quota increase is granted (cleanest; no rule change). Otherwise B, under a separately
approved, narrowly scoped U0 amendment (new domain only; old-epoch re-execution explicitly refused). Retiring attempt 8
is not proposed.

**Common procedure** (either option):
1. **Preserve:** final collect and checksums of attempt 9 (P10, P11, R1 evidence). No deletion of PVCs, PVs, publications
   or GCS objects.
2. **Inputs:** the same nine slots as P11. GCS Bronze already holds the 54 objects.
   - B: control rows exist, so the supervisor re-checks them without downloading.
   - A: the new control DB re-registers them; promotion reuses matching GCS objects create-only, after the GDELT
     download to landing.
3. **Epochs:** same cutoffs as P11 (02:45, then 03:45), new domain; `prepare epoch`, `stage-contract`, `driver` (now
   `gold_mode='epoch'`), `reference`, `serving publish`, `verify`, then the serving retry and `verify -- retry`.
4. **Acceptance:**
   - **Gold invocation count:** exactly 1 `gold-generation` operation per epoch, and the run record has
     `gold_mode: epoch` and `epoch_gold: ACCEPTED`. P11 had 1 and 2.
   - **Silver accounting:** micro-batch count unchanged (epoch 2: 2), with every micro-batch's Silver operation COMPLETE
     before the Gold operation's `created_at`.
   - **Canonical content vs P11:** Silver canonical counts and order-independent content hashes equal P11 epochs
     `1fa87f6d57bc` and `8bb9ab9aa30f`. Gold rows of the accepted generations (windows 93,065 / 211,116; baselines and
     bursts 77,109 / 251,160) equal P11's ClickHouse publications `ec3c9b84…` and `80676727…`, excluding generation,
     publication and scope IDs.
   - **B3 reference:** PASS 6/6 for both epochs, 0 mismatches.
   - **Runtime (measured, not estimated):** driver runs and Gold time against P11 (epoch 1 236.6 s / 66.8 s; epoch 2
     507.4 s / 189.6 s). Expected epoch-2 Gold about 90 s.
   - **Recovery and publication guarantees:** completion gate, owner and claim, C5 refusals and the COMPLETE-epoch
     retry no-op behave as on attempt 9. Optionally re-run the C5 isolated refusal harness against an epoch-mode epoch
     (read-only).
5. **Resources:** 2 nodes and 8 vCPU throughout. Run the monitor (usage, ClickHouse `metric_log` and memory, PVC free
   space). Stop if any PVC falls below 2 GB free.
