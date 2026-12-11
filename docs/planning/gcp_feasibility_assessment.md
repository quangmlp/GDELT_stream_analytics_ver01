# Google Cloud feasibility assessment — Free Trial (revised)

Status: **assessment; no Google Cloud resources exist or have been provisioned.**
Revised 2026-12-07. This version supersedes the original 2026-12-07 assessment, which
recommended three nodes and 16 vCPU ("Profile A") and assumed an upgrade to paid
billing. The owner keeps the **Free Trial without paid billing**.

Operational detail lives in one place, the
[foundation guide's Free Trial section](../operations/deployment_foundation.md#gke-free-trial-two-node-profile-candidate-offline-validated-not-provisioned).
Roadmap task status is in the
[implementation roadmap §8](minimum_cloud_implementation.md#8-implementation-status--2026-12-07).
This page records the decision and its basis only.

Labels: **[VERIFIED]** shown by repository execution; **[OFFICIAL]** from an
official Google page read during the assessment; **[SNIPPET]** from search results
quoting official pages; **[EST]** estimate or recalled documentation, to verify.

## 1. Decision

Use **one zonal GKE Standard cluster with exactly two `e2-standard-4` nodes**
(8 vCPU, 32 GB) for Stage A and the first Stage B execution.

- Both nodes carry both the services and compute labels.
- One Spark worker runs per node, so execution is distributed over two independent
  hosts.
- Stateful services share the same two nodes.
- No third node, bastion VM or load balancer.

This fits the Free Trial's limit of **8 concurrent Compute Engine vCPUs**
[SNIPPET: archived 2023 trial terms; verify the current terms at sign-up]. It cannot
raise quotas, so the earlier 16-vCPU design is infeasible on this account.

## 2. What the repository requires (unchanged facts)

The deployment needs:
- Kubernetes ≥ 1.34 at an exact version string;
- a NetworkPolicy-enforcing CNI with the standard kube-dns labels;
- a CSI StorageClass with `reclaimPolicy: Retain`;
- linux/amd64 nodes;
- six RWO volumes;
- digest-pinned images;
- 26 Kubernetes Secrets;
- no public listeners.

GKE Standard with Dataplane V2 meets these with configuration only. Autopilot remains
unsuitable: its node-local DNS does not match the DNS NetworkPolicy, and custom node
labels and placement work poorly there.

Superseded findings from the original assessment:
- **Now implemented and locally tested:** the Stage B repository gaps it listed. These
  are contract generation (B1), the reference and verification Jobs (B3/B4) and
  evidence collection (A6).
- **Previously a risk, now done:** the application image is built and qualified
  locally: storage, full initializer and Spark Standalone checks
  [VERIFIED: image `sha256:f5e28983…` from `2135e4b`].
- **Corrected:** `region` in the deployment configuration is the SeaweedFS S3 signing
  region, not a GCP region; leave it as configured.

## 3. Feasibility on 8 vCPU

[VERIFIED offline] With the private candidate configuration, the existing validator
and the **unmodified** `preflight`, run over a simulated two-node cluster, place:

| Node | Pods | Requested (of 3.92 CPU / 12.9 GiB allocatable) |
|---|---|---|
| A | worker, Spark master, PostgreSQL, SeaweedFS, Kafka, ClickHouse | 3.46 CPU / 11.45 GiB |
| B | worker, driver/Job slot, Grafana | 3.13 CPU / 10.87 GiB |

Allocatable comes from GKE's reservation formula, and kube-system requests are assumed
(about 0.55 CPU and 0.7 GiB per node) [EST]. Live `preflight --cluster` repeats this
accounting with the real values. kubeconform 1.34.1: 71/71 valid.

Constraints accepted with this profile:
- **Only one driver-sized Job at a time,** including `health` and `initialize`.
- **Memory limits are overcommitted.** Expected working sets are about 9 GiB in total.
- **Services share nodes with the workers,** so a node failure stops everything. That
  is acceptable for correctness runs, not for availability claims.
- **Node upgrades** must use `maxSurge=0` / `maxUnavailable=1` (a surge node would
  exceed the vCPU limit). Each upgrade is therefore a full outage, so a `no_upgrades`
  maintenance exclusion should cover Stage A/B. This matters even for control-plane
  patch upgrades, because the exact Kubernetes version is part of the configuration
  fingerprint.
- **Phase 6 scale-out (E03)** is limited to 1 → 2 workers on shared nodes. It must be
  disclosed as a constraint or run later on more capacity.

## 4. Services used

| Service | Use | Why |
|---|---|---|
| GKE Standard, zonal, Dataplane V2 | Cluster | Configuration-only fit; the management fee is expected to be covered by the GKE free-tier credit for one zonal cluster [SNIPPET; confirm for trial billing accounts] |
| Compute Engine `e2-standard-4` ×2 | Nodes | Fits 8 vCPU; x86 |
| Persistent Disk, Retain StorageClass | 6 PVCs, 80 GiB total; 50 GB boot disks | pd-balanced recommended (small pd-standard volumes are too slow [EST]); about 180 GB of SSD quota if all balanced |
| Artifact Registry | Application image; mirrored service images | Pulled through Private Google Access; avoids Docker Hub and NAT traffic |
| Cloud NAT (one IP) | GDELT HTTPS, Grafana plugin download | Private nodes have no external IPs |
| Not used | Cloud Storage, Cloud SQL, managed Kafka, Dataproc, load balancers | Would replace approved components without a Stage A/B benefit |

## 5. Cost and credit

[OFFICIAL: Cloud NAT and external IP prices; others EST]

| Item | Estimate |
|---|---|
| Nodes running | ≈ $0.284/h (2 × e2-standard-4 ≈ $0.268, 2 × 50 GB boot disks, NAT per-VM fee) |
| Always on, even scaled to zero | ≈ $0.40/day (80 GiB data PVCs, NAT IP, registry storage) |
| 8 h/day | ≈ $2.67/day; ≈ $240 over 90 days, inside the $300 credit |
| 12 h/day | ≈ $3.81/day; the credit lasts ≈ 79 days |
| 24 h/day | ≈ $7.22/day; the credit lasts ≈ 41 days |
| If the GKE fee is not covered by its free tier | + ≈ $2.40/day |

Stage A plus the first Stage B run, worked in sessions and scaled to zero between
them, should use well under $100. The documented shutdown/resume procedure keeps all
PVC data and evidence.

## 6. Risks

- **Trial terms or quotas differ** from the assumptions (fewer than 8 CPUs, small SSD
  quota, no GKE free-tier credit): re-run the offline check with the real limits
  before provisioning.
- **The trial expires after about 90 days, or when the credit is spent.** Resources are
  then stopped and later deleted unless upgraded. Export evidence (`collect`, retained
  PVCs) during the work.
- **Retained disks keep billing** after a cluster deletion until deliberately removed.
- **Open hardening item:** SeaweedFS plaintext port 8333 listens inside its pod. The
  live `health` gate must show it blocked.

## 7. Before provisioning

1. Sign up and record the actual trial terms and the project quotas: regional CPUs,
   SSD GB, in-use IP addresses. Confirm the GKE free-tier credit applies.
2. Create `/PRIVATE/cloud.json` from the candidate profile with the real context,
   exact GKE version, registry digests and a fresh Kafka cluster ID.
3. Generate fresh Stage A material with `deployment.material`.
4. Push the qualified image and mirror the service images by digest.
5. Provision with the documented settings, only after explicit owner approval. Then
   run the Stage A gates in roadmap order.

## 8. Sources

- [VPC network pricing](https://cloud.google.com/vpc/network-pricing) and
  [Cloud NAT pricing](https://cloud.google.com/nat/pricing): read.
- [GKE pricing](https://cloud.google.com/kubernetes-engine/pricing),
  [Free Trial FAQ](https://cloud.google.com/signup-faqs?hl=en) and the
  [archived Free Trial terms](https://cloud.google.com/archive/terms/free-trial-20230731):
  search-result quotations only.
- e2-standard-4 price: third-party calculators
  ([Holori](https://calculator.holori.com/gcp/vm/e2-standard-4),
  [Economize](https://www.economize.cloud/resources/gcp/pricing/compute-engine/e2-standard-4/)).
- Persistent Disk performance and prices, GKE allocatable reservations and GKE
  system-pod requests: recalled, not re-fetched. Verify in the
  [disk pricing](https://cloud.google.com/compute/disks-image-pricing),
  [PD performance](https://cloud.google.com/compute/docs/disks/performance) and
  [node allocatable](https://cloud.google.com/kubernetes-engine/docs/concepts/plan-node-sizes)
  documentation.
