# ADR-005: Bronze archives and manifests on Google Cloud Storage (hybrid storage)

- Status: **Accepted** (2026-12-11), through [ADR-008](ADR-008-continuous-slot-incremental-spark.md). ADR-008 makes GCS
  the target store for Bronze, Silver and Gold.
  - History: this ADR was still Proposed when attempt 9 deployed Bronze on GCS with Workload Identity (2026-12-10).
    That discrepancy is recorded here, not hidden.
  - The original "Proposed. Not approved, not deployed." status text below this list is retained for history.
  - Iceberg Silver/Gold on GCS is a separate decision (ADR-008 A15). It is accepted subject to qualification.
- Original status: **Proposed**. Not approved, not deployed.
- Date: 2026-12-10.
- Decision owner: project owner/user.
- Origin: the owner-requested storage architecture review recommended a hybrid. The owner
  then directed C1 to "proceed toward the reviewed hybrid architecture" with local
  implementation, emulator testing and a Workload Identity design. That direction
  authorized the local work, not this decision or any cloud change.
- Relation: if accepted, it **supersedes ADR-002 for new deployments only**. Existing
  SeaweedFS Bronze (attempt 8 and earlier) stays under ADR-002 and is not migrated.

## Context

Bronze holds immutable original GDELT ZIPs, plus source and batch manifests. Today it sits
in SeaweedFS on a PVC, next to Iceberg Silver and Gold. ADR-002 accepted that Bronze is
**application-level** append-only only: a credential holder can overwrite or delete it. It
also shares the PVC's single-zone durability and capacity with the rest of the stack.

The C1 investigation found that acquisition storage was dominated by repeated master-list
snapshots (273 MB per discovery run) and retained landing ZIPs. The index cache and landing
prune fix that (see `docs/verification/stage_c_hardening_log.md`). The remaining issue is
where immutable source bytes live durably.

## Decision (proposed)

1. **Responsibilities**
   - **GCS:** Bronze archives, source manifests and batch manifests, at
     `gs://<bronze-bucket>/<existing key layout>`.
   - **SeaweedFS:** remains the object store for Iceberg Silver and Gold. No Iceberg path
     changes.
   - **PostgreSQL:** remains the catalog and control store. Registrations store the full
     `gs://` URI.
   - **PVCs:** only operational state, checkpoints, locks, scratch and the bounded
     index cache.
2. **Selection.** `M04_BRONZE_SCHEME=gs` (default `s3`) is set only for a **new frozen
   deployment**. Existing registrations keep their `s3://` URIs and are read by the existing
   S3 path. `storage/objects.py` routes by URI scheme, so mixed history stays readable.
3. **Write semantics.** The native client (`google-cloud-storage` 3.18.0) performs:
   - verify-before-write;
   - create with `if_generation_match=0` (create-only at the storage layer);
   - MD5 checksum on upload;
   - SHA-256 kept as object metadata.

   On a lost precondition race, an identical object is reused and different bytes are
   refused. Objects are verified before registration, as today.
4. **Credentials.** Workload Identity only (Application Default Credentials). No
   service-account keys in images, Secrets or configuration.
   - Writer service account (ingestion): `roles/storage.objectCreator` plus
     `roles/storage.objectViewer` on the bucket only. Without delete permission an
     overwrite is refused.
   - Reader service account (Spark driver, workers and reference): `roles/storage.objectViewer`.
5. **Immutability (owner choice at approval).** Choose one:
   - a bucket **retention policy** (for example 30–90 days, unlocked); or
   - no retention policy, relying on create-only IAM.

   **Locking a retention policy is irreversible**, and it blocks bucket deletion at
   cluster retirement until the period expires. It is not recommended for the coursework
   timeline.
6. **Network.** The current `gdelt-public-downloads` policy excludes `169.254.0.0/16`, so
   it blocks the GKE metadata server that Workload Identity uses. `gdelt-spark-private`
   blocks all external egress from Spark, yet **executors read Bronze archives**
   (`storage/silver.py` `archive_rows`).
   - Add a narrowly scoped egress policy for ingestion, driver, Spark workers and
     reference pods: TCP 443 to Google APIs, plus the GKE metadata endpoint.
   - **Resolved in `529378d`** (see the [attempt-9 plan](../../operations/attempt9_deployment_plan.md) §3.1–3.2):
     NetworkPolicy `gdelt-google-apis` allows the GKE metadata server (169.254.169.254/32
     on 80/8080, 169.254.169.252/32 on 987/988) and 443 to `private.googleapis.com`
     (199.36.153.8/30, needs a Cloud DNS private zone), or public Google APIs as a
     fallback. The sources were search summaries of the GKE documentation; re-check them
     before apply.

## Consequences

- **Gains:** storage-enforced create-only Bronze (IAM plus generation precondition);
  regional, provider-managed durability; Bronze no longer consumes PVC capacity; and
  identity-based access with no static keys.
- **New dependencies:** GCS availability and Google API egress from the pods; the A1 base
  image now includes the GCS closure (19 wheels, image `sha256:b7674f7d…`, local only).
- **Not changed:** Kafka delivery semantics, source identities, checksums, batch
  bindings, Iceberg layout, canonical ownership and replay. Replay reads whichever URI is
  registered.
- **Mixed-scheme history:** epochs registered under `s3://` stay readable only while
  SeaweedFS retains them. This ADR does not authorize deleting them.
- **Cost (estimate, list prices, not measured):** Bronze is tens to hundreds of MB per
  day of slots, so Standard storage plus Class A and B operations come to well under US$1
  per month. Same-region reads are free of egress. This is negligible next to the cluster.

## Alternatives

- **Keep ADR-002 (SeaweedFS for everything):** no new dependency, but still application-
  level immutability and PVC-bound capacity.
- **All storage on GCS, including Iceberg:** larger change (catalog FileIO, Spark
  connector, Iceberg paths). It was excluded by the owner's instruction not to rewrite
  Iceberg paths.
- **GCS through its S3 interoperability API (HMAC keys):** reuses the S3 client, but
  needs static keys and loses generation preconditions. Rejected.

## Required approvals before any live step

1. Accept this ADR.
2. Create the bucket (region co-located with the cluster) and set its retention choice.
3. Enable Workload Identity on the cluster and node pool. On a node pool this can
   recreate nodes, so it **needs a maintenance window and must keep the 2 × e2-standard-4
   topology**. Then create the service accounts and IAM bindings.
4. Push the new image to Artifact Registry.
5. Deploy a **new frozen deployment** with `M04_BRONZE_SCHEME=gs` and the egress policy.
   No migration and no in-place change to attempt 8.

## Amendment (2026-12-09, still Proposed)

- **Deployment support:** implemented behind an optional `bronze_store` config block
  (`529378d`); without it the render is byte-identical.
- **Single writer identity:** the `prepare` Job (which promotes landings into Bronze)
  runs as `gdelt-ingestion` in GCS mode, so only one KSA maps to the writer GSA.
- **Disk quota:** with GCS Bronze, attempt 9's SeaweedFS volume can be 10 Gi. That keeps
  total SSD at 240 / 250 GB while attempt 8's disks are retained.
- **Rollout:** the full procedure, cutover and open items (O1–O5) are in the
  [attempt-9 plan](../../operations/attempt9_deployment_plan.md).

## Evidence

- Local unit tests and emulator tests: `tests/test_objects_gcs.py` (fake-gcs-server 1.52.2
  pinned by digest), including create-only and concurrent-create behavior.
- The A1 base rebuild and the storage, Spark and initializer kits are recorded in the
  hardening log.
- Not yet tested against real GCS or Workload Identity: that needs the approvals above.
