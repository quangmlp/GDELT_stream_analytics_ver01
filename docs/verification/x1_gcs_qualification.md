# X1: Iceberg on GCS (B′), live qualification on GKE

**Date:** 2026-12-12. **Cluster:** GKE `gdelt-trial`, namespace `gdelt-a9`, 2 × e2-standard-4. **Result: PASS**, with
four configuration findings that B′ production must adopt, plus F5, fixed in code (§4). Owner authorization: the X1 / B′ GCS / X3 sequence
of 2026-12-12 and the consolidated image approval.

Design: [ADR-008](../architecture/adr/ADR-008-continuous-slot-incremental-spark.md),
[B′ design review §8.8 C6](../architecture/b_prime_design_review.md) (X1 gate: commit p95 ≤ 2 s).

## 1. What ran

| Item | Value |
|---|---|
| Image | `application@sha256:c8f110fbd26b7efc5f460a83baaa6e4f3682d4c86c157952a2a57c615828e3eb` (tag `bprime-x1x3-20261212`) |
| Image source | base commit `2c4a751f`, working-tree diff SHA-256 `71730319bd1a…05240d0e8` (218,292 bytes), processing artifact `536c120e6c18…98ad26c`; all hashes in `.local-data/bprime-image-20261212/provenance.json` |
| Image build | `FROM` the deployed image `bb7b8c25…` plus the source overlay and `iceberg-gcp-bundle` 1.12.0 (SHA-256 `8ca80292…cf5ee286`, Maven SHA-1/SHA-512 verified, Apache GPG signature good). Ivy cache populated by Spark's own resolver at build time and pinned by checksum; a `--network=none` build step loads `GCSFileIO` and `com.google.cloud.storage.Storage` offline. Only Iceberg 1.12.0 jars are present (runtime, aws-bundle, gcp-bundle) |
| Config | Immutable ConfigMap `gdelt-x1-config`: the live `deployment.json` with only `images.application` and `application_artifact` changed (validated by `deployment.settings.validate`). Live `gdelt-config` untouched |
| Storage | Scratch bucket `gs://gdelt-a9-lake-x1-58873bf1` (us-central1, uniform access, public access prevention, 7-day delete lifecycle); `roles/storage.objectAdmin` on that bucket only for `gdelt-bronze-reader` |
| Catalog | PostgreSQL database `iceberg_x1` owned by role `x1_catalog` (SCRAM verifier computed locally; the password exists only in Secret `gdelt-x1-catalog`) |
| Checkpoint | PVC `x1-checkpoint`, 1 Gi, storage class `standard` (pd-standard) |
| Spark | Existing standalone cluster (2 workers, 2 cores each, executors 3g). Executors run the existing worker image; the driver ships `iceberg-gcp-bundle` to them |
| Harness | `deployment/qualify_lake.py`, Jobs rendered by `.local-data/x1-20261212/job.py` |

## 2. Results

| # | Check | Result | Evidence |
|---|---|---|---|
| 1 | Driver and executor Workload Identity | **PASS**: driver and both executors (`spark-workers-0`, `-1`) report `gdelt-bronze-reader@…`; executor-written `gs://` data files (4) read back 1000/1000 rows | `x1-identity.result.json` |
| 2 | Append, merge-on-read MERGE, compaction, delete-file rewrite, expiry | **PASS**: 4 appends; MERGE produced 8 position-delete files; content equal after MERGE, `rewrite_data_files` (9 → 1), `rewrite_position_delete_files` (8 → 0) and `expire_snapshots` (7 → 1 snapshot; 9 data, 8 delete, 11 manifest files removed) | `x1-operations.result.json` |
| 3 | 200 sequential commits | **PASS** (all 200 snapshots, ids 0…199). Standalone: p50 **0.82 s**, p95 **1.03 s**, p99 6.60 s, max 7.44 s. `local[2]`: p50 0.72 s, p95 0.87 s, p99 5.94 s. The p99 is the cold first commit(s) (7.4 s / 6.7 s; then ≈1 s) | `x1-commits*.result.json` |
| 4 | Interrupted commit and restart | **PASS**: pod deleted at 23:10:57Z after 15 committed steps; resume found 15 rows, 0 duplicates, skipped 15, committed 105; final 120 steps exactly once, step snapshots unique | `x1-interrupt-resume.result.json` |
| 5 | Idempotent committed-step retry | **PASS**: re-running committed step `append-0` skipped with the same snapshot id; the resume above skipped 15 | as 2 and 4 |
| 6 | Concurrent appenders and MERGE conflict | **PASS**: two appenders 15/15 each (29 automatic `CommitFailedException` retries on stale metadata); of two MERGEs on one row exactly one applied (`right`), the other failed after its retry; 100 rows | `x1-concurrency.result.json` |
| 7 | Checkpoint recovery after pod termination | **PASS**: batches 0–29 before the kill (23:17:18Z), 30–55 after restart from the PVC checkpoint; contiguous, each batch committed once; batch 30 was in flight and re-executed (its 4 uncommitted data files are orphans, no duplicates) | `x1-stream-resume.result.json`, `diag-final.txt` |
| 8 | Orphan detection, dry run | **PASS with prefix listing** (finding F3): planted orphan found exactly; nothing deleted (collector delete function) | `x1-diag-orphans.log`, `diag-final.txt` |

B′ gate (design review C6): **commit p95 ≤ 2 s → met** (1.03 s standalone).

Orphans found by the final dry run (all expected): stream table 4 data files (the killed batch 30); interrupt and
commits tables 20 and 100 old `metadata.json` files (beyond the default 100 retained metadata versions, never
deleted because `write.metadata.delete-after-commit.enabled` is off); each concurrency table 1 metadata file from
the losing commit attempt.

## 3. Permanent B′ warehouse smoke test (Stage 2)

| Item | Value |
|---|---|
| Bucket | `gs://gdelt-a9-lake-ebef9616`: us-central1, uniform access, public access prevention, **no lifecycle rule**, default 7-day soft delete, no retention lock; `roles/storage.objectAdmin` on this bucket only for `gdelt-bronze-reader` |
| Catalog | database `iceberg_bprime`, owner role `bprime_catalog`, Secret `gdelt-bprime-catalog` (immutable) |
| Create / append / MoR MERGE / compaction / expiry | PASS (same results as X1 check 2) |
| Read after restart (new pod) | 1900/1900 rows, content equal; 1 snapshot (`replace`), format v2, merge-on-read properties |
| Orphans | exactly the planted file (prefix listing) |
| Cleanup | `DROP TABLE … PURGE` removed every tracked object; the untracked planted orphan remained until removed explicitly, so orphan removal must run before drop |

Legacy catalog `iceberg` and SeaweedFS tables were not touched. No production workload uses the new warehouse.

## 4. Findings B′ production must adopt

| # | Finding | Evidence | Required change |
|---|---|---|---|
| F1 | The deployment's `JAVA_TOOL_OPTIONS` pins the JVM truststore to the internal CA only; GCSFileIO TLS fails (`CertPathValidatorException`) | first identity attempt and `x1-diag` | A JVM truststore containing public roots plus the internal CA. The X1/X3 Jobs used the JDK's standard `cacerts` for driver and executors (`spark.{driver,executor}.extraJavaOptions`); PostgreSQL TLS is unaffected because the JDBC URL pins `sslrootcert` |
| F2 | `storage.spark.session` does not set `spark.jars.ivy`; Spark 4.1 then resolves in `~/.ivy2.5.2` and hangs without Maven egress | first identity attempt (stuck in resolution) | Pass `spark.jars.ivy=/opt/ivy` as the production drivers do. The X1/X3 Jobs set it through `PYSPARK_SUBMIT_ARGS` |
| F3 | Orphan listing through Hadoop FileSystem fails for `gs://` (no Hadoop GCS connector); Iceberg prefix listing through `GCSFileIO` works | `x1-diag-orphans.log` | Use `deleteOrphanFiles(...).usePrefixListing(true)` (or the procedure's `prefix_listing => true`). The image's harness used the default listing, so check 8 was run through a diagnostic Job with the same image and config |
| F4 | Old `metadata.json` files accumulate (120/200 commits left 20/100 untracked) | `diag-final.txt` | Set `write.metadata.delete-after-commit.enabled=true` and a bounded `write.metadata.previous-versions-max` on B′ tables |
| F5 | `iceberg-gcp-bundle` carries top-level `grpc/` and `google/` resource directories; PySpark puts `--packages` jars on the Python path, so the Python GCS client fails (`module 'grpc' has no attribute 'AuthMetadataPlugin'`) in any application that loads the bundle as a package | X3 build attempt 2 on GKE (recorded with the X3 work); reproduced locally on driver and executor (§4.1) | **Fixed (second image, 2026-12-12):** `storage.spark.session` loads the bundle from `M04_GCP_BUNDLE_JAR` through `spark.jars`, checked against the pinned `GCP_BUNDLE_SHA256`; see §4.1 |

### 4.1 F5 diagnosis and fix

- **Root cause.** The image has no `grpcio`. `google.cloud._helpers` does `try: import grpc; import google.auth.transport.grpc
  except ImportError`. With the bundle in `spark.submit.pyFiles` (spark-submit adds every `--packages` JAR there for Python
  applications), the bundle's proto-only `grpc/` directory imports as an empty namespace package, so the `import` succeeds and
  `google/auth/transport/grpc.py:56` (`class AuthMetadataPlugin(grpc.AuthMetadataPlugin)`) raises `AttributeError`, which the
  `except ImportError` does not catch.
- **Dependency checks.** The bundle POM declares no dependencies. The bundle has 0 unshaded `org/apache/iceberg` classes (its
  Iceberg-namespaced content is `org/apache/iceberg/gcp/shaded/*`); `GCSFileIO` and all Iceberg core classes come from
  `iceberg-spark-runtime-4.1_2.13-1.12.0` only. Overlaps with Spark's own jars (arrow, commons-lang3, commons-codec, threeten-extra,
  flatbuffers, org.json, `module-info`) and with the aws-bundle (caffeine, checker-qual) are resolved parent-first by Spark's
  classpath under either loading route, so the fix does not change JVM class resolution (`.local-data/x3-fix-20261212/class-overlap.txt`).
- **Local driver/executor test** (`local-cluster[2,1,1024]`: separate executor JVMs and Python workers). Fixed route: bundle off
  `sys.path`, `import grpc` → `ModuleNotFoundError`, Google client imports on the driver and both executors; bundle classes load in
  the driver and in both executor JVMs. Negative control (old route): the F5 error on the driver and both executors.
- **Second image** `application@sha256:96915249adbb71d5024f89738b0bda0876087c9919a7de2dc455e38cb60fdee8` (tag `bprime-x3-f5fix-20261212`),
  built with `--network=none` from the deployed base `bb7b8c25`. The same probe passes on the image offline. Provenance:
  `.local-data/x3-fix-20261212/image-provenance.json` (base commit `2c4a751`, diff SHA-256 `4b35e844…`, untracked-file hashes,
  bundle SHA-256 `8ca80292…`, processing artifact `8fde1345…`).

Not tested: GCS outage/retry behaviour under fault injection, multi-hour commit-rate drift, and a production
streaming query (the rate-source query is a stand-in for the B′ slot stream).

## 5. Code and fingerprint

**What the code adds.** The change set adds:
- `gs://` warehouse support: `storage.spark.gcs_options` (`GCSFileIO`, Application Default Credentials, no key material) and
  `storage.spark.gcp_bundle` (the pinned bundle loaded through `spark.jars`, F5);
- the `GCP_PACKAGE` and `GCP_BUNDLE_SHA256` pins in `storage.config`;
- the harness `deployment/qualify_lake.py`, run in a Job as `python -m deployment.node lake -- ARGS`.

For an `s3://` warehouse the session sets the same configuration as before (S3FileIO with the owner keys).

**Fingerprint.** `storage/spark.py` and `storage/config.py` are hashed by `artifact()`. With this code, `Silver.ingest`
and `Silver.apply` refuse Silver batches frozen with earlier code, as described in
[M1 qualification §7](m1_qualification.md#7-code-fingerprint-and-the-r1-rerun-from-the-commit-content). Process such a
batch with its pinned code, or freeze a new batch.

## 6. Raw evidence

`.local-data/x1-20261212/` (git-ignored): every Job JSON, full logs, result JSON per phase, the diagnostic scripts
and logs, the bucket description and IAM binding, kill timestamps. `.local-data/bprime-warehouse-20261212/`:
bucket description and IAM binding. Image provenance: `.local-data/bprime-image-20261212/`.
