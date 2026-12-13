# Stage C operational hardening — work log (C4, C3, C1)

Durable progress log for the owner-requested hardening (2026-12-09). **Resume from here:**
read this file, `git status`, `git log`, and the evidence directory before doing anything.

- **Scope and boundaries:** local implementation, emulators and qualification only.
  Attempt 8 stays intact: no live ClickHouse or config change, no restart, no image push
  or update, no GCP resources, no IAM, no migration, no destructive Iceberg maintenance.
  Stop after local work and the deployment plan; wait for owner review.
- **Evidence directory** (git-ignored, checksummed): `.local-data/hardening-20261209/`
  with `c4/`, `c3/` and `c1/`.
- **Commit rule:** one logical commit per workstream step; no cross-workstream mixing.

## Plan

1. Baseline: repository `8b8e031`; local disk 13 GB free; about 2.7 GiB RAM available;
   attempt 8 healthy.
2. **C4:** reproduce the `system.metric_log` merge-memory problem locally on the pinned
   ClickHouse 25.8.4.13 image; root cause; version-supported fix; regression test;
   deployment configuration and ADR proposal.
3. **C3:** profile the epoch-1 and epoch-2 evidence (per-batch Silver and Gold
   timings); explain 20 → 53 minutes; targeted optimization; before/after equivalence.
4. **C1:** index caching and bounded retention; landing pruning after verified
   registration; GCS Bronze abstraction on the native client, tested against an
   emulator; Workload Identity design.
5. Tests, kits, images (local only), deployment plan, final report.

## Progress

| Time (UTC) | Step | State | Commits / evidence |
|---|---|---|---|
| 2026-12-09 | Baseline and log created | done | — |
| 2026-12-09 16:45 | **C4 diagnosed, fixed, regression-tested** | done (local) | `5fd38f5`; evidence `c4/` |
| 2026-12-09 | C3 profiled; bounded micro-batch sizing for frozen epochs | done (local) | `84b04d3`; evidence `c3/` |
| 2026-12-09 | C1: index cache, landing prune, supervisor wiring, GCS backend | done (local) | `4af049a`, `9af0f05`, `1534463`, `abcf37a`; evidence `c1/` |
| 2026-12-09 17:27 | New A1 base image (GCS closure) built and self-checked | done (local) | `0633169`; `c1/a1/` |
| 2026-12-09 17:47 | Kits at `3be1e78`: storage, Spark and initializer all **PASS** | done (local) | `3be1e78`; see "Image qualification" |
| 2026-12-10 | ADR-005 proposed; deployment plan written; **stopped for owner review** | done | this file |

## C4 — ClickHouse `system.metric_log` (state: implemented locally, NOT applied live)

**Root cause** (reproduced offline on pinned `clickhouse-server:25.8.4.13`, 3 GiB container
limit; `c4/repro/`):
- **Trigger:** `system.metric_log` has 1,412 columns. Once its parts hold about 20k rows,
  a merge result exceeds `min_bytes_for_wide_part` (10 MB) but stays below
  `vertical_merge_algorithm_min_rows_to_activate` (131,072). The merge is therefore
  **horizontal into a Wide part**, which opens writers for all 1,412 columns at once.
- **Why the tracker diverges from real memory:** the tracker counts every allocated
  per-column buffer, though few pages are touched (tracked 2,328 MB against resident
  1,339 MB at failure). `memory_worker_correct_memory_tracker=0`, so it never re-syncs.
- **Failure:** `Code 241 … would use 2.70 GiB (attempt to allocate chunk of 4.16 MiB)`,
  identical to production. While the tracker is saturated, unrelated allocations
  (serving inserts) fail too.

| Variant | Merge | Tracker / resident peak | Code 241 |
|---|---|---|---|
| Defaults | fails | 2,328 / 1,339 MB | 27 |
| F1: keep Compact parts | ok | 889 / 1,605 MB | 0 |
| **F2: vertical merges (chosen)** | ok, 1 Wide part | **408 / 994 MB** | 0 |
| F2 at ~120k rows | ok | 1,254 / 2,138 MB | 0 |
| F4: tracker correction only | ok, but marginal | 2,251 / 1,605 MB | 0 |

**Fix:** `deployment/kubernetes.py` renders
`<metric_log><settings>vertical_merge_algorithm_min_rows_to_activate = 1,
vertical_merge_algorithm_min_columns_to_activate = 1</settings></metric_log>`. metric_log
stays enabled and Wide. F4 is documented but not adopted, because it changes global
accounting and only narrowly avoids the cap.

**Tests:** `tests/test_clickhouse_metric_log.py`.
- Two unit tests: metric_log enabled with vertical settings; HTTPS-only unchanged.
- Two opt-in native tests (`RUN_CLICKHOUSE_NATIVE=1`): the defaults reproduce `Code 241`
  (sensitivity check), and the rendered settings merge every row. Run time 152 s.
- Full suite: 387 OK (39 skipped).

**Rollout behavior** (verified locally):
- At the first log flush after a restart, ClickHouse recreates `system.metric_log` with
  the new settings and **keeps the old data as `system.metric_log_0`**.
- `metric_log_0` keeps the **old** settings and fails the same merge (`Code 241`
  reproduced). After `ALTER TABLE system.metric_log_0 MODIFY SETTING …`, it merges all
  20,041 rows into one Wide part.

**Live rollout plan (prepared; needs owner approval, not executed):**
1. **Read-only diff of rendered vs live:** the only real change is ConfigMap
   `gdelt-clickhouse`. The StatefulSet "differences" are empty lists the API server drops
   (`live-vs-rendered-paths.txt`). The config fingerprint is unchanged, so the existing
   guarded `apply --execute` carries it; no image change.
2. `collect`, then `deployment apply --execute`.
3. Replace `clickhouse-0` using the documented cordon procedure, so it returns to the
   services node; the volume is retained. Serving is unavailable for about 20–30 s.
4. After the first flush:
   `ALTER TABLE system.metric_log_0 MODIFY SETTING vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1`
   (repeat for any other `metric_log_N`).
5. Verify:
   - `SHOW CREATE TABLE system.metric_log` shows the settings;
   - `OPTIMIZE TABLE system.metric_log_0 FINAL` succeeds;
   - no new `Code 241`;
   - B4/C4 reader checks (`verify -- retry` on the latest domain epoch) still pass.

**ADR:** none required. It's a system-table configuration change within the accepted
architecture, rolled out through the existing apply path. It does need live-change
approval.

**LIVE RISK (attempt 8):** `metric_log` held 6,600 rows at 16:42 UTC (about 60
rows/min since the 14:52 truncation). At about 20k rows the failure recurs: **expected
around 20:25 UTC on 2026-12-09.** Until the fix is applied (or the diagnostic truncation
repeated, owner-approved), ClickHouse writes and possibly Grafana queries will fail
intermittently.

## C3 — processing efficiency (in progress)

**Profile** (existing epoch evidence: control-DB operations and Spark progress;
`c3/profile.json`, `c3/profile-analysis.txt`):

| | Epoch 1 (12 sources) | Epoch 2 (24 sources) |
|---|---|---|
| Driver run | 1,170 s | 3,208 s (first batch 729 s includes the crash and recovery) |
| Micro-batches | 11 (≈2,000 Kafka records each) | 22 |
| Silver MERGE per batch | 30 → 50 s | 29 → 82 s |
| Gold generation per batch | 38 → 88 s (261 cells) | 45 → 149 s (522 cells) |
| Outside batches | 24 s | 29 s |

**Root cause:** every micro-batch copy-on-write merges the cumulative Silver tables and
recomputes a full Gold generation. Per-batch cost grows with cumulative size, and the
batch count grows with records, so total time grows roughly quadratically. The batch
count comes from the contract's `max_offsets = min(2000, accepted//2)`, a Phase 4 harness
value (`343b8a6`) with no recorded resource rationale.

**Change, uncommitted pending measurement:** the C2 planner uses
`frozen_max_offsets = min(accepted, 50000)`, with an optional
`prepare -- epoch --max-offsets N` override. No M06 or algorithm change.

**Incident (my error, 2026-12-09 17:0x):** I edited `ingestion/` files for C1 while the
first local before/after runs were executing. `ingestion/` is part of the processing
artifact. Run B refused to start ("changed artifact"), and run A stopped at micro-batch 3
("Input artifact/policy differs"). The guards worked; no mixed output was accepted. Both
runs are invalid, and their partial local namespaces stay as local debris. **Rule from
now on: never modify `ingestion/`, `storage/` or `processing/` while a measured run
executes.**
- The C1 work in progress is in `git stash@{0}` ("C1 WIP: index cache"). Restore it with
  `git stash pop` after the C3 runs.

## C1 — design notes (written while C3 runs execute; implementation follows)

**GDELT master lists (probed 2026-12-09, `c1/gdelt-head.txt`):**
- Served from Google Cloud Storage: `ETag` = MD5, `x-goog-generation`,
  `x-goog-hash: md5=…, crc32c=…`, `accept-ranges: bytes`, 130,260,766 bytes.
- A conditional GET returns **304** with 0 bytes; a tail range returns **206** with exactly
  the requested bytes.
- **Design (stashed as WIP):** `ingestion/downloader/index_cache.py`. Append-range fetch
  with `If-None-Match`, verified against the whole-object MD5 and stored length, with a
  full-download fallback; per-run provenance JSON instead of full copies; one gzip
  snapshot per list per UTC day, `keep_days` = 3.

**Landing pruning:** `archive_source` re-hashes the local archive for any registered
source, so pruning needs an explicit receipt. Write `pruned.json` (object URI, SHA-256,
size, file-version ID, verification time) only after `Bronze.promote` returns REGISTERED
and the remote bytes re-verify. `archive_source` then accepts "registered + pruned
receipt with a matching checksum" without a local file.

**GCS Bronze (hybrid):**
- **Backend:** `storage/objects.py` gains a backend chosen per URI scheme. `s3://` stays
  boto3 on SeaweedFS (curated/Iceberg); `gs://` uses the native `google-cloud-storage`
  client with Application Default Credentials, i.e. Workload Identity. No keys in images
  or configuration.
- **Create-only and checksums:** create-only via `if_generation_match=0`; checksums via
  the server MD5/CRC32C plus a local SHA-256 on read-back (stored as object metadata as
  today).
- **Location:** the Bronze scheme comes from configuration (`M04_BRONZE_URI`, default
  `s3://gdelt-bronze`). Existing manifests keep their `s3://` URIs; there is no migration
  or rewrite. A new deployment registers new versions to `gs://`.
- **Local verification:** the `fake-gcs-server` emulator via `STORAGE_EMULATOR_HOST`.
- **New dependency:** `google-cloud-storage`, pinned in the image's wheelhouse. A1 needs
  requalifying.

### C3 result (committed `84b04d3`; local qualification only)

Local before/after on the same frozen slot (`20261106001500`, 6 sources, 8,559 records):
two independent epochs (A3, B3) on the local compose stack, pinned JDK, `local[1]`
(`c3/local/`).

| Measure | A3: `min(2000, accepted//2)` | B3: `min(accepted, 50000)` |
|---|---|---|
| Micro-batches / Gold generations | 5 / 5 | 1 / 1 |
| Wall time | 221 s | **82 s** |
| Peak memory (driver JVM + Python, sampled) | 2,526 MB | 2,456 MB |
| Silver objects / bytes | 107 / 83.0 MB | 23 / 38.7 MB |
| Gold objects / bytes | 63 / 4.0 MB | 15 / 1.1 MB |

**Equivalence** (`c3/local/compare-summary.txt`): all 5 Silver tables and the final Gold
generation (windows 44,730, baselines 27,783, bursts 27,783) are identical in row counts
and order-independent content hashes. Excluded: `ingested_at` (Silver) and
`generation_id` (Gold) only.

**Local incidents, all resolved:**
- The first two attempts were invalidated by my artifact edit, see above.
- Their interrupted run left the **local** canonical owner RUNNING. It was released with
  the existing `release-owner` API and the exact token, after verifying the stopped proof
  and that PID 382067 was absent (`owner-release-local.json`). Local only.
- The pinned JDK (`17.0.21.0.3`) had to be used; the system JDK is refused by the
  runtime guard.

**Not yet shown:**
- The 24-source epoch-2 scale in one batch; the local memory budget doesn't allow it.
  The projected speedup is larger there, because the cost being removed grows with batch
  count × cumulative size, but that's an estimate.
- Live qualification on GKE: the next deployment's C2 epoch reference check (final Gold
  equals single-pass batch Gold) is the acceptance gate.

**Unchanged, a proposal only:** each micro-batch still recomputes a full Gold generation,
and the Silver MERGE is copy-on-write. Both matter for *continuous* streaming domains.
Changing them would alter M06 or storage semantics and needs a separate proposal.

### C1 implementation progress (2026-12-09/10)

| Commit | Change | Tests |
|---|---|---|
| `4af049a` | `IndexCache`: verified append-range fetch of GDELT master lists; per-run provenance; bounded daily snapshots | `tests/test_index_cache.py` (7), against a local GCS-like origin |
| `9af0f05` | `archive_source` accepts pruned landings only with a matching REGISTERED receipt | `tests/test_landing_prune.py` (5) |
| `1534463` | Supervisor enables the cache and prunes after verified registration | included above |
| `abcf37a` | GCS Bronze backend (`google-cloud-storage` 3.18.0, ADC/Workload Identity only, create-only `if_generation_match=0`), `M04_BRONZE_SCHEME` | `tests/test_objects_gcs.py` (7, including 2 opt-in emulator tests; fake-gcs-server 1.52.2 pinned by digest) |

Full suite at `abcf37a`: 409 OK (41 skipped, opt-in).

**Live GDELT check of the cache** (public HTTPS, from this machine;
`c1/gdelt-live/measure.out`): the initial full fetch, then the immediate repeat and the
periodic polls all returned **304 with 0 bytes downloaded**. A 206 append is still
pending the next GDELT list update.

**Image consequence (important for resuming):** stage images are source-only overlays on
the qualified A1 base, and `deployment/stage_image.py reseal` **refuses any change** to
`requirements.txt` or `storage/requirements.txt`. The GCS closure (19 new wheels) therefore
needs a **new A1 base image** (`deployment/package.py prepare`, docker build) and A1
requalification. Until it exists, none of the three kits can qualify HEAD.
- Qualified A1 inputs available locally: base `ubuntu:26.04@sha256:59ece4bf…`, APT
  snapshot `20261203T000000Z`, Python 3.14.4 source, JDK debs
  (`.local-data/audits/native-unblock-20261129`), Ivy (`.local-data/phase3/ivy`), the
  wheelhouse (`a1-qualification-20261204/context-v4/inputs/wheels`) and the CA deb.
- **Next step:** build a new wheelhouse (qualified wheels plus the 19 GCS wheels, all
  hash-verified), run `package prepare --dry-run`, then build, then run the kits.

### Live GDELT cache measurement (final)

From this machine, over public HTTPS, 14 polls per list across roughly 3.5 hours
(`c1/gdelt-live/measure.out`):

| Response | Count |
|---|---|
| 200, full (initial fetch) | 2 |
| 304, not modified | 24 |
| 206, appended | **2** |

- The appends added 321 bytes (`masterfilelist.txt`) and 357 bytes (translation); each
  was verified against GCS's whole-object MD5 and length, and the generation advanced.
- **Bytes downloaded after the initial fetch: 678**, against 3.55 GB with the old
  full-download behavior.
- The retained cache was 326 MB: the two current lists plus a daily gzip snapshot. The
  measurement cache was removed afterwards; its file listing is kept.

## Image qualification (A1 rebuild for C1)

- **Why a new base:** `stage_image reseal` refuses changed runtime pins.
- **New A1 base:** `sha256:b7674f7d…`, local only, tags `gdelt-driver` and
  `gdelt-worker` `:a1-c1gcs-20261209`.
  - Built from the qualified A1 inputs, re-verified byte-for-byte, plus 19 new wheels
    whose SHA-256 match PyPI's published digests (`c1/a1/pypi-provenance.txt`).
  - The in-build `pip --require-hashes`, `pip check` and offline Spark probe passed, as did
    the service-free self-check.
  - The A1 record is `deployment/images/a1-qualified-inputs.json`; the previous record is
    kept as `a1-qualified-inputs-20261204.json`.
- **Toolkit fix `3be1e78`:** the storage kit's lineage check hard-coded the old A1 image
  ID (first storage run: `ValueError`, "locator changed"). It now reads the A1 record.
- **Kits at `3be1e78`, source overlay `sha256:62fc21d2…`, artifact `ed2d3faa…`:**

| Kit | Result | Evidence |
|---|---|---|
| Storage | **PASS** (setup, bootstrap, register, write, verify) | `.local-data/deployment/stage-a-storage-20261209T173424Z` |
| Spark | **PASS** (6/6; 2 workers; Kafka read 30/30) | `.local-data/deployment/stage-a-spark-20261209T174243Z` |
| Initializer | **PASS** (7/7; rendered `cloud.xml` includes the C4 `metric_log` settings) | `.local-data/deployment/stage-a-initializer-20261209T174243Z` |

- **Environment incident (not a product failure):** the first Spark and initializer
  attempt at `3be1e78` (`…T173643Z`) failed on a **full disk** (464 MB free). The logs show
  `No space left on device` and SeaweedFS `no volume server capacity`.
  - Freed 1.4 GB, removing only this session's own duplicates: copied build-context
    inputs and duplicate qualified wheels, listings kept. Also removed the two failed runs'
    kit volumes, after their logs were preserved.
  - Reran both kits at the same revision and image: PASS.
  - The **host disk is the binding constraint** for further local qualification (about
    2.2 GB free afterwards).
- The earlier run at `0633169` (Spark and initializer PASS) is superseded by the
  `3be1e78` runs.

## Deployment plan (prepared; nothing executed; each step needs owner approval)

**Order and coupling**

| # | Change | Vehicle | Touches attempt 8? | Approval needed |
|---|---|---|---|---|
| 1 | **C4** `metric_log` vertical-merge settings | Guarded `apply --execute` (ConfigMap only), ClickHouse pod replacement, `ALTER … metric_log_0` (see the C4 section) | Yes: live config change and pod restart, about 20–30 s serving gap | Live ClickHouse change and restart |
| 2 | **C3** bounded `max_offsets` for frozen epochs | The processing artifact changes, so **only a new frozen deployment** works. U0 refuses: `deployment/update.py` `check_scope` raises "Processing artifact change requires a new frozen deployment". | Not in place: a new deployment (attempt 9) or a deliberate retire-and-redeploy | Image push; new deployment |
| 3 | **C1** index cache and landing prune | Same new deployment as #2 (processing artifact plus new A1 base) | As #2 | Same as #2 |
| 4 | **C1** Bronze on GCS | **New frozen deployment only**, per ADR-005 | No in-place change | ADR-005, bucket, Workload Identity and IAM, network policy, push, deploy |

**Caveats to resolve before executing:**
- **C4 is independent:** it ships alone through `apply`. **Re-run the read-only diff at the
  revision used:** the earlier diff was taken at `5fd38f5`, and the deployment code has
  since changed (supervisor, planner).
- **#2/#3 cannot use U0.** They change the processing artifact (`ed2d3faa…` against
  attempt 8's), which ADR-003 amendment 1 deliberately excludes from in-place updates.
  They can ship together with #4 in one new frozen deployment, or without #4 (with
  `M04_BRONZE_SCHEME=s3`) if ADR-005 is not accepted.
- **Image push:** to Artifact Registry, the same digest-pinned path as attempt 8
  (`docs/operations/deployment_packaging.md`). Image size is about 4.3 GB.
- **Not prepared:** migration of existing Bronze, which is excluded by the owner.

**Resume point:** local work is complete through step 7 of the work order. Next is the
owner's review of the final report; no live step is pending without approval.

## C4 live rollout on attempt 8 (owner-approved, 2026-12-09)

Evidence: `.local-data/c4-rollout-20261209/` (checksummed).

**Pre-checks** (at `d696c7b`):
- The field-level rendered-vs-live diff shows the only real change is ConfigMap
  `gdelt-clickhouse` (`cloud.xml`). The other differences are empty lists the API server
  drops (`02-live-vs-rendered-paths.txt`).
- The `cloud.xml` delta is exactly the inserted `<metric_log><settings>…</settings></metric_log>`;
  other keys are equal.
- A server-side dry run of the whole foundation shows no workload `generation` would
  change, so no pod rolls (`03-cloudxml-and-dryrun.txt`).

**Preserved before the change:**
- `metric_log`: DDL, parts (18,752 rows in 6 Compact parts), memory metrics, server
  settings and 6 h of logs.
- Project tables `gdelt_serving.*`: rows plus two order-independent hashes each
  (`24-project-checksums-before.jsonl`).
- `collect` output (`30-collect-before/`).

**Rollout** (times UTC):

| Step | Result |
|---|---|
| `apply --execute` | 62 resources applied; workload generations unchanged; no pod restarted |
| Cordon `q4f2`, delete `clickhouse-0` (20:11:02), Ready (20:11:29), uncordon | **27 s** gap; same node `d6bx`; same PV |
| `SYSTEM FLUSH LOGS` | New `metric_log` (new UUID) carries the vertical settings; the old table is kept as `metric_log_0` (UUID `5b00c103…`, 19,093 rows) with the old settings; project row counts unchanged |
| `ALTER TABLE system.metric_log_0 MODIFY SETTING …` (20:11:56) | OK |
| `OPTIMIZE TABLE system.metric_log_0 FINAL`, the merge that had failed every minute | **OK in 51 s:** 19,093 rows into 1 Wide part; tracker peak **327 MB** (previously failing at 2.70 GiB); resident 1.10 GB |
| `verify --epoch ddfaef79411f -- retry` | **PASS:** M06/M07/M08 (Grafana panels through the Viewer-only verifier); publication `f0cf9769…` unchanged; 153 evidence files; manifest `a610cacc…` |
| Project checksums after | **Identical** (5 tables) |

- **Errors around the cutover:** the new container logged 51 `Code 241` events (2 log
  lines each) between 20:11:16 and 20:11:59. All were the old table retrying its merge
  before the `ALTER` landed. **None since.**
- **Monitoring:** samples every 5 min for 4 h (`70-monitor.jsonl`).

**Monitoring result (20:16 → 00:22 UTC, 48 samples, 4 h 06 min after the restart; final check
`71-final-check.txt` at 00:22:56):**

| Measurement | Result |
|---|---|
| `Code 241` per 6-min window | 102 in the first sample (all before the `ALTER`); **0 in all 47 later samples** |
| `MEMORY_LIMIT_EXCEEDED` in `system.errors` at 00:22 | **51**, the same as at 20:12 (no new events). The `text_log` shows the last one at 20:11:59, 3 s after the `ALTER`: retries already in flight |
| Container restarts / uptime | 0 / 15,114 s (pod Ready since 20:11:29) |
| Tracker 5-min peak after the `ALTER` | max **421 MB** (20:58); typical 330–390 MB |
| Tracker idle / resident / cgroup | 282–325 MB / 1.09–1.21 GB / 1.17–1.59 GB (limit 3 GiB) |
| Largest single merge in `system.merges` at a sample | 38.7 MB |
| New `metric_log` growth | 309 → 15,069 rows (about 61 rows/min); first **Wide** part at about 23:03, 2 h 52 min after the restart; at 00:22: 1 Wide part (11,579 rows) + 2 Compact parts |
| `metric_log_0` | 1 Wide part, 19,093 rows, unchanged (retained; not truncated) |

- The failure previously reappeared 2 h 47 min after the truncation (14:52 → 17:39), when
  `metric_log` merges began producing Wide parts. This time the same transition happened
  (about 23:03), and repeated Wide merges then completed with peaks at or below 380 MB.
  The monitor ran 1 h 19 min past that transition.
- **Limitation:** 4 hours of observation. The table has not yet reached the 19k-row size of
  the old table's failing merge. The `OPTIMIZE FINAL` on `metric_log_0` (19,093 rows,
  327 MB peak) covers that size directly. The longer horizon (TTL and the
  next restart) is not observed. The current `metric_log` was created from the new config,
  so the next restart is expected to find a matching definition and not rename it. Only
  tables created before this rollout needed the `ALTER` (expected behaviour, not yet
  observed).


## C5 isolated live refusal checks (2026-12-09)

**Harness:** `deployment/live_checks/c5_isolated_recovery.py` (`78a3f30`). It runs the
**deployed** `recover()` (image `a40f8995…`, revision `57e36e9`; `recover()` is identical
at HEAD) in a one-off Job built from the driver template: same identity, NetworkPolicy
and credentials.

**Isolation:**
- Work roots are scratch copies of epoch `ddfaef79411f`'s contract and checkpoint offsets,
  held in an emptyDir.
- The epoch volume is mounted **read-only**.
- Control is read through a wrapper that **forbids `release_owner`**.
- Each case compares the real owner, claim head and dirty-row count before and after.

**Real inputs:** the live Kubernetes proof (3 terminated driver-labelled pods on Ready
nodes), the live Spark proof (no application, 2 workers), real control reads and real
Kafka offsets.

| Case | Injected state | Observed | Result |
|---|---|---|---|
| Baseline (all real) | none | resolves (marker in scratch only); owner not released (not RUNNING) | PASS |
| Stale identity | marker `config_sha256` = 0…0 | "Stale identity: … different config, artifact or contract" | PASS |
| Remote PID only | proof without driver pods, plus `remote_pid` | "Ambiguous driver loss: … pod is not in the Kubernetes proof" | PASS |
| Expired claim | overlay: claim head expired 1 min ago plus one pending dirty row | "Expired claim bound to pending work …" | PASS |
| Missing offsets | `events` partition 0 offset 4,881 → 10,004,881 (beyond the log end) | "Checkpoint offsets expired/truncated; explicit Bronze replay required" | PASS |

- In every case the real control state was unchanged, and no refusal wrote a resolution
  marker. Job exit 0.
- The temporary Job and ConfigMap were removed after the log and pod identity were saved
  (`.local-data/c5-isolated-20261209/`).
- **Limits:** the expired claim and the offset overrun are **injected** states. The live
  parts are the deployed code path, the proofs, control reads and Kafka metadata.
- **Node loss (H2) stays deferred**, as instructed.

## Attempt-9 P1–P6: Workload Identity and GCS pilot (owner-approved, 2026-12-10)
Evidence: `.local-data/a9-p1p6-20261210/` (`LOG.md`, `SHA256SUMS`). No attempt-9 deployment, retention, image push or
data acquisition (P7–P11 not approved).

| Step | Result |
|---|---|
| P1 freeze | All 9 attempt-8 Jobs Succeeded; collect (9 logs); 30 Bronze registrations exported; control (10 tables), Iceberg catalog and ClickHouse (5 tables, identical to C4) fingerprints; PVC → PV → disk map |
| P2 snapshots | Skipped: no step deletes or rewrites a data disk. Estimated cost if taken: about US$0.2/month |
| P3 scale to zero | 01:29 UTC; 0 pods; 6 Retain PVCs Bound, disks detached; quota unchanged at 180 / 250 GB |
| P4 upgrade settings | Set `--max-surge-upgrade=0 --max-unavailable-upgrade=1` explicitly. Read-back omits zero-valued `maxSurge` |
| P4 Workload Identity | Cluster workload pool set. `--workload-metadata=GKE_METADATA` (01:37–01:47) **restarted each VM in place**, one at a time, never more than 2 VMs, despite the maintenance exclusion. Node objects were reused, so the protected label `iam.gke.io/gke-metadata-server-enabled` was **not applied**: DaemonSet 0/0. A manual label was refused by GKE admission policy (no change) |
| P4 fix (owner decision) | A same-version upgrade was not run: with `maxUnavailable > 0` GKE reuses instances (search summary), so re-registration could not be shown. **Resize 2 → 0 → 2** instead (02:09–02:10): old VMs and Node objects gone; 6 data disks untouched; two fresh nodes (new UIDs and VM ids) carry the label; `gke-metadata-server` 2/2 Ready. Max 2 VMs, 8 vCPU, 180 / 250 GB |
| P5 | GSAs writer and reader (no keys, no project grants). Bucket: us-central1, UBLA, PAP enforced, no retention or versioning. Bucket roles: writer objectCreator + objectViewer, reader objectViewer. Workload Identity bindings for `gdelt-a9/{gdelt-ingestion}` and `{gdelt-driver, gdelt-worker}`. Private zone `storage.googleapis.com.` → 199.36.153.8–11 |
| P6 pilot | **4/4 PASS** with `automountServiceAccountToken: false` (table below) |
| Attempt-8 restore | Placement procedure; both Spark workers registered; `health` HEALTHY_DEPENDENCIES_ONLY, 0 unfinished operations; Kafka topic IDs unchanged; **all P1 fingerprints identical**. `verify -- retry` refused in 1 s (ValueError), inferred to be the create-only guard on the existing C4 retry evidence; not re-run |

| Pod | Checks | Key results |
|---|---|---|
| writer (`gdelt-ingestion`) | 12/12 | No mounted token. Identity = writer GSA, first answer immediate. Token without `sts.googleapis.com`. Create (`ifGenerationMatch=0`, server MD5) 200; wrong MD5 400 and object absent; read-back SHA-256 equal; second create **412**; overwrite **403**; delete **403**; list 200; bucket IAM 403 |
| reader (`gdelt-driver`) | 9/9 | Identity = reader GSA; read-back SHA-256 equal; create, delete and bucket IAM 403; list 200 |
| unbound (temporary KSA) | 5/5 | Identity = workload pool only; bucket read 403 |
| isolated (verify component, bound KSA) | 1/1 | Metadata server unreachable (blocked by policy) |

- **Metadata egress actually required on this cluster (Dataplane V2, 1.35):** only `169.254.169.254/32:80`. The pilot
  ran with that alone; `169.254.169.254:8080` and `169.254.169.252:987/988` were blocked and not needed. The rendered
  policy (`deployment/kubernetes.py`, `GKE_METADATA`) still allows all four. Narrowing it is a toolkit code change
  (it changes the processing artifact) for review before P8.
- **DNS:** `storage.googleapis.com` resolved to 199.36.153.8–11 inside pods; GCS traffic used only 199.36.153.8/30:443.

## P7, O8, O9, smoke test and re-qualification (2026-12-10)
Evidence: `.local-data/a9-p7-20261210/` (P7), `.local-data/hardening-20261209/kits-o8b.out` and
`smoke-emulator-image.out`. P8 (image push) and later steps are not started.

- **P7 (owner-approved).**
  - The bucket held exactly one live object, the P6 pilot object (65,555 B); it was deleted, leaving 0 live
    objects. The bucket's default 7-day soft delete keeps a soft-deleted copy.
  - Then `--retention-period=30d`. Effective `retentionPeriod` 2,592,000 s. The JSON API returns no `isLocked`
    (present only when locked), and no lock command was run.
  - UBLA and public access prevention unchanged.
- **O8 resolved (`c912198`).** `GKE_METADATA` is now `169.254.169.254/32:80` only. The rendered `gdelt-google-apis`
  policy for the attempt-9 configuration is identical to the policy proven in the P6 pilot. Attempt 8 renders
  no such policy.
- **O9 resolved: intentional guard, not a defect (`2261cd9`).**
  - The in-pod handler (`deployment/node.py` `main`) prints only the exception type, never the message
    (connection errors can carry DSNs).
  - Every `ValueError` before the guard in `verify()` (`completed_execution`, executor placement, reference,
    serving evidence, first verification) reads epoch-volume files only. Their code is identical in the image
    revision `57e36e9` and HEAD, and the image and configuration matched the C4 run, whose retry passed them on
    2026-12-09. The only epoch-volume change since then is that run's own `verification-retry/verification-result.json`.
  - That leaves `if (output/'verification-result.json').exists(): raise ValueError('Verification evidence exists;
    preserve it')`, which fires before `serving.real.run`, consistent with the 1-s exit.
  - The new regression test reproduces the sequence offline: first verify, retry, second retry. It asserts this
    exact message, that `serving.real.run` is not called, and that the first retry's evidence is byte-identical.
  - The message is inferred from code and test, not observed: no Job was created to observe it, by design.
- **Application-level GCS smoke test (`b86dd21`, prepared, not run on GKE).**
  - `deployment/live_checks/gcs_smoke.py` ships in the image and uses the production path: `node.load`, the
    runtime identity check, `node.configure`, `Settings.environment()`, then `Objects`/`GcsStore` with ADC.
  - Writer: 11 checks (create, head, verify, read, bounded download, idempotent re-create, conflicting create,
    server 412, overwrite 403, object unchanged, wrong checksum). Reader: 3 (verify, bounded download, create 403).
  - Jobs (`tests/live/a9_smoke_jobs.py`) derive from the rendered ingestion and probe Jobs, keeping only the
    config ConfigMap and emptyDirs: no credential Secret, no epoch PVC.
  - Offline tests: 4/4.
  - In the new image against the pinned fake-gcs-server, 9/11 writer checks passed. The two IAM refusals
    (overwrite and object unchanged) cannot pass on an emulator without IAM, as expected.
  - Running it on GKE needs the image in the registry, which is P8, so it has not run live.
  - It writes 128 KiB under `smoke/<run>/`, which the 30-day retention keeps.
- **`SSL_CERT_FILE` check.** In the attempt-9 image, `requests`/`google-cloud-storage` reached GCS (HTTP 200) with
  `SSL_CERT_FILE` pointing to a private-only CA bundle (certifi is used), so `configure()` does not break GCS TLS.
- **Re-qualification at `b86dd21`.** Source overlay `sha256:95a1ca1c…` on A1 base `b7674f7d…`. Processing artifact
  `ed2d3faa…` is unchanged by design: it covers only `ingestion/`, `storage/` and `processing/`.

| Kit | Result | Evidence |
|---|---|---|
| Storage | **PASS** (5/5) | `.local-data/deployment/stage-a-storage-20261210T023112Z` |
| Spark | **PASS** (6/6; Kafka read 30/30) | `.local-data/deployment/stage-a-spark-20261210T023334Z` |
| Initializer | **PASS** (7/7) | `.local-data/deployment/stage-a-initializer-20261210T023334Z` |

  - The first attempt (`…T023036Z`) stopped at the kit's memory precondition (3,659,256 of 3,670,016 KiB
    available). No Docker action ran; the re-run passed.
- **Tests:** 429 OK, 41 skipped. Opt-in emulator tests (`RUN_GCS_EMULATOR=1 tests.test_objects_gcs`) OK.
- **Scans:**
  - Tracked files and full Git history contain no project ID, project number, bucket name, kube context or Kafka
    cluster IDs.
  - No private-key, OAuth-token, API-key or access-key patterns; the only `PRIVATE KEY` match is a format check
    in `deployment/certificates.py`.
  - The private directory is mode 0700 with files 0600; `.local-data/` is ignored, with 0 tracked files.
  - Both GSAs have 0 user-managed keys.

## P8 image push and live application-level GCS smoke test (owner-approved, 2026-12-10)
Evidence: `.local-data/a9-p8-20261210/` (`LOG.md`, `SHA256SUMS`). No attempt-9 deployment and no GDELT data; attempt 8
unchanged (8 pods running).

- **Image.**
  - Pushed the qualified local image unchanged (no rebuild) as `<registry>/gdelt/application:a9-b86dd21`.
  - Local ID, registry digest and the SHA-256 of the manifest bytes fetched from the registry are all
    `sha256:95a1ca1cf85885c010dba1589562eb8eb22ba334d1542e6f343b9b194e781b27`. It is an OCI index: linux/amd64
    manifest `sha256:3f5acccf739c…` plus a buildkit attestation.
  - In-image runtime identity: revision `b86dd21d91d7…`, processing artifact
    `ed2d3faae1faa3ef9d79c488484ad4210dd21b630d7dbb2433098ad0e8d8abbf`. No other image was pushed.
- **Smoke run `smoke-20261210T024451Z`** (namespace `gdelt-a9`, the P6 policies, `automountServiceAccountToken: false`).
  - The pilot configuration points at the pushed digest and artifact.
  - Every pod ran image `95a1ca1c…`.
  - Production path in all of them: `node.load`, runtime identity, `node.configure`, `Settings.environment()`,
    `Objects`/`GcsStore`.

| Job (KSA) | Result | Checks |
|---|---|---|
| `gcs_smoke writer` (`gdelt-ingestion`) | **11/11 PASS** | create-only create; head size + `sha256` metadata; verify; read; bounded download; idempotent re-create (same generation); conflicting create refused (`ValueError`); server `ifGenerationMatch=0` **412**; unconditional overwrite **403**; object unchanged; wrong expected checksum refused |
| `gcs_smoke reader` (`gdelt-driver`) | **3/3 PASS** | verify; bounded download; create **403** |
| extra writer (`gdelt-ingestion`) | **4/4 PASS** | metadata identity = writer GSA; GCS-stored MD5 and CRC32C equal those of the SHA-256-verified bytes; delete **403**; object still present |
| extra reader (`gdelt-driver`) | **4/4 PASS** | identity = reader GSA; checksums as above; delete **403**; object still present |
| extra unbound (temporary unannotated KSA) | **4/4 PASS** | identity = workload pool only; read, verify and delete **403** |

- **Object** `smoke/smoke-20261210T024451Z/object.bin`: 131,094 B; SHA-256 `e5e5d761…b228926` (object metadata);
  MD5 `Cs1tP412ph7HVfaKpgqekQ==`; CRC32C `8F2vEA==`; generation `1796870760712521`.
  `retentionExpirationTime` 2027-01-09T02:46:00.716Z. It is the bucket's only live object.
- **Unchanged:** bucket IAM, Workload Identity bindings (no keys), NetworkPolicy and node-pool mode, all compared
  with the P5/P6 records.
- **Cleanup:** the temporary Jobs, ConfigMaps and the unbound KSA were deleted.
- **Notes:**
  - Delete denial, identity and the unbound check ran from a supplementary ConfigMap script (`9b04853`) in the same
    image, so the qualified image did not need a rebuild.
  - The wrong-checksum check in the smoke module is client-side (expected SHA-256). Server-side MD5 enforcement was
    shown live in P6 (wrong `md5Hash` → 400, object absent).

## P9: attempt 9 deployed (owner-approved, 2026-12-10)
Evidence: `.local-data/a9-p9-20261210/` (`LOG.md`, `SHA256SUMS`). No GDELT data acquired or registered (P10 not started).

- **Configuration** (private `a9.json`): deployment `gdelt-a9-01`, namespace `gdelt-a9`, topic prefix `gdelt-a9-01`,
  fresh Kafka cluster ID, image `…@sha256:95a1ca1c…`, artifact `ed2d3faa…`, `bronze_store` (GCS, private Google APIs),
  6 × 10Gi `gdelt-retain` volumes.
- **Material:** fresh Stage A material (26 Secrets; `validate` VALID, owner-only).
- **Disk budget:** verified before provisioning (180 + 6 × 10 GB). After deployment: **SSD 240 / 250 GB**, 14 disks,
  CPUS 8 / 32, 2 instances.
- **Attempt 8:** status and collect taken, then scaled to zero again. Its 6 PVCs and disks are Bound and untouched.
  Both deployments cannot run within 8 vCPU (plan §4).
- **Capacity blocker resolved by owner decision.**
  - `preflight` refused: "Insufficient unallocated node requests for clickhouse".
  - Cause: the Workload Identity `gke-metadata-server` DaemonSet (0.1 vCPU per node), plus GKE scheduling both
    `kube-dns` replicas (0.27 vCPU each) and `kube-state-metrics` onto `sjd9` after the node recreation. The greedy
    placement dead-ended although 4 feasible placements existed.
  - Fix: `sjd9` cordoned, one `kube-dns` pod deleted; the replacement became Ready on `rh0f`, and DNS stayed up on the
    other replica. Then uncordoned.
  - The empty pilot namespace (deployment label `gdelt-a9-pilot`) was deleted because `preflight` refuses to adopt
    a foreign namespace.
  - `preflight` then passed unmodified.
- **Deployment:**
  - `apply` created 63 resources.
  - Placement procedure: services and worker-0 on `rh0f`; Spark master, worker-1 and the Job slot on `sjd9`.
  - `install-secrets` installed 26 Secrets; 8/8 pods Ready, 0 restarts; both Spark workers registered.
  - `initialize` **READY**.
  - `health` **HEALTHY_DEPENDENCIES_ONLY**: SeaweedFS buckets `gdelt-curated` and `gdelt-staging` only (no Bronze
    bucket); plaintext port 8333 blocked; catalog role, ClickHouse, Grafana and PostgreSQL healthy; three
    `gdelt-a9-01` topics; 0 unfinished operations.
  - Spark `probe` **PASS** (executors observed on both workers).
- **GCS access as deployed**, read-only against the retained smoke object; no new object:
  - `gdelt-ingestion` resolves to the writer GSA and `gdelt-driver` to the reader GSA. Both read the object, the stored
    MD5 and CRC32C match its bytes, and delete is refused (403).
  - `spark-workers-0` and `-1` (`gdelt-worker`) resolve to the reader GSA; `GcsStore.verify` passes.
- **Not yet exercised** (first use in P10):
  - Iceberg: the JDBC catalog database exists and the catalog role logs in (`health`), but Iceberg creates its catalog
    tables on the first commit.
  - Bronze registration and Kafka publication through the GCS path.

## P10: bounded real-GDELT canary on attempt 9 (owner-approved, 2026-12-10)
Evidence: `.local-data/a9-p10-20261210/` (`LOG.md`, `SHA256SUMS`, 142 files). Baseline: attempt 8 B1 run 5 (epoch
`3c94976d5be9`, `.local-data/deployment/stage-b-canary-20261209-run5/`). Slot `20261207120000`, six archives.
No polling, no historical replay; attempt 8 untouched (scaled to zero, 6 PVCs Bound).

**Before execution:**
- The local copies of the six archives equal attempt 8's record (SHA-256, MD5, sizes, ZIP members, expanded sizes).
- The expectations were re-derived from those bytes with the attempt-9 code (artifact `ed2d3faa…`) and are
  **identical** to the frozen `b3-expectations-m04-v2.json` (`6e61008e…`):
  - 11,206 source rows, 14 `INVALID_UTF8` GKG rejects;
  - Silver events 2,121, mentions 4,742, GKG 4,329; 481 reused IDs over 962 rows; 0 disputed (the Python
    cross-check agrees).
- The first local re-derivation ran out of memory in the local Spark driver (1 GiB heap). It was re-run unchanged
  with 3 GiB.

| Stage | Result | Against attempt 8 |
|---|---|---|
| GCS Bronze | `ingestion historical` 12:00–12:15: 6 archived. `prepare promote`: 6 `REGISTERED` with `gs://` object and manifest URIs (DISCOVERED → … → REMOTE_VERIFIED → REGISTERED). From outside: size, MD5 and metadata SHA-256 equal the archives; manifests' SHA-256 equal `manifest_ref`; retention until 2027-01-09 | Same SHA-256 for all 6 |
| Kafka | Epoch `581c4d468a2f`, contract `b9854d45…`: COMPLETE; start offsets 0 on all 9 partitions; **EXCLUSIVE 11,192 = 11,192**; broker latest total 11,192 | End offsets identical on all 9 partitions; persisted publications and the 14 rejects (rows 85…2527) identical |
| Spark / Silver / Gold (B2) | Run `d8eb59e0…`, **480.5 s**; executors on 2 hosts; 6/6 sources; processed = B1 end offsets; Silver 2,121 / 4,742 / 4,329, 962 reused, 0 duplicates; Gold `3ca1bc07…` **56,910 / 38,799 / 38,799**; owner STOPPED; 6 + 6 operations COMPLETE; repair COMPLETE; 0 rebuild or pending markers; 6/6 micro-batches | All content fields identical; attempt 8 ran 621.3 s. Only names, IDs, times and the generation ID differ |
| Iceberg on SeaweedFS | 8 tables (format v2), 6 snapshots each, `main` only, none removed. Silver current records 2,121 / 4,329 / 4,742; observations 11,192; quarantine 0. Gold tables hold all 6 appended generations; the accepted generation is 56,910 / 38,799 / 38,799. `gdelt-curated` 209 objects, 169.8 MB | — |
| B3 reference | **PASS on all six checks**: accounting 6/6 with 0 violations; re-normalization 11,192 rows, 0 mismatches; canonical recompute 0 differences either way; occurrence invariant; identity 481 / 962 / 0 disputed; batch Gold vs stream Gold 0 mismatches (atol 1e-10, rtol 1e-9; only `generation_id` excluded). **All actuals equal the pre-execution expectations** | Report value-identical |
| Serving / B4 | Publication `90978904…` ACTIVE (sequence 1; source generation `3ca1bc07…`); ClickHouse 56,910 / 38,799 / 38,799. Viewer account (not admin; admin API 403). `verify` PASS: 140 files, 22 panel/filter queries, median 0.092 s, max 2.29 s; datasource OK; empty-filter and unavailable-scope checks. Retry: same publication; `verify -- retry` PASS, `UNCHANGED`; one sequence head, one ACTIVE publication | Same structure; attempt 8 had 22 queries, median 0.09 s, max 2.28 s |

- **GCS reads through Workload Identity.**
  - The B2 driver builds Silver from Kafka envelopes, so it reads no Bronze.
  - Bronze was read from `gs://` by the B3 reference (`processing/batch/reference.py:106`) and its executors'
    Silver rebuild (`storage/silver.py:32`) through `Objects.download`, which checks SHA-256 and size. All
    registered URIs are `gs://`, and attempt 9 has no SeaweedFS Bronze bucket.
  - The prepare Job read them to publish (`storage/publication.py:82`).
- **Operator error and recovery.**
  - I retired the succeeded `gdelt-driver` Job before `reference`, following the runbook line "retire the driver
    Job first".
  - `reference` then refused ("M06 must complete successfully (gdelt-driver)"): the guard reads the live Job
    object, so the runbook line was wrong. It is corrected in `deployment_foundation.md`.
  - Recovery: one driver re-run on the COMPLETE epoch (03:58:52–03:59:30), as observed in attempt 8's A6. Control
    tables and Iceberg catalog digests were identical before and after; no epoch file changed or was removed; the
    re-run added only its own 4 run, attempt and evidence records.
  - The B3 result therefore names the re-run's ID (`e91e9481…`) as `m06_run`.
- **Activations rows.** ClickHouse `activations` holds 2 identical unmerged rows for the scope after the retry. It is a
  `ReplacingMergeTree (scope, sequence)`; `FINAL` returns 1, and the reader views use `FINAL`. Expected behaviour.
- **Resources** (03:37–04:14, 117 samples):
  - peak node usage: `rh0f` 2.05 vCPU / 8.8 GiB, `sjd9` 2.72 vCPU / 10.8 GiB;
  - 2 nodes, CPUS 8 / 32;
  - largest pods: serving 1.78 vCPU; driver 1.51 vCPU / 3.1 GiB; workers up to 1.44 vCPU / 4.1 GiB.
- **Storage growth:** SeaweedFS +163 MB; ClickHouse +278 MB; Kafka +70 MB; PostgreSQL +2 MB; epoch volume 278 MB;
  GCS 17.69 MB (13 objects). SSD quota 240 / 250 unchanged.
- **Latency per stage** (Job wall time): ingestion 27 s, promote under 10 s, real-slot about 40 s, driver 8 min 17 s
  (run 480.5 s), reference 3 min 0 s, serving 1 min 49 s, verify 26 s.
- **Not exercised by this canary:**
  - C3 50,000-offset batching: the B1 contract has `max_offsets: 2000`; C3 applies to planner domain epochs.
  - C1 index cache and landing prune: they apply to the supervised acquisition path. The manual `historical` path
    downloaded the full master lists (273 MB, kept on the epoch volume).
  - Continuous operation and the 30-minute claim under load.

### P10 follow-ups (2026-12-10; evidence `.local-data/a9-p11-20261210/i1-*`, `i2-*`)
- **Duplicate physical rows cannot become duplicate logical publications.**
  - `activations` is `ReplacingMergeTree ORDER BY (scope, sequence)`.
  - Every reader uses `FINAL` (`activations_for_dashboard`, `released_*`, `active_*`, publisher checks) or set
    membership (`IN (SELECT …)`, `max(sequence)`). The reader role is granted only these views.
  - Live, while the parts were unmerged: `activations` had 2 raw rows and 1 `FINAL`; windows had 107,820 raw rows
    for the publication against **56,910** in `released_`/`active_windows`; baselines and bursts showed 38,799 and
    38,799 through the views; the freshness-panel join returned 1 row.
- **Incident: unnecessary driver re-run (operator error, no data change).**
  - At 03:5x I retired the succeeded `gdelt-driver` Job before `reference`.
  - `reference`, `serving` and `verify` require the live succeeded Job object (`PREREQUISITES`,
    `deployment/__main__.py`), so `reference` refused.
  - The re-run (03:58:52–03:59:30) processed 0 rows (start offsets = end offsets on all 9 partitions). SQL and
    Iceberg catalog digests were unchanged.
  - It added exactly four epoch files:

    | Record | Content |
    |---|---|
    | `evidence/e8a99986aaf14e449fb40c54d548f0ca.json` | Driver pod identity (`gdelt-driver-fxdql` on `sjd9`, artifact, config and contract digests) |
    | `evidence/executors-e91e94810535404b85e72c14eab73088.json` | Executor placement: 2 distinct hosts, RECORDED |
    | `execution/attempts/a42d5ab39c7643148e0604a198966362.json` | C5 attempt marker, FINISHED 03:59:01–03:59:26 |
    | `execution/runs/e91e94810535404b85e72c14eab73088.json` | Run record: exit 0, Spark stopped, 24.8 s, 0 input rows |

  - Consequence: B3 and B4 name the re-run's ID as `m06_run`. The data-processing run is `d8eb59e0…`.
  - **Runbook corrected** (`deployment_foundation.md`): retain the succeeded driver Job until reference, serving and
    verify (including retry) have succeeded and their evidence is collected.

## P11: bounded multi-slot, two-epoch verification on attempt 9 (2026-12-10) — STOPPED at the epoch-2 serving retry
Evidence: `.local-data/a9-p11-20261210/` (`LOG.md`, `SHA256SUMS`, 225 files). Window: 9 slots 01:45–03:45 UTC, two cumulative
epochs in domain `cday`. P10 evidence and publications untouched; attempt 8 scaled to zero (6 PVCs Bound); 2 nodes, 8 vCPU.

**Before starting:** headroom measured (every PVC ≥ 9.7 GB free) and growth estimated per store (`p11-02`).

**Acquisition (`ingestion -- supervise`, 2 cycles 300 s apart, lookback 150 min).**
- Results: 54 sources (9 slots × 6) REGISTERED; backlog, blocked and missing 0; cursor 04:00.
- Cycle 1: 53 archived (83.1 MB). One source (`20261210034500` gkg/translingual) returned HTTP 404 three times and was
  held in the backlog.
- Cycle 2: downloaded only that source (6.7 MB). The 53 registered sources were not re-downloaded.
- Index cache: cycle 1 was cold, so both lists were fetched in full (200, 273.2 MB). Cycle 2 got **206 appends, 674 bytes
  in total**, each verified against the whole-object MD5 and length.
- Landing cleanup: 0 landing ZIPs remain, with 54 `pruned.json` receipts.
- GCS, 0 check failures: `gs://` URIs, metadata SHA-256, size and MD5 equal to the GDELT list and validation, retention
  set, one version per file.

| | Epoch 1 `1fa87f6d57bc` | Epoch 2 `8bb9ab9aa30f` |
|---|---|---|
| Admission | 24 sources, cutoff 02:45, seq 1 | 48 sources (cumulative), cutoff 03:45, seq 2; predecessor = epoch 1's contract `559f90bb…` and manifest `4b952f37…` |
| Kafka | EXCLUSIVE 29,947 (start = P10 end offsets) | EXCLUSIVE 55,817; broker total 96,956 = 11,192 + 29,947 + 55,817 |
| C3 batching | `max_offsets` 29,947: **1 micro-batch (boundary not reached)** | `max_offsets` 50,000: **2 micro-batches, 49,996 + 5,821 (boundary exercised)** |
| Driver | 236.6 s run (Job 4 min 9 s) | 507.4 s run (Job 8 min 45 s); attempt 8 took 3,208 s for 24 sources / 43k |
| Silver (events / mentions / GKG) | 5,980 / 14,232 / 9,734; 0 rejects; 1 duplicate mention occurrence | 11,694 / 25,873 / 18,249; 3 `INVALID_UTF8`; 1 duplicate occurrence |
| Gold (windows / baselines / bursts) | 93,065 / 77,109 / 77,109 | 211,116 / 251,160 / 251,160 |
| Reference | **PASS 6/6**; batch = stream Gold, 0 mismatches | **PASS 6/6**; batch = stream Gold, 0 mismatches |
| Serving / verify | `ec3c9b84…` seq 1; PASS; 22 queries, median 0.135 s, max 1.69 s; COMPLETE | `80676727…` seq 2; PASS; 22 queries, median 0.227 s, max 1.66 s; COMPLETE |

**Gold profile** (the existing `Gold.run()`; no incremental algorithm):

| Invocation | Ends | Requested window ends × widths | Silver read (observations) | Runtime |
|---|---|---|---|---|
| Epoch 1, batch 0 | 1 | 29 × 3 = 87 | 29,947 (82 MB events + mentions + GKG) | 66.8 s |
| Epoch 2, batch 0 | 2 | 58 × 3 = 174 | 49,996 (138 MB) | 99.3 s |
| Epoch 2, batch 1 | 2 | 174 | 55,817 (155 MB, full cumulative re-read) | 90.3 s |
| Reference, epoch 1 (single pass) | 1 | 87 | 29,947 | 85.7 s |
| Reference, epoch 2 (single pass) | 2 | 174 | 55,817 | 117.6 s |

- Streaming Gold cost: epoch 1 66.8 s, epoch 2 **189.6 s** against 117.6 s for one batch pass.
- Every invocation recomputes all endpoints plus their 28-day history from the full Silver head.

**Successor continuity:**
- Epoch 1's own records (heads, operations, batch, publication, 5 Iceberg tables) are identical after epoch 2.
- At the 02:45 endpoint, epoch 2 against epoch 1:
  - baselines: all 77,109 identical, plus 48,471 new;
  - windows: all 93,065 match by `row_key`, and only `quality_complete` differs (true → false);
  - bursts: only `eligibility` differs, on 51,406 rows (`INSUFFICIENT_HISTORY` → `INCOMPLETE_OR_DEGRADED`).
- Cause: existing policy `storage/gold.py:303–305`. Any parser reject in the cumulative Silver (here 3 in slots 02:45 and
  03:00, after epoch 1's cutoff) marks **every** window of the scope quality-incomplete.
- This is a semantic consequence for the incremental-Gold proposal, not a regression.

**STOPPED: the epoch-2 serving retry failed.**
- M07 re-published idempotently: same publication `80676727…`, sequence stays 2.
- Then `deployment/completion.py` `published()` raised
  `ValueError: Epoch 8bb9ab9aa30f is COMPLETE; expected one of ('AUTHORIZING',)`.
- Reproduced offline. State intact: both epochs COMPLETE, sequences 1 and 2, active publication unchanged.
- **Defect:** re-publishing a COMPLETE domain epoch always fails. `authorize()` accepts COMPLETE as a retry; `published()`
  does not. Attempt 8 only retried from ACTIVE, and `tests/test_completion.py` has no such case.
- The failed `gdelt-serving` Job is retained and blocks further epoch Jobs, so `verify -- retry` was refused by the guard.
- A fix in `deployment/` needs a new image and re-qualification: owner decision.

**Monitoring:**
- **Peak node usage:** `rh0f` 2.25 vCPU / 10.1 GiB, `sjd9` 2.71 vCPU / 9.8 GiB.
- **Peak pods:** serving 1.64 vCPU / 4.7 GiB; workers 1.91 vCPU / 4.3 GiB; driver 1.57 vCPU / 2.2 GiB.
- **ClickHouse:** `MEMORY_LIMIT_EXCEEDED` absent over 9,130 s uptime; `metric_log` 1–6 parts, 9,124 rows; at most 1 merge
  at 78 MB; MemoryTracking up to 454 MiB.
- **Monitor gap:** my ClickHouse monitor query referenced the absent `system.query_log` until 05:12, so the epoch-1
  serving window has no ClickHouse samples. The error counter covers it.
- **Backlog:** acquisition 0; Kafka consumed to the end offsets in both epochs.

| Store | Used before → after | Estimate | Min free |
|---|---|---|---|
| SeaweedFS | 164 → 791 MB (+627) | +1.9 GB | 9.2 GB |
| ClickHouse | 199 → 1,461 MB (**+1,262**, above the 0.5 GB estimate: 3 publications, retry re-inserts, merges) | +0.5 GB | 8.5 GB |
| Kafka | 71 → 560 MB (+489) | +0.85 GB | 9.4 GB |
| Epoch volume | 278 → 609 MB (index cache 341 MB) | +0.4 GB | 9.4 GB |
| PostgreSQL / Grafana | +2 MB / 0 | negligible | 9.9 GB |
| GCS | 17.7 → 107.6 MB (124 objects) | +0.16 GB | — |

**Not established:**
- Continuous operation.
- The serving retry on a COMPLETE domain epoch (defect above).
- C3 beyond two batches.
- Late-data repair on a deployed domain.

## Post-P11: completion retry fix, Option A (frozen-epoch Gold once), quality analysis (2026-12-10)
Evidence: `.local-data/optA-20261210/` (`SHA256SUMS`). No push; attempt-9 resources unchanged. The P11 failed
`gdelt-serving` Job, its evidence and all publications are preserved.

**1. Completion retry fix (`a26d6aa`, `deployment/completion.py`; processing artifact unchanged `ed2d3faa…`).**
- `published()` on the domain's latest epoch in state COMPLETE is now a **no-op** (no write, no regression) only if:
  - the newest PASS serving record reproduces the recorded `publication_id` and activation `sequence`;
  - the epoch has its verification hash.
- Refused, with the state unchanged: a different publication, a different sequence, COMPLETE without a verification
  record, a non-latest epoch (cutover refusal), and no passing serving record.
- ACTIVE and AUTHORIZING behaviour is unchanged.
- Tests: 5 new in `tests/test_completion.py`. Without the fix: 3 failures and 1 error; with it: 13/13.

**2. Option A, an epoch-level batch recomputation (`7144afe`; not incremental Gold; ADR-006 option A).**
- `Pipeline(gold_mode='per-batch' | 'epoch')`; the default is unchanged for all existing callers. The deployment
  driver passes `'epoch'`.
- In epoch mode every micro-batch applies and receipts Silver and advances the consumer as before. Its batch plan is
  completed with `gold: DEFERRED_TO_EPOCH`.
- The existing `Gold.run()` runs **once**, when `complete_versions` equals the whole frozen population (digest-verified
  Silver).
- `tick()` returns `WAITING_FOR_EPOCH_SILVER` rather than compute Gold over a partial epoch.
- A drained epoch without an accepted generation fails the run (exit 1) and records `epoch_gold`.
- A crash in the final Gold is resumed by Spark re-delivering the uncommitted batch through the existing
  completed-Silver resume path.
- Unchanged: Gold formulas, windows, baselines, accounting, owner and claim, recovery and publication.
- The processing artifact changes to **`a1ff2707…`**.
- Unit tests (`tests/test_epoch_gold.py`, 9; red without the implementation: 5 failures, 3 errors) cover:
  - the per-batch mode is unchanged;
  - Gold runs once after all Silver;
  - no scope or Gold head exists before completion;
  - the timer never computes partial Gold;
  - a crash in the final Gold resumes without re-applying Silver;
  - an incomplete population gets no Gold;
  - the driver wiring.
- **Local real-Spark qualification:** the same frozen slot `20261106001500` (8,559 records) as C3, local stack, pinned
  JDK, `local[1]`.

| Run | Micro-batches | Gold invocations (local control DB) | Gold time | Wall |
|---|---|---|---|---|
| A3 (C3, per-batch) | 5 | 5 | 87.6 s (17–19 s each) | 221 s |
| B3 (C3, one batch) | 1 | 1 | 22.3 s | 82 s |
| **C (epoch mode)** | **5** | **1** | **22.9 s** | **157 s** |

- C equals A3 and B3 on all 5 Silver tables and on the final Gold (windows 44,730, baselines 27,783, bursts 27,783;
  order-independent content hashes; only structural IDs excluded). C's Gold namespace holds 1 generation (A3: 5).
- Independent batch reference on C: **PASS 6/6**; 0 Gold mismatches; re-normalization 0.

**Live improvement, measured basis (P11, attempt 9).** Option A runs exactly P11 epoch 2's final invocation (2 ends,
full Silver 55,817).
- Epoch-2 Gold drops from 189.6 s to **90.3 s** (−52 %).
- The epoch-2 driver run is estimated to drop from 507 s to about 408 s: an estimate, not yet measured live.
- Epoch 1 is unchanged (a single batch).
- For attempt-8-style batching (22 batches, 23 generations), Gold invocations drop to 1.

**3. Quality rule:** analysis and proposal in [ADR-007](../architecture/adr/ADR-007-window-scoped-quality.md).
- The policy is unchanged.
- Window-scoped attribution would leave 145,257 of the 211,116 epoch-2 windows quality-complete, against 0 today
  (prediction).

**Images** (all three kits PASS each; not pushed):

| Image | Revision | Artifact | Storage | Spark | Initializer |
|---|---|---|---|---|---|
| 1 `sha256:8057fc0d…` | `a26d6aa` (fix only; built from a detached worktree) | `ed2d3faa…` | 5/5 | 6/6, Kafka 30/30 | 7/7 |
| 2 `sha256:3ac41b0f…` | `58d73c2` (fix + Option A + ADR-007) | `a1ff2707…` | 5/5 | 6/6, Kafka 30/30 | 7/7 |

- Contents were checked inside each image: revision, artifact, the fix, and the epoch wiring (image 2 only).
- **Environment incidents:**
  - Image 2's first kit attempt stopped at the memory precondition, because my local stack (started for run C) was
    still up. It was stopped and the re-run passed.
  - To make room, I removed only superseded artifacts of the `03de84f` qualification: unpushed image `af5a7533` and
    its kit volumes (list in `removed-kit-volumes-03de84f.txt`). Its results remain in
    `.local-data/deployment/stage-a-*-20261209T203105Z`.
- **Tests:** full suite 444 OK, 41 skipped.
- **Scans:** no project ID, project number, bucket name or key or token pattern in tracked files or history.
- **Rollout plan:** §7 of the attempt-9 plan.
  - R1: image 1 by U0 on attempt 9, then re-run the failed retry.
  - R2: image 2 needs a new frozen deployment or a U0 amendment, and is blocked by the disk quota.

## R1: live serving-retry fix on attempt 9; Option A review (2026-12-10)
Evidence: `.local-data/a9-r1-20261210/` (`LOG.md`, `SHA256SUMS`). No acquisition, Kafka, Spark, Silver or Gold work was run.

**R1 steps:**
1. **Identity check PASS.**
   - Image `8057fc0d…`: revision `a26d6aa`, artifact `ed2d3faa…`, equal to the live configuration's artifact.
   - Failed `gdelt-serving` Job present; epoch 2 COMPLETE with publication `80676727…`, sequence 2.
2. **Failed Job evidence** (`failed-serving-job/`, checksummed): Job, pod, describe, events, the log (identical to the
   P11 copy), identity (Job `6535e507…`, pod `da9f34ad…` on `sjd9`, image `95a1ca1c`, exit 1 at 05:30:20), and the
   serving and domain records. Stop proof: pod terminated, 0 active Spark applications. Then collect, then the Job was
   retired.
3. **Push:** only image 1; registry digest = SHA-256 of the manifest bytes fetched back = local ID `8057fc0d…`.
4. **U0:** live fingerprint `c4a0d4b7…` → `e2c14e77…`; exactly 4 resources; artifact unchanged; UPDATED.
5. **Rollout:** master and both workers on `8057fc0d…`, 0 restarts, workers on distinct nodes. The previous probe
   result was archived create-only (attempt-8 U0 procedure). Probe PASS on both workers. `health`
   HEALTHY_DEPENDENCIES_ONLY.
6. **Retry:** `serving --epoch 8bb9ab9aa30f -- publish` exit 0 ("Serving active: 80676727…", domain epoch COMPLETE).
   `verify --epoch 8bb9ab9aa30f -- retry` PASS; **retry comparison `UNCHANGED`**, `changed: []`.

| Acceptance criterion | Result |
|---|---|
| Retry accepted as an idempotent no-op at completion level | **PASS**: no state change, no regression; history identical |
| Publication ID unchanged (`80676727…`) | **PASS** (domain record, sequence head, `activations FINAL`) |
| Sequence remains 2 | **PASS** (sequence head 2; no new activation sequence) |
| Epoch remains COMPLETE | **PASS** |
| No new publication or generation | **PASS**: control `operations`, `publications`, `sources`, `batches`, `dirty`, `owners`, `repairs` and the Iceberg catalog digests are identical; Gold head `f012ce88…` unchanged |
| No serving data written | **PARTIAL: logically PASS, physically FAIL**. M07's publish re-inserted the identical publication rows: `activations` raw 3 → 4; windows raw +211,116; baselines and bursts likewise; status +1 row (`ReplacingMergeTree` duplicates). `FINAL` and every reader view are unchanged: 3 activations; 211,116 / 251,160 / 251,160 for epoch 2 |
| `verify -- retry` reports UNCHANGED | **PASS** |
| P11 state and evidence intact | **PASS**: epoch-1 domain record identical; P10 publication unchanged |

- **Bookkeeping writes, by design:**
  - the domain record's `updated_at` and `evidence.gate_rechecked_at` (`authorize()` re-checks the gate);
  - the epoch-2 serving run record's `started_at` and `finished_at`;
  - the M07 publication record's `finished_at` and the scope status (revision 8, `checked_at`);
  - 4 new `verification-retry/` files.
- **Remaining serving behaviour (not changed here):** a true storage-level no-op retry would need M07 to skip
  re-inserting an already-ACTIVE publication. `serving/` digests are part of publication IDs, so that is a separate
  decision.

**Option A code review (`7144afe`):**

| Check | Finding |
|---|---|
| Only the frozen-epoch driver changes Gold frequency | PASS: only `deployment/node.py` passes `gold_mode='epoch'`. The `processing` CLI, `demo.py` and `Pipeline()` default to `per-batch`; `reference.py`, `repairs.py` and `qualify_storage.py` call `Gold.run()` directly, unchanged |
| All micro-batches applied and receipted before Gold | PASS: Gold is gated on the consumer's `complete_versions`, which are digest-verified Silver completion per frozen version, equal to the batch population |
| Partial Silver cannot be published | PASS: no Gold and no scope head before completion, so the C4 gate refuses (`scope`/`generation` check); `run()` exits 1 on an INCOMPLETE drain |
| Gold failure or recovery cannot double-apply Silver or lose receipts | PASS: Gold runs inside `foreachBatch`, so a failure leaves the batch uncommitted. Re-delivery takes the existing completed-Silver resume branch, and consumer `advance` is idempotent for the same plan. Deferred plans are COMPLETE, so their re-delivery returns early |
| Retry of a failed Gold against completed Silver is safe | PASS by construction (same branch); claim and lease semantics are unchanged, so C5's "expired claim bound to pending work" refusal still applies |
| No incomplete or unaccepted generation can become active | PASS: unchanged `Gold.run()` acceptance protocol plus the C4 gate. Deferred plans carry no claim, so C5 recovery ignores them |
| Non-deployment callers keep per-batch behaviour | PASS (unit test `test_per_batch_mode_is_unchanged`; signature default) |

- **Coverage gap found and closed (`0f1a361`, tests only):** the `run()` fail-closed branch was untested. 3 tests; red
  without the branch.
- Option A tests now number 12; full suite **447 OK**, 41 skipped.
- **Local real-Spark evidence (reused, not re-run):**
  - per-batch A3: 5 Gold runs, 87.6 s, 221 s wall;
  - epoch C: 1 Gold run, 22.9 s, 157 s wall;
  - identical Silver and final Gold;
  - batch reference 6/6.
- **Not tested:** Option A live on GKE (R2 not approved); C5 recovery with a real driver crash in epoch mode (local
  fault-injection exists only for per-batch).

**Incident: an accidental `git stash pop` (my error, no loss).**
- While running a red check I used `git stash push <path>` on an unmodified file; nothing was stashed.
- The following `git stash pop` applied the owner's old stash `stash@{0}` ("phase2-before-baseline-6bcf617-20261121",
  with untracked files) and conflicted, so the stash entry was kept.
- **Recovery:**
  - restored the 27 tracked paths to HEAD;
  - removed only the untracked files byte-identical to `stash@{0}^3`;
  - restored the one tracked file this deleted (`tests/test_storage_native_merge.py`);
  - kept the owner's `.gitignore` change and untracked `CLAUDE.md`, `GOALS.md`, `lessons.md`.
- **Verified:** runtime directories = HEAD; artifact `a1ff2707…`; `stash@{0}` still present.
- **Rule:** never use `git stash` for red checks here; use a file copy.

## R2: Option A live on attempt 9 via the scoped artifact transition (owner-approved, 2026-12-10)
Evidence: `.local-data/a9-r2-20261210/` (`LOG.md`, `SHA256SUMS`, 298 files).

**Code (`cf0f64e`):**
- serving and verify artifact gates;
- planner domain-to-artifact binding;
- opt-in `update-image --artifact-transition`;
- 14 tests plus an aligned verification fixture; 463 OK.

**Image 2:** `sha256:4bef518bfdd86f5e0bace8c653bced533d4576a461515a02b51f66ac8696c51f` (revision `cf0f64e`, processing artifact
`a1ff2707…`).
- Kits PASS: storage 5/5, Spark 6/6, initializer 7/7.
- Registry digest = SHA-256 of the manifest bytes = local ID.

**Prerequisites (owner-approved):**
- GKE authorized networks: kept `123.16.59.224/32` and added 7 `/32`s. No other cluster field changed; `kubectl` 6/6 OK.
- Local: only the superseded `b86dd21` kit volumes removed; the memory threshold unchanged.

**Pre-transition checks, all PASS:**
- All P10/P11 contracts are bound to `ed2d3faa…`, COMPLETE, staged = prepared; domain `cday` binding derived from its
  contracts.
- Kafka high watermarks = P11 epoch-2 end offsets (96,956), stable for 60 s.
- Checkpoint roots isolated by fresh epoch keys.
- All Jobs Complete; every PVC ≥ 8.96 GiB free.

**Transition:**
- The default `update-image` still refuses.
- `--artifact-transition` moved `ed2d3faa` → `a1ff2707`, changing only the 4 permitted resources.
- Spark on `4bef518b`; probe PASS; health HEALTHY.

**Negative guard checks (image 2), each FAILED in-pod with `ValueError` and wrote nothing** (SQL, catalog, epoch files and
ClickHouse identical):
- `verify` and `serving` of P11 epoch `8bb9ab9aa30f`;
- `prepare epoch --domain cday --cutoff 20261210040000`.

| Acceptance | P11 (per-batch Gold) | R2 (Option A, domain `cdayb`) | Result |
|---|---|---|---|
| Inputs | — | Same 24 / 48 source versions, 29,947 / 55,817 records, `max_offsets` 29,947 / 50,000, EXCLUSIVE ranges | Comparable |
| Gold computations per epoch | 1 / 2 | **1 / 1**, ACCEPTED; run record `gold_mode: epoch`, `epoch_gold: ACCEPTED` | PASS |
| Silver before Gold | — | Epoch 2: both Silver ops complete by 09:36:31; the single Gold op created 09:36:44; batch-0 plan `DEFERRED_TO_EPOCH` | PASS |
| Silver content | 5,980 / 14,232 / 9,734; 11,694 / 25,873 / 18,249 | Identical canonical counts and Iceberg record totals; same snapshot counts (1 / 2) | PASS (counts); content equality via both references (inferred) |
| Gold content | `ec3c9b84…`, `80676727…` | `534950ec…`, `125394d9…`: identical rows and content hashes over all analytical columns, 3 tables × 2 epochs | PASS |
| Batch references | 6/6, 6/6 | **6/6, 6/6**, 0 mismatches | PASS |
| Epoch-2 runtime (measured) | Driver run 507.4 s; Gold 189.6 s | Driver run **417.2 s (−17.8 %)**; Gold **100.9 s (−46.8 %)** | Measured |
| Epoch-1 runtime (one batch in both) | 236.6 s; Gold 66.8 s | 251.7 s; Gold 75.3 s | No change expected; run-to-run variance |
| Partial or unaccepted Gold active | — | Scope `p5_g_cdayb` sequence 1 → 2; each activation is the accepted Gold of a COMPLETE epoch | PASS |
| Old P10/P11 state | — | Pre-existing control rows identical, except the global `canonical` owner (claimed and released by R2, STOPPED); pre-existing Iceberg rows, epoch files (except the probe archive), publication hashes, activations, status and sequences identical | PASS |

- **Resources:** peak node usage 3.06 / 2.52 vCPU. Growth: Kafka +489 MB, SeaweedFS +619 MB, ClickHouse +1,126 MB, matching
  P11 (+489 / +627 / +1,262). Minimum free 8.2 GB; ClickHouse `MEMORY_LIMIT_EXCEEDED` absent. 2 nodes, 8 vCPU, SSD 240 / 250.
- **Limitations:**
  - One run per configuration; runtime differences include run-to-run variance. Epoch-2 Gold for a single invocation
    (100.9 s) was close to P11's comparable final invocation (90.3 s), so the saving is the removed intermediate
    invocation.
  - Silver content equality is inferred from identical counts plus both 6/6 references, not hashed directly.
  - Recovery from a real driver crash in epoch mode is not exercised live.
  - Old epochs are read-only under image 2; re-running them needs image 1 and the reverse transition.
