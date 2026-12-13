# X3 local qualification: exact gap cells (M3 sparse Gold, M4 occurrence/gap cells)

**Date:** 2026-12-12. **Scope:** local machine only. No cloud mutation, image build, GKE job or data acquisition.
**Status:** correctness gate **passed locally**. The performance gate (window computation §11) is **not
demonstrated**: every number below is from a synthetic workload on a laptop and is **not representative of
GDELT throughput**.

Design: [window computation §4, §7, §11](../architecture/window_computation.md), [ADR-008](../architecture/adr/ADR-008-continuous-slot-incremental-spark.md) (A9, A10).

## 1. What was implemented

| Unit | Code | Notes |
|---|---|---|
| M3 sparse output contract `m05-v3` | `storage/gold.py`: `output_contract` on `Gold.compute`/`Gold.run`, `BASELINE_SQL`/`BURST_SQL` templates, `Gold.densify` | Default `dense-v1` renders byte-identical SQL. Independent of `quality_policy`. Non-default contracts add `output_contract` to the plan, so the generation identity differs |
| Shared counted-row predicates | `storage/gold.py`: `COUNTED_EVENT`, `COUNTED_MENTION`, `COUNTED_GKG`, `DOC`, `LABEL_KINDS` | `Gold.compute` and `gold_cells` use the same text; the default path's 13 SQL statements are byte-identical to HEAD `2c4a751` (captured with a mocked Spark) |
| M4 occurrence and gap cells | `storage/gold_cells.py` | `occurrences`, `evidence`, `cells_events`, `gaps`, `cells_distinct`, `maintain` (Q* + successors), `affected_endpoints`; verification helpers `window_counts`, `window_event_counts`, `window_evidence` |
| B′ float profile | `processing/comparison.py`: `B_PRIME_ATOL=0.0`, `B_PRIME_RTOL=1e-12`; optional `atol`/`rtol` on `compare_all` | Defaults unchanged (campaign tolerance 1e-10 / 1e-9) |
| X3 harness | `processing/gold_cells_benchmark.py` | Synthetic generator, per-stage timing, Spark REST stage metrics, in-run equality checks |

Not implemented (out of scope): the endpoint assembler (M5), serving, continuous Silver, Iceberg persistence of
`occ`/`cells`, and the `cells_events` coordinate rows table (`(q, event_id, latitude, longitude)`).

**Deviation to note:** in this phase `m05-v3` makes only baselines and bursts sparse. Window rows keep the
`sources`/`evidence` arrays and the existing schema, because the drill-down replacement (`evidence` table,
§6) is served only from M5. Dropping the arrays is an M5 change.

## 2. Correctness evidence

Commands (Java 17 required by PySpark 4.1; the shell default here is Java 8):

```bash
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
python -m unittest discover -s tests                                     # default suite
RUN_M05_SPARK=1 python -m unittest discover -s tests -p 'test_*gold*.py' # opt-in Spark Gold suites
```

| Test file | What it proves |
|---|---|
| `tests/test_gold_sparse.py` | R3: historical-only, current-only and zero-count labels; excluded incomplete and quality-ineligible training days; support 6 vs 7; count 9 vs 10; excess exactly 5 (RANKED, reported as boundary) vs 4; score ties ranked by dimension; multi-end generations; densified sparse = dense oracle and sparse = positive-count dense rows under the B′ profile; scalar `burst_values` cross-check; identity independence of contract and policy |
| `tests/test_gold_cells.py` | R2: two seeds, 130 quarters, gaps {1,2,3,5,14,40,94,95,96,97,120}, duplicate records, several `source_name` per document, quarter-boundary timestamps, late insertion, removal, dispute flips both ways (gkg and events). **Every** end × width equals an independent exhaustive Python `count(DISTINCT)`/`collect_set` oracle exactly; seven sampled ends equal `Gold.compute` (counts, `sources`, `evidence`, event metrics); maintained cells equal a full rebuild; recomputing Q* without successors is detected as wrong |

Red checks (each on a temporary copy, restored byte-for-byte):
- `gap > i` changed to `gap >= i`: both oracle comparisons fail (5 failures).
- M2 rule (c) disabled: the mention-attribution test fails.

## 3. Synthetic benchmark (local)

Command (per run):

```bash
python -m processing.gold_cells_benchmark --out .local-data/x3-local-20261212/final-scale1-repeat<R>.json \
  --scale 1.0 --repeat <R> --cores 4 --driver-memory 2g
```

Raw JSON and logs: `.local-data/x3-local-20261212/` (git-ignored).

**Workload boundary.** 191 quarters (96 + 95 lookback), 400 GKG documents, 1,200 mentions and 300 events per
quarter. Up to 7 Zipf-distributed labels per document, kept per document. Re-appearance probability `R` per
document, gap distribution exponential (mean 12 quarters), capped at 120. Input: 96k GKG, 230k mentions, 57.6k
events. **Environment:** `local[4]`, driver 2g, Spark 4.1.3, Python 3.14, 12-core laptop with 6.6 GiB RAM.
Driver JVM peak RSS 2.7–2.9 GiB (VmHWM). Single runs, no repetitions: no variance is claimed.

| Stage | R = 0.35 (s) | R = 0.8 (s) | Shuffle write, R = 0.35 |
|---|---|---|---|
| 1 Occurrence extraction (→ 1.06M `occ`) | 3.56 | 3.42 | 15.6 MB |
| 2 Gap generation | 2.55 | 2.61 | 20.7 MB |
| 3 `cells_distinct` (→ 488k / 559k rows) | 1.51 | 1.39 | 8.7 MB |
| 4a Window counts, one endpoint, 3 widths (58.6k rows) | 1.80 | 1.86 | 1.6 MB |
| 4b Window counts, 96 endpoints × 3 widths (4.6M rows) | 14.48 | 14.99 | 147 MB |
| 5 Evidence extraction (750k rows) | 2.45 | 2.56 | 12.0 MB |
| 6 `cells_events` | 1.54 | 1.54 | 1.9 MB |
| 7a Oracle: legacy `Gold.compute`, one endpoint (incl. 29-day requests, baselines, bursts) | 22.05 | 21.66 | 29.3 MB |
| 8b Maintenance: Δ in 4 late quarters + successor search | 4.50 | 5.13 | 1.4 MB |
| 8c Recompute cells for S only | 1.93 | 2.90 | 15.2 MB |
| 9 In-order new quarter: gaps + cells for one quarter | 1.20 | 1.37 | 10.7 MB |

| Measurement | R = 0.35 | R = 0.8 |
|---|---|---|
| Repeat rate (occurrences with gap > 0) | 18.4 % (194k / 1.06M) | 42.1 % (444k / 1.06M) |
| Successor fan-out for 4 changed quarters (160 late rows) | 0 successor quarters | 8 successor quarters (S = 12) |
| Affected endpoints (15 / 60 / 1440, incl. baseline dependents ≤ clock) | 4 / 13 / 80 | 12 / 32 / 80 |
| In-run correctness: cells = `Gold.compute` (A03/A04 rows of the endpoint) | exact, 58,615 rows | exact, 57,993 rows |
| Maintained cells = full rebuild | yes | yes |

Observations (synthetic, local):
- A per-endpoint distinct assembly over stored cells (4a, ~1.8 s for three widths) replaces the legacy full
  recomputation (7a, ~22 s for one endpoint). That legacy figure also includes baselines and bursts over 29 days of
  requests, so it is not a like-for-like distinct-only comparison.
- The first maintenance implementation searched successors against the whole `occ` twice and was slower than a full
  rebuild (8b 14.5 s). After prefiltering to the target keys, pruning by quarter range, broadcasting Δ and searching
  only the new state, 8b dropped to 4.5–5.1 s. Correctness was re-verified.
- Assembling all 96 endpoints at once (4b) is shuffle-heavy (147 MB) and should not be the steady-state pattern.
  Endpoints are assembled per dirty endpoint.
- Not measured: Iceberg read/write cost of `occ`/cells per quarter, executor-distributed behaviour, real GDELT
  label cardinality and repeat rates.

## 4. Real-data X3 on GKE: prepared, **not executed**

### 4.1 Inventory (read-only, 2026-12-12)

Queried with `kubectl -n gdelt-a9 exec postgres-0 -- psql … -c "SELECT …"` on `control.m04` and the Iceberg JDBC
catalog. No writes.

| Fact | Value |
|---|---|
| Registered Bronze slots | 58 (348 versions = 58 × 3 datasets × 2 feeds). The contiguous range 2026-12-10 01:45–15:45 has 57 slots, plus one isolated slot 2026-12-07 12:00 |
| Silver heads | 12 stream heads (`p4_live_*`, `p5_s_*`). **The largest covers 8 slots (2 h)**: 01:45–03:30 or 14:00–15:45. No head spans the 57-slot range |
| Gold heads | `p5_g_{cday,cdayb,cdayc,livea,smoa,smob,smoc}` and `p4_refgold_*` (legacy m05-v1) |
| Mean size per source file | gkg 7.15 MB compressed / 22.6 MB expanded; events 0.07 / 0.38; mentions 0.09 / 0.43. About 14.6 MB compressed and 47 MB expanded per slot (both feeds) |
| SeaweedFS (Iceberg warehouse today) | 9.7 G volume, 3.7 G free; the operational guard keeps 2 GiB free |

### 4.2 What a full 96-quarter benchmark needs

1. **Data.** One exact 24 h endpoint needs 96 contiguous slots of Silver. Steady-state gap behaviour for the first
   window quarters needs the 95 preceding quarters too (191 slots ≈ 48 h; without them those gaps are correctly 0,
   but the repeat rate is understated). Today's 57 contiguous slots need **≥ 39 more** (≈ 0.57 GB compressed Bronze)
   for 96, or ≥ 134 more (≈ 2 GB) for 191.
2. **One Silver head over the whole range.** Existing heads are 2 h epochs. A single bounded batch (or a reference
   rebuild) over 96+ slots is required.
3. **Storage.** About 4.5 GB expanded input for 96 slots. The Silver Parquet footprint is unmeasured and may not fit
   SeaweedFS's 1.7 GB usable headroom. Run this after X1 (Iceberg on GCS) or with a scratch warehouse, never by
   compacting or deleting retained data.
4. **Code in an image.** `storage/gold_cells.py` and the benchmark are not in the deployed image `bb7b8c25`. A
   real-data mode for the harness (reading a pinned Silver head through `Silver.read_head` and writing results only
   to a scratch Gold namespace) is still to be written. It is small, but it can only be validated against a real
   catalog.
5. **Metrics.** Spark event logs (rejected by today's configuration allowlist) or the driver REST API for
   shuffle/memory per stage.

### 4.3 Commands for later authorization (in order; none run)

Each step needs explicit owner approval. `D=".venv/bin/python -m deployment --config <private-config.json>"`.

| # | Action | Command | Approval needed for |
|---|---|---|---|
| 1 | Acquire exactly the 39 missing slots 2026-12-10 16:00 … 2026-12-11 01:30 (96 contiguous with 01:45 the day before; Bronze only, never Kafka) | `$D ingestion --execute -- historical --start 2026-12-10T16:00:00Z --end 2026-12-11T01:45:00Z` (end exclusive; publishes nothing), then register each version in Bronze with `$D prepare --execute -- promote …` as the supervisor does. Run both without `--execute` first to review the plan. Not `supervise`: one cycle covers `[cursor, now − 30 min)` with no upper slot bound, and existing supervisor state refuses a new `--start` | Cloud data write (GCS Bronze), ≈ 0.57 GB (≈ 2 GB for 191 slots) |
| 2 | Build one Silver head over the contiguous range into a scratch namespace | `$D prepare --execute -- epoch --domain x3 --create-start 20261210014500 --cutoff <last slot>` then `stage-contract` and `driver` (§4 of [cluster operations](../operations/cluster_operations.md)), or `reference --epoch KEY --execute` for a batch rebuild | Kafka publication, Silver writes, warehouse capacity |
| 3 | Build and push an image containing this change | Owner build per the deployment runbook | Image build and push |
| 4 | Run the harness as a Job on the standalone executors against the pinned head, read-only on Silver, writing only to `x3_*` scratch tables | Job template to be added with step 3 (`python -m processing.gold_cells_benchmark --silver-head <head> …`) | New workload |
| 5 | Clean up | Drop the `x3_*` scratch namespaces; remove the Job | Data deletion (scratch only) |

Expected evidence: per-stage runtime per width, rows and bytes per table, repeat rate and successor fan-out on real
GDELT, equality with the `m05-v2` oracle for every endpoint (R5), executor memory and shuffle.

### 4.4 Capacity check after owner approval (2026-12-12): **blocked, nothing executed**

The owner approved real-data X3 on the condition that the Silver head fits a warehouse with a safety margin and
that no new infrastructure is created. Read-only measurements:

| Fact | Value | Source |
|---|---|---|
| Silver bytes per slot (current snapshot) | 627 MB for the 8-slot head `p5_s_94ce02b3af38` ≈ **78 MB/slot** (gkg 292 MB, observations 320 MB, mentions 10 MB, events 4.7 MB) | Iceberg snapshot summaries `total-files-size` |
| Required for 96 slots | ≈ **7.5 GB** (≈ 3.7 GB without `observations`), before cells/occurrence scratch tables | 96 × measured rate |
| SeaweedFS `gdelt-a9` (the only running warehouse) | 9.7 G volume, 6.1 GB used by the warehouse, 3.7 G free, 2 GiB guard → **≈ 1.7 GB usable** | `df`, `weed shell fs.du` |
| Other warehouse | `gdelt-cloud` SeaweedFS (30 Gi) belongs to the scaled-down legacy epoch (evidence, no running pods) | `kubectl get` |
| Kafka `gdelt-a9` disk | 5.5 G free of 9.8 G | `df` |

The 96-slot head needs about 4.4 times the usable headroom, and no isolated scratch warehouse exists. Each way to
unblock needs new infrastructure or a change to an existing cluster resource, so each needs separate approval:
expand the `seaweedfs` PVC (storage class `gdelt-retain` allows expansion), add a scratch PVC/warehouse, or use a
GCS-backed Iceberg warehouse (new bucket/IAM; overlaps X1). No Bronze acquisition, image build, Silver write or Job
was performed.

### 4.5 Real-data X3 on GCS (2026-12-12): **blocked at the Silver build; no X3 measurement exists**

After X1 and the B′ warehouse passed ([X1 evidence](x1_gcs_qualification.md)), the owner-approved X3 run used the
image `application@sha256:c8f110fb…28e3eb`, the permanent B′ warehouse `gs://gdelt-a9-lake-ebef9616` and catalog
`iceberg_bprime`, scratch namespace `x3_real`.

| Step | Result |
|---|---|
| Bronze acquisition, 39 slots 2026-12-10 16:00 … 2026-12-11 01:30 | **Done.** `historical` run `9b48c9d2…`: 234 sources archived (39 × 3 datasets × 2 feeds), 843 MB downloaded, nothing published to Kafka. `promote`: 582 versions REGISTERED (348 existing re-verified, 234 new); Bronze objects 348 → 582, existing objects untouched. The 96-slot range 2026-12-10 01:45 → 2026-12-11 01:30 is complete (576 versions) |
| Storage preflight | ≈ 78 MB/slot measured on Silver → ≈ 7.5 GB for 96 slots, ≈ 11 GB more for retained canonical versions H0–H2; GCS has no fixed capacity |
| Silver build, attempt 1 | Stopped by the harness preflight before any read or write: the harness expected feed `translation`; the registry uses `translingual` (`ingestion.downloader.sources.FEEDS`). Fixed in the repository (`preflight` now imports `FEEDS`); the cluster run used a recorded runner (`.local-data/x3-20261212/runner.py`) that replaces only `preflight` |
| Silver build, attempt 2 | **Failed** on the driver's first Python GCS read: `AttributeError: module 'grpc' has no attribute 'AuthMetadataPlugin'` |

**Cause (reproduced on driver and executors):** `iceberg-gcp-bundle-1.12.0.jar` contains top-level `grpc/` and
`google/` resource directories (`.proto` files). PySpark adds every `--packages` jar to the Python path
(`spark.submit.pyFiles`), so `import grpc` resolves to a namespace package inside the jar and google-auth's gRPC
support fails. The X1 phases did not hit it because they use GCS only from the JVM. Any B′ Spark application that
both loads the GCS FileIO bundle as a package and uses the Python GCS client (Bronze reads, as here) is affected.

Candidate fixes (each needs a new image, so a separate approval): load the bundle with `spark.jars` (a JVM
classpath entry, not a Python path entry) instead of `spark.jars.packages`; or remove package jars from the Python
path before importing `google.cloud`; or read Bronze from the JVM. Nothing was written to `x3_real`; the scratch
namespace does not exist.

### 4.6 Real-data X3 on the second image (2026-12-12): Silver build PASS; bench stopped (worker scratch evictions)

Image `application@sha256:96915249…fdee8` (F5 fix, see [X1 §4.1](x1_gcs_qualification.md)); config `gdelt-x3b-config`
(immutable, artifact `8fde1345…`); warehouse `gs://gdelt-a9-lake-ebef9616/warehouse`, catalog `iceberg_bprime`, namespace
`x3_real`. Historical replay of the 96 archived slots `20261210014500`–`20261211013000`; no live download, nothing published to Kafka.

- **Attempts 1–2 (harness defect, no data issue).** Executors read Bronze and wrote Silver to GCS (F5 resolved in-cluster), but the
  harness's Spark REST metrics call failed: `sc.uiWebUrl` used `spark.driver.host` (the `spark-driver` Service exposes only
  7090/7091) → timeout; with `SPARK_PUBLIC_DNS=127.0.0.1` → refused, because `deployment.node` sets `SPARK_LOCAL_IP=POD_IP`.
  Fixed in the Job environment only (`SPARK_PUBLIC_DNS` = pod IP via the downward API). Committed steps were reused on rerun.
- **Attempt 3: build PASS** (1970.5 s). Preflight 576/576 source versions, 0 missing. H0 = 941,244 incoming rows in 12 chunks of
  8 slots (27–46 s each); late slot `20261210164500` (H1) and identical + duplicate re-publications (H2) = 10,727 rows each.
  Tables: observations 962,547 rows / 2.91 GB / 19 files; quarantine 151 rows; canonical events 186,418, mentions 422,578,
  gkg 342,813 (2.55 GB). Full canonical rebuilds dominate: H0 770 s (shuffle write 32.5 GB, disk spill 17.5 GB), H1 273 s,
  H2 382 s. Totals: input 78.0 GB, shuffle write 82.9 GB, disk spill 39.3 GB.
- **Side effect — legacy worker evictions.** Shuffle/spill exceeded the workers' 8 Gi `scratch` emptyDir: kubelet evicted
  spark-workers-1 at 01:25:03, 01:31:40, 01:44:41 and spark-workers-0 at 01:27:59, 01:47:03; the StatefulSet recreated them.
  Spark recovered (43 fetch-failure log lines, stages resubmitted); Iceberg commits are atomic, so the committed build is valid,
  but **its timings include recovery and are not a clean performance measurement**. The bench Job was stopped after 38 s to
  prevent further evictions. No bench result exists.
- **Not measured:** occurrence/gap/cell/assembly timings, oracle comparison, late-slot and duplicate maintain, sparse-vs-dense
  check, executor memory — everything in the bench phase.

Evidence: `.local-data/x3-fix-20261212/` (Job JSON per attempt, logs, results, `build-summary.txt`, `events-after-build.json`,
`resource-samples-build.txt`, worker `memory.peak` before/after). The `x3_real` scratch tables are kept for the bench rerun.

### 4.7 X3 bench with 20 GiB worker scratch (2026-12-12): **failed, executor OOM; no bench measurement**

Owner-approved temporary change (preflight and rollback: `.local-data/x3-scratch-20261212/preflight-and-change.md`):
spark-workers `scratch` emptyDir 8Gi → 20Gi and an ephemeral-storage request of 17Gi (GKE allocatable is 17.5 GiB per
node, so a 20Gi request cannot schedule); workers rolled one at a time, both re-registered. The bench then ran on the
pinned H0/H1/H2 heads (no Silver rebuild) from 01:57Z: peak worker `/work` 14.0 GiB, node disk ≥ 17.6 GiB free, no
evictions. At 02:36:48Z executor 1 on spark-workers-1 exited with code 52 (JVM OutOfMemoryError; worker container at its
8 GiB memory limit from 02:17Z); its `localCheckpoint` blocks in `Gold.compute` (storage/gold.py:338/350, used by the
full DISTINCT oracle and the M3 check) were lost and the job failed at 02:41:52Z (`CHECKPOINT_RDD_BLOCK_ID_NOT_FOUND`).
The harness prints results only at the end, so the completed stage timings were lost. Worker pods were not restarted.
Evidence: `.local-data/x3-fix-20261212/x3b-bench.log`, `resource-samples-bench.txt`. The scratch change is still applied
pending the owner's decision (restore or rerun).
