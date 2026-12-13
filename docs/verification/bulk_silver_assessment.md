# Historical Bronze→Silver bulk replay: local assessment and prototype (2026-12-12)

Scope: local profiling and an isolated prototype only (owner request "Historical Replay Performance Optimization").
Nothing here changes production Silver, the default parser, live streaming, Kubernetes or GCS, and nothing here
claims the 20–100 GB / 120 s replay objective has been met. Neither documented target (GOALS.md / ADR-008 A19 freshness
SLO; the new bulk-replay objective) is changed by this document.

Evidence: `.local-data/bulk-silver-20261212/` (git-ignored: JSON per run, logs, jstack, throughput summary).
Code: `prototypes/bulk_silver/` (outside the `artifact()`-hashed directories), tests `tests/test_bulk_silver_prototype.py`.

## 1. Execution paths traced

| Path | Entry | Row processing | Silver application |
|---|---|---|---|
| A. X3 benchmark loader | `processing/gold_cells_real.py` `build()` | `storage.bronze.remote.validate` + `storage.normalize.normalize` per row in a Python `mapPartitions`, then `createDataFrame(rdd, SCHEMA)` | `dropDuplicates(row_id)`, MERGE per chunk, full `canonical_sql` INSERT OVERWRITE per head |
| B. Production historical | `storage/silver.py` `Silver.ingest()` → `archive_rows` | same `normalize()` per row | `Silver.apply()`: conflict check (`groupBy(row_id)` over `to_json` of every column), `dropDuplicates`, conflict join against the **whole** prior table, MERGE observations/quarantine, **full** `canonical_sql` over all observations + MERGE per dataset, two-way `exceptAll` desired-state checks, status/duplicate counts |
| C. Kafka→Silver | `processing/streaming/pipeline.py` → `envelopes.decode_partition` | JSON envelope decode, `parse_event_fields`/`parse_fields`, re-serialization check, `normalize_parsed` per row | same `Silver.apply()` as B |

All three share the same Python projection (`normalize()`/`normalize_parsed()`). Python→JVM transitions: one per row
(`createDataFrame` of 35-field dicts) in A/B/C. Additional findings in the code:
- **B parallelizes archives into `max(1, min(len(manifests), 2))` partitions**: at most 2 tasks regardless of cluster size.
- Archive validation (`inspect_archive`) computes SHA-256 **and** MD5 (the MD5 is not compared: `Source` carries no md5)
  and runs `testzip()` (a full decompression), then the member is decompressed again to parse.
- Every `apply()` scans/shuffles the whole existing table (conflict join, canonical recompute, equality checks), so
  repeated historical batches cost O(N) each, O(N²) overall.
- Path C was not profiled (no local Kafka); it adds per-row JSON work on top of B's costs. Unverified.

## 2. Where the time goes (identical input, local)

Input population (all measurements): real GDELT v2 archives from the R03 audit set (32 hourly slots × 6 feeds,
426.2 MB compressed; 8-slot subset = 48 files, 119.8 MB compressed, 384.5 MB expanded, 86,427 rows; GKG is 97% of the
bytes). Laptop: Ryzen 5 5500U, Spark `local[4]`, 3 GB driver, local Hadoop Iceberg catalog; 3 runs each.

Single-core pure Python, all 32 slots (296,609 rows; run 2 = warm): validate 5.1 s (17%), decompress 3.9 s (13%),
split 0.3 s, parse 2.9 s (9%), normalize remainder 18.4 s (60%); total 30.8 s = **13.8 MB/s compressed per core**.

Current path inside Spark, 8 slots (median of 3: **77.0 s**, 195 CPU-s, 2.23 GB shuffle written):

| Stage | Seconds (run 1) | Shuffle write |
|---|---:|---:|
| Python read+validate+normalize (count only) | 5.7 | — |
| + Python→JVM conversion | 7.9 | — |
| `apply()` conflict check (recomputes parse) | 10.7 | 379 MB |
| dedup + persist (recomputes parse) | 13.4 | 405 MB |
| MERGE observations | 12.3 | 413 MB |
| canonical events / mentions / gkg | 3.6 / 3.2 / 20.3 | 39 / 66 / 928 MB |

**Actual bottleneck:** Python parsing is ~7% of the Spark wall time. The cost is structural: repeated recomputation of
the parse, and shuffles of full-width rows (each GKG row ≈ 12.5 KB expanded, stored again inside `equality_payload`),
≈ 18× the compressed input in shuffle bytes. The same run on all 32 slots ran out of 3 GB heap in the conflict check.

## 3. Native Spark parsing prototype

`prototypes/bulk_silver/native.py`: stage A (Python, C-level only, one record per archive): SHA-256, single ZIP
decompression (CRC verified on read), member/header checks, one UTF-8 check per file, one control-character/CR scan per
file; the rare invalid-UTF-8 lines are found, sent as base64 and blanked so row numbers stay aligned. Stage B (JVM):
lines split with one `posexplode`; every parser reject rule, typed-field rule, domain check, identity (`row_id`,
`business_key`, `equality_payload`, `payload_hash`), GKG label rule and quarantine projection as Spark SQL expressions.
Rows outside a conservative fast-path grammar (unusual numeric spellings, control characters, >18-digit numbers,
negative zero) are routed to the existing `normalize()`.

Decompression strategies: A (JVM streaming decompression) needs JVM code — Spark SQL has no ZIP inflate and
`java_method` cannot pass binary — so it was not built. B (executor-local temp files + `spark.read.text`) is not
portable to a cluster (the reading task need not run where the file was written) without a shared or persistent
intermediate. The implemented variant decompresses in Python's C zlib (same library as `java.util.zip`) at
24.6 MB/s compressed per core and is not the bottleneck. `pyarrow`/pandas are not in the image, so `mapInArrow` was
not used (it would be a new production dependency).

Issues found and fixed during prototyping (each verified): Spark `base64()` inserts CRLF every 76 characters;
`try_to_timestamp` accepts year 0000 (Python rejects it); lambda higher-order functions over line arrays are
interpreted (minutes per file); a non-generator expression beside `posexplode` was evaluated once per output row
(quadratic, found with `jstack`); string round trips corrupt invalid UTF-8.

## 4. Correctness equivalence

Native output vs the existing parser, all 35 Silver columns, `exceptAll` in both directions:

| Population | Rows | Native | Routed to oracle | Mismatches |
|---|---:|---:|---:|---:|
| Real, 32 slots (4 windows) | 296,609 | 296,609 | 0 | 0 / 0 |
| Synthetic edge set (3 terminator variants × events/mentions/GKG + invalid-UTF-8 files) | 273 | 252 | 21 | 0 / 0 |

The edge set exercises every parser reject code, every typed-field/domain rule, the coordinate partial-projection
case, leading zeros, decimal normalization, quotes/backslashes/non-ASCII, empty and unterminated lines, CR, and the
fallback triggers. Real data contained 112 parser rejects (90 INVALID_COLUMN_COUNT, 22 INVALID_UTF8) and 0 typed rejects.
Red check: removing quote escaping produced 99/99 mismatches and failed the test; the file was restored byte-for-byte.

Bulk Silver tables vs the current path (`canonical_sql`, same 8 slots, same ingestion clock): observations 86,315,
quarantine 112, events 18,932, mentions 38,039, gkg 29,343 — **0 rows differ in either direction for all five tables**,
for both the native and the existing-parser bulk variants. Duplicate handling: 1 multi-occurrence mention key; all
canonical rows VALID; no DISPUTED and no RECORD_ID_REUSED in this sample (exercised only by the unit tests of `canonical_sql`).

## 5. Historical bulk design (prototype `prototypes/bulk_silver/bulk.py`)

- Input is a set of immutable, **unique** Bronze file versions (asserted). `row_id = f(file_version, row_number)` is
  then unique by construction, so the conflict check and `dropDuplicates(row_id)` are proven unnecessary for a fresh
  namespace (not skipped).
- One decode pass, persisted once; observations and quarantine are plain appends (`write.distribution-mode=none`,
  fanout writer: no shuffle). No MERGE.
- Canonical relation with exactly `canonical_sql` semantics from narrow aggregates: per-key counts; only multi-occurrence
  keys (rare) are joined back (broadcast) and resolved with full `equality_payload` comparison and the same ordering;
  single keys pass through as VALID/1; GKG RECORD_ID_REUSED from a narrow `gkg_record_id` aggregate (broadcast).
  Full-width rows are never shuffled (shuffle write 7.4 MB vs 2.23 GB).
- The live incremental path keeps its own key-scoped contract (B′); this bulk path is for frozen historical populations only.

## 6. Measured throughput (8 slots; 119.8 MB compressed, 384.5 MB expanded, 86,427 rows; median of 3)

| Metric | Current path | Bulk + native SQL | Bulk + existing parser |
|---|---:|---:|---:|
| Bronze→Silver wall (stage sum) | 77.0 s (71.8/79.0/77.0) | 30.5 s (31.9/30.5/22.8) | **16.8 s** (22.0/16.8/16.3) |
| Executor CPU | 195 s | 93 s | 44 s |
| Compressed MB/s per core (CPU basis) | 0.61 | 1.29 | **2.75** |
| Expanded MB/s per core | 1.97 | 4.13 | 8.83 |
| Records/s per core | 444 | 929 | 1,984 |
| Decompression (stage A) MB/s per core, compressed | — | 15.9 | 24.6 |
| Decode+parse+normalize only, MB/s per core compressed | ~5.3 (wall × 4 estimate, no JVM conversion) | 2.25 | 7.33 |
| Canonical (3 datasets), median run | 27.0 s | 5.9 s | 6.3 s |
| Iceberg append observations | (MERGE) 12.3 s | 3.4–6.0 s | 3.5–5.0 s |
| Shuffle written | 2,231 MB | 7.4 MB | 7.4 MB |
| Spill | 0 | 0 | 0 |

Run 1 of each variant includes JVM warm-up (cold); runs 2–3 are warm. Silver output (Parquet): observations 222.6 MB,
GKG canonical 211.4 MB, events 3.9 MB, mentions 7.2 MB — **~3.6× the compressed input is written**.

**The native SQL parser is slower than the existing Python parser** (2.25 vs 7.33 MB/s/core for decode+parse): the
events/GKG projections exceed the JVM 64 KB method limit, Spark falls back to non-fused execution, and per-row string
work (escaping, hashing two ~12 KB strings per GKG row) dominates. The gain comes from the bulk structure, which with
the existing parser is **4.6× faster** than the current path at identical output. Recommendation: keep the existing
parser; do not replace it with the native prototype.

## 7. 20 / 50 / 100 GB in 120 s

GDELT volume: ≈13.3 MB compressed per 15-minute slot in this sample (≈1.3 GB/day); the December acquisition averaged
≈21.6 MB/slot (≈2.1 GB/day). 20 GB ≈ 10–15 days, 100 GB ≈ 48–77 days of GDELT.

| Target | Required | Theoretical min. cores (2.75 MB/s/core, 100% efficiency) | Practical estimate | 
|---|---:|---:|---:|
| 20 GB / 120 s | 167 MB/s | 61 | ~140 vCPU |
| 50 GB / 120 s | 417 MB/s | 152 | ~350 vCPU |
| 100 GB / 120 s | 833 MB/s | 303 | ~700 vCPU |

Practical = measured wall efficiency in `local[4]` (1.79 MB/s per core, file-size skew and serial commits included) with
an assumed 1.5× factor for e2 vCPUs (one hyperthread) vs laptop cores, object-store I/O and commit overhead.
**These are estimates**: linear scaling is not demonstrated, GCS bandwidth (≈167 MB/s read and ≈600 MB/s Silver write for
20 GB) and Iceberg commit fan-in are unmeasured, and Gold/serving are excluded. Floors independent of parsing: SHA-256 +
decompression alone needs ≥ 7 cores for 20 GB/120 s.

**Measured cluster capability:** the current 4-executor-core cluster is not capable of the target. Its measured X3
Bronze→Silver load rate was ≈4 MB/s compressed (with MERGE); with the bulk structure and this per-core rate it would
still need ≈47 minutes for 20 GB (estimate: 4 cores × 1.79 MB/s).

## 8. Measurement boundary for the replay objective

t0 all required immutable Bronze objects available and registered (input = unique file versions; record total
compressed and expanded bytes) · t1 decompression and parsing complete · t2 Silver committed (observations, quarantine,
canonical) · t3 Gold cells and endpoints complete · t4 serving publication complete. Report t2−t0 (Bronze→Silver),
t3−t0 (Bronze→Silver+Gold) and t4−t0 (full replay) separately. This assessment measured t0→t2 only, locally.

## 9. Remaining bottlenecks beyond Silver

- Gold: the real-data X3 bench on GKE failed after 46 min (executor OOM, exit 52, in `Gold.compute` `localCheckpoint`;
  stage results lost because the harness reports only at the end). Gold cost on real data at replay scale is unknown.
  The X3 build showed full canonical rebuilds of 96 slots take 273–770 s on the cluster.
- Serving (X5) unmeasured. ClickHouse publication of 10+ days of endpoints within the budget is unverified.
- `Silver.ingest` 2-partition cap and O(N) `apply()` checks limit any historical use of the production path.

## 10. Proposed implementation sequence (each step needs owner approval where it changes production)

1. Approve the bulk-replay objective and its measurement boundary (§8) as a documented target, separate from the
   freshness SLO.
2. Production bulk historical path using the **existing parser** and the §5 structure (fresh namespace, unique-file
   assertion, appends, narrow canonical), with the §4 equivalence gate against `Silver.ingest` on sampled populations.
3. Remove the `Silver.ingest` 2-partition cap (independent fix).
4. Cluster scale-out evidence on real Bronze: 1 vs 2 workers, same input, to replace the linear-scaling assumption.
5. Gold bulk path and its own measurements (X3 rerun with incremental result persistence), then serving.
6. Capacity request sized from steps 4–5, not from these estimates.
7. Revisit native parsing only if the codegen limit is solved and it beats the existing parser per core.
