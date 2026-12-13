# M1 qualification: analytical core against real Silver (B′, local)

**Status: PARTIALLY QUALIFIED** (2026-12-12). R1 and the module promotion are complete. R5 is incomplete because it was
**stopped on purpose**, not because a comparison failed (§4). M1 is **not complete**; the open gaps are in §5.

**Date:** 2026-12-12. **Scope:** laptop only (4 cores). Read-only towards the cluster: a ClickHouse export of one
served publication and a GCS download of its Bronze. **Not deployed.** B′ isn't live. Nothing here touches the
legacy frozen-epoch pipeline, `storage/gold.py` or production `Gold.run`.

Plan and gates: [roadmap M1](../planning/development_roadmap.md#b-migration-plan),
[window computation §10](../architecture/window_computation.md#10-required-tests),
[ADR-007 §7.6](../architecture/adr/ADR-007-window-scoped-quality.md). Evidence root: `.local-data/m1-qual-20261212/`
(`SHA256SUMS` in each subdirectory).

## 1. Status of the M1 items

| Item | Content | Status |
|---|---|---|
| (1) `m05-v2` in `Gold.compute` and `coverage_rows` | Oracle quality policy | Implemented and tested (`tests/test_gold_quality.py`). **R1 passed on real P11 data** (§2) |
| (2) Sparse baselines and bursts + densifier | `output_contract='m05-v3'`, `Gold.densify` | Implemented. R3 tests pass (`tests/test_gold_sparse.py`, X3) |
| (3) `occ` / `evidence` / cells, gap algorithm | `storage/gold_cells.py` | Implemented. R2 property tests pass (`tests/test_gold_cells.py`, X3) |
| (4) Endpoint assembler (`m05-v3`) | **Promoted to `storage/gold_assembly.py`** (§3) | Implemented and tested on synthetic data. Receipts equal the qualified r7 candidate. **R5 incomplete** (§4, §5) |

## 2. R1: P11 replay of `m05-v2`

**Requirement** (ADR-007 §7.6): a P11 replay reproduces §4. 145,257 of 211,116 window rows are quality-complete under
window-scoped quality; under `m05-v1` none are, because any parser reject degrades every window.

**Which code enforces it:**
- rule (a), parser rejects and quarantine by source slot: `storage.gold.rejected_slots` and
  `attribute_slot_quality`, called from `Gold.run`;
- rules (b) and (c), DISPUTED rows and disputed events: `Gold._qualify`;
- the global `m05-v1` override: `Gold.run` and `_qualify`.

**Input.** P11 is domain `cday`, epoch 2 `8bb9ab9aa30f`:
- 48 Bronze file versions (78.9 MB), slots 2026-12-10 01:45–03:30;
- ends 02:45 and 03:45, `as_of` 2026-12-10T05:00:26.094099Z.

Accepted publication: ClickHouse scope `p5_g_cday`, publication `80676727…`, generation `f012ce88…` (`m05-v1`, dense).

| Check | Expected | Observed |
|---|---|---|
| Bronze objects | 48, SHA-256 = object name | 48; all equal; input SHA-256 set `eede2cc6…` |
| File version ids | = the 48 accounting keys of the cluster's epoch-2 reference result | Equal |
| Silver (existing parser `storage.normalize` through the bulk prototype `prototypes/bulk_silver/bulk.py`; see the note below the table) | events 11,694, mentions 25,873 (25,874 observations), gkg 18,249, rejects 3 | Equal; quarantine 3 rows (gkg translingual 02:45 ×2, 03:00 ×1); all canonical rows VALID; 0 DISPUTED |
| **Input fidelity:** local `Gold.compute` `m05-v1` vs the served rows | Exact multiset, every column (arrays as count + SHA-256 of `'\n'`-joined values; floats bit-identical), both directions | windows 211,116 / 211,116, baselines 251,160 / 251,160, bursts 251,160 / 251,160; **0 / 0 differences in each**; 0 duplicate keys |
| **R1:** `m05-v2` quality-complete rows | 145,257 of 211,116, per (end, width, population) as ADR-007 §4 | **145,257 of 211,116; all 18 groups equal**, including GKG 60 and 1440 at 03:45 = 0 (slots 02:45 and 03:00 inside) |
| `m05-v2` changes nothing but the flag | Every other windows column equal to `m05-v1` | 0 / 0 differences, excluding `quality_complete` |
| Bursts eligibility | — | `m05-v1`: 251,160 INCOMPLETE_OR_DEGRADED. `m05-v2`: 125,580 INSUFFICIENT_HISTORY plus 125,580 INCOMPLETE_OR_DEGRADED (no training history exists, so support is 0 everywhere) |

**How far the Silver input is verified.** For P11, the bulk-built Silver is checked by:
- row counts against the cluster's epoch-2 reference result (the row above);
- end to end, by the input-fidelity row: `Gold.compute` `m05-v1` over it equals the served publication exactly.

It is **not** compared row by row with `canonical_sql` on P11. A row-level comparison of the bulk path, with the same
existing-parser variant, against the current path (`canonical_sql`) was made on a different sample: 8 R03 slots,
0 rows differing in either direction for all five Silver tables. Evidence:
`.local-data/bulk-silver-20261212/bulk-python-8slots.json`, `runs[0].equivalence_vs_current` (`parser` = `python`).
Reproduce it with `BULK_PARSER=python python -m prototypes.bulk_silver.bulk OUT 4 8 8 1 REFERENCE_WAREHOUSE`, where the
reference warehouse holds the current-path Silver as namespace `cur`. No test in `tests/` runs that comparison.

**Rules (b) and (c) aren't exercised by P11:** it has no DISPUTED rows. They are covered only by the synthetic tests
in `tests/test_gold_quality.py`. This matches the ADR's own note that P11 has no disputes.

**Attribution assumption (ADR-007 §7.5).** The 3 rejected lines (INVALID_UTF8) carry `V2.1DATE` equal to their file
slot (20261210024500 ×2, 20261210030000). The proxy holds for these rows. That is n = 3, GKG translingual only: not a
per-dataset verification.

**Regression test added:** `tests/test_gold_quality.py::P11AttributionTests` pins the P11 rule-(a) outcome offline.
Exactly GKG 60 and 1440 at 03:45 are degraded.

**Reproduce:** `JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 .venv/bin/python -m prototypes.replay.p11
.local-data/m1-qual-20261212/r1-p11`. That directory must hold `bronze_raw/` (from `bronze_uris.txt`, `gcloud storage
cp -I`) and `served/*.jsonl`; the ClickHouse export queries are in `served-export-queries.sql`. Result: `r1-result.json`; per-row flags:
`m05-v2-windows-quality.jsonl`.

## 3. Promoted module `storage/gold_assembly.py`

**Interface.** `compute(spark, frames, ends, coverage, generation, *, quality_policy, store, stage=…, cells_frames=None)`
returns `{'windows', 'baselines', 'bursts'}` in `storage.gold.SCHEMAS`, with `m05-v3` semantics:
- `frames`: canonical Silver `events`, `mentions`, `gkg` and `quarantine`;
- `coverage`: `coverage_rows` output, after rule (a) for `m05-v2`;
- `quality_policy`: required, `m05-v1` or `m05-v2`;
- `store(name, frame)`: materialization callback (`parquet_store(spark, dir)`).

Also:
- `evidence_table(spark, frames)`: the per-quarter drill-down;
- building blocks `register_inputs`, `request_quarters`, `build_cells`, `assemble_counts`, `raw_windows`,
  `BASELINE_SQL`, `qualify`;
- `BY_REFERENCE`: the rows whose arrays are served by reference.

No persistence, receipts, publication, benchmarking or streaming.

**Separation from the prototype.** `prototypes/replay/cells_gold.py` is now an adapter over the module. It keeps only
benchmark options: storing `occ`, materialized counts, and the reference baseline SQL for profiling. Persistence
(`persist.py`), ledgers and timing (`bench.py`) and qualification (`qualify.py`, `p11.py`, `r5.py`) stay in
`prototypes/replay/`. The pre-promotion prototype is kept as `.local-data/m1-qual-20261212/cells_gold.py.before`.

**Independence of the reference.** `storage/gold.py` is unchanged by this work: byte-identical to the r4–r7 copy
(§4.1; `cmp` against `.local-data/replay-20261212-r4/gold.py.before-buckets`, SHA-256 `1647f4f4…`). It doesn't import the module (asserted by `tests/test_gold_assembly.py`). The module imports from the oracle
only these:
- the counted-row predicates (through `gold_cells`);
- `Gold._qualify` (coverage and quality attachment);
- `BURST_SQL`, `SPARSE_LABELS`, `SCHEMAS`, `WIDTHS`.

ADR-007 §7.6 requires one identical quality rule in every Gold path, so sharing `_qualify` is intended, not a
shortcut. Shared parts are a common-mode risk the differential test can't see. They are verified independently:
- the quality rule by R1 (§2: the oracle's output against a prediction computed separately by SQL over the served
  rows) and `tests/test_gold_quality.py`;
- bursts by the oracle's own tests and the R1 input-fidelity check against the served publication.

These parts are independent of the oracle and are covered by the differential comparison:
- counting (cells and the gap filter);
- window assembly and raw window rows;
- baseline SQL;
- coordinate rows.

## 4. R5: real-data differential comparison (stopped, incomplete)

**Input:** the 32-slot R03 replay Silver (`.local-data/replay-20261212/r1/warehouse`, read-only).
- 32 non-contiguous hourly slots; 32 ends, each a slot end;
- 112 parser rejects, 0 DISPUTED rows;
- the recorded build was rechecked first: files, bytes and records are equal (`results/silver.json`).

**Candidate:** `storage.gold_assembly.compute` for all 32 ends in one generation (`cells-all`).

**Reference:** the unchanged `Gold.compute(..., policy, 'm05-v3')`, one end per call, since 8-end calls ran out of
memory locally.

**Comparison:**
- schema names and types;
- exact multisets of windows, baselines and bursts in both directions, duplicates counted;
- the A03 label and A04 event arrays are served by reference, so they are masked in the row comparison and checked
  separately: they are rebuilt from the evidence table and compared row for row against the reference arrays.

### 4.1 Promotion check

The promoted module's `sorted-row-sha256-v1` receipts equal the qualified r7 prototype output, on the same Silver,
ends and generation:

| Table | Rows | Digest (both) |
|---|---:|---|
| windows | 3,961,957 | `bf40fbba…` |
| baselines | 2,419,404 | `c933a983…` |
| bursts | 2,419,404 | `54a6a86e…` |

The module computed and wrote all 32 ends in 90.2 s for `m05-v1` and 126.1 s for `m05-v2` (Parquet output, without
Iceberg persistence or receipts). This is not the bench protocol, so it is no evidence of a regression or a
speed-up.

### 4.2 `m05-v1` endpoints (endpoints 1–16, 24 and 32 were compared earlier in r2)

| End | Windows | Baselines | Bursts | Schema | Evidence rows rebuilt | Result |
|---|---:|---:|---:|---|---:|---|
| e17 | 94,867 | 60,887 | 60,887 | equal | 79,633 | 0 / 0 |
| e18 | 113,545 | 70,794 | 70,794 | equal | 94,421 | 0 / 0 |
| e19 | 118,097 | 74,185 | 74,185 | equal | 98,457 | 0 / 0 |
| e20 | 131,844 | 81,071 | 81,071 | equal | 109,546 | 0 / 0 |
| e21 | 145,996 | 90,404 | 90,404 | equal | 121,592 | 0 / 0 |
| e22 | 161,122 | 98,540 | 98,540 | equal | 134,046 | 0 / 0 |
| e23 | 175,180 | 107,056 | 107,056 | equal | 145,956 | 0 / 0 |
| e25 | 195,852 | 117,015 | 117,015 | equal | 161,721 | 0 / 0 |

"0 / 0": no row only in the candidate and no row only in the reference, for every table and for the rebuilt
evidence arrays. Candidate and reference row counts are equal in every cell.

**Not compared: e26–e31.** The e26 reference output was computed (`results/oracle_m05v1_e26.json`), but its
comparison did not run.

### 4.3 `m05-v2`

The module's `m05-v2` output exists for all 32 ends:
- windows 3,961,957 / baselines 2,419,404 / bursts 2,419,404 rows;
- 2,146,696 of 3,961,957 window rows are quality-complete;
- receipts `b9a9a024…`, `ef9950c3…`, `551ee77f…`.

**The comparison against the reference did not start.** No `m05-v2` reference output exists for this Silver.

### 4.4 Why it stopped

The owner stopped R5 on 2026-12-12 after 8 of 46 planned end comparisons because of the local runtime. Each end costs
about 2.5 min (reference about 40–100 s, comparison about 40–110 s); about 1h40m remained on 4 cores.

This is a deferral. **No comparison failed:** every completed comparison is exact. The process, its Spark JVM and
two leftover log watchers were stopped by PID; no R5 process was restarted.

**Preserved for continuation:** `.local-data/m1-qual-20261212/r5/`. It holds `results/*.json`, `module/` (both
policies), `oracle/` (e17–e26) and `evidence_work/`, with `SHA256SUMS`. `python -m prototypes.replay.r5 WORK` skips
completed steps.

## 5. Outstanding M1 gaps

1. **R5 `m05-v1`:** reference comparison for endpoints 26–31.
2. **R5 `m05-v2`:** reference comparison for all 32 endpoints, every table and the evidence arrays. Without it the
   module's `m05-v2` output is checked only on synthetic data (`tests/test_gold_assembly.py`,
   `tests/test_replay_cells_gold.py`). R1 qualifies the reference's `m05-v2` on real data, not the module's.
3. **Rules (b) and (c) on real data:** neither P11 nor the R03 set contains DISPUTED rows, so these rules are tested
   only synthetically.
4. **ADR-007 §7.5 per-dataset verification** of the rejected-row slot attribution: only 3 GKG rows were checked
   (§2).
5. Not M1 gates, but open: the window computation §11 exact-24 h performance gate, measured on a cluster with
   contiguous data.

Items 1–2 are needed before M1 can be marked complete. Items 3–4 are open conditions of ADR-007 that M1's real
inputs can't close.

## 6. Regression results (2026-12-12, after promotion)

| Suite | Command (from the repository root unless noted) | Result |
|---|---|---|
| Default | `PYTHONPATH=. .venv/bin/python -m unittest discover -s tests` | **589 OK, 93 skipped** (opt-in Spark/live tests) |
| Gold, quality, sparse, cells, epoch, digest with Spark | in `tests/`: `RUN_M05_SPARK=1 PYTHONPATH=..:. ../.venv/bin/python -m unittest test_gold test_gold_quality test_gold_sparse test_gold_cells test_gold_cells_real test_epoch_gold test_gold_digest` | **66 OK, 2 skipped** (separate opt-ins, such as the digest memory test) |
| Replay persistence | in `tests/`: `RUN_REPLAY_SPARK=1 … -m unittest test_replay_persist` | **16 OK** |
| Module and replay with Spark | in `tests/`: `RUN_REPLAY_SPARK=1 … -m unittest test_gold_assembly test_replay_cells_gold test_replay_baseline_sql test_replay_bench` | **13 OK** |
| Serving | `PYTHONPATH=. .venv/bin/python -m unittest discover -s serving/tests -t .` | **50 OK, 2 skipped** |
| Compile | `.venv/bin/python -m compileall -q storage prototypes processing serving deployment tests` | OK |

All Spark runs used `JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64`.

**Two invalid runs are recorded and are not results:**
- **Persistence tests in the same process as the module tests:** 16 errors, `ClassNotFoundException:
  org.apache.iceberg.spark.SparkCatalog`. The earlier test classes start the shared Spark JVM without the Iceberg jar;
  in their own process all 16 pass. Earlier cycles ran them separately for the same reason.
- **A mistaken serving invocation** that ran `tests/` from the `tests/` directory: 3 errors from paths relative to
  the working directory (`FileNotFoundError: deployment/images/a1-qualified-inputs.json`). The correct default run
  above passed.

Logs: `.local-data/m1-qual-20261212/tests/` (`SHA256SUMS`).

**New tests in this work:**
- `tests/test_gold_assembly.py`: 4 interface tests plus 2 Spark tests; the module equals `Gold.compute` for both
  policies, and the rebuilt evidence arrays equal the reference arrays;
- `tests/test_gold_quality.py::P11AttributionTests`.

No existing test was removed or weakened.

## 7. Code fingerprint and the R1 rerun from the commit content

**Fingerprint.** `storage.manifests.artifact()` hashes every `.py`, `.java` and `.sql` file under `ingestion/`,
`storage/` and `processing/` (plus `requirements.txt` and `runtime-versions.json`). Compared with its parent commit,
the M1 change set changes `storage/gold.py` (items (1) and (2) of §1, the qualified copy of §3) and
`processing/comparison.py`, and adds `storage/gold_cells.py`, `storage/gold_assembly.py` and
`processing/spark_stages.py`. Its digest therefore differs from the `artifact_digest` of every Silver batch frozen
with earlier code, including the batches of the deployed frozen-epoch pipeline.
- **Impact:** with this code, `Silver.ingest` refuses such a batch ("Current code differs from frozen batch artifact;
  use the pinned code or freeze a new batch"), and `Silver.apply` refuses it as well ("Input artifact/policy differs
  from frozen inventory").
- **What to do:** process an earlier batch with the code it was frozen with, or freeze a new batch.
- The guard is intended ([data contracts](../../storage/docs/data-contracts.md)), and nothing here weakens it.
- The running cluster is unaffected until its image changes.

**`processing/spark_stages.py`.** It holds `Stages` and `jvm_peak`, moved unchanged from the X3 benchmark harness, so
the R1 reproduction and the bulk prototype do not depend on X3 code.

**R1 rerun (2026-12-12).** `prototypes.replay.p11` was run from a tree holding only HEAD plus this change set, with no
X3 files, on copies of the §2 inputs. Every section of `r1-result.json` is equal to the §2 evidence, including all 18
groups and 145,257 of 211,116, and `m05-v2-windows-quality.jsonl` is byte-identical. Run directory:
`.local-data/c1-verify-20261212/r1-work/`.
