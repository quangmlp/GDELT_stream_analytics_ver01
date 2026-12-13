# Silver thin observation index (ADR-010): implementation evidence, 2026-12-13

Scope: local implementation and local measurements of [ADR-010](../architecture/adr/ADR-010-thin-silver-observation-index.md)
on branch `silver-thin-index` (base `1fa4e6f`, uncommitted). **Not qualified**: the B′ Kafka qualification
(`processing.bprime_local`), an M6 bootstrap on the new layout and the reference oracle on real data have not run.
Raw evidence (git-ignored): `.local-data/silver-thin-20261213/{evidence,bench/runs}/`.

## 1. What the previous implementation did (1fa4e6f)

- Every Silver table stored the full 35-column normalized row; `observations` included `equality_payload` (serialized
  typed vector), `source_fields`, label arrays and `raw_b64`; canonical tables stored them again.
- Rebuild/M6 `Silver.apply`: `groupBy(row_id)` over `to_json` of every column; `dropDuplicates(row_id)`; conflict join
  of the batch against the **whole** prior observations/quarantine; full-row `MERGE` into observations; `canonical_sql`
  over **all** observations per dataset; two-way full-row `exceptAll` of each **whole** canonical table.
- Incremental `IncrementalSilver.apply_batch`: same full-row conflict check and dedup; anti-join append; canonical
  recomputation over the full observation rows of the touched keys; full-row `exceptAll` checks and Q* diff.
- Stream completion re-parsed observation/quarantine `source_fields`; the reference oracle V2 re-normalized
  observations from their `source_fields`.

## 2. Final `observations` schema

`row_id, dataset, feed, file_version_id, row_number, observed_at, business_key, payload_hash, gkg_record_id,
ingested_at`. Why each column is needed: ADR-010 §Decision 1. Versus the instruction's starting list, `dataset`,
`feed` and `observed_at` are added (canonical choice order and partitioning); `collection_id`/`document_identifier`
are not needed (the GKG `business_key` encodes them).

## 3. How each guarantee is preserved (and where it is tested)

`tests/test_silver_thin_index.py` (opt-in `RUN_SILVER_THIN=1`; real Spark 4.1 + Iceberg 1.12, Hadoop catalog). The
reference in every scenario is `canonical_sql` over the **full** rows of every distinct occurrence (a full recompute),
compared on all columns in both directions.

| Guarantee | Mechanism | Test |
|---|---|---|
| Replay idempotency, no occurrence inflation | `row_id` anti-join within the batch's versions; Δ excludes rows indexed before the operation | `test_replayed_source_row_adds_no_observation_and_no_occurrence` |
| Occurrences of one record in distinct rows | `count(row_id)` per key from the index | `test_same_record_in_distinct_source_rows_counts_each_occurrence_without_dispute` |
| Same key, same payload: no dispute | equal hash, and complete typed values compared | same test; `test_mixed_sequence_matches_full_recompute_reference` |
| Same key, different payload: DISPUTED, verified in Bronze | distinct hashes; one representative per hash re-derived | `test_different_payload_under_one_key_is_disputed_after_bronze_verification` |
| Bronze contradicting the index fails closed | re-derived hash ≠ indexed hash | `test_index_contradicted_by_bronze_fails_closed` |
| Hash never proves equality | equal hash + unequal typed values fails closed | `test_equal_hash_over_unequal_typed_values_fails_closed` |
| RECORD_ID_REUSED on all affected keys | `count(DISTINCT business_key)` per record ID over the closure | `test_gkg_record_id_reuse_flags_every_affected_key` |
| Later reuse updates earlier canonical rows | GKG closure includes earlier keys; their payload from the canonical row; quarter in Q* | `test_later_reuse_updates_previously_existing_canonical_rows` |
| New keys don't recompute history | K = keys(Δ); one snapshot adding exactly the new rows; no Bronze read | `test_batch_of_new_keys_does_not_recompute_unrelated_history` |
| Retry after uncertain writes | failure injected after the observations commit and after the gkg MERGE; rerun completes, equals reference | `test_retry_after_uncertain_writes_is_idempotent` |
| Bulk/rebuild path uses the same algorithm | `Silver.apply` with duplicates, disputes and reuse; second key-scoped batch | `test_bulk_apply_matches_reference_and_incremental` |
| Occurrence conflicts fail closed | in-batch (full rows of duplicated ids) and persisted (thin columns) | `test_in_batch_conflict_and_persisted_conflict_fail_closed` |
| Old layout never mixed | `Silver.require_thin` | `test_pre_adr010_namespace_is_refused` |
| Completion proof from Bronze | publisher digest and per-row payload re-derived | `tests/test_adr004.py::test_bronze_digests_reproduce_publisher_digest_and_detect_content_changes` (offline) |

## 4. Tests executed (2026-12-13, `.local-data/silver-thin-20261213/evidence/`)

| Command (env from `.local-data/silver-thin-20261213/env.sh`) | Result |
|---|---|
| Baseline at 1fa4e6f: `python -B -m unittest discover -s tests` | 642 run, OK, 103 skipped |
| After: `python -B -m unittest discover -s tests` | 657 run, OK, 117 skipped (+1 offline test, +14 opt-in) |
| `RUN_SILVER_THIN=1 python -B -m unittest -v tests.test_silver_thin_index` | 14/14 OK (run 3, 286 s) |
| `RUN_SILVER_LIFECYCLE=1 python -B -m unittest -v tests.test_silver_input_lifecycle` | 5/5 OK (updated for the ADR-010 lifecycle) |
| `RUN_ADR004_SPARK=1 ... discover -p 'test_adr004_spark*'` | 8/8 OK |
| `RUN_REMEDIATION_SPARK=1 ... discover -p 'test_remediation*'` | 3/3 OK |
| `RUN_BULK_SILVER=1 ... discover -p 'test_bulk_silver_prototype*'` | skipped: the R03 archives it needs are no longer in `.local-data/audits` |

Earlier runs (1 and 2) failed and were fixed, not retried blindly: GKG fixtures used invalid record IDs (rows went to
quarantine; the fixture now asserts every row is accepted), and a cache leak (a canonical-table write re-caches
dependent cached plans, which then no longer matched `unpersist`; cached frames are now released before the MERGE).
`test_occurrence_native` (Postgres JDBC catalog) and `processing.bprime_local` (Kafka) were not run.

Changed existing tests: `test_adr004` and `test_occurrence_native` compare `payload_hash` instead of the removed
`equality_payload` (same assertion); `test_silver_input_lifecycle` asserts the ADR-010 lifecycle (input cached through
canonical steps, nothing cached after the operation) instead of C3's early release, and inserts a thin row in the
retire probe.

## 5. Performance: old (1fa4e6f) vs new on identical input

Workload: real registered Bronze, 2026-12-10 00:00–01:45 UTC, 8 quarter-hour slots × 6 feeds = 48 archives,
88.1 MB compressed, 283.1 MB expanded, 68,319 source rows (68,314 observations, 5 quarantined); canonical
events 16,606, mentions 30,964, gkg 20,743. Laptop (Ryzen 5 5500U, 6.8 GB RAM), Spark 4.1 `local[4]`, 3 GB driver,
8 shuffle partitions, Hadoop Iceberg catalog, same reader (`storage.normalize` per row). Each side's **actual**
production write path; one run each (n=1). Scripts: `.local-data/silver-thin-20261213/bench/`.

**Bulk (`Silver.apply`, the rebuild/M6 path, fresh namespace):**

| Metric | Old | New |
|---|---:|---:|
| Wall, apply | 79.5 s | 44.5 s |
| Steps: observations / quarantine / events / mentions / gkg | 10.9 / 0.8 / 6.7 / 5.5 / 28.9 s | 3.6 / 1.1 / 3.8 / 3.4 / 5.2 s |
| Task CPU | 96.0 s | 32.2 s |
| Shuffle written | 3,031.6 MB | 303.0 MB |
| Spill (memory / disk) | 0 / 0 | 0 / 0 |
| Peak JVM heap | 2,831.7 MB | 1,638.4 MB |
| Peak task execution memory | 470.8 MB | 52.7 MB |
| Failed tasks | 0 | 0 |
| `observations` bytes | 181.0 MB | 6.7 MB |
| Canonical bytes (events / mentions / gkg) | 3.9 / 6.6 / 162.1 MB | 2.2 / 4.5 / 79.2 MB |
| Total Silver bytes | 353.6 MB | 92.6 MB |
| Rows retrieved from Bronze | — | 0 |

**Incremental (`IncrementalSilver.apply_batch`; history = 7 slots in one batch, measured = the 8th slot):**

| Metric (measured batch only) | Old | New |
|---|---:|---:|
| Wall | 42.95 s | 19.59 s |
| Steps: observations / quarantine / events / mentions / gkg | 1.9 / 0.8 / 1.7 / 1.8 / 12.7 s | 0.6 / 0.5 / 1.9 / 2.0 / 2.7 s |
| Task CPU | 35.8 s | 10.4 s |
| Shuffle written | 959.4 MB | 67.5 MB |
| Spill | 0 | 0 |
| Peak JVM heap | 2,989.2 MB | 2,195.5 MB |
| Touched keys (events / mentions / gkg) | 1,595 / 3,715 / 2,431 | 1,595 / 3,715 / 2,431 |
| Bytes written by the batch | 20.9 MB | 0.8 MB |
| Rows retrieved from Bronze | — | 0 |

Input-metric caveat: Spark "input" also counts re-reads of cached blocks (the new path reads the cached batch more
often), so it is not a measure of historical rows scanned; the historical lookup still scans the dataset's thin index
(no locator partitioning, unchanged). The new path runs more small jobs (316 vs 185 stages in the measured batch).

**Output equivalence** (`bench/compare.py`, multiset `exceptAll` both ways on every column the new layout keeps;
observations: old rows projected to the thin columns): bulk and incremental — all five tables, **0 rows differ**,
equal row counts. Status counts equal (all VALID; 1 duplicate mention occurrence; no RECORD_ID_REUSED). This real
sample has no DISPUTED key or reuse: those paths are covered by the Spark tests only.

**Relation to the bulk assessment.** Its 77.0 s → 16.8 s and 2,231 MB → 7.4 MB were a prototype (fresh namespace,
plain appends, no MERGE, no conflict checks) on the R03 8-hour-slot set; those archives are no longer available, so it
was not rerun. The numbers above are the production write path on a different, similar-size input (88 MB vs 120 MB
compressed) and are not comparable to it row for row. The remaining shuffle (303 MB) comes mainly from the Iceberg
MERGE of canonical rows and the canonical step's joins; a fresh-namespace append path (assessment §5) would remove it
but is a separate change.

## 5b. End-to-end local M6 bootstrap on the new layout

Same harness, input and settings as the last old-code baseline (`.local-data/m6-opt-20261213/harness`, run
`final-v2-97dd5f3e`, artifact `97dd5f3e…`): production `storage.bootstrap` (freeze → Silver → Gold → validation)
on the real 8-slot P11 input, `local[4]`, memory-scaled profile, zstd, local PostgreSQL + SeaweedFS. New run
`thin-adr010` (artifact `0ff3e342…`, this branch), n=1.

| Check | Old (`final-v2-97dd5f3e`) | New (`thin-adr010`) |
|---|---|---|
| Bootstrap record | COMPLETE | COMPLETE |
| Runtime | 231.1 s | 208.0 s |
| Bootstrap validation (oracle windows/baselines/bursts, evidence, Gold receipts) | pass | pass |
| Gold digests: cells_distinct, cells_events, evidence, windows, baselines, bursts | — | **all 6 identical** to old |
| Silver row counts: observations 55,817 / quarantine 3 / events 11,694 / mentions 25,873 / gkg 18,249 | — | identical |
| Silver digests | — | differ (schema change, expected); column equality shown in §5 on another input |

Digests: `.local-data/silver-thin-20261213/evidence/m6-local-thin-digests.json`. This is local evidence of
end-to-end analytical equivalence on the new layout; it is not the B′ Kafka qualification and not a cloud run.

## 6. GKG column pruning (§4 of the instruction): evaluated, not changed

- Consumers of canonical GKG columns: Gold reads `themes`, `persons`, `organizations`, `document_identifier`,
  `collection_id`, `source_name`, `observed_at`, `status`; serving reads `status`, `themes`. **`source_fields`** has no
  Gold, serving, dashboard or quality consumer; its only reader is the reference oracle's equality comparison.
- The data model requires it: "All enhanced locations/offsets, tone, GCAM, translation and XML fields remain in
  `source_fields`; there is no lossy advanced normalization" (`docs/data/preliminary_data_model.md`). Removing it is a
  canonical contract change and is **not** part of ADR-010.
- Measured on the new bulk output (same rows, same writer, `bench/gkg_prune.py`): canonical GKG 79.16 MB; without
  `source_fields` 4.25 MB, i.e. `source_fields` is **94.6 %** of canonical GKG bytes. This is separate from the
  thin-index saving above.
- Proposal at the time (needs an owner decision). **Decided and implemented later as ADR-011, see §9.**

## 7. Limitations, unverified behaviour, migration

- Not run: Kafka path qualification (`bprime_local`), stream completion against a real ledger, reference oracle
  against a real M6 namespace, cloud/GCS, `test_occurrence_native`, the bulk-Silver prototype tests (input missing).
- The prototypes in `prototypes/bulk_silver/` still reference `equality_payload` (outside production; unchanged).
- Locator partitioning remains unimplemented; the historical lookup scans the dataset's thin index.
- A detected collision or Bronze contradiction fails the operation after the observation append of that batch
  (canonical unchanged; operation FAILED).
- Bronze reads in production go through `Objects` (GCS); the tests and the benchmark replaced `Silver.fetch` with
  local readers, so the production retrieval (`Silver._bronze_fetch` / `source_rows`) is not exercised by any test;
  it reuses the archive-reading pattern of `archive_rows` (download, validate, enumerate rows).
- Migration: new namespaces only (ADR-010 §8). The frozen M6 batch `bpb_d901c1b3…` is bound to artifact `97dd5f3e…`;
  this change changes `artifact()`, so an M6 run on the new layout needs a new freeze and a new namespace.

## 8. Readiness

Implementation complete. Local M6 bootstrap on the new layout passes with Gold identical to the old code (§5b).
Remaining local qualification: the B′ Kafka harness (`processing.bprime_local`) and the reference oracle
(`processing.batch.reference`) on the new layout. **Not** ready for cloud qualification until those pass.

## 9. Step 2 (2026-12-13): GKG retention, local Bronze reader, bulk path

Sections 1–8 are the Thin Silver checkpoint (`f056358`) and its historical evidence (benchmarks and the local M6
bootstrap were **not** rerun). This section is the follow-up commit. Local tests only; no GCS, no cloud, no Kafka,
no M6 bootstrap, no reference oracle run; no infrastructure started.

**A. Canonical GKG field retention ([ADR-011](../architecture/adr/ADR-011-canonical-gkg-field-retention.md)).**
Canonical `gkg.source_fields` keeps 27 positions; 14 are retained (identity/provenance 0–4; base labels 7, 11, 13;
enhanced theme/person/organization offsets 8, 12, 14; locations 9, 10; all names 23), 13 are null (counts 5, 6;
tone 15; enhanced dates 16; GCAM 17; images/embeds 18–21; quotations 22; amounts 24; translation info 25; extras
XML 26). Reasons per field in ADR-011. `payload_hash`/`business_key` still cover all 27 fields; Bronze keeps them;
provenance columns reconstruct the original row. A repeated GKG hash is now confirmed against a Bronze-derived prior
occurrence (the canonical row no longer holds the full vector).
Measured storage effect (`bench/gkg_retention.py`, real registered Bronze through the local reader, 2 slots = 4
GKG archives, 21.8 MB compressed, 5,336 canonical rows, same rows and writer): canonical GKG **21.16 MB → 4.68 MB
(−77.9 %)**. This is separate from, and in addition to, the thin-index saving in §5.

**B. Local read-only GCS Bronze reader.** `Settings.local_bronze_root` (`M04_LOCAL_BRONZE_ROOT`) makes
`storage.objects.Objects` map `gs://<bucket>/<key>` to `<root>/<bucket>/<key>`; every Bronze consumer (archive read,
targeted retrieval, completion proof, oracle) is unchanged. Only `gs://` is mapped (any other scheme is refused); the
reader is read-only (create refused), creates no client and reads no credential, enforces the same size limit,
size and SHA-256 verification as the GCS reader, and rejects paths resolving outside the root (`..`, symlinks).

**C. Bulk Silver path (`Silver.ingest` → `Silver.apply`, archive input).**
1. Operation record: `skipped_versions`, `input_versions`, a `lifecycle` list (PENDING, RETRY with the prior state,
   COMPLETE, or the failure state and error), alongside the existing receipts, `counts`, `canonical_counts`,
   `bronze_rows` and commit semantics (`_step` receipts, UNRESOLVED on uncertain writes) unchanged.
2. Duplicate-ingestion protection: file versions already present in `observations` or `quarantine` are skipped as a
   unit through a narrow anti-join on `file_version_id` (distinct `file_version_id` scan restricted to the batch's
   versions, broadcast). The skip set is fixed in the operation record at creation, so a retry does not treat its own
   commits as duplicates. Stream input keeps the row-level anti-join (versions land in parts there).
3. The `min(n, 2)` read cap is removed: default one read task per archive (each task streams one archive; concurrency
   is the cluster's cores); an explicit `partitions` still bounds it.
4. Defects found and fixed while testing: the version anti-join reordered columns and the quarantine append was
   positional (`i.*`) — the input keeps its column order and both appends now name their columns; targeted Bronze
   fetches were cached and never released — they now return a small uncached frame.

**Tests (all local, `.local-data/silver-thin-20261213/evidence/`):**

| Command | Result |
|---|---|
| `python -B -m unittest discover -s tests` | 669 run, OK, 123 skipped (`offline-step2.log`) |
| `RUN_LOCAL_BRONZE=1 M04_TEST_BRONZE_INPUT=… -m unittest -v tests.test_storage_local_bronze` | 7/7 OK; 1 test reads a real registered slot (6 archives): every row, row order, provenance, tampered SHA-256 refused |
| `RUN_SILVER_BULK_LOCAL=1 M04_TEST_BRONZE_INPUT=… -m unittest -v tests.test_silver_bulk_local` | 3/3 OK (`bulk-local-run3.log`): real Bronze, one read task per archive, receipts and lifecycle, skipped versions, retries after uncertain observations/gkg commits with owner release, oracle equality on all columns |
| `RUN_SILVER_THIN=1 … tests.test_silver_thin_index` | 16/16 OK (`thin-tests-run5.log`; +GKG retention, +repeated GKG via Bronze, +archive skip with quarantine) |
| `RUN_SILVER_LIFECYCLE=1 … tests.test_silver_input_lifecycle` | 5/5 OK |
| `RUN_ADR004_SPARK=1` / `RUN_REMEDIATION_SPARK=1` (discover) | 8/8 OK / 3/3 OK |

Earlier failed runs of the bulk suite (`bulk-local-run1/2.log`) are kept: a missing owner release in the retry test
(the recovery procedure requires it), then a driver OOM caused by the test's driver-side reference rows and the
uncached-fetch leak above; both fixed before the passing run.

**Not run** (out of scope by instruction): M6 bootstrap, B′ Kafka harness, M06 reference oracle, GCS/cloud,
`test_occurrence_native` (PostgreSQL), the bulk-prototype tests (their R03 input no longer exists). The production
GCS reader was not exercised; local-reader tests do not qualify GCS.

**S3 references (reported, not changed):** `storage/config.py` (defaults `warehouse='s3://…'`, `bronze_scheme='s3'`,
validation accepts s3), `storage/objects.py` (boto3 S3 client path, `location(..., scheme='s3')`), `storage/spark.py`
(Iceberg `S3FileIO` for an S3 warehouse), `storage/diagnose_s3.py`, `storage/acceptance.py`, `processing/reconcile_local.py`,
and deployment modules (`kubernetes.py`, `initialize.py`, `material.py`, `settings.py`, `qualify_storage.py`,
`runtime.py`, `telemetry.py`, others) for the SeaweedFS/S3 path that the cluster still runs.

**Readiness after Step 2:** implementation and local evidence complete; still **not** qualified for cloud. Remaining
before cloud qualification (each needs approval): B′ Kafka harness, M06 reference oracle and an M6 bootstrap on the new
layout with GCS Bronze.
