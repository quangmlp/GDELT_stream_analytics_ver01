# Gold core, A14 + qrev, and content hash v2: local verification (2026-12-13)

**Update (2026-12-13, second owner instruction):** merge-on-read deletes with bounded compaction, purge of the work
namespace, persistence mode `lean` (ADR-009 O1 scope extension), and the M6 bootstrap's Gold stage switched to the
core. See §5 (changes, guarantees, tests) and §6 (real-data smoke). §1–§4 describe the first commit (`c8e1124`).

**Scope (owner instructions of 2026-12-13):** ADR-009 O2 v2 adoption with version dispatch (committed `2cb5f25`);
A14 + `qrev` for `m05-v3` only; the standalone Gold core on Iceberg (`storage/gold_core.py`). Local only: Hadoop
catalog on the local file system, in-memory control and manifest store. No M6 bootstrap, Kafka, serving publication,
GKE or GCS run. `Gold.compute` (the oracle), the legacy `dense-v1` path and the serving boundary are unchanged.

## 1. What changed

| Area | Change |
|---|---|
| `storage/gold.py` | `WINDOW_SCHEMA_V3` / `SCHEMAS_V3`: `m05-v3` windows without `sources`/`evidence`. `SCHEMAS` and `class Gold` unchanged |
| `storage/gold_cells.py` | `qrev_value` / `quarter_revisions` / `with_qrev` (content-addressed quarter revision); `coordinates` (A05 coordinate cells as their own grain) |
| `storage/gold_assembly.py` | windows output in `SCHEMAS_V3`; optional stored coordinate cells; `evidence_table` carries `qrev` |
| `storage/bootstrap.py` (M6) | windows persisted in `SCHEMAS_V3`; evidence with `qrev`; oracle comparison drops the arrays and checks they are redundant (`ARRAYS_NOT_REDUNDANT`). Not rerun |
| `storage/gold_core.py` | new: `GoldCore.run(SilverSnapshot, Q*)` for bulk and incremental Gold; 8 Iceberg tables (`occ`, `evidence`, `cells_distinct`, `cells_event_counts`, `cells_event_coords`, `windows`, `baselines`, `bursts`); receipted DELETE/INSERT per table with explicit layout; committed-snapshot verification; `gdelt-gold-core-v1` manifest; atomic head swap; rollback of abandoned or rejected writes; evidence retention for pinned releases |
| `prototypes/replay/qualify.py` | comparison accepts `m05-v3` windows without arrays |

Design notes: [window computation §3](../architecture/window_computation.md#3-gold-tables-iceberg-on-gcs-gold-namespace).

## 2. Guarantees and what enforces them

| Guarantee | Enforced by | Test |
|---|---|---|
| Core output = oracle `Gold.compute` (`m05-v2`, `m05-v3`), every shared column | exact multiset comparison on 9 boundary ends | `test_bulk_equals_oracle_and_evidence_drill_down` |
| Dropped arrays lose nothing | A03/A04 drill-down rebuilt from the pinned evidence = oracle arrays; every other oracle array empty or (A05 coordinate) equal to the dimension | same; `tests/test_gold_assembly.py` |
| Incremental = bulk | bulk(A) + incremental(B, Q*) equals a fresh bulk(B) on all 8 tables (v2 digest, `generation_id` excluded) | `test_incremental_equals_bulk` |
| Stored = computed | per table: committed scope rows equal the materialized candidate (count + v2 lanes); a writer that stores other rows is refused and the head does not move | `test_writer_storing_other_rows_is_detected` |
| Receipts identify content | manifest hash of every table = full v2 pass over its pinned snapshot; `serving.source.verify_outputs` accepts the manifest | `test_bulk_equals_oracle_and_evidence_drill_down` |
| Crash safety, no repeated commit | a crash after every DELETE, INSERT and verification step and after the manifest, each followed by resume; one INSERT snapshot per table and publication; result equals an uninterrupted run | `test_crash_after_every_step_then_resume` |
| Retry after an accepted swap | the request identity (independent of the head) returns the accepted publication | `test_crash_after_head_swap_is_idempotent` |
| One writer, atomic visibility | a second publication is refused while one is unfinished; `abandon` + rollback to the head's snapshots; a stale head is rejected and rolled back next time | `test_concurrent_publication_refused_then_abandon_rolls_back`, `test_stale_head_is_rejected_and_rolled_back_next_time` |
| Evidence retention | old quarter revisions stay while a retained release pins them, readers of the new head never see them, and they are removed once unpinned | `test_evidence_retention_follows_pinned_releases` |
| Explicit layout | at most one file per day partition (q tables) and per day and width (outputs) per commit | `test_bulk_equals_oracle_and_evidence_drill_down` |

## 3. Limits

- Quality policy `m05-v2` only: `m05-v1` quality flags are global, not slot-incremental.
- All three widths are recomputed for every affected end (A12 independent widths not yet exploited); `occ` and cells
  retention are not implemented; Iceberg snapshot expiry is not run.
- The M6 bootstrap still uses its own Gold stage; it is not switched to the core, and its changed code was not rerun.
- Synthetic data only; no performance measurement of the core; no GCS run.

## 4. Tests run (2026-12-13, all pass; logs in `.local-data/gold-digest-20261213/logs/`)

| Suite | Result |
|---|---|
| `RUN_GOLD_CORE=1 tests.test_gold_core` | 8 OK (404 s) |
| `RUN_REPLAY_SPARK=1 tests.test_gold_assembly tests.test_replay_cells_gold tests.test_gold_cells` | 14 OK, 5 skipped (other opt-ins) |
| `RUN_M05_SPARK=1 discover -s tests -p 'test_gold*.py'` (oracle, digest v1/v2, quality, assembly interface) | 75 OK, 11 skipped |
| `discover -s tests` (default offline) | 687 OK, 131 skipped |
| `discover -s serving/tests -t .` | 50 OK, 2 skipped |

## 5. Merge-on-read, compaction, work purge, `lean`, M6 wiring

| Area | Change |
|---|---|
| `storage/gold_core.py` | `write.delete/update/merge.mode=merge-on-read`; outputs partitioned by `(days(window_end), width_minutes)`, rows clustered by partition inside each write task; tagged, verified bin-pack compaction (`<table>:compact`) of every day with a partition above `max_files_per_partition` (default 16, owner decision 2026-12-13; the compaction tests use 2–3) data plus delete files; `<namespace>_work` purged when a publication is accepted, rejected or abandoned; `mode='lean'` (first publication of a namespace only); the manifest records `persistence_mode` and `compactions` |
| `storage/bootstrap.py` | stage GOLD = `GoldCore.run` (Q* = every quarter of [start, W), clock W) into a fresh namespace; spec `gold_mode` (`lean` default, `full`) and `gold_files_per_day`; validation checks the head = this publication and reconciles the oracle against `GoldCore.read()`; the old per-table `_persist` path and its 6-table layout are removed |
| `processing/bootstrap_local.py` | fault points follow the core (`GOLD:windows:verified`, `GOLD:accepted`); reproducibility compares the 8 core tables |

| Guarantee | Enforced by | Test |
|---|---|---|
| A DELETE never rewrites data files | merge-on-read: position delete files only | `test_incremental_deletes_are_merge_on_read_and_layout_stays_bounded` |
| Files per partition bounded | after every publication, data plus delete files per partition ≤ `max_files_per_partition`; one file per partition after a bulk | same; `test_bulk_equals_oracle_and_evidence_drill_down` |
| Compaction preserves content | v2 lanes of the compacted days equal before and after; tagged commit found again on retry; crash after compaction then resume | `test_crash_after_every_step_then_resume` (`max_files_per_partition=2`) |
| No work-table leftovers | work namespace absent after accepted, rejected and abandoned publications; kept after a crash for the retry | crash, abandon, stale-head and layout tests |
| `lean` = `full` | equal content on all 8 tables (equal manifest hashes for the tables without `generation_id`) | `test_lean_bulk_equals_full_and_is_refused_for_incremental` |
| `lean` count checks | Observation count = INSERT `added-records` = committed scope count; rows added or dropped after counting refused, head unchanged | `test_lean_detects_rows_added_or_dropped_after_counting` |
| `lean` residual risk (ADR-009 O1) | a count-preserving value change is accepted by `lean`, refused by `full` | `test_lean_does_not_detect_a_count_preserving_value_change_full_does` |
| `lean` crash safety | crash at every reached step (including between the commit and its count receipt, which is recounted), then resume; one INSERT per table | `test_lean_crash_after_every_step_then_resume` |
| `lean` only for the bulk | an incremental `lean` publication is refused; a retry of an accepted `lean` bulk returns it | same; `test_crash_after_head_swap_is_idempotent` |
| M6 wiring | `Bootstrap.gold` publishes through the core (`lean`), resumes after a crash at `GOLD:windows:verified`, refuses a namespace with a head; `reconcile` passes; result equals a direct core bulk | `test_m6_bootstrap_gold_stage_publishes_through_the_core` |

Limits: the M6 service harness (`processing/bootstrap_local.py`: PostgreSQL, SeaweedFS) was updated but **not rerun**;
the M6 wiring was exercised with in-memory control and stubbed inventory/coverage only. Compaction rewrites a whole
day once its bound is reached (with 4, every second or third publication touching a day; the default is 16, owner
decision 2026-12-13); the threshold is not measured at 28-day scale. Snapshot expiry is still not run.

## 6. Real-data smoke (local, 2026-12-13)

Input: 8 real Bronze slots of 2026-12-10 00:00–01:45 (48 archives, 88.1 MB compressed; the R03 audit set is not on
this machine). `local[4]`, 3 GB driver, local Hadoop catalog. Scripts and raw results:
`.local-data/gold-core-smoke-20261213/` (`smoke2.py` → `run2/smoke.jsonl`, `smoke3.py` → `run2/smoke3.jsonl`).

| Gold publication | Mode | Seconds | Peak RSS |
|---|---|---:|---:|
| bulk, 6 slots | full | 85.5 | 3.1 GB |
| incremental, +2 slots | full | 49.9 | 4.5 GB |
| bulk, 8 slots | full | 92.7 | 4.6 GB |
| bulk, 8 slots, through `Bootstrap.gold` (M6) | lean | 66.6 | 4.6 GB |

- Correctness: incremental = full bulk8 = lean bulk8 on all 8 tables; full and lean manifest hashes equal for the 5
  tables without `generation_id`; `verify_outputs` passes for all three; M6 `reconcile` against `Gold.compute` at
  01:30 and 02:00: windows 255,140, baselines 153,755, bursts 153,755 rows, 0/0 differences; evidence drill-down
  206,383 rows exact; `ARRAYS_NOT_REDUNDANT` = 0.
- Work namespaces: none left after any publication (0 bytes; 36.7 MB before this change).
- Layout: bulk = 1 data file per partition (day; day and width for outputs), 0 delete files.
- Revision run (`smoke3.py`, republishing already published quarters as a late correction does): every DELETE
  added only position delete files (no data file rewritten); compaction (run with `max_files_per_partition=4`) triggered when a day exceeded 4 files and
  brought every partition back to 1 file; the final state equals the bulk on all 8 tables.
- Correction to the first smoke report: in that run the copy-on-write DELETEs removed nothing (the 2 new quarters
  and ends did not exist before); the second file per partition came from the INSERT, not from a rewrite. Delete
  amplification occurs only when published quarters are revised, which the revision run now covers.

Tests run for §5–§6 (logs in `.local-data/gold-core-smoke-20261213/logs2/`): `RUN_GOLD_CORE=1 tests.test_gold_core`
14 OK (691 s; 694 s after the default became 16); `tests.test_bootstrap` 10 OK; `discover -s tests` 693 OK, 137 skipped; `discover -s serving/tests -t .`
50 OK, 2 skipped; `compileall` of `storage`, `processing`, `serving` OK.
