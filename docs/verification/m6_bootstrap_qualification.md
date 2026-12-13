# M6 historical bootstrap: local qualification and cloud replay plan

**Date:** 2026-12-12. **Scope:** local implementation and tests, plus read-only cloud inspection. Nothing was acquired,
written to GCS, run on GKE or published.

**Status:** M6 bootstrap is **implemented and locally qualified on synthetic data, with a real-data run on the 8-slot
P11 sample**. It is **not cloud-qualified and not deployed**. Handoff to live streaming is not implemented (out of scope).

**Update 2026-12-13 (§10):** the Gold stage now publishes through the Gold core (`storage/gold_core.py`, `lean` by
default, ADR-009 O1 scope extension); the local service harness passes **16/16** on that code (commit `688e329`).
§2–§4 describe the 2026-12-12 Gold stage (6 tables, per-table persist), kept as history.

**Update 2026-12-13 (§14):** **cloud-qualified on the two-day dataset** on GKE (attempt f, image
`bprime-m6-20261213d`): bootstrap COMPLETE, oracle at the watermark 0 differences; R5 stopped after 1 of 32 ends by
owner decision.

Evidence: `.local-data/m6-local-20261212/`:
- `run5/result.json`: the synthetic qualification, 16/16 checks;
- `real3/result-recovered.json`: the real-data run;
- `real1-failed-seaweedfs-oom-silver-unresolved/`: an UNRESOLVED-operation case, see §5;
- `isolated-control-databases-export.json`;
- `tests/*.log`;
- failed attempts, kept with their reasons in the directory names.

## 1. Design basis (what M6 must do)

| Requirement | Source |
|---|---|
| Batch over `[W − 28 d, W)` from Bronze, never through Kafka | ADR-008 A4, A17; data flow §6 |
| Same transformation code as live: `normalize`, `canonical_sql`, cell builders, endpoint assembler | Data flow §6.2 |
| "Committed through W": every source `< W` is `HISTORICAL_COMMITTED` with commit evidence, or `MISSING` | Data flow §6.1 |
| Gates: ledger complete below `W`; first RANKED rows where data permit; reconciliation passes | Roadmap M6 |
| Serialized writer: no stream on the namespace during the bootstrap | Data flow §6.2 |
| Contracts: Silver schema and identities (ADR-004); Gold `m05-v2` quality and `m05-v3` output | ADR-007; window computation §5–§7 |

**Owned by M6:**
- inventory;
- frozen batch;
- Silver and Gold generation;
- validation;
- the completion record;
- the ledger rows below `W`.

**Not M6:**
- publishing slots `≥ W` and the stream's start offsets (handoff, M3/M4);
- serving (M5).

## 2. Implementation

`storage/bootstrap.py` (`python -m storage.bootstrap SPEC [--fault STAGE[:kill]] [--ivy DIR]`) provides one code path for any range. The two-day and 28-day ranges differ only in `start` and `watermark`.

| Stage | Existing contract reused | Durable evidence |
|---|---|---|
| PREPARED | `Coverage` selection, which must equal `[start, W)` exactly. Every expected source must be REGISTERED or EMPTY (one bound version) or MISSING / REJECTED (with evidence); EXPECTED and UNAVAILABLE block. Then `Bronze.freeze` under the ingestion role | Batch manifest (versions, code revision, artifact digest, selection revision); plan in `heads['bootstrap:<id>']` |
| SILVER | `Silver.ingest`: Bronze archives read directly, `normalize`, full `canonical_sql`. Tables are pre-created with the B′ merge-on-read properties | Operation receipts (Iceberg snapshot properties); namespace head |
| GOLD | `gold_assembly.build_cells` / `compute` / `evidence_table`, for every end in `(start, W]`. Intermediates go to Iceberg in `<gold>_work` | Receipted commits of `cells_distinct`, `cells_events`, `evidence`, `windows`, `baselines`, `bursts`, each with a `logical_digest` |
| VALIDATED | See the list after this table | `validation` in the record |
| COMPLETE | One PostgreSQL transaction: the record and, if `ledger_id` is set, `HISTORICAL_COMMITTED` / `MISSING` ledger rows | `require_complete()` is the only accessor a handoff may use |

The VALIDATED stage checks:
- **Silver accounting** per version: rows = distinct row numbers = maximum row number, minimum 1; valid-empty versions have no rows; no foreign versions.
- **Canonical keys** are unique.
- **Receipts** are on the table lineage, and **no write happened after a receipt**.
- **Oracle reconciliation:** `Gold.compute` at the spec's oracle ends, same Silver snapshot and coverage, exact multiset with the A03/A04 arrays masked; the window computation §9 tolerance is the fallback.
- **Evidence reconstruction** (G9).

**Safety properties:**
- **Fresh namespaces only.** A namespace holding rows without this generation's receipts is refused.
- **Resume from durable state.** Rerunning with the same spec continues from the recorded stage. Iceberg steps resume through receipts or snapshot evidence.
- **Spec immutability.** A spec change, or a code change after the freeze (artifact digest), is refused.
- **Ownership.** The persistent `canonical` owner is held for Silver, Gold and completion, as `Gold.run` does.
- **Nothing is published or activated.**

**Other changes:**
- `Silver.ingest(partitions=…)`: optional reader parallelism. The legacy default (≤ 2 tasks) is unchanged, and the operation identity doesn't depend on it.
- `storage/sql/bprime-ledger.sql`: the slot ledger of data flow §3, with `HISTORICAL_COMMITTED` as a terminal insert state and INSERT for the canonical role. The incremental path's stream batch markers are not part of M6.
- `storage/bprime_tables.py`: the B′ Silver table definition (`initialize_silver`): merge-on-read tables partitioned by `days(observed_at)`. It is the single definition for every B′ Silver writer, so a later incremental writer creates identical tables.
- Harness helpers (`Checks`, `cpu_seconds`, `rss_mb`, `dir_bytes`) are in `processing/qualification.py`. The harnesses use the synthetic archive generator `processing/bprime_fixtures.py`.
- **Fingerprint.** This change set adds and changes files under `storage/` and `processing/`, which `artifact()` hashes. As in [M1 qualification §7](m1_qualification.md#7-code-fingerprint-and-the-r1-rerun-from-the-commit-content), Silver batches frozen with earlier code are refused by `Silver.ingest` and `Silver.apply`: process them with their pinned code or freeze a new batch. The bootstrap freezes its own batch at PREPARED, so a code change between freeze and completion is refused as well (spec immutability, above).

**Deviation (inherited from M1):** `windows` keeps the `sources` / `evidence` columns. They are empty for the
by-reference A03 and A04 rows; dropping the columns is an M5 change.

## 3. Local tests and results

**Environment:**
- local containers: PostgreSQL 16.10, SeaweedFS 4.53 (S3 Bronze and warehouse), the Iceberg JDBC catalog;
- runtime: Spark 4.1.3 `local[4]`, Python 3.14.4, **pinned JDK 17.0.21.0.3+1** unpacked from the A1-qualified packages, because the laptop's JDK had drifted to 17.0.21.1;
- **isolation:** each run uses a fresh control database `m6_<key>` with the standard migrations, so test operations can't touch or be blocked by the shared local control state.

| Command | Result |
|---|---|
| `python -m processing.bootstrap_local RUN IVY` (synthetic, 26 h range = 104 slots, 624 expected sources) | **16/16 PASS** (run5, 421 s) |
| `python -m processing.bootstrap_real RUN IVY` (real P11 Bronze, 8 slots, 48 files) | COMPLETE; all validation checks pass (real3) |
| `python -m unittest tests.test_bootstrap` | 10 OK |
| `python -m processing.bootstrap_local RUN IVY`, rerun on the commit content (HEAD plus this change set only, 2026-12-12) | **16/16 PASS**, same checks and details as run5 except the random test dates (`.local-data/c3-verify-20261212/m6-run/`, 432 s) |
| Default suite, clean environment: `python -m unittest discover -s tests` | **612 OK, 95 skipped** (`tests/default-suite.log`) |
| `python -m compileall storage processing ingestion deployment serving` | OK |
| Red checks on file copies, restored byte-identical: UNAVAILABLE treated as terminal; offsets check removed from `consumable` | Each caught (1 failure each) |

**Invalid runs, kept and labelled.** The default suite with `.local-data/m04.env` sourced gave 12 environment-induced
failures in `test_ingestion` and `test_publication`; both modules pass in a clean environment. One mistaken `-t .`
invocation is also kept.

**Synthetic scenario (run5):**

| Case | Result |
|---|---|
| Invalid archive | Refused by Bronze validation, recorded REJECTED |
| Two registered versions of one source | Reconciliation refuses ("Ambiguous"). The bootstrap refuses the non-terminal inventory before writing anything (no batch). After an explicit resolution the inventory is terminal: 105 REGISTERED, 1 EMPTY, 517 MISSING, 1 REJECTED |
| External SIGKILL while Silver reads Bronze | No commit; operation RUNNING, no receipts; record not COMPLETE |
| Kill between the observations commit and its receipt | Receipts empty; the commit exists only as snapshot evidence. The resume found it and did not duplicate |
| Kill after Gold `windows` | Receipts for cells_distinct, cells_events, evidence, windows; resumed from them |
| Kill after validation, before completion | Stage VALIDATED, `require_complete` refuses |
| Final resume | COMPLETE. Oracle at **all 104 ends** (`m05-v2`, `m05-v3`): windows 26,901, baselines 1,430, bursts 1,430, each 0/0 differences; evidence 0/0 |
| Ledger | 106 HISTORICAL_COMMITTED + 518 MISSING = 624 |
| Rerun of a COMPLETE bootstrap | No-op; record unchanged |
| Independent second bootstrap, same inventory | Identical `logical_digest` for all 5 Silver tables (ingestion clock excluded) and all 6 Gold tables (generation id excluded) |
| A row appended to `windows` after its receipt | Validation fails (`gold_unchanged_since_receipt`), state FAILED, `require_complete` refuses |

**Real data (real3, P11 = 2026-12-10 01:45–03:45, `m05-v2`):**
- **Silver:** 55,817 accepted + 3 INVALID_UTF8 quarantined, equal to R1.
- **Gold:** windows 712,461, baselines 458,534, bursts 458,534, evidence 572,568, cells_distinct 91,205, cells_events 2,181.
- **Oracle at the watermark end 03:45:** windows 118,051, baselines 74,288, bursts 74,288, each 0/0; evidence 0/0. Quality-complete is 52,192 of 118,051, **exactly R1's independently checked `m05-v2` result for 03:45**.

### What this does and does not qualify

- **Synthetic `m05-v2`:** the full-range reconciliation passed.
- **Real `m05-v2`:** one endpoint (03:45 on P11) equals the oracle. That is **not** the outstanding M1 real-data `m05-v2` comparison (R5, 32 endpoints), and not real-data rule (b)/(c) qualification: P11 has 0 DISPUTED rows.
- **M1 dependencies remain as recorded** in the [M1 qualification](m1_qualification.md):
  - `m05-v1` endpoints 26–31;
  - `m05-v2` on real data;
  - rules (b)/(c) on real data;
  - the per-dataset §7.5 assumption.

  M6 relies on the assembler only together with its own oracle reconciliation at the bootstrap's oracle ends. A bootstrap whose reconciliation fails is never COMPLETE.

## 4. Local resource measurements (not cloud measurements)

| Run | Input | Wall time | Spark totals | Process |
|---|---|---|---|---|
| Synthetic B (clean) | 106 small sources | startup 5 s, Silver 25 s, Gold 27 s, validation 21 s | — | Peak RSS 3.2 GB (`local[4]`, driver and executors in one JVM); scratch peak 167 MB |
| Real P11 (real3) | 48 files, 78.9 MB compressed, 252.8 MB expanded | startup 9 s, Silver 126 s, Gold 82 s, validation (1 end) 42 s | 1,227 tasks; input read 8.5 GB; shuffle write 4.07 GB; memory spill 2.28 GB; disk spill 0.39 GB; max task peak execution memory 470 MB | Driver 2g |

Shuffle written was about 52× the compressed Bronze input on real data: Iceberg re-reads, full canonical, cells and assembly.

## 5. Findings

1. **The unfinished-operation guard is global by design, not a defect.**
   - One control database is one canonical authority: deployment design §4.1, "independent concurrent experiments require isolated control/catalog state"; the runbook requires "no unreconciled prior operation".
   - The earlier block came from my incremental harness running inside the shared local control database. It affects that local database and the legacy path there, not M6 in the cloud: the cluster has 0 unfinished operations and the canonical owner is STOPPED.
   - The M6 harness uses isolated databases. The stale incremental test operation (run3, namespace `bp_00c3af1f32`) is left in place as evidence. Its contract recovery is rerunning the same operation on its checkpoint; not done, as instructed.
2. **An UNRESOLVED Silver operation had no recovery procedure (M6 blocker class). Resolved locally 2026-12-12, see §9.**
   - In real1, local SeaweedFS was OOM-killed at its 512 MiB limit during the `gkg` canonical commit. The operation became UNRESOLVED.
   - `Silver._step` then refuses to retry "for explicit repair", but no repair command exists.
   - In the cloud, a transient GCS failure during a Silver commit would leave the bootstrap stuck and, through the global guard, block all canonical work in the domain.
   - **Proposal, not implemented:** a reviewed `reconcile-operation` command.
     - It runs only with a stopped owner and a dead writer.
     - It proves that **no** snapshot carrying the operation and step properties exists in the table's whole snapshot list. Iceberg commits are atomic, and the properties are part of the commit.
     - It then moves UNRESOLVED back to retryable, with the evidence appended.
     - If a tagged snapshot exists, it records the receipt instead.
   - Tests needed: a commit failure before the catalog swap, a commit that succeeded, a snapshot on an abandoned branch.
3. **The documented roles couldn't run `resolve-source`** (pre-existing). **Resolved 2026-12-12, see §9.**
   - The canonical role lacks INSERT on `sources`, which `INSERT … ON CONFLICT DO UPDATE` needs; the ingestion role lacks `dirty`.
   - The test ran the resolution as the schema owner. A grant change needs approval.
4. **Iceberg catalog cache staleness** in a long-running session (found on the incremental path). The bootstrap session also sets `spark.sql.catalog.lake.cache-enabled=false`.
5. **`snapshot-id` reads** are no longer accepted by Iceberg 1.12 (`versionAsOf` is). Fixed in the new code.
6. **`<gold>_work` intermediates** are left after COMPLETE. They should be purged after completion: a follow-up, a storage cost only. **Resolved 2026-12-13:** the Gold core purges its work namespace when a publication is terminal (§10).
7. **Local JDK drift:** 17.0.21.1 on the laptop against the pinned 17.0.21.0.3. The runtime check fails closed, as designed.

## 6. Cloud capacity (read-only, 2026-12-12)

| Item | Value |
|---|---|
| Nodes | 2 × e2-standard-4, 3.92 CPU and 13.0 GiB allocatable each |
| Requested CPU / memory | rh0f 3.57 CPU, 11.1 GiB; sjd9 3.18 CPU, 8.4 GiB. Actual use is low (0.41 / 0.25 CPU) |
| Ephemeral storage requested | 17 of 17.5 GiB per node (spark-workers, 17Gi each) |
| Spark | 2 workers × 2 cores, 8 GiB executor memory in total; worker containers request 2 CPU / 6Gi, limit 8Gi; `scratch` emptyDir 20Gi |
| Driver profile (`gdelt-config`) | Request 500m / 4Gi, limit 2 / 6Gi. **Fits only on sjd9** (≈ 0.74 CPU, 4.5 GiB free by requests) |
| Control database | 0 unfinished operations, canonical owner STOPPED, no `requires_rebuild` |
| Quotas | CPUs 8 of 12, SSD 240 of 250 GB. No extra node is approved |

**Driver scheduling.** The driver profile requests no ephemeral storage, so the 17Gi worker requests don't block it.
It must keep its local temporary data small: no shuffle runs on the driver. The driver does read the stage-1
inventory and Bronze manifests and runs the oracle comparison's collect-free plans.

**Scratch: keep the current configuration; don't reduce it.**
- At 8Gi, the X3 real-data build (same 96 Bronze slots, chunked full canonical: 82.9 GB shuffle, 39.3 GB spill) evicted the workers 5 times.
- With the owner-approved 20Gi emptyDir and 17Gi request, the X3 bench peaked at 14.0 GiB of `/work` with no eviction.
- Locally, M6 Silver is one canonical pass rather than 12, which lowers shuffle. But real data showed a 52× shuffle-to-Bronze ratio, and the two-day Bronze is 2.73 GB.
- There's no evidence that 8Gi is safe, and lowering the request isn't needed to schedule the driver. **Recommendation: keep the 20Gi emptyDir and 17Gi request for the two-day run, and measure the per-worker peak.**

**Executor memory risk.** The X3 bench executor ran out of memory at the worker's 8Gi limit inside `Gold.compute`.
Therefore: `oracle_ends = 'watermark'` (one end) for the cloud run, `spark.sql.shuffle.partitions` ≥ 16, and the
bootstrap as the only Spark application.

**Kafka** is not used by M6. Its 5.5 GB free against a live-retention estimate of at least 13 GB stays a separate
prerequisite for continuous live operation.

## 7. Two-day dataset (2026-12-10 00:00 → 2026-12-12 00:00 UTC)

| Item | Value (read-only) |
|---|---|
| Upstream (master file lists, range read of the tail) | 1,152 of 1,152 files listed; 192 of 192 slots complete; 2.73 GB |
| Already in GCS Bronze | 576 objects = 96 contiguous complete slots, 2026-12-10 01:45 → 2026-12-11 01:30; one version each; all 576 REGISTERED in the cluster control database |
| To acquire | 576 files (96 slots: 12-10 00:00–01:30 and 12-11 01:45 → 12-12 00:00), **1.33 GB** |
| Temporary acquisition storage | Landing on the epoch PVC (7.98 GiB free). The supervisor prunes promoted landing files |
| Bronze contract | Standard fixed keys, create-only, PostgreSQL registration. The existing 576 versions are reused. A source whose upstream MD5 differs from the registered version becomes a second version and blocks the bootstrap until explicitly resolved |
| Auditable inventory | A `Coverage` selection `[2026-12-10T00:00Z, 2026-12-12T00:00Z)`, reconciled against Bronze after acquisition. Its revision and the frozen batch manifest are bound into the bootstrap record |

## 8. Cloud replay plan (two days, not executed)

1. **Revision.** Use the commit that contains the M6 code. Build an image on the A1 parent under the packaging rule, push it, verify the pull, and record the digest. No current image contains this code.
2. **Acquisition.** Run the standard acquisition Job for the 96 missing slots into the fixed Bronze paths. Create the `Coverage` selection, reconcile it, and require 1,152 REGISTERED (or explicitly MISSING) sources.
3. **Outputs.** Fresh namespaces `m6s_2d_<id>` (Silver) and `m6g_2d_<id>` (Gold) in catalog `iceberg_bprime`, warehouse `gs://gdelt-a9-lake-ebef9616/warehouse`. No `ledger_id` in the first run, so no control-schema migration is needed; the ledger rows come with the handoff work.
4. **Spec.** `m05-v2`, `m05-v3`, `oracle_ends: 'watermark'`, `partitions: 16`. `BPRIME_EVENT_LOG` on a GCS or PVC path for stage metrics.
5. **Resources.**
   - The driver Job uses the existing driver profile (500m / 4Gi), pinned to sjd9, with no ephemeral request and `spark.driver.memory=3g`.
   - Executors: both workers, 2 cores each.
   - No other Spark application runs, the incremental stream included.
6. **Monitoring.** Spark REST stage metrics (shuffle, spill, skew); node ephemeral free space and worker `/work`; container memory; per-stage timings in the record.
7. **Abort criteria.** Node ephemeral free space below 2 GiB, a worker eviction, or an executor running out of memory. The bootstrap stays non-COMPLETE and resumes on rerun.
8. **Failure handling.**
   - **UNRESOLVED operation:** stop and report (finding 2).
   - **Crash:** after proving the driver is dead, release the owner explicitly, then rerun the same spec.
   - **Cleanup:** drop the `_work` namespace after COMPLETE. Keep the outputs until reviewed.
9. **Completion.** The record is COMPLETE with every check passing, and `require_complete` accepts it. Report row counts, receipts, timings, shuffle and spill, the scratch peak, GCS bytes and wall time.
10. **Scale-up.** Only if the two-day peaks leave headroom: 7 days, then 28 days (≈ 39 GB of Bronze, ≈ 2,688 ends). Size the shuffle from the two-day measurement first. **The two-day run does not demonstrate the 20–100 GB replay objective.**

## 9. Update 2026-12-12: UNRESOLVED reconciliation and source-resolution authorization

**Implemented:**
- `storage/reconcile.py` and `python -m storage reconcile-operation OP [--apply]`. Proof rules are in the
  [operations runbook](../../storage/docs/operations.md#reconcile-an-unresolved-silver-operation).
- `Control.update`, an UPDATE-only write, now used by `Bronze.resolve`.
- No grant changes and no new role. The global guard, `Silver._step`, the owner protocol and `storage/gold.py` are unchanged.

**How UNRESOLVED arises.** `Silver._step` marks a step RUNNING, executes the receipted SQL and then records the receipt.
Any exception in between makes the operation UNRESOLVED:
- an object-store, catalog or executor failure before or during the commit;
- a failure after the commit: a lost receipt, a failed desired-state check, or a fault hook.

A retry adopts a commit tagged with the operation's snapshot properties (acceptance C08). Without one it refuses.
That untagged case is the one reconciliation now proves: committed, not committed, or ambiguous.

**Authorization.**
- **resolve-source:** run by the canonical operator identity, as the CLI and runbook already specified. It previously
  failed because `Control.put` is an upsert, and PostgreSQL requires INSERT privilege for `INSERT … ON CONFLICT DO
  UPDATE`; the canonical role has only UPDATE on `sources` by design.
- **reconcile-operation:** same identity. `--apply` requires the persistent `canonical` owner, which the RLS policy
  limits to the canonical role.

**Qualification** (`python -m processing.reconcile_local RUN IVY`; evidence `.local-data/reconcile-local-20261212/`):
**25/25 PASS**. Each case ran in a fresh control database with real Spark, Iceberg (JDBC catalog) and S3, and the
Silver data and receipts were checked after recovery, not just the operation state.

| Case | Real failure | Result |
|---|---|---|
| C1 | The S3 store container was SIGKILLed while `observations` was RUNNING | UNRESOLVED, no receipts. `--apply` refused while the dead writer's owner marker was RUNNING. After release: retry refused ("Unknown commit…"); unrelated work refused by the guard. Classified NOT_COMMITTED; applied → FAILED; guard **still** refused unrelated work; resumed → COMPLETE. Repeated reconciliation a no-op. All 5 Silver tables equal a clean build of the same batch (`logical_digest`, every column; 83,406 observations, 166,612 quarantined); receipts on lineage and equal to the head. Guard lifts only after COMPLETE |
| C2 | Real `gkg` commit, then the receipt lost | UNRESOLVED without a gkg receipt. The CLI reported COMMITTED, and `--apply` → FAILED. The resume added no gkg snapshot (1 → 1) and no rows; Silver equals the clean build; receipts valid |
| C3 | Real `events` commit over a non-empty base, then rolled back; then the tagged snapshot expired | Both AMBIGUOUS (off the lineage; then the metadata log shows another current snapshot). Nothing applied, UNRESOLVED kept, resume refused, guard refused unrelated work |
| C4 | Two registered versions of one source | resolve-source: canonical allowed; ingestion and worker refused (InsufficientPrivilege). Reconcile `--apply` as ingestion refused (RLS on owners) |

Other checks:
- Proof-rule unit tests: `tests/test_reconcile.py`, 7 OK, including truncated history, a replaced table, two tags,
  a different input, receipts off the lineage, and records without pre-operation evidence.
- Red check: disabling the expiry rule is caught.
- **Not rerun on the commit content.** A rerun of `processing.reconcile_local` stopped before its first check: Bronze is create-only, and the harness writes fixed slot dates (2041-01-01 to 2041-04-01) that the first run already holds, with different archive bytes. Rerunning needs a fresh Bronze bucket or key-derived dates. Since the 25/25 run, `storage/reconcile.py` is byte-identical: its newer file time comes from the red check, which restored a copy taken after the run. The harness changed only its helper import, and its isolated databases no longer create the incremental `stream_batches` table, which no case uses. `tests/test_reconcile.py` passes on the commit content (7 OK). Evidence: `.local-data/c3-verify-20261212/reconcile-run.log`.
- Default suite, clean environment: **619 OK, 95 skipped**. compileall OK.

**Limits for a GCS run (not verified locally).**
- The proofs rely on Iceberg's atomic catalog commit and on snapshot properties being part of that commit. Those are
  catalog properties, the same for `GCSFileIO`, but GCS failure behaviour itself has not been exercised.
- `NOT_COMMITTED` needs the metadata log to reach back to the operation start; the default
  `write.metadata.previous-versions-max` is 100. Long-running operations on busy tables can become AMBIGUOUS instead.
  That is safe but needs escalation.
- An AMBIGUOUS operation still has no automatic resolution; that is by design.
- Snapshot expiry must not run on a namespace with an UNRESOLVED operation (runbook rule).
- Reconciling a bootstrap Silver operation leaves the bootstrap record FAILED. Rerunning the bootstrap spec resumes it;
  this follows from the C1 path but wasn't run as a separate bootstrap test.

## 10. Update 2026-12-13: Gold stage on the Gold core, local service harness 16/16

**Change (commit `688e329`, owner instructions of 2026-12-13).** Stage GOLD is the first (bulk) publication of
`GoldCore` into a fresh namespace: Q* = every quarter of `[start, W)`, clock `W`, every end in `(start, W]`.
- **Tables:** 8 (`occ`, `cells_distinct`, `cells_event_counts`, `cells_event_coords`, `evidence`, `windows`,
  `baselines`, `bursts`), a `gdelt-gold-core-v1` manifest and the namespace head.
- **Persistence:** spec `gold_mode`: `lean` (default; ADR-009 O1 scope extension) or `full`. Receipts are
  `multiset-sha256-sum-v2`.
- **Layout:** merge-on-read tables; outputs partitioned by (day, width); work namespace purged after publication.
- **Validation** adds: the Gold head is this publication. The oracle reconciliation reads `GoldCore.read()`.
- **Compatibility:** bootstrap records created before this change are refused (spec gains `gold_mode`); a fresh
  bootstrap is required (owner decision 2026-12-13).
- **Harness:** the Gold crash point is now `GOLD:windows:verified`; tamper stops at `GOLD:accepted`;
  reproducibility compares the 8 core tables.

**Run.**
- **Command:** `python -m processing.bootstrap_local RUN IVY`, run from the `silver-thin-index` worktree on commit
  `688e329`. Environment wrapper: `.local-data/m6-harness-20261213/env.sh` (local env file, pinned JDK 17.0.21.0.3,
  `local[2]` master).
- **Services and isolation:** local PostgreSQL 16.10 and SeaweedFS 4.53, started for the run and stopped
  afterwards; isolated control database `m6_fb22b360d7`, left in place.
- **Duration:** 421 s.
- **Evidence:** `.local-data/m6-harness-20261213/run1/result.json`, `run1.log`.

| Case | Result |
|---|---|
| Inventory: invalid archive; duplicate versions; non-terminal inventory refused before writing; terminal after resolution (105 REGISTERED, 1 EMPTY, 517 MISSING, 1 REJECTED) | PASS (4 checks) |
| External SIGKILL while Silver reads Bronze | PASS: no commit, never COMPLETE |
| Kill between the observations commit and its receipt | PASS: found again on resume, not duplicated |
| **Kill after Gold `windows` is verified** | PASS: Gold core publication PENDING with occ, cells_distinct, cells_event_counts, cells_event_coords, evidence, windows verified (not baselines/bursts); bootstrap stage SILVER; resumed |
| Kill after validation, before completion | PASS: stage VALIDATED, `require_complete` refuses |
| Final resume | PASS: COMPLETE; attempts NotReady, 4 crashes, COMPLETE |
| Oracle at **all 104 ends** (`m05-v2`, `m05-v3`) | PASS: windows 26,901, baselines 1,430, bursts 1,430 rows, 0/0 each; evidence drill-down 13,899 rows 0/0 |
| Ledger | PASS: 106 HISTORICAL_COMMITTED + 518 MISSING |
| `require_complete`; rerun of a COMPLETE bootstrap | PASS: accepted; no-op |
| Independent second bootstrap | PASS: COMPLETE; identical Silver (5 tables) and Gold (8 tables, generation id excluded) |
| **Row written after the Gold head was accepted** | PASS: validation fails `gold_unchanged_since_receipt`, state FAILED, handoff refused |

**Resources (clean bootstrap B, synthetic data, not a cloud measurement).**
- **Wall time:** startup 4.9 s, Silver 35.8 s, Gold 29.7 s, validation 20.6 s.
- **Peak RSS:** 3.4 GB.
- **CPU:** 314 s.
- **Scratch peak:** 188 MB.

**Other checks on the same code.**
- **Tests:** `RUN_GOLD_CORE=1 tests.test_gold_core` 14 OK; `tests.test_bootstrap` 10 OK; default suite 693 OK,
  137 skipped.
- **Real-data smoke** (8 real slots, Gold core lean via `Bootstrap.gold`, oracle 0/0 at 2 ends):
  [Gold core verification §6](gold_core.md#6-real-data-smoke-local-2026-12-13).

**Not qualified by this run.** Cloud execution (GKE, GCS, the JDBC catalog on Cloud SQL), real-data scale (two-day
or 28-day range), and the real-data `m05-v2` comparison R5.

## 11. Update 2026-12-13: `abandon-operation` (owner approval, option 1)

**Why.** Cloud attempt c left Silver operation `692ed782…` FAILED with 4 receipts (observations, quarantine,
events, mentions) in namespace `m6s_2d_20261213b`. Its bootstrap record `m6_2d_20261213b` is FAILED at PREPARED.
- FAILED is unfinished, so the global guard in `Silver.apply` blocks every new canonical operation.
- `retire-operation` only takes never-started operations.
- The batch was frozen with code that is no longer deployed, so the operation cannot be resumed on the new image.

**Command.** `python -m storage abandon-operation OP --reason TEXT [--apply]` (`storage/reconcile.py` `abandon`). It
reports by default and applies only when the rules hold:
- state FAILED (an UNRESOLVED operation must be reconciled first; a never-started PENDING operation is retired);
- the operation's namespace has no Silver head, so its partial tables were never visible;
- every receipt is the same table (UUID) with its snapshot still on the current lineage;
- no bootstrap record bound to its batch is COMPLETE.

**Applying.**
- Holds the persistent `canonical` owner. It can be acquired only after every previous owner was released, i.e.
  after the operator proved the old driver and tasks stopped.
- Re-reads the evidence, then in one transaction:
  - moves the operation FAILED → RETIRED (`retired.kind = ABANDONED`, with evidence and reason);
  - marks the bound bootstrap records FAILED with `abandoned_operation`, including a stale RUNNING one.
- Deletes nothing: the partial tables stay as evidence. Other operations and records are untouched.

**New guards.** `Silver.apply` refuses a RETIRED operation, and `Bootstrap.run` refuses an abandoned record.

**Tests.**
- `tests/test_abandon_operation.py`, 8 OK: rules, report-only, apply, unrelated record untouched, owner and reason
  required, a second apply refused, abandoned bootstrap refuses to resume.
- `RUN_SILVER_LIFECYCLE=1 tests.test_silver_input_lifecycle`, 6 OK, including a real-Iceberg case: a partial
  operation blocks new work → abandoned → its resume is refused → unrelated work completes.
- Default suite 701 OK, 138 skipped.

## 12. Update 2026-12-13: cloud attempt d Silver OOM, local reproduction and fix

**Cloud failure (attempt d, image `bprime-m6-20261213b`).**
- Executor `OutOfMemoryError: Java heap space` in `Silver._verify_repeats` (silver.py:651), in the canonical step after
  `events` (observations, quarantine and events had committed).
- The deduplicated input cached with `persist()` (MEMORY_AND_DISK, deserialized) had been evicted to disk. Reading it
  back unrolled each partition onto the 3 GiB heap ("Not enough space to cache rdd_21_11 … computed 419.3 MiB so
  far"). Not scratch: peak 2.9 of 20 GiB.
- **Root cause:** `Silver.ingest(partitions=16)` read 1,152 archives (2.73 GB compressed) in 16 tasks. With no
  duplicates `deduplicate` returns the input unshuffled, so the cached partitions were the reader partitions:
  about 170 MB compressed, 0.4–1.7 GB on the heap. `spark.sql.shuffle.partitions` = 64 cannot change that. Attempt b
  failed the same way.

**Fix (`storage/silver.py`).**
- `reader_groups`: archive-reader tasks are bin-packed by compressed size, at most `READ_TASK_BYTES` = 16 MiB each
  (an archive above it is one task). `partitions` can only raise parallelism. The operation identity and input digest
  are unchanged.
- The cached input, the step's observation scope and the existing canonical rows of the touched keys are persisted
  `DISK_ONLY`, so a cached block is streamed back from disk and never unrolled onto the heap.
- `_verify_repeats` already works on `(business_key, payload_hash)`. Its stage only read the wide cached input
  underneath, which the fix addresses.

**Local reproduction** (`.local-data/silver-oom-20261213/`: `repro.py`, `guard.py`, `heap.py`, `runs/*`).
- **Input:** real 2026-12-10 Bronze (sha256-verified copies), read by the production `Silver.ingest` through the
  local gs:// reader.
- **Memory:** one JVM with a 3 GiB heap and `local[2]` (2 task slots per 3 GiB, as a cloud executor); 64 shuffle
  partitions, zstd.
- **Metrics:** heap figures are peak executor metrics from the event log. "Unrolls" counts the "Not enough space to
  cache" events.

| Run | Code | Input | Reader tasks | State | Heap peak (MiB of 3,072) | Storage peak (MiB) | Unrolls (max MiB) | Seconds |
|---|---|---|---|---|---:|---:|---|---:|
| baseline-p2 | 95185e0 | 190 archives, 340 MB | 2 (cloud size, cache fits) | COMPLETE | 2,706 | 1,612 | 0 | 121 |
| baseline-p4-all | 95185e0 | 318 archives, 697 MB | 4 (cloud size) | COMPLETE | 2,870 | 1,640 | 55 (476) | 225 |
| baseline-p3-all | 95185e0 | same | 3 (1.4× cloud) | COMPLETE | 2,914 | 1,607 | 60 (769) | 256 |
| baseline-p2-all | 95185e0 | same | 2 (2× cloud) | COMPLETE | 2,943 | 1,658 | 29 (658) | 238 |
| fixed-p4-all | fix | same | size-bounded (`partitions=4`) | COMPLETE | 2,275 | 929 | 0 | 243 |
| fixed-p2-all | fix | same | size-bounded (`partitions=2`) | COMPLETE | 2,369 | 889 | 0 | 244 |

- The cloud mechanism reproduces at cloud partition size and above: storage memory fills, blocks are evicted, and
  partitions of 476–769 MiB are unrolled on the heap at 93–96% of the maximum. The single local JVM did not throw
  `OutOfMemoryError` (unlike the cloud executor).
- With the fix there is no unroll at either size, and the heap peak falls by 570–600 MiB.
- All six runs produce identical Silver: v2 digests of all 5 tables equal, 461,220 accepted, 78 quarantined.

**Tests** (logs in `.local-data/silver-oom-20261213/tests/`):
- `tests.test_silver_reader_groups`: 4 OK (new).
- Opt-in Silver suites:
  - `RUN_SILVER_LIFECYCLE=1 tests.test_silver_input_lifecycle`: 6 OK;
  - `RUN_SILVER_THIN=1 tests.test_silver_thin_index`: 16 OK;
  - `RUN_SILVER_BULK_LOCAL=1 tests.test_silver_bulk_local`: 3 OK, real Bronze; its reader-task assertion was
    updated from one task per archive to the size-bounded groups;
  - `RUN_LOCAL_BRONZE=1 tests.test_storage_local_bronze`: 7 OK.
- `RUN_GOLD_CORE=1 tests.test_gold_core`: 14 OK, including the M6 wiring test.
- Default suite: 705 OK, 138 skipped. `compileall` OK.

## 13. Update 2026-12-13: attempt e results, natural cadence, oracle memory safeguards, `reconcile_oracle`

**Attempt e on GKE** (image `bprime-m6-20261213c`; `.local-data/m6-cloud-e/run/RUN.md`).
- **Silver:** COMPLETE in 1,172 s, 1,855,263 accepted.
- **Gold core:** ACCEPTED in 4,600 s (lean; windows 123.8 M, baselines and bursts 65.7 M each, evidence 19.1 M).
- **Validation:** failed twice with an executor heap OOM in the oracle reconciliation at the watermark end.
  - The first time in the array drill-down, while reading an evidence Parquet row group.
  - The second time, with one task per executor, in the oracle's own memory-first `localCheckpoint` inside
    `Gold.compute`.
- **Resources:** no eviction, no worker restart; scratch peak 8.5 of 20 GiB.

**Changes.**
- **Natural output cadence** for the bootstrap ([ADR-012](../architecture/adr/ADR-012-natural-cadence-bootstrap-outputs.md)).
  Spec `gold_cadence` defaults to `natural`. `gold_assembly.on_cadence` restricts the request grid. The quarter tables
  are stored for every quarter, and each manifest records `output_cadence`.
- **Oracle memory safeguards** (`storage/bootstrap.py`; `Gold.compute` unchanged):
  - `disk_checkpoints()` makes the oracle's `localCheckpoint` store DISK_ONLY while it runs;
  - the oracle outputs are cached DISK_ONLY;
  - coverage is computed for the sample ends only;
  - the drill-down is compared as exploded rows (`evidence_drilldown`: key set, distinct (key, source_name) and
    (key, document_identifier) pairs, both ways), not as arrays;
  - the comparison is restricted to the produced cadence.
- **Evidence Parquet row groups:** 16 MiB (`write.parquet.row-group-size-bytes`).
- **Spec `reconcile_oracle`** (default `true`, recorded in the record's spec and `validation.oracle_reconciled`).
  The integrity checks always run. `false` skips only the `Gold.compute` comparison and records it as skipped.
- **R5** (`.local-data/m6-cloud-e/jobs/r5.py`, used for attempt f): `verify_outputs` on the manifest, then the
  committed `Bootstrap.reconcile` per end at 32 ends, one end per call, logged per end.

**Tests** (local, synthetic; the heavy local OOM reproduction and the service harness were skipped on owner
instruction):
- `test_natural_cadence_equals_full_restricted_to_on_cadence_windows`;
- `test_evidence_drilldown_rows_match_and_detect_a_missing_row`;
- `test_disk_checkpoints_and_evidence_row_groups`;
- the M6 wiring test, now natural, with the oracle passing at 3 ends;
- `tests/test_gold_cadence.py`;
- the spec tests.
- Results: `RUN_GOLD_CORE=1 tests.test_gold_core` 17 OK; `RUN_REPLAY_SPARK=1` assembly/replay/cells 14 OK (5 skipped);
  `tests.test_bootstrap`, `tests.test_gold_cadence` OK; default suite 711 OK, 141 skipped.

## 14. Update 2026-12-13: attempt f on GKE, cloud-qualified on the two-day dataset

**Run.**
- **Image:** `bprime-m6-20261213d` (`application@sha256:b2730b4e48f14184e2b4ef21a4d4a5c2500e184b37384b6dcbfa941fbf7c8965`),
  commit `da5315e`, code fingerprint `78643188…`.
- **Cluster:** GKE `gdelt-a9`, 2 Spark workers (2 cores, 3 GiB executor, 8 GiB container, 20 GiB scratch).
  Kafka, ClickHouse and Grafana were at 0 replicas.
- **Spec:** `m6_2d_20261213f`, 2026-12-10 00:00 → 2026-12-12 00:00 UTC, `gold_mode=lean`, `gold_cadence=natural`,
  `reconcile_oracle=true`, `oracle_ends=watermark`, 16 partitions, 64 shuffle partitions.
- **Batch:** `bpb_fd3cf08b0596dddbefa250d7`, freshly frozen; 1,152 versions, unchanged before and after the run.
- **Evidence:** `.local-data/m6-cloud-f/run/`, including `RUN.md`, Job JSON and logs, and the observer samples.

**Bootstrap result:** COMPLETE in one attempt. The Job exited with code 0 after 6,305 s of wall time.

| Stage | Seconds | Attempt e |
|---|---:|---:|
| prepare | 104 | — |
| Bronze → Silver | 1,206 | 1,172 |
| Silver → Gold core (lean) | 1,351 | 4,600 |
| validation (oracle at the watermark) | 3,615 | OOM twice |

**Silver.**
- **Rows:** 1,855,263 accepted. Rejected: INVALID_COLUMN_COUNT 64, INVALID_UTF8 225, INVALID_EVENT_CODE 1.
- **Canonical tables:** events 365,074, mentions 823,611 and gkg 666,551 VALID rows.
- **Checks:** accounting passes for all 1,152 versions, and there are no duplicate canonical keys.

**Gold rows:**

| Table | Rows |
|---|---:|
| windows | 7,231,021 |
| baselines | 4,510,413 |
| bursts | 4,510,413 |
| occ | 20,743,496 |
| evidence | 19,075,267 |
| cells_distinct | 2,835,464 |
| cells_event_counts | 60,137 |
| cells_event_coords | 352,744 |

The five quarter tables are identical in row count to attempt e, which used full cadence: every quarter is still
persisted. Windows fall from 123.8 M to 7.2 M rows under natural cadence.

**Validation (all checks pass):**
- Gold receipts and head publication pass, and no table changed since its receipt.
- **Oracle at the watermark 2026-12-12 00:00, widths 15, 60 and 1440**, the only end with a 24 h window:

  | Table | Rows on each side | Only in bootstrap | Only in oracle |
  |---|---:|---:|---:|
  | windows | 779,541 | 0 | 0 |
  | baselines | 408,259 | 0 | 0 |
  | bursts | 408,259 | 0 | 0 |

  - The evidence drill-down has 599,458 keys, 3,739,489 (key, source) pairs and 9,576,083 (key, document) pairs,
    with 0 rows in either direction.
  - No dropped arrays are left unexplained (0 rows not redundant).

**R5 (stopped by owner decision).**
- `verify_outputs` passes. It independently re-computes the v2 multiset hashes of windows, baselines and bursts at the
  pinned snapshots, and they equal the lean receipts.
- **Per-end oracle:** 1 of 32 planned ends ran. At 2026-12-10 01:30, the 15 m width only, there are 0 differences:
  - windows 14,872 rows;
  - baselines and bursts 9,915 rows each;
  - the evidence drill-down.

  It took 1,983 s. Each end recomputes the full two-day `Gold.compute`, so 32 ends would need about 17.6 h, longer than
  the Job's 8 h deadline.
- The owner stopped R5 after that end. The owner judged the watermark oracle (all 3 widths, cross-day baselines) plus
  this end to be sufficient cloud correctness evidence.
- The first R5 submission failed before computing: a `KeyError: 'gold_files_per_day'` in the verifier script, which
  replaced the bootstrap's normalized spec with the raw ConfigMap file. The script was fixed; the pipeline code was not
  changed.
- **Not covered:** the other 31 sampled ends.

**Resources** (observer, peak per phase; worker container limit 8 GiB, scratch limit 20 GiB):

| Phase | Worker anon memory | Worker cgroup memory incl. page cache | Worker scratch | Driver anon |
|---|---|---|---|---|
| Silver | 3.3 / 3.5 GiB | 5.2 / 5.7 GiB | 2.1 / 2.9 GiB | 2.5 GiB |
| Gold | 3.9 / 4.0 GiB | 6.2 / 7.8 GiB | 2.8 / 4.9 GiB | 2.5 GiB |
| validation | 4.1 / 4.3 GiB | 7.3 / 7.2 GiB | 3.9 / 5.5 GiB | 2.5 GiB |
| R5 (1 end) | 3.2 / 3.0 GiB | 4.2 / 3.9 GiB | 0.9 / 0.9 GiB | 1.2 GiB |

There was no OOM, no eviction and no worker restart. Peak scratch was 5.5 of 20 GiB, against 8.5 GiB in attempt e.

**Status:** M6 is **cloud-qualified on the two-day dataset** (natural cadence, lean). Not covered:
- larger ranges;
- the oracle at other ends;
- live handoff.

**Next:** a 9-day run (2026-12-03 → 2026-12-12) with `reconcile_oracle=false`, run by the owner; kit in
`.local-data/m6-cloud-g/`.
