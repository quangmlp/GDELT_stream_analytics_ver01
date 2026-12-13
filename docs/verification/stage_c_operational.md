# Stage C — safe repeated operational use: verification record

Live target: GKE attempt 8 (two e2-standard-4 nodes), reused as approved. The roadmap
criteria are in [§4 Stage C](../planning/minimum_cloud_implementation.md#stage-c--safe-repeated-operational-use).
Evidence lives under `.local-data/deployment/stage-c-20261209/` (git-ignored; checksummed).

**Owner decisions (2026-12-09):**
- Deliver code through a guarded in-place image update
  ([ADR-003 amendment 1](../architecture/adr/ADR-003-frozen-epoch-kubernetes-deployment.md#amendment-1--guarded-in-place-application-image-update-accepted-2026-12-09)).
- Run C1's live acquisition as a bounded 1–2 hour window.

## U0 — guarded in-place image update (prerequisite)

**Implementation:**
- `deployment/update.py` and `deployment update-image [--execute]`.
- **Guards:**
  - the live config record must equal the namespace fingerprint and deployment label;
  - only `images.application` may change; the processing artifact stays equal;
  - the rendered change is limited to the namespace annotation, `gdelt-config`,
    `spark-master` and `spark-workers`;
  - no unresolved Job and no running Job pod.
- **Execution:** apply only those objects; the master recreates; workers are replaced
  one at a time.
- **Resume:** an applied but unfinished roll is completed rather than reported as
  NO_CHANGE.

**Tests:** `tests/test_deployment_update.py`, 7 tests.

**Live, 2026-12-09:**

| Step | Result |
|---|---|
| Image | `sha256:8b8b499e…` (`513de88`); storage, Spark and initializer kits PASS (`stage-a-*-20261209T1127/1131*`); registry digest = local ID; processing artifact unchanged `a758851f…` |
| Read-only check before the change | Live record matched the namespace fingerprint: NO_CHANGE |
| Plan | Config `deb8eca7…` → `06194a86…`; exactly the four expected resources |
| First execute | **Stopped after the master and `spark-workers-0`.** `kubectl delete` prints text and `kube()` parsed it as JSON. Services untouched |
| Fix | `ca5848c` (red-green): `kube(parse=False)` for delete; roll resume |
| Resume | `RESUME_PLAN ['spark-workers-1']`, then RESUMED. All Spark pods on `8b8b499e…`, 0 restarts, workers on distinct nodes. The master moved to `q4f2` (requests still fit) |
| Worker registration | Probe Job PASS on `spark-workers-0` and `-1`. The previous probe result was archived first (`evidence/worker-probe-app-20261209091610-0000.json`, hash-verified); the probe correctly refused to overwrite it |

The control-machine fix (`ca5848c`) postdates the image revision. `update.py` runs only
on the control machine, never in the cluster.

## C1 — supervised acquisition

**Implementation:**
- `deployment/supervisor.py`, run as `ingestion -- supervise`. It reuses the existing
  `gdelt-ingestion` Job identity: GDELT egress, ingestion database role and Bronze
  writer. No new Job type or NetworkPolicy.
- **Each cycle:** the existing `historical` acquisition (download and validate; never
  Kafka), then the existing idempotent `Bronze.promote`.
- **Durable state** on the epoch volume:
  - `supervisor/state.json`, plus one record per cycle;
  - cursor: the first unsettled slot; it never skips;
  - lookback re-checks recent slots, never before the explicit initial cursor (no
    implicit backfill);
  - backlog with attempt counts;
  - exponential backoff on cycle failure;
  - visible blocked work for landing or Bronze version conflicts;
  - an eligibility list of REGISTERED, unblocked versions only;
  - missing evidence once the lookback has passed.
- **Runs are bounded** (`--max-cycles` or `--until`).
- **Safe stop:** SIGTERM/SIGINT or the `supervisor/STOP` file stops between cycles. A
  restart after a crash records `unclean_exits`.

**Local tests:** `tests/test_supervisor.py`, 12 tests.
- Cursor and backlog; retry preserving registered entries; incomplete or unverified
  inputs never eligible; missing handling; landing and Bronze conflicts as blocked
  work; backoff of 60 → 120 → capped; STOP and single-holder lock; crash record;
  deployment binding.
- A run over the **real ingestion coordinator** with a fake GDELT transport: six real
  landings promoted with re-hashed bytes; no implicit backfill; an upstream republish
  with different bytes shows up as `LANDING_VERSION_CONFLICT` while all other versions
  stay identical.

**Live** (bounded window 11:45–12:09 UTC; start slot `20261209103000`; 60-minute
lookback, 30-minute delay; `c1/`):

| Run | What happened | Supervisor state |
|---|---|---|
| 1 (2 cycles) | Cycle 1: 17 archived, `gkg/translingual/…110000` listed but **HTTP 404** after 3 attempts (`unavailable`). Cycle 2: that source archived on retry; `…111500` translingual GKG 404 | Cursor held at 11:00, then advanced to 11:15; 23 eligible; backlog 1 (`ACQUISITION_UNAVAILABLE`); STOPPED, bound reached |
| 2 (pod deleted, SIGTERM) | Stop flag set; the in-flight cycle finished within the grace period; Job Complete | STOPPED (`requested`) after cycle 3; backlog attempts 2; cursor unchanged |
| 2b (force delete, SIGKILL during discovery) | Job **Failed**, no retry pod | State intact (atomic writes); still `RUNNING`, marking the unclean exit |
| 3 (restart, then STOP file) | Cycle 4 registered the previously missing source; the STOP file stopped the run 11 s later, between cycles | STOPPED (`requested`); cursor 11:30; 24 eligible; backlog 0; blocked 0 |

Bronze fingerprints, before against after (`42-c1-comparison.txt`):
- the 6 B1 rows are unchanged;
- all 23 Run-1 eligible versions are identical (SHA-256 and manifest reference) in the
  final Bronze rows and the final state;
- 24 new rows for slots 10:30–11:15, all REGISTERED, all eligible;
- 0 multi-version files.

The STOP file was archived (`43-stop-file-cleared.json`) and removed.

**Criteria:**
- **Poll, restart and retry preserve registered bytes and provenance:** live and local.
- **Incomplete or unverified input never eligible:** live (404s held in the backlog)
  and local (failed promotion, invalid archive).
- **Conflicting logical-source versions raise visible blocked work:** **local only.**
  GDELT can't be made to republish a file. Local evidence covers the real coordinator
  and landing conflict path, and the Bronze multi-version path.

**Limitations and costs:**
- **Index snapshots:** each cycle's discovery downloads and keeps both GDELT master
  lists (about 130 MB and 143 MB) as provenance. That's about 1.1 GB per hour at a
  15-minute interval on the 10 GiB epoch volume. Fine for bounded windows; continuous
  operation needs a reviewed discovery change (`ingestion/` is part of the processing
  artifact) or a retention policy.
- **Bronze growth:** about 24 sources per hour of slots, plus landing copies on the
  epoch volume.
- **Cost:** CPU per cycle is negligible; 40–45 s per cycle, dominated by downloads.
- **Not verified live:** the crash record (`unclean_exits`) ships with the next image;
  it was added after the live window.

## Image updates during Stage C (U0 in use)

| Image | Revision | Kits | Rolled in |
|---|---|---|---|
| `b01f89e4…` | `8b95623` (C2, C4) | all PASS | one-pass `update-image`, config `597ca449…`; probe PASS |
| `7ad30a44…` | `1c4c85b` (C5) | all PASS | pushed, **not deployed** (superseded) |
| `a40f8995…` | `57e36e9` (C5 + domain-epoch verification fix) | all PASS | config `1f288dfb…`; probe PASS |

Processing artifact `a758851f…` throughout, so the accepted B epoch stays valid.
Previous probe results were archived to `evidence/worker-probe-<app>.json` before each
re-probe. Control-machine-only changes (`ca5848c`, `ff77863`) need no image.

## C2 — frozen planner and admission

**Implementation:**
- `deployment/planner.py`, run as `prepare -- epoch --domain D --cutoff T [--create-start S]`
  under the existing `prepare` identity.
- **Domain:** `cday`, with a stable Gold namespace `p5_g_cday` and an append-only domain
  record (`/work/domains/cday.json`).
- **Each epoch:** a create-only manifest `/work/epochs/<key>/epoch.json`, hash-chained to
  its predecessor; the cumulative admitted population for `[start, cutoff)`; a fresh
  Silver namespace `p5_s_<key>`; a new batch `p5_b_<key>`; endpoints = the
  predecessor's plus the cutoff.
- **Publishing:** freeze, publish, offsets, exclusivity and contract reuse B1's helpers
  and prepared lifecycle.
- **Epoch roots** (`8d5b4d9`): per-epoch contract, execution and evidence; the
  `--epoch` Job argument; staged ConfigMaps `gdelt-epoch-contract-<key>`; prerequisites
  must have succeeded for the same epoch.

**Local tests:** `tests/test_planner.py` (9) and `tests/test_epoch_roots.py` (5). Every
refusal is covered:
- missing manifests, and eligibility that differs from Bronze;
- unresolved work: acquisition not settled, blocked conflicts, acquisition starting late,
  a predecessor not COMPLETE;
- reused bindings: key, batch, Silver namespace;
- mismatched predecessor: tampered manifest, no domain epochs, a non-advancing cutoff,
  a changed predecessor version;
- post-cutoff exclusion and immutability.

**Live:**

| Epoch | Admission | Contract |
|---|---|---|
| `ae7a17ee2a55` (seq 1) | 12 sources (10:30, 10:45), 0 missing; cutoff 11:00 | `p5_s_ae7a17ee2a55` → `p5_g_cday`; endpoints `[11:00]`; 21,575 transport records; prepare 19 s |
| `ddfaef79411f` (seq 2) | 24 sources (cumulative: epoch 1's 12 + 11:00, 11:15), 0 missing; manifest `03abd3e6…` bound to epoch 1's digest | `p5_s_ddfaef79411f` → `p5_g_cday`; endpoints `[11:00, 11:30]`; 43,245 records; prepare 35 s |

**Live refusals** (`c2-refusals/`): a cutoff of 11:45 beyond the acquisition cursor (11:30)
and a non-advancing cutoff of 11:30 both failed with `ValueError`. The domain record was
byte-identical before and after (`8322e445…`), with no new prepared directory or epoch root.

## C4 — serialized completion and publication

**Implementation:** `deployment/completion.py`.
- **The gate** requires agreement of:
  - query `complete_versions` = contract publications;
  - the Silver head holding exactly that population;
  - scope endpoints = contract endpoints;
  - Gold head = scope generation;
  - an accepted Gold operation pinning this epoch's Silver, endpoints and versions;
  - no running owner, pending dirty work or unfinished repair.
- **Domain epoch states:** PREPARED → AUTHORIZING → ACTIVE → COMPLETE. A retry re-checks
  without regressing; only the latest epoch may serve.
- **Domain-epoch verification:** `verify_epoch` is the B4 reader check generalized to the
  contract's population and latest endpoint. `serving/` is deliberately untouched,
  because its digest is part of every publication ID.

**Local tests:** `tests/test_completion.py`, 8 tests: every gate disagreement, lifecycle,
retry without regression, older-epoch cutover refused, and the verification checks.

**Live:**
- **Epoch 1:** gate PASS, then AUTHORIZING and ACTIVE (publication `c4f30c79…`, sequence
  1). The first `verify` failed in the one-slot harness (asserts 6 sources); after the
  fix `57e36e9` it passed (78 evidence files) and the epoch became COMPLETE.
- **Epoch 2:** the first serving attempt failed (`Unavailable`; ClickHouse, see below).
  The retry re-checked the gate and M07 reconciled the partial staging. Publication
  `f0cf9769…` became ACTIVE at **sequence 2**. Verify PASS (149 files); epoch COMPLETE.
- **Not shown live:** the refusal of a concurrent writer or of an implicit cutover (local
  tests). Epoch-volume Jobs were serialized throughout.

## C5 — deployment-aware recovery (H1, H2)

**Implementation:** `deployment/recovery.py`, `recover-attempt`, `stop-driver`, H1 markers in
the driver.
- **H1:** a STARTED attempt marker before native work, then FINISHED or FAILED. New runs
  and `completed_execution` refuse while any attempt is unresolved.
- **Kubernetes proof:** driver pods terminated on Ready nodes. A hung driver counts only
  if stopped by kubelet-confirmed **graceful** deletion (stop record); force deletion
  never counts. An unreachable node must be fenced (VM stopped, Node removed: H2).
- **In-cluster `recover`:** adds Spark proof (no application or executor). It refuses
  stale identity, an owner older than the attempt, an expired claim bound to pending
  work, and truncated offsets. Then it records the resolution and releases only the
  attempt's own owner. A remote PID is never evidence.

**Local tests:** `tests/test_recovery.py`, 13 tests.

**Live, epoch 2** (`c2-epoch2/c5/`):

| Step | Evidence |
|---|---|
| Crash | Driver Spark JVM SIGKILLed at 13:23:15 while processing (`app-20261209132203-0001` with executors on both workers). The Python wrapper **hung** (pod Running, JVM dead): ambiguous driver loss |
| Stays blocked | `recover-attempt`: "Stop not proven: driver pod … is not terminated (Running)"; driver retry refused (Job exists); serving refused ("Another epoch-volume operation is unresolved") |
| Proved stop | `stop-driver`: graceful deletion requested 13:29:09; the hung wrapper ignored SIGTERM, so the kubelet SIGKILLed it after the grace period; object removed 13:31:13; node Ready before and after; stop record `20-stop-record.json` |
| Recovery | Proof ConfigMap `gdelt-recovery-proof-5def5c6b0293`; `recover` Job: Spark proof (no application, no executors on 2 ALIVE workers); attempt `23eed8c3…` resolved; **canonical owner, RUNNING at the crash, released** |
| Same-binding retry | Same contract, epoch root and checkpoint: driver Complete (run 3,208 s, executors on both hosts); markers FAILED (resolved) then FINISHED; reference PASS 6/6; serving; verify PASS |

This also closes the Stage A limitation "failure while holding the owner" with a live
owner-held crash on the current image.

**Not verified live:** stale identity, expired claim and missing-offset refusals; H2
node-loss fencing (it would need a VM stopped or a Node removed on the two-node
deployment).

## C3 — successor continuity qualification (live two-epoch run)

| Criterion | Evidence |
|---|---|
| Fresh Silver reconstructs the approved complete population | Epoch 2: 24 sources, 43,247 source rows (2 parser rejects), 0 accounting violations; re-normalization and canonical recompute 0 differences; Silver 8,136 / 17,742 / 17,366 (events / GKG / mentions), all VALID |
| Retains identity disputes | Reused GKG record IDs flagged 1,197 → 2,010 IDs (2,394 → 4,020 rows), 0 disputed in either epoch. **Count-level only:** no DISPUTED identities occurred in this data, and a key-level carry-over check was not run |
| Retains prior endpoint corrections | The 11:00 endpoint was recomputed in epoch 2. **Windows** at 11:00: 79,538 rows, identical value hash in both publications. **Baselines and bursts** at 11:00: all 63,618 epoch-1 rows reappear with identical values; 45,225 added rows have support 0 (15,075 dimensions first seen after 11:00) |
| Preserves old snapshots | Epoch 1's Silver head, query head, 12 accepted Gold operations and publication record are unchanged (fingerprint before and after epoch 2); M07 sequence 1 → 2 |
| Matches reference | Epoch 2 batch Gold = stream Gold: windows 211,612, baselines 217,686, bursts 217,686, 0 mismatches |
| Cost and maximum admitted scope | Below |

**Cost (measured):**
- **Epoch 1:** 12 sources; 11 micro-batches; 12 Gold generations; claims median 50 s,
  max 88 s; driver 1,170 s.
- **Epoch 2:** 24 sources; 22 micro-batches; 23 generations; claims median 75 s, max
  149 s; driver 3,208 s (the post-recovery retry).
- **Storage:** epoch volume 1.95 GB, of which 1.59 GB is acquisition (mostly GDELT index
  snapshots).

**Maximum admitted scope.**
- **Measured:** 24 sources, about 43k records, 4 slots (1 hour of GDELT): a 53-minute
  driver run, with the largest claim at 149 s against M06's 30-minute bound.
- **Estimate, not measured:** micro-batches are capped at 2,000 offsets (C2/B1 contract
  rule), so Gold generations ≈ records ÷ 2,000, and each generation grows with cumulative
  Silver. At that rate a day of slots would mean hundreds of generations and a
  multi-hour-to-day epoch.
- **Practical admitted scope** on this profile is about **one to a few hours of slots
  per domain**. Larger scopes need a reviewed decision, for example a larger
  `max_offsets` (fewer Gold generations) or bounded-retention domains.

## ClickHouse memory diagnostic (owner-approved, 2026-12-09)

**Symptom:** epoch 2's serving failed with `Unavailable`. ClickHouse logged
`Code 241 MEMORY_LIMIT_EXCEEDED` ("would use 2.70 GiB … current RSS 810 MiB") in a
background merge of `system.metric_log`: 547 errors in 60 minutes. A pod replacement did
not help (490 more errors in 8 minutes), because the table survives on disk.

**Experiment** (`c2-epoch2/c4-ch/`):
- Captured beforehand: DDL (1,408 numeric columns), server settings, config, parts,
  merges, processes, memory, cgroup and logs.
- Truncated only `system.metric_log` (20,350 rows) at 14:52:49Z; project tables were
  unchanged.
- Monitored for 20 minutes, then retried serving.

| Measure | Before | After (8 snapshots) |
|---|---|---|
| `MemoryTracking` | 2,094 MB | 284–314 MB, flat |
| Resident / cgroup | 1,141 / 1,100 MB | 1,063–1,101 / 1,010–1,061 MB |
| jemalloc allocated | 553 MB | 552–582 MB |
| `metric_log` | 20,304 rows; merge using 343 MB | regrowing about 62 rows/min; small merges only |
| New `Code 241` | 490 in 8 minutes | 8 in the first 3 minutes, then 0 |
| Serving retry | failed | succeeded (publication `f0cf9769…`) |

**Finding:** metric_log's merge activity is implicated, through **memory-tracker
inflation, not real memory use**. Real usage stayed about 1.1 GB, far below the 3 GiB
limit. The tracker rose about 1.8 GB above actual allocation and dropped immediately
when the large metric_log parts were removed. Expected recurrence: about 5–6 hours of
uptime (the time to reach about 20k rows).

**Status: diagnostic only.** No configuration change, restart (after the experiment) or
limit increase. A permanent fix needs a reviewed configuration change: disable
`metric_log`, or keep its parts compact. The change is to be proposed separately.

## Stage C acceptance matrix (proposed; owner decision)

| Task | Criterion | Live evidence | Local-only | Proposed status | Limitations |
|---|---|---|---|---|---|
| C1 | Poll, restart and retry preserve registered bytes and provenance; incomplete or unverified input never eligible; conflicting versions raise visible blocked work | Bounded window: 404 retries, SIGTERM stop, SIGKILL crash, restart, STOP file; Bronze fingerprints identical | Conflict path (landing and Bronze), backoff | ACCEPTED (proposed) | GDELT index snapshots about 1.1 GB/h of polling; conflict path not live |
| C2 | Refuses missing manifests/dependencies, unresolved work, reused bindings, mismatched predecessor; post-cutoff excluded; inputs immutable | Two cumulative epochs; hash-chained predecessor; two live refusals with an unchanged domain record | Reused-binding and mismatched-predecessor variants | ACCEPTED (proposed) | — |
| C3 | Fresh successor reconstructs the complete population, keeps disputes and endpoint corrections, preserves old snapshots, matches reference; cost and maximum scope recorded | Epochs 1 → 2 table above | — | ACCEPTED with limitation (proposed) | Disputes shown at count level only (none occurred); maximum scope about hours per domain |
| C4 | Only complete final scope authorizes serving; retry reconciles; no concurrent writer or implicit cutover | Gate PASS ×2; serving retry after failure; sequence 1 → 2 | Concurrency and older-epoch cutover refusal | ACCEPTED (proposed) | ClickHouse metric_log defect (configuration fix pending) |
| C5 | Ambiguous loss blocked; proved stop permits same-binding retry; stale identity, expired claim and missing offsets refused; remote PID never authorizes | Hung-driver crash, block, graceful stop, recovery with owner release, same-binding retry | Stale identity, expired claim, offsets, PID-only proof, H2 fencing | ACCEPTED for live-shown clauses; refusal clauses local-only (proposed) | H2 node-loss fencing not exercised live |
