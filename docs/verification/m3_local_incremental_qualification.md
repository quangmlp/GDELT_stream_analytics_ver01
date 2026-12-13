# M3/M4 local incremental slice: interim record (paused)

**Date:** 2026-12-12. **Status:** implemented and **end-to-end-tested locally** for scenarios A–D and F (run4, on the
code as it stood before the post-run4 changes below). **Unqualified:** scenario E (incremental versus full rebuild) has
not run, and there is no recovery evidence for the paused run3 operation; no incremental/full-rebuild equivalence is
claimed. Work is paused by the owner in favour of M6
([M6 record](m6_bootstrap_qualification.md)). Not cloud-qualified; not deployed.

Evidence: `.local-data/bprime-m3-local-20261212/`:
- `run4/result.json` (28/28 checks);
- `run1-failed-jdk-pin/`, `run2-failed-owner-left-by-run1/`, `run3-failed-stale-catalog-cache/`.

## Implemented

| Component | File | Contract |
|---|---|---|
| Slot ledger and stream batch markers | `storage/sql/bprime-ledger.sql` + `storage/sql/bprime-stream.sql` (stream batch markers; applied only to local databases) | `MISSING → ACQUIRED → PUBLISHED → CONSUMED`, plus `HISTORICAL_COMMITTED` (M6). Transitions, marker immutability and no-delete are enforced by a PostgreSQL trigger |
| Ingest service path | `storage/ledger.py` (`ingest`, `Ledger`, `marker`) | `Bronze.promote` → ACQUIRED → `publication.publish` → PUBLISHED marker (written after the flush). A revised version is refused before any Bronze write |
| Incremental Silver | `storage/silver_incremental.py` | Dedup append; key-scoped `canonical_sql` MERGE (merge-on-read); Q* persisted before each canonical commit |
| Long-running stream | `processing/streaming/incremental.py` | Kafka `foreachBatch`; CONSUMED only when committed Silver reproduces the marker's publisher digest and the offsets cover every marker range; idle reconciliation ticks; `status.json`; SIGTERM drain. The Iceberg catalog cache is disabled |
| Harness | `processing/bprime_local.py`, `processing/bprime_fixtures.py`, `tests/test_bprime_incremental.py` | — |

**Schema prerequisite.** The harness creates no schema. Its control database (the `M04_*_DSN` environment) must hold the
control migrations plus `storage/sql/bprime-ledger.sql` then `storage/sql/bprime-stream.sql`, applied as `m04_control`.
`require_schema` checks the tables, the `HISTORICAL_COMMITTED` state and the three triggers before any write and names
what is missing. `stream_database` provisions a disposable database with all of it. Runs 1–4 used the shared local
control database, where these files were applied by hand.

## Results (run4)

- **A:** continuous processing of two slots by one process. Batches recompute only the touched keys (for example 13 of 25 event keys).
- **B:** a partial slot stays INCOMPLETE.
- **C:** out-of-order slots; a marker arriving after its data (consumed by reconciliation); delayed sources; duplicate source delivery (no re-publication); identical versus different repeated markers; an invalid transition refused by PostgreSQL; a revised version refused; duplicate Kafka messages adding 0 rows.
- **F:** idle CPU 1.7% of one core over 30 s, with status IDLE and lag 0. SIGTERM exits 0 with the owner STOPPED. Restart resumes without reprocessing.
- **D:** an ingest crash after Bronze and after Kafka; hard kills of the stream after the observations commit, after Silver, after the ledger, and before the Spark commit. All converged after restart.
- **Recovery cost of a crash:** the persistent `canonical` owner needs an explicit release once the process is proven dead (existing contract). The stream can't restart unattended on Kubernetes yet.

## Changes and checks after run4

These changes postdate the run4 evidence and have not run end to end:
- `storage/ledger.py`: `HISTORICAL_COMMITTED` is a state and terminal for slot completeness, and `ingest` returns the
  recorded row for a `HISTORICAL_COMMITTED` source of the same version without any Bronze, Kafka or ledger write;
- `storage/silver_incremental.py` creates its tables through the shared `bprime_tables.initialize_silver` (the same DDL);
- `processing/bprime_local.py`: helpers shared with M6 moved to `processing/qualification.py`; the schema check above.

Checks run on 2026-12-12 (`python -m unittest tests.test_bprime_incremental`):
- pure: 18 tests OK, including the `HISTORICAL_COMMITTED` completeness rules, the `ingest` early return (no Bronze,
  ledger, publisher or fault point is reached; another bound version is still a conflict; other states still reach
  Bronze) and `require_schema`. Removing `HISTORICAL_COMMITTED` from `TERMINAL`, or the early return, fails them;
- `RUN_BPRIME_LEDGER_PG=1`: the 5 trigger tests OK against a disposable database created from the current
  `bprime-ledger.sql` and `bprime-stream.sql` and dropped afterwards (the shared control database is not touched). They
  cover the lifecycle guards, the late arrival, `HISTORICAL_COMMITTED` as an insert-only terminal state that the stream
  cannot consume, and immutable stream batch markers.

## Open items

1. **Scenario E has not run.** The run4 rebuild was refused by the domain-global unfinished-operation guard, because run3's test operation (`bp_00c3af1f32`) is UNRESOLVED in the shared local control database. Future runs need an isolated control database (`stream_database`) and per-run fixture slot dates: the fixed 2031 slots would collide with the create-only Bronze manifests of earlier runs.
2. **The paused run3 operation is not resolved.** `reconcile-operation` is qualified only on `silver-operation-v1` records, not on `bprime-silver` records. Resuming also needs the persistent `canonical` owner left RUNNING by run4 to be released once the writer is proven dead.
3. **Not implemented:**
   - `lastupdate` polling;
   - `masterfilelist` gap recovery;
   - locator partitioning;
   - scan and rewrite amplification measurement;
   - the handoff.
4. **Unbounded per-tick scans:** `Ledger.slots` reads every ledger row, and `committed_step` scans all snapshots.
