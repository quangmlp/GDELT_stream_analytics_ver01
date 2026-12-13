# Replay prototypes: gap-cell replay Gold and its benchmark

**Experimental.** This path is not the production Gold path. `storage.gold.Gold.compute`/`Gold.run` remain the reference
implementation. The gap-cell replay Gold is partially qualified: real-data exact equality is shown on endpoints 1–16,
24 and 32; endpoints 17–23 and 25–31 and real-data `m05-v2` remain open. See the
[end-to-end assessment](../../docs/verification/e2e_performance_assessment.md) §12–§14 and
[ADR-009](../../docs/architecture/adr/ADR-009-accuracy-first-performance.md).

| Module | Role |
|---|---|
| `bench.py` | Resumable benchmark CLI (one ledger line per stage; Spark metrics; resource sampling) |
| `cells_gold.py` | Gold (`m05-v3`) for all replay endpoints from gap cells; reuses `Gold._qualify` and the baseline/burst SQL |
| `persist.py` | Replay Gold persistence: `lean` (ADR-009 O1) and `full` (audit), commit receipts, atomic head publication |
| `qualify.py` | Differential checks against `Gold.compute`, evidence reconstruction, Silver reuse check |
| `profile_gold.py`, `digest_*.py`, `summarize.py` | Profiling and evidence tools |

## Persistence modes (`--persistence`)

Per table (`windows`, `baselines`, `bursts`), both modes:
1. **Refuse unreceipted rows.** If rows of the generation exist without a commit receipt, the write is refused.
2. **Write with a receipt.** One receipted INSERT, whose snapshot summary carries `m04.operation` = generation and
   `m04.step` = table.
3. **Pin the receipted snapshot.**
4. **Reconcile counts.** The expected row count, observed while the candidate rows are written (Spark
   `Observation`, no extra pass), must equal the snapshot's `added-records`.
5. **Check keys.** One duplicate-key scan of the pinned snapshot's generation rows.
6. **Hash the committed rows.** One `logical_digest` (`sorted-row-sha256-v1`) of the same rows. Its row count must
   equal the expected count.

After all three tables pass, the head file is replaced atomically (`<work>/heads/<namespace>.json`). Consumers read
only the receipts in the head (`read_published`), pinned to their snapshots. A failure at any step leaves the
previous head unchanged.

`full` adds, before the write:
- caching and materializing the output;
- a duplicate scan of the computed rows;
- a **pre-write `logical_digest`**, which must equal the committed digest.

That equality is the only check `lean` does not make. It proves the stored rows are exactly the rows Spark computed,
so a writer that changes values without changing the row count is caught only by `full`.

**Retry.** If a receipt already exists (for example, the acknowledgement was lost, or the run is repeated), nothing is
re-inserted. The receipted snapshot is verified again; on this recovery path the expected count is recomputed from
the candidate output.

**When to use `full`:**
- differential qualification;
- regression testing after code changes to Gold, persistence or storage libraries;
- periodic reconciliation (ADR-008 A18);
- any suspected integrity problem.

```bash
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
python -m prototypes.replay.bench --work <new-run-dir> --warehouse <warehouse with verified Silver> \
  --reference-ledger <ledger of the Silver build> --slots 32 --contract m05-v3 --no-store-occ \
  --stages silver_check,cells_replay --persistence full --cells-namespace <new namespace> --run-tag _full
```

Use a new `--cells-namespace` per benchmark run. A rerun into an existing namespace is treated as a retry: the
receipted commits are reused, not rewritten.

## Tests

```bash
RUN_REPLAY_SPARK=1 python -m unittest tests.test_replay_persist tests.test_replay_cells_gold tests.test_replay_bench
python -m unittest tests.test_gold_digest
```
