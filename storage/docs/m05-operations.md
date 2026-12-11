# M05 — Bounded Gold analytics and historical baselines

**Fresh final check:** [Phase 2 verification](phase2-final-verification.md) revalidated the accepted manifest/commits/hashes and independently compared every real-data Gold window row. The [2026-11-22 prerequisite update](phase2-prerequisites.md) adds durable bounded correction with native parity evidence; full restore acceptance remains open.

M05 reads a **completed, pinned M04 Silver head** and produces Parquet-backed Iceberg Gold tables in the existing JDBC catalog/curated warehouse. It does not ingest sources, change Silver, consume Kafka or implement M06. The [metric catalogue](../../docs/project/business_problem.md#mandatory-analytics-catalogue), [window contract](../../docs/architecture/window_computation.md) and [M05 requirements](implementation-plan.md#m05--bounded-gold-analytics-and-baselines) own the definitions.

## Prerequisites and execution

Use the existing environment, prepared runtime/bridge and services from [M04 operations](operations.md#before-the-first-run). Do not rerun schema bootstrap. Existing `m04.operations`/`m04.heads` hold Gold generation records; the new coverage/repair workflow requires the [narrow additive migration](phase2-prerequisites.md#one-time-additive-setup), without a new database/identity. Canonical SQL credentials coordinate publication, OWNER accesses curated objects and native Iceberg, and the normal canonical owner marker serializes writes. A RUNNING marker is not automatically released.

From the repository root:

```bash
source .venv/bin/activate
set -a
. .local-data/m04.env
set +a
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export PATH="$JAVA_HOME/bin:$PATH"
export TZ=UTC
export M04_COMMIT_JAR="$PWD/.local-data/m04-build/spark-4.1.3-scala-2.13-iceberg-1.12.0-jdbc-42.7.8/m04-commit.jar"
python -m storage inspect heads
M04_CONTROL_DSN="$M04_CANONICAL_DSN" python -m storage inspect owners
```

Select an actual completed Silver head from inspection. The existing real-source demonstration head is `phase2_recovery_20261120`; the example end covers its selected 00:00–01:00 UTC interval. `--as-of` is the explicit information-availability clock, not an assertion that these sources were available at their original event times. Source registration later than that clock cannot establish complete coverage.

```bash
python -m storage gold --silver-head phase2_recovery_20261120 --gold-namespace gold --ends 2026-11-06T01:00:00Z --as-of 2026-11-21T10:00:00Z
python -m storage inspect-gold --gold-namespace gold --limit 5
python -m storage inspect heads
python -m storage inspect operations
```

`gold` writes new generation-filtered rows, a verified create-only manifest at `<M04_WAREHOUSE>/gold-manifests/<generation_id>.json`, operation receipts and finally `heads['gold:gold']`. It never republishes Bronze or re-freezes M04 batches. It returns generation ID, COMPLETE/ACCEPTED state, table counts and manifest URI/SHA-256. `inspect-gold` resolves the pointer once and reads each table's recorded snapshot with the generation filter; it starts Spark but does not publish. `--limit 0` returns counts without previews. Generic `inspect` is SQL-only; use `--json` for the full generation plan/receipts.

Supply multiple quarter-hour-aligned ends after `--ends` for one coherent bounded release. Every end produces all three widths: 15m, 1h, 24h. Ends must be at/before the explicit as-of clock. Neither end nor availability is inferred from future-dated records. The Gold namespace must differ from `M04_NAMESPACE`, the configured Silver namespace.

## Outputs and interpretation

| Table (`lake.gold.*`) | Contents |
| --- | --- |
| `windows` | A01 country/total event counts; A02 separate root/base/action category counts/shares; A03 WEB document totals and exact theme/person/organization memberships; A04 event-document pairs/document totals and event attention; A05 country shares, HHI, known-country coverage and valid-coordinate events. All outputs include end/width, population and source/quality flags (A06) |
| `baselines` | Per label/width/end: eligible training ends from exactly the preceding 28 daily comparison slots, support, mean/sample standard deviation, exclusive cutoff and immutable generation identity |
| `bursts` | A07 current counts/share, support, expectation, excess, lift, score, eligibility and stable within-kind/window rank |

Window boundaries are `[T-W,T)` in UTC. Only VALID canonical rows enter strict counts. Mentions/GKG use collection 1 (WEB). Mentions referencing disputed event IDs are excluded; unmatched, non-disputed IDs remain eligible. Distinct documents use exact `(collection_id, document_identifier)` without feed; labels are unioned only after time filtering. No URL normalization or sum of per-slot distinct counts is used. Null countries/categories have an UNKNOWN bucket. Zero denominators yield null shares/HHI, not a made-up zero ratio. Dimension rows disappear when their contributing observations disappear; explicit total rows remain for empty releases.

Country codes stay in GDELT's upstream code system. A03 and A04 expose exact source-name/evidence identifier sets; count/share rankings and burst rankings are separate. M05 does not resolve entities or infer event severity.

The generation binds the Silver vector, current application artifact, exact ends, clock, coverage and metric policy `m05-v1`. The normal M04 artifact rule remains unchanged: modifying Python code changes the artifact hash but never rewrites an old batch binding. M05 can read an already completed Silver head without rerunning that historical artifact.

## Coverage, baseline eligibility and limitations

Coverage requires every 15-minute slot from both main and translingual feeds for the relevant dataset, bound to the pinned inputs, REGISTERED and available by `--as-of`. A registered empty archive is evidence of an empty slot; missing sources and conflicting versions are not zero news. Counts can be explored with `source_complete=false`, but strict burst scores exclude incomplete/degraded current and historical windows. The manifest records missing-slot counts for every current/training window.

Quality handling is conservative: source rejection evidence, any pinned disputed dataset row, and pinned quarantine evidence can mark results degraded. With `--selection-id`, durable per-slot acquisition/quality revisions and an independent source-quality fingerprint are bound to the plan; missing evidence is never complete. Without a selection, the reader labels qualification SOURCE_ONLY; old generations are LEGACY_UNBOUND. Source diversity omits null names from exact sets; `pinned_input_quality` separately counts WEB observations without source names per dataset, status counts and quarantine rows. These are pinned-input totals, not per-label/window missing-name counts.

Historical N must exceed zero; absence of a label then contributes a genuine zero share. Support counts eligible historical windows, not days on which a label appears. Training ends must be at/before the current window start. The documented epsilon/sigma floor are 0.0001, minimum support seven, count threshold ten and excess threshold five. Unsupported scores are null and labeled NO_DOCUMENTS, INSUFFICIENT_HISTORY or INCOMPLETE_OR_DEGRADED; only RANKED rows have ranks. BELOW_THRESHOLD rows retain available arithmetic but are not ranked. There is no detection-accuracy claim.

A one-hour source selection is insufficient for complete 24-hour coverage or a seven-observation baseline. The real-source demonstration must therefore report unavailable strict scores where appropriate. Independent complete-history fixtures verify the nonempty baseline arithmetic; an empty real baseline is not evidence that historical scoring is verified on real 28-day data.

## Retry, correction and recovery

The generation ID binds its plan. Identical completed retries return the existing record without new output. New inputs/clock/code create another generation; prior versions stay readable. Each table write attaches operation/step/input metadata through the existing native bridge. On retry, committed snapshots are reconciled and contents compared by count and sorted logical-row SHA-256 digests (hash each canonical JSON row on executors, then hash the sorted digest stream), including explicit empty outputs. Physical Parquet bytes are not the logical correctness reference.

Only after every table and the verified manifest exist does one PostgreSQL transaction check the unchanged Silver/previous Gold heads, independent source-quality/coverage bindings and repair revision (if present), then accept the complete generation. A definite stale candidate becomes terminal COMPLETE/REJECTED (CLI exit 2), preserving pending repair work; this is not accepted Gold or an unknown commit. A failed/partial/stale candidate does not advance the accepted head. A lost response after acceptance is recovered by generation ID. `inspect-gold` never combines latest-table snapshots or falls back to partial candidates. No cross-table Iceberg transaction is claimed.

After a failed driver, inspect the canonical owner and generation operation. Establish that all tasks stopped and use the existing explicitly approved [owner recovery](operations.md#release-a-stopped-owner-then-reconcile); do not release automatically, alter bindings or delete output rows. Retry the same command/artifact only when its plan still matches. Unknown rows without matching commit metadata require investigation, not append replay.

The [bounded repair runbook](phase2-prerequisites.md#bounded-corrections-and-coherent-replacement) defines `repair-plan`, `inspect repairs` and `repair-run`. Silver completion/activation and coverage changes durably invalidate accepted consumers. Repair conservatively recomputes every previously published endpoint in that namespace, all widths and their 28-day baseline/score dependencies. Attempts and clocks survive restart; acceptance completes only the current revision. Original accepted as-of versions and dirty evidence remain. There is no continuous scheduler or fine-grained optimization; neither is substituted for M06. `inspect-gold` reports pending corrections and revision qualification.

Retain all snapshots, manifests, plans and accepted input/baseline vectors. No expiry/cleanup command is introduced. Back up application control, JDBC catalog and referenced object data together using the [existing restore procedure](operations.md#restartrestore-procedure-c05-remaining-c02). Full Gold maintenance/restore acceptance is not established by a successful run.

## Tests and evidence

```bash
# Offline arithmetic, coverage, publication failure/idempotency fixtures; Spark test skips.
python -B -m unittest discover -s tests -p test_gold.py -v
# Isolated local Spark numerical reference; temporary data, no external service writes.
SPARK_LOCAL_IP=127.0.0.1 RUN_M05_SPARK=1 python -B -m unittest discover -s tests -p test_gold.py -v
```

The numerical fixture independently asserts the catalogue's E=3, US=2, HHI=1, M=3, A=2, N=3, X=2/Y=1/P=2/O=1 one-hour values; boundary/distinct/WEB/disputed rules; absent-label baseline zeros and empty release behavior. Recovery doubles test each partial table/manifest step, stale input, accepted-response loss and repeat execution. Mocks are not native cloud qualification. Record actual execution results, counts, generation and manifest references in the evidence section below before claiming a live demonstration.

## Executed demonstration — 2026-11-21

The exact `gold` command above ran against the existing real-source head `phase2_recovery_20261120` (40,040 accepted input rows, one quarantined INVALID_UTF8 row). It accepted generation `53387838b675ed9de4417add93edfafe13c531f221a4713cd91316905df763ea` with application artifact `be64aaec3e26c31ed89d9067371fd3696049409dc011250a292b00d02472ad20`.

| Output | Actual generation rows | Accepted snapshot |
| --- | ---: | --- |
| `lake.gold.windows` | 115,726 | 8066605949778371717 |
| `lake.gold.baselines` | 83,349 | 3965181304347572558 |
| `lake.gold.bursts` | 83,349 | 8801976427298242268 |

Manifest: `s3://gdelt-curated/warehouse/gold-manifests/53387838b675ed9de4417add93edfafe13c531f221a4713cd91316905df763ea.json`; SHA-256 `5ce8c08627df9f19705e8fc51160174bc148e62d8b425f2482ef3b84e15da0c3`. Each receipt includes native operation/step/input commit evidence, exact snapshot, row count and logical hash. These counts include unavailable baseline/score rows; they are not a count of eligible bursts or evidence of complete historical training coverage.

Evidence retained under `.local-data/m05/demo-20261121/`:

- `retry-command.json`, `gold-retry.log`, `accepted.json`: command/artifact, actual run and accepted head/receipts.
- `before.json`: protected source/batch/publication/Silver-head records for preservation comparison.
- `numerical-tests.log`: all eight M05 tests passed, including the isolated Spark arithmetic/reference test (29.030 seconds).
- `offline-tests.log`: 119 discovered, 100 passed, 19 opt-in cases skipped, no failures/errors (1.864 seconds). This is not service qualification.

The first real run failed before any table commit while returning large raw JSON rows for hashing. The fix hashes each row on Spark executors before returning compact digests; no metric formula changed. `gold.log` preserves that failure. After explicit owner approval, native catalog checks proved all three output tables absent and no receipts/accepted head existed; the exact failed owner was released and candidate `6f9848981f83c8f7b5e8721e224f9b5c1c908a255f1e9742a923f6a715be9d14` was preserved as `generation_state=SUPERSEDED` with recovery evidence. Its control operation is terminal (`state=COMPLETE`), **not accepted analytical output**. `inspect operations` retains the generation disposition so it cannot be mistaken for ACCEPTED. See `recovery.json` and `recovery-and-retry.log`. This was an approved, guarded one-time recovery, not an automatic owner release or a generic cleanup command.

This establishes the minimum runnable bounded M05 path, not every original M05 acceptance group. Durable bounded repairs were added and fixture-tested on 2026-11-22; see [prerequisite evidence](phase2-prerequisites.md). Historical as-of backtesting on complete real training inputs, protected maintenance and full restore demonstrations remain separate gaps. Fine-grained/continuous scheduling is not implemented. M06 has not been started.

Final public-CLI verification also passed: `storage inspect-gold --gold-namespace gold --limit 3` read the same generation and all three exact row counts; preview baseline support was zero and strict burst eligibility was INCOMPLETE_OR_DEGRADED. Repeating the identical `gold` command returned the same operation, head and receipts without appending outputs. The canonical owner ended STOPPED; source/batch/publication records and all pre-existing Silver heads matched the saved pre-run state. See `inspection.json`, `inspection.log`, `idempotent-retry.log` and `verification.json` in the evidence directory.
