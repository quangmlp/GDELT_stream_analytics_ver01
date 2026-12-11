# End-to-end correctness audit — 2026-11-29

Assessment: **PARTIALLY VERIFIED**. The inspected local prototype's tested analytical
results agree with independent expectations. Fresh full-pipeline and native recovery
verification is blocked by installed Java drifting from the exact accepted runtime
pin. This is not a claim of distributed qualification or unconditional correctness.
No fixes, application/configuration changes, migrations, Docker commands or commits
were performed. New isolated test resources and audit evidence were retained.

## Scope, baseline and reading map

Code commit: `343b8a6b25cc7e408da8c0337add1b61e5cc0c95`.
M01–M06 artifact digest: `596e56529978b64f3c2cc8e37c4e9c966ecb93e1c2048729d0fc87a20b8f0a8f`.
Pre-existing `.gitignore`, Phase 6 documentation and `problem.md` changes were preserved;
`lessons.md` is ignored by the owner's `.gitignore`. Tests used existing `.venv` and
private environment files, without copying secrets into reports.

Criteria derive from [problem.md](../../problem.md), [AGENTS.md](../../AGENTS.md),
[responsibilities](../architecture/component_responsibilities.md),
[roadmap](../planning/development_roadmap.md), accepted
[ADR-001](../architecture/adr/ADR-001-spark-hybrid-baseline.md) /
[ADR-002](../architecture/adr/ADR-002-prototype-bronze-append-only.md), the
[analytical catalogue](../project/business_problem.md), module code and retained evidence.
[Working lessons](../../lessons.md) informed preservation/isolation precautions.
Phase 1 is documented as [ingestion](../modules/ingestion.md), not `phase1.md`;
[Phase 2](../modules/phase2.md), [Phase 3](../modules/phase3.md),
[Phase 4](../modules/phase4.md) and [Phase 6](../modules/phase6.md) exist.
There is no implemented Phase 5 module guide proving distributed readiness.

| Audit document | Responsibility |
| --- | --- |
| [Architecture/data flow](architecture_and_dataflow.md) | Actual entry points, contracts, storage and ownership/lifecycle boundaries |
| [Findings](module_findings.md) | Prioritized defects, risks, environmental and deferred gaps, with reproduction/evidence |
| [Reconciliation](cross_module_reconciliation.md) | Real-source counts at distinct grains and ten cross-module invariants |
| [Analytical checks](analytical_correctness.md) | Independent raw-source arithmetic, deterministic positive baselines and limits |
| [Semantics/recovery](processing_semantics_and_recovery.md) | Fresh versus retained failure/replay evidence and guarantees |
| [Execution evidence](test_execution_evidence.md) | Commands, timestamps, counts, failures, skips and artifact retrieval |
| [Evidence index](evidence_manifest.json) | Checksums and locations for this audit's raw files and commands |

## Direct audit results

- Core offline suite: 153 discovered, **130 passed / 23 skipped**. Serving offline:
  17 discovered, **15 passed / 2 skipped**.
- Opt-in Spark numerical suite: **8/8 passed**, including boundary times, exact
  distinct populations, zero/missing cases and empty output. Non-UTC export suite:
  **4/4 passed**. These overlap offline test classes and are not additive unique totals.
- Real Kafka standalone suite: **4/4 passed**; real PostgreSQL isolated contract:
  **1/1 passed**. Initial Kafka execution inherited durable-mode variables and failed
  its standalone expectations; the clean-environment rerun passed. Both logs remain.
- Six retained real Bronze archives were freshly read and checksum/CRC-verified:
  8,559 rows = 2,380 Events + 3,878 Mentions + 2,301 GKG. Independent Python arithmetic
  matched **all 44,730 window rows**; all **27,783 baseline + 27,783 burst rows** had
  the expected zero-support/unavailable behavior. Typed serving inventory checks cover
  all **100,296 rows**. This is a fresh read-only audit of retained execution, not
  a fresh six-archive Spark replay or a native Silver reread.
- Independent hand arithmetic matched **18 X/Y score rows**, baseline samples/cutoffs
  and ranks across initial, late-corrected and quiet-endpoint serving releases.
  Real and positive-fixture Grafana datasource/panel/filter checks passed. An isolated
  Firefox real-data smoke passed, showing TAX_FNCACT/1909 and lower panels without
  query errors; this is not exhaustive visualization validation.
- Nine real ClickHouse protocol checks passed in a new isolated scope. Their upstream
  control/Gold fixtures are doubles; they do **not** establish fresh M06 integration.
- Native MERGE test and documented connector spike both stopped at exact JVM pin
  validation. The spike acknowledged 12 records but consumed none. Neither is PASS.

No incorrect count, denominator, score or rank was found in the independently checked
datasets. A blank-source diagnostic undercount was found; dirty-input reference
limitations and a cross-batch conflict risk remain separately classified.

## Assessment by responsibility

Statuses apply to this audit's scope, not an assertion that every original acceptance
criterion is complete. VERIFIED always names its tested boundary.

| Area | Status | Evidence / qualification |
| --- | --- | --- |
| M01–M03 | VERIFIED | Scoped local fixture acquisition/parsing/replay/retry and retained HTTP-source integrity passed. Broader upstream availability/profile qualification remains separate |
| M04 storage | PARTIALLY VERIFIED | SQL reconstruction/constraints passed, Bronze read integrity passed, historical native receipts/rebuild evidence exists. Fresh native reread/MERGE blocked by Java |
| M05 analytics | PARTIALLY VERIFIED | Tested numerical workloads VERIFIED at all widths, including independent real rows and positive scoring. Blank-name diagnostic defect and unqualified representative history remain |
| M06 streaming | PARTIALLY VERIFIED | Source/offset/completion/control tests and retained parity evidence support local semantics. Fresh connector/native/repair execution blocked; cross-batch risk unresolved |
| M07 publication | PARTIALLY VERIFIED | Isolated real ClickHouse projection/recovery/order checks VERIFIED; real SQL accepted/active bindings reread. Fresh native export/transaction integration not repeated |
| M08 dashboard | VERIFIED | Current Grafana API/SQL/series/scalar/value-changing filters and fresh real Firefox smoke pass; exhaustive pixel/interaction coverage is not claimed |
| Cross-module consistency | PARTIALLY VERIFIED | Raw-source-to-served arithmetic and accepted/active/offset reconciliation passed; fresh full replay and physical Silver comparison blocked |
| Recovery semantics | PARTIALLY VERIFIED | Fresh M03 interruption/retry and isolated M07 recovery passed; five-case native/M06 recovery remains retained prior evidence |
| Overall local E2E | PARTIALLY VERIFIED | No observed analytical mismatch on tested data; environment and coverage gaps prevent fresh blanket acceptance |
| Phase 6 execution readiness | NOT VERIFIED | Runtime must be reconciled and native/E2E gates rerun; M09 collection and E02/E03 prerequisites remain unmet |
| Multi-node/production qualification | DEFERRED | M10, hard process/node failures, full restore/maintenance and representative real history are not completed here |

## Prioritized next actions — approval required for changes

1. Resolve the installed/pinned Java mismatch through an explicit runtime decision;
   do not disable the guard. Rerun native MERGE, fresh isolated M06→M07→M08, direct-Bronze
   reference and the existing recovery matrix before admitting new benchmark results.
2. Reproduce/resolve the cross-batch occurrence-conflict risk under that runtime.
   Agree dirty-row reference representation/accounting before admitting dirty corpora;
   keep clean-corpus conclusions scoped and retain exact discrete comparisons.
3. Correct the blank-source-name diagnostic after review; it is not an observed
   analytical count/ranking failure. Keep existing UTC and owner-fencing fixes intact.
4. Implement M09 measurements only after authorization and correctness gates. E03
   waits for M10; real historical scoring qualification and mandatory distributed
   worker-failure evidence remain explicit separate requirements.

Audit results do not authorize fixes. Existing Phase 2–4 reports were not rewritten.
