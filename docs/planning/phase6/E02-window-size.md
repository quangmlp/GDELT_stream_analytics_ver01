# E02 — Analytical window size

Status: specified, not executable as an independent-width production experiment today.
Incorporates [methodology](methodology.md), [artifacts](artifacts.md) and
[window architecture](../../architecture/window_computation.md).

## Experimental contract

| Item | Specification |
| --- | --- |
| Objective | Attribute the cost of exact 15m/1h/24h computation without changing metric meaning |
| Research question | How do width and workload mode change scan/shuffle/materialization cost and latency on the same pinned input? |
| Hypothesis | Wider windows often increase eligible identities, memberships, scans or shuffle, but pruning/caching/skew may produce nonlinear or equal cost |
| Independent variable | Width W = 15, 60, 1440 minutes; report each separately and the production all-width bundle |
| Controlled variables | Exact Silver vector, Bronze versions, evaluation clock, UTC endpoints, training candidates, policies, output families, cache state, resources, query action/materialization boundaries and background load |
| Dependent variables | Wall time and CPU-seconds per invocation, sampled peak RSS/cgroup memory, JVM GC/task peaks, scan bytes/records, shuffle/spill, task distribution, materialized rows/bytes; updates or eligible input rows/s under a declared denominator |
| Workload | Three separate blocks: historical bounded recomputation; replay-driven incremental revision after one fixed update; conservative late/control repair. Width varies within each block, never pool modes |
| Dataset/provenance | One frozen corpus covering every target's widest current and training interval; earlier eligible history includes genuine topic zeros. Earliest needed observation is `min(T)-28 days-24h` for the full candidate schedule |
| Infrastructure | Same local profile for diagnostics or identical M10 deployment for distributed comparisons; keep source/sink/storage unchanged |
| Measurement boundaries | Diagnostic compute starts before building request/plans and ends after explicit materialization/verification inventory, not after lazy DataFrame creation. Report production mutation/acceptance/export costs separately |
| Warm-up | Excluded warm trial per width/mode under common cache policy. Separate cold-start runs include Spark/catalog startup; warm comparisons disclose shared baseline/cache reuse |
| Repetitions | Five per width × workload-mode × cache-policy cell, blocked/randomized |
| Collection | M05 request/SQL-execution/job/stage associations, task/event metrics, resource sampling, M06 queue/owner spans and M07 costs for complete-bundle runs |
| Raw artifacts | Pinned snapshots, endpoint/training list, plans and executed-plan references, event logs, per-width/mode timing, scan/shuffle/spill counters, rows/hashes and reference comparisons |
| Aggregation | Per-run phase times/CPU/memory, median/IQR by width within mode; eligible row/member cardinality and physical read amplification; no raw input-rate interpretation for scan rows/s |
| Interpretation | Shared scans/baselines/acceptance make production bundle cost non-additive. Width ratio is conditional on data density and physical layout, not necessarily 4×/96× |
| Threats | Incomplete history, lazy evaluation, caching, overlapping windows, shared Spark stages, join explosion/fan-out, differing output counts, repair scope and pruning |
| Acceptance | All widths numerically match the same authoritative bounded reference at matching endpoints/cutoffs; timed work is actually width-isolated or explicitly a combined diagnostic; complete instrumentation and objective mode/cache comparison |

## Current design conflict and minimal future resolution

`storage/gold.py:WIDTHS`, `coverage_rows`, `Gold.compute` request construction and
`Gold.run` cover all three widths. `processing/streaming/pipeline.py` replaces the
whole declared endpoint scope, including baseline dependencies. There is no existing
production `--window-size` option. Filtering an output after all-width computation
does not measure that width's cost, and assigning an entire shared Spark stage to
each width double-counts work.

Before implementation, review a narrow **M05-owned diagnostic width selection** at
request/coverage construction, defaulting to the existing three widths and reusing
the same transformations. It must be independent-instance/local-call scope, not a
global `WIDTHS` monkeypatch. Materialize isolated diagnostic relations in isolated
staging; compare with the selected width of the normal full bounded reference.
No diagnostic subset may be presented as a complete accepted production generation
or sent to M07. This proposal needs interface/regression review at its implementation
milestone; no M05 change is authorized by this documentation task.

Until that gate passes, only combined all-width timings or explicitly non-additive
tagged-stage observations are available. Mark isolated E02 cells NOT_READY. The
existing complete generation contract is preserved, not relaxed for a benchmark.

## Workload blocks and procedure

1. Freeze pinned Silver and a common set of closed UTC endpoints T. Use `[T-W,T)`
   and historical ends `T-k*24h`, k=1..28; keep current observations out of training.
   Construct exactly the same current/training selections for the reference. Empty,
   absent-topic, missing-source and N=0 cases keep existing eligibility semantics.
2. Historical block: recompute from identical immutable snapshots independently per
   width. Force evaluation and logical inventory hashing. Separately time the
   production all-width accepted generation, including SQL/object costs.
3. Incremental block: replay a fixed small update into each fresh prewarmed run, same
   batch fragmentation and initial snapshots/content. Measure M06 end-to-end all-width
   update/acceptance separately from isolated M05 width diagnostics over its pinned
   post-update snapshot. Do not label bounded-scan throughput as input ingestion rate.
4. Repair block: inject the same declared late observation or coverage/control correction
   into separate isolated runs. Freeze old/new affected ends and their 28-day baseline
   dependencies. Record actual hot/older work and full conservative replacement size;
   a three-hour-old fact may affect the current 24h window and older 15m windows.
   Do not charge only the fact's calendar day or compare a one-end repair with a
   multi-end historical job as though only width changed.
5. Run common warm/cold policy, record actual files/bytes scanned and cardinalities,
   validate isolated diagnostic results and full published bundles, then compare.

The retained real quarter-hour can test transport and partial-window behavior only.
It cannot establish complete 24h coverage or real eligible baselines. Insufficient
history must stay labeled; use the deterministic eligible-history corpus as a separate
correctness workload, not as a real-data performance substitute. With limited real
history, publish qualified scan-cost diagnostics rather than full historical claims.

Output: width × mode × cache table/plots of compute and total times, CPU/RSS, physical
read/shuffle/spill and output cardinality, with reference hashes/status. Optimization
and native state are outside E02; preserve legacy Experiment 2A as a later investigation.
