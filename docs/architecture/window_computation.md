# Candidate A: bounded windows and optimization path

Status: working window design under [accepted ADR-001](adr/ADR-001-spark-hybrid-baseline.md). Bounded recomputation is the initial implementation; intermediate aggregates remain conditional on later measurements. No costs or targets below are measured results. Bounded M05 is implemented; [operations](../../storage/docs/m05-operations.md) and [evidence](../../storage/docs/phase2-final-verification.md) own executable behavior and results. The scheduling/hot-horizon and optimization sections below remain design context, not implemented Phase 2 capabilities. Current repair conservatively recomputes all published endpoints and training dependencies in its namespace, as specified in the [bounded repair contract](../../storage/docs/phase2-prerequisites.md#bounded-corrections-and-coherent-replacement).

## Initial computation contract

Use UTC half-open windows `[T-W,T)`, with ends aligned every 15 minutes. `T` is a window boundary, not a record's reported occurrence time. The [data model](../data/preliminary_data_model.md#timestamp-contract) defines observation-time inputs. Reported occurrence date remains available for separate daily historical analyses.

| Width W | Interval | Quarter-hour intervals covered | Initial calculation from pinned canonical Silver |
| --- | --- | --- | --- |
| 15 minutes | `[T-15m,T)` | 1 | Group eligible facts by required dimensions; exact event/document/pair deduplication |
| 1 hour | `[T-1h,T)` | 4 | Recompute from all eligible observations in the hour, not from four distinct-count scalars |
| 24 hours | `[T-24h,T)` | 96 | Recompute from all eligible observations in the day, including documents observed in multiple intervals |

Every planned computation records the complete set of Silver snapshot IDs, metric/identity policy versions, source-feed population, baseline version, and required-source completeness. Per-table snapshots form an explicit input vector, not a claimed multi-table transaction. The commit owner builds that vector only after the planned fact changes have finished.

For insert/delete/update at observation time `t`, enumerate aligned ends satisfying `t < T <= t+W`. For corrections that change time or dimensions, invalidate the union of old and new contributions. Deduplicate affected `(metric,width,T)` keys across all changed rows and feeds in one batch. Repeated transport rows that do not change canonical facts do not invalidate windows. Recompute the entire dimensional result and denominator for a key; a generation can contain zero rows and still be a complete result.

Let `F` be the planned observation clock rounded down to a 15-minute boundary, bounded by live UTC time or the recorded replay virtual clock. A future-dated row cannot advance F. New ends are scheduled through F. The proposed hot set is `F-2h < T <= F`; all other affected ends enter the durable repair queue. A three-hour-old arrival can therefore update a current 24h window immediately while its old 15m window requires repair. Missing intervals do not advance a completeness frontier; an eligible clock boundary can still have a clearly labeled incomplete result.

The scheduler considers newly due ends even without new facts, so an expired contribution can leave the rolling window. Validated empty source intervals produce genuine zero counts. No rows, an absent archive, or a stopped producer is not evidence of zero news. Complete-window burst eligibility requires all selected source intervals and feeds to be accounted for, with parser exclusions disclosed.

Initial scheduling uses a proposed 60-second Kafka trigger and a quarter-hour boundary check. Skip window scans if neither canonical changes nor due boundary/repair work exists. Multiple newly due ends during accelerated replay still receive their own output; coalesce their physical range reads where possible without dropping endpoints. Historical jobs use the same bounded definitions over fixed manifests. [Ownership and publication](data_flow.md#writer-ownership-and-fencing) govern every path.

## Repeated 24h scan cost

Define `D` as projected eligible Silver bytes in a representative 24h interval, assuming roughly uniform arrivals and ideal pruning. At one recomputation per new end:

- 24h views scan approximately `96 * D` bytes/day.
- 1h views scan approximately `96 * D/24 = 4D` bytes/day.
- 15m views scan approximately `96 * D/96 = D` bytes/day.
- All widths independently therefore read approximately `101D` bytes/day for each fact projection. Reading overlapping ranges together may reduce physical I/O but not all grouping/distinct work.

Illustration only: if projected D were 1 GiB, 24h recomputation alone would read about 96 GiB/day. With ten effective revisions per end, that component could approach 960 GiB/day. Actual physical reads depend on caching, column selection, file layout, predicate pushdown and shared scans. Daily partitions can require reading portions of two dates; poor row-group pruning can make even short windows expensive. Theme/entity expansion, exact distinct shuffles, spill, small files, object requests and Gold export add costs not captured by D.

If k old ends are invalidated, independent 24h queries may read about `k*D` again; a bounded common input range can reduce this. Arrival batching and late-data repair, not just the nominal 60-second trigger, determine revision count. A 10× replay compresses 96 logical source ends into one tenth the wall-clock time; it does not make their historical work disappear. Measure queue delay as well as task duration.

## Optimization stages after the initial baseline

1. **Tune bounded recomputation first:** project only needed columns; verify observation predicates/file statistics; compact small files; deduplicate dirty keys; share overlapping scans where feasible; bound replay intake and repair chunk size. Keep semantics and every requested window endpoint unchanged.
2. **Materialize versioned 15m cells:** recompute only changed cells from canonical facts, publish a coherent cell-version manifest, and assemble 1/4/96-cell windows. A late update or deletion replaces its whole cell and invalidates every dependent window. Missing cells remain missing rather than zero. Cell lineage must identify the Silver input vector and policy; cells left unchanged are reusable only when the invalidation ledger proves they are unaffected.
3. **Preserve exact distinct identities:** for new-event counts, one resolved event has one first-observation time, so disjoint-cell event counts are additive after canonical deduplication. Store additive counts/sums for genuinely additive measures. For article/topic/entity and event-document attention, retain per-cell membership relations such as `(bucket,document_key,dimension)` and `(bucket,event_id,document_key)`, with document-only membership for denominators. Union/deduplicate memberships across the window before counting. One document appearing in four cells still counts once in a 1h window. A membership deletion needs replacement/retraction, not a negative guess from old scalar counts.
4. **Consider further incremental state only if needed:** reference-counted membership, exact bitmap representations or native stateful Spark operations require separate design/benchmark review. Approximate sketches cannot silently replace required exact counts and cannot generally subtract expired/corrected observations. Flink reconsideration follows the [explicit criteria](architecture_comparison.md#flink-reconsideration-criteria).

Intermediate 15m aggregates are a proposed optimization, not an implemented layer or a reason to add another engine now. Distinct membership storage can remain large; it may reduce parsing and row width while retaining significant union/shuffle cost. No speedup is assumed. Coherent cell manifests and the existing Gold publication protocol must prevent mixing old/new cell revisions in one supposedly current window.

## Measurement and adoption gate

The normative comparison is **the initial exact bounded recomputation over identical pinned Silver input vectors and observation cutoffs**, plus hand-calculated fixtures. An optimized implementation must produce every same requested endpoint, exact integer counts, compatible floating scores, completeness flags, deduplication outcomes and post-failure results. Include old-time corrections, document repetition, dimension removal, source gaps and cross-feed duplicates.

Run [Experiment 2A](../planning/experiment_plan.md#experiment-2a--bounded-recomputation-cost-and-15m-optimization) before approving an optimization. Include cell construction/maintenance, repairs, storage, publication and recovery in the optimized cost; exclude one-time bootstrap from steady-state only when separately reported. Proposed adoption threshold: correct output and at least 30% reduction in steady-state compute duration or physical read bytes on the declared mixed workload, with no violation of latency, memory, lag or recovery hypotheses. This threshold is a review hypothesis, not a predicted benefit. If it fails, keep bounded recomputation and report the result.

Provisional numerical targets and their clocks are defined once in the [experiment target table](../planning/experiment_plan.md#provisional-numerical-targets). No exactly-once guarantee or performance result follows from this design.
