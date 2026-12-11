# Phase 6 implementation roadmap and decision gates

Status: design preparation only. M09/M10 are **not complete**. This document sequences
future authorized work, not permission to implement it now. See the
[scope/map](../../modules/phase6.md), [instrumentation inventory](instrumentation.md)
and [coursework statement](../../../problem.md).

## Readiness categories

| Category | Current state | Evidence required to advance |
| --- | --- | --- |
| Documentation/design | Specifications prepared; awaiting review | Review common definitions, schemas, E01–E04 and open decisions below |
| Instrumentation | Partial component groundwork | Validated continuous offsets/resources/progress, time correlation, stage accounting and collector health |
| Local experiments | Not ready for acceptance runs | Calibrated pacing, real corpus, correctness audit and artifact/preflight gates; diagnostic timings alone insufficient |
| Distributed experiments | Blocked on M10 | Independent placement, resource/clock/storage proof and distributed smoke/reference run |
| Final reporting | Pending measured evidence | Repeated correctness-qualified runs, reproducible aggregation, raw evidence and disclosed unavailable levels |

The local prototype through M08 is reusable. Phase 2 backup/restore and representative
history gaps remain deferred; they become dependencies only when a particular run
claims those capabilities. No storage redesign or automatic failover is required to
prepare local measurements.

## Milestones in dependency order

| Gate | Objective / owners and dependencies | Deliverables | Verification / acceptance |
| --- | --- | --- | --- |
| G0 scope review | M09 with module owners; this package | Approved workload modes, measurement boundaries, budgets and schema review | No unresolved ambiguity about counts/clocks/cohorts or historical versus synthetic claims; decisions recorded |
| G1 data and correctness preflight | M01–M05 interfaces reused; G0 | Profile/inventory, real nested corpus candidates, deterministic hand expectations, independent-reference plan | Source versions/checksums/coverage/training freeze; reference handles selected parser/quarantine populations; exact and approved float comparisons pass on a small isolated fixture |
| G2 reproducible run envelope | M09, existing M10 profile; G0/G1 | Manifest/config/result validation, isolation/correlation and raw-artifact registry | Schema rejects incomplete bindings; rerun same tiny frozen input with fresh identities gives equivalent canonical/Gold results; no competing owner or resource reuse |
| G3 measurement collection | M09 with minimal hooks at owning boundaries; G2 | Continuous progress/offset/resources, enqueue/ack/acceptance traces, checkpoint/stage/serving associations | Counts reconcile; split/empty/rejected sources and checkpoint lag correctly distinguished; resets/gaps detected; non-UTC timestamps correct; observer overhead and cross-clock error quantified |
| G4 E01 pilot then repetitions | M03/M06/M09; G1–G3 | Global pacing calibration, frozen rate/duration/drain levels, repeated finite pipeline cells | Offered versus acknowledged versus completed load distinguishable; backlog and recovery observable; independent correctness gate for every admitted result |
| G5 E02 diagnostic boundary and runs | M05 review, M06/M09; G1–G3 | Reviewed width-isolation interface with default production behavior preserved; width × mode repeated measurements | Isolated width agrees with normal full reference; materialization timed; full-generation acceptance regression passes; missing real history explicitly qualified |
| G6 E04 volume ladder and runs | M01/M04/M09; G1–G3 | Profiled nested source levels, capacity/storage accounting, repeated fixed-resource runs | Actual unique growth proved; duplicates not counted as unique volume; reference parity per level; unsupported levels and capacity failures retained |
| G7 distributed readiness | M10 deployment/integration; can proceed alongside local gates | Independent nodes, static workers, accessible persistent state, partitions, clock/resource/placement evidence | Multi-node Spark/Kafka/storage/serving smoke and independent reference pass; canonical-owner fencing remains intact; node/executor placement observed |
| G8 E03 strong then weak scaling | M09 on M10; G3/G7 and suitable G1/G6 corpus | Matched distributed one-worker baseline, feasible 2/4/8-worker cells, placement/time/resource evidence | Same per-worker envelope and strong-scaling input; weak-scaling realized ratios; exact reference parity and no unsupported worker claims |
| G9 analysis/report | M09; completed feasible cells | Versioned analysis inputs, comparison tables/plots, reproducibility instructions and limitations | All contributing attempts discoverable, failures/censored samples included, calculations reproducible, no unqualified local-to-distributed extrapolation |

G4/G5/G6 can be implemented sequentially once common collection is valid; do not run
them concurrently against the canonical owner. Distributed G7 is a Phase 5/M10
dependency, not infrastructure to smuggle into a Phase 6 runner. G9 records unfinished
gates instead of marking the entire project complete.

## Decisions and smallest investigations before execution

1. **Real data/budget:** choose feeds, actual history, base volume, disk/RAM/time limits
   after the existing profile. GKG is required for the adopted topic workload, but the
   assignment does not independently mandate every optional feed in every experiment.
   Do not claim 28-day eligible baselines from seven days or the retained quarter-hour.
2. **Pacing/cohort:** G4 pilot establishes attainable offered/acknowledged rates and
   common warm/measured/drain duration. Specify global versus per-file pacing and
   preparation/spooling boundaries. No unmeasured 5,000 records/s promise.
3. **Finite M06 scope:** freeze endpoint/clock traces and bootstrap inventory; assess
   nonstationary full-range recomputation. If data cannot support repeated nonempty
   batches/due endpoints, label finite-job diagnostics, not steady stream capacity.
4. **E02 width boundary:** review the narrow M05 diagnostic selection described in
   [E02](E02-window-size.md), its request/coverage dependencies and regressions before
   implementing it. Until then isolated cells remain unavailable, not inferred from
   post-compute output filtering.
5. **Clocks/telemetry:** choose synchronization/error and observer overhead budgets
   after calibration; validate checkpoint decoding against actual Spark commits.
   Agree per-record acknowledgement-to-generation mapping or explicitly report only
   cohort/window latency where mapping is unavailable.
6. **Topology:** owner confirms available independent hosts, equal CPU/RAM envelopes,
   network, shared storage, secret distribution and sufficient campaign partitions.
   Review placement evidence before accepting an E03 level. Eight hosts are a candidate,
   not an available resource claim.
7. **Cache/interference:** declare warm/cold/unspecified conditions. Do not purge global
   caches, restart services or trigger compaction without separate authorization.
   If cold state cannot be established, do not label it cold.
8. **Reference edge populations:** G1 checks parser-rejected and quarantine provenance
   representations using existing contracts. Resolve only concrete comparison gaps;
   do not weaken counts/status/identity equality or silently exclude dirty rows.
9. **Performance goals:** five repeats are the default; three are exploratory. Any SLO
   from legacy H1–H7 needs explicit campaign review and hardware/workload evidence;
   correctness and evidence completeness remain mandatory without an arbitrary SLO.

## Coursework coverage beyond these four experiments

[Problem statement sections 6.4 and 8](../../../problem.md) require loss/duplication,
checkpoint/offset/recovery analysis and a replay-visible emerging-event demonstration.
Retain the [legacy fault protocol](../experiment_plan.md#experiment-4--fault-tolerance-and-recovery)
and existing [Phase 3 recovery evidence](../../modules/phase3-verification.md) /
[Phase 4 evidence](../../modules/phase4-verification.md). They establish specific local
boundaries, not the outstanding distributed worker-termination experiment. M09/M10
must schedule and report that qualification separately; E04 data volume is additional
and never replaces it. No exactly-once conclusion follows from checkpointing alone.

For final presentation, use a checksum-bound replay with an eligible historical
baseline, hand/reference-confirmed increased topic, accepted Gold, verified serving
activation and M08 time/population labels. Capture timeline and visible ranking/values.
The current real-source zero-support sample cannot alone prove that demonstration;
the deterministic positive fixture is separately labeled. This is a reporting gate,
not permission to add alerts, new metrics or another analytics engine.
