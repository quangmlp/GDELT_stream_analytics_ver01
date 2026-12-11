# E04 — Genuine input data volume

Status: specification only; corpus ladder and capacity remain to be measured.
Incorporates [methodology](methodology.md), [artifacts](artifacts.md) and the existing
[profiling protocol](../gdelt_workload_profiling.md). Legacy Experiment 4 concerns
fault recovery; it is not this E04.

## Experimental contract

| Item | Specification |
| --- | --- |
| Objective | Measure elapsed time, resource use and storage amplification as genuine input grows |
| Research question | How do 1×/2×/5×/10× unique source corpora change costs at fixed resources and execution semantics? |
| Hypothesis | Costs increase with actual parsed bytes, unique facts and dimension fan-out, with possible nonlinear shuffle/spill/storage thresholds |
| Independent variable | Nested corpus volume levels 1×, 2×, 5×, 10× relative to a profiled real base; primary unit is unique expanded source bytes; report compressed bytes and actual row/identity counts too |
| Controlled variables | Feed mix as far as real data permits, software, resources, partitioning policy, pacing mode, policies, seed/order, cache policy, stage boundaries, evaluation endpoints and training configuration |
| Dependent variables | Total/drain/stage duration, source rows/s and bytes/s, CPU, peak memory, I/O/shuffle/spill, canonical/output cardinality, logical and physical storage consumption |
| Workload | Separate full acquisition/replay-to-accepted pipeline and bounded historical computation blocks; serving export may be an explicitly timed additional stage |
| Dataset/provenance | Real distinct archive versions/checksums with nested inventory and actual volume ratios, temporal coverage, source completeness, identities, memberships and duplicate rates |
| Infrastructure | Fixed declared local or M10 distributed profile, identical storage services and budgets across levels |
| Measurement boundaries | Pipeline begins at declared preparation/publication boundary and ends after complete acceptance; report acquisition/parsing/spooling separately; bounded timing starts before planning and ends after materialization/acceptance |
| Warm-up | Excluded trial per level under declared cache policy; fresh isolated namespaces/checkpoints for measured inputs, never deduplicate against a previous level's canonical tables |
| Repetitions | Five per level/workload block; fixed input inventory reused across repetitions, independent run identities |
| Collection | Boundary counts and bytes, M06 phase/acceptance spans, resource and storage inventories, Spark task metrics, independent correctness audit |
| Raw artifacts | Archive inventory/checksums, source slots, replay plans, snapshots, storage inventory by layer, event/resource logs, outputs and reference comparison |
| Aggregation | Median/IQR by actual volume; records/bytes per elapsed second; per-stage costs and storage amplification by layer; retain failed capacity levels |
| Interpretation | Relate cost to realized bytes/fan-out and scan-eligible data; distinguish data growth from longer idle input pacing or larger requested endpoint scope |
| Threats | Changing density/coverage, non-nested samples, repeated duplicates, physical layout/compaction, caches, disk exhaustion, source selection bias and history outside active windows |
| Acceptance | Corpus growth is genuine and auditable, all admitted runs correctness-qualified, exact realized ratios shown, stage and storage accounting reproducible; unavailable higher levels NOT_RUN |

## Constructing the ladder

Profile before selecting a base size. Choose nested real archive inventories at
approximately 1/2/5/10 times expanded bytes; freeze an allowed size deviation after
the pilot and report actual ratios, never relabel an inconvenient size as exactly
10×. Each archive has its existing source identity/version, feed, slot, checksum,
compressed/expanded length, parser version, row counts and canonical fan-out.
Retained Bronze references may be reused across runs; preserve original bindings.

Replaying the same identities ten times measures duplicate handling and transport
load, not tenfold unique volume. Do not manufacture unique IDs or shift timestamps
and call the result real historical expansion. Such synthetic controls, if later
approved, must be a separately labeled workload with independent expected results.

For a full pipeline block, process every selected source into fresh isolated state.
For a fixed-window bounded block, more old data outside all current/training ranges
may leave eligible work unchanged. Record files/rows actually scanned and eligible;
that is evidence of pruning, not proof of processing 10× analytical input. Prefer
natural density increases within fixed supported ranges where available. If expansion
requires longer time coverage or extra target endpoints, report a separate coverage
block and its confounds rather than claiming volume is the sole changed variable.

Keep the widest current interval and daily prior-28-day training requirements
explicit. The retained quarter-hour real sample cannot qualify complete daily
windows or representative historical burst baselines. Missing support stays visible
in eligibility/coverage outputs. The deterministic scoring corpus validates formulas,
not real historical capacity. A smaller justified corpus is valid limited evidence;
it does not silently satisfy the coursework's broader volume ambitions.

## Execution and storage accounting

1. Freeze inventories, policies, target/training endpoints, clock and a reference
   expectation for every level. Pilot storage/RAM/time budgets before repetitions.
2. Hold resources and pacing policy fixed. Prefer maximum safe replay for elapsed
   completion tests; explicitly separate producer-limited time from compute time.
3. Run each level in independent namespaces/query identities, then drain, finish
   conservative repair and accept the full declared generation.
4. Independently ingest the same Bronze inventory into reference Silver and compare
   canonical relations before all Gold families. Ineligible real windows still
   require exact coverage/status/count agreement.
5. Inventory Bronze, Silver data/metadata, Gold, checkpoints, Kafka retained bytes,
   serving export, reference state and scratch separately at declared boundaries.

Report unique logical bytes separately from allocated physical bytes, replicas,
versions and shared references. Do not sum snapshots that reference the same data
files twice. Storage amplification states its numerator and denominator, for example
canonical physical bytes / unique expanded source bytes. Record whether compaction,
retention or temporary files affect the sample; do not trigger maintenance merely
to improve a result. Preserve failed-run scratch and report it separately. No data
deletion is part of the experiment protocol without separate owner authorization.

Outputs: actual-volume versus total/stage time, useful throughput, memory and storage
curves, plus corpus/coverage limitations. Stop at owner-approved resource limits;
OOM/disk-pressure runs are retained failed evidence, not omitted successful levels.
