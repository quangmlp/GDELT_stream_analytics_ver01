# Phase 6 experiment operations

Status: **future operational procedure, not an implemented runner**, 2026-11-29.
No scalability run was executed while preparing this guide. Start with the
[overview/map](../modules/phase6.md), [methodology](../planning/phase6/methodology.md),
[artifact schemas](../planning/phase6/artifacts.md) and
[implementation gates](../planning/phase6/implementation-roadmap.md).

## Existing interfaces

Use the project's existing `.venv` and private environment conventions in
[Phase 3 operations](phase3.md#environment-and-service-preparation),
[Phase 4 operations](phase4.md), [storage operations](../../storage/docs/operations.md)
and [ingestion operations](../../ingestion/OPERATIONS.md). The owner manages services;
this task does not start containers, install dependencies or change resource limits.
Do not rerun migrations/bootstrap merely to prepare an experiment.

These are existing interface-discovery/read-only inspection commands from repository
operations, **not Phase 6 commands and not newly executed verification**:

```bash
.venv/bin/python -B -m processing --help
.venv/bin/python -B -m serving --help
.venv/bin/python -B -m storage inspect owners
.venv/bin/python -B -m storage inspect operations
.venv/bin/python -B -m storage inspect heads
.venv/bin/python -B -m storage inspect repairs
```

SQL inspections require the existing private environment and access. They do not prove
services/owners are safe or data complete. There is no implemented Phase 6 prepare/run/
collect/analyze CLI. Future interfaces are **pending G2–G3 implementation**; record the
exact eventual invocation per run rather than inventing commands here. Existing demo/
reference/verification commands in earlier runbooks are bound to their own contracts;
do not rerun them on retained fixtures as a benchmark or reuse their checkpoint names.

## Preparation and preflight

1. Select E01/E02/E03/E04 and workload mode. Review its specification, dependency gates
   and scope; identify which measurements are possible now and which are blocked.
2. Prepare checksum-bound real inventories through existing ingestion/Bronze paths.
   Register expected source slots and actual selected versions; preserve byte/row/
   identity counts, parser policies, training/target endpoints and observation clock.
   Keep deterministic numerical fixtures separate from real performance data.
3. Freeze campaign configuration, randomized repetition order, budgets and artifact
   destination. Validate schemas/references and available disk for inputs, outputs,
   logs, reference state and retained failed runs. Never replace missing data with
   undeclared duplicates or a smaller complete-generation scope.
4. Reserve isolated topics, publication epochs, namespaces, query identities and
   persistent checkpoints through existing approved contracts. Verify retention and
   starting offsets, loaded Spark/Scala/connector/JAR versions and canonical owner
   state. Do not clear an unresolved RUNNING owner: resolve using existing recovery
   proof. M07 endpoint/database identity stays stable throughout the campaign.
5. Verify required services and configuration using owning runbooks. If unavailable,
   ask the owner to start the specific service using its existing profile; wait for
   availability before the affected test. Never downgrade an unavailable integration
   test into a claimed PASS. E03 additionally requires M10 placement/clock proof.
6. Verify collection and a tiny independent correctness fixture before admission.
   Establish observer overhead, clock uncertainty and counter-reset behavior; freeze
   pilot-derived settings before measured repetitions.

## Run and observe — future implementation sequence

1. Create a unique attempt and manifest; capture actual code/config/data/topology and
   exact sanitized commands. Start collectors before warm-up and record collector health.
2. Warm according to the frozen policy, retaining warm-up samples separately. Verify
   initial histories/consumer completion and declared endpoint scope. Do not use unseen
   sources to certify baseline completeness or count idle triggers as warmed work.
3. Mark measured start at the specified boundary, start the scheduled offered load and
   collect actual enqueue, acknowledgement, committed offsets and accepted-output events.
   Do not begin latency timing only after backlog disappears. Record batch/trigger,
   queue/owner/compute/repair/serving spans and resources continuously.
4. Monitor rates, lag/oldest unprocessed age, memory/disk, throttling, collector gaps,
   errors, dirty work, pending correction and active source cutoff. High CPU alone is
   not saturation; successful health checks alone do not prove completeness.
5. On safety threshold, stop offering new input and follow existing orderly shutdown/
   recovery. Retain logs/checkpoints/uncertain operations and mark FAILED or ABORTED
   with reason. Do not release ownership solely because a connection disappeared.
6. At measured input end, record offered/acknowledged counts and drain separately until
   the finite cohort, source barriers, required endpoints and conservative repairs are
   complete. Timeout is censored evidence, not a successful zero-duration drain.
7. For serving-scoped runs, use the existing accepted-Gold publisher and verify active
   generation, exact typed values and query-visible timestamps; M08 reads M07 only.
   Never fabricate an accepted-Gold object to shortcut the M06 integration boundary.

## Correctness, archival and comparison

Stop measured work before running the independent bounded reference so it does not
contend for resources. Read the same frozen Bronze independently into reference
Silver, never streaming Silver. Compare canonical relations first, then the full
declared Gold scope after repairs/acceptance. Preserve approved tolerances and explicit
operational exclusions; also check hand-derived expectations and coverage/eligibility.
Follow the current reference path's clean-fixture limitations until G1 resolves any
dirty-population comparison issue. A fast mismatching run is not admitted performance.

Seal artifact lengths/checksums, original logs/progress/resource samples, command exit
statuses and final manifest/results. Validate that all references resolve and final
admission is supported by independent correctness and complete telemetry. Retain
NOT_RUN levels, failures, outliers and missing metrics with reasons. Do not edit old
verification files or remove data/checkpoints as cleanup.

Analyze only matching cells with the declared units, realized variable values and
sampling/censoring rules. Keep raw files, per-run summaries and campaign comparisons
separate; name every included/excluded attempt. Plot rates/lag/resources, mode-specific
width costs, actual volume costs and strong/weak scaling as applicable. Reports state
whether evidence is local, distributed, historical-qualified or partial and include
reproduction/retrieval instructions. Close the separate mandatory recovery and replay
demonstration requirements before claiming coursework completion.
