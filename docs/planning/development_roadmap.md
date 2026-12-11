# Development roadmap

**Phase 0: completed. Phase 1: download, validation, Kafka publication and historical replay implemented; validation evidence is recorded by the tests and retained run reports.** Candidate A is the accepted working baseline under [ADR-001](../architecture/adr/ADR-001-spark-hybrid-baseline.md). The owner's transition instruction supersedes the former Phase 0 exit/approval plan.

## Phase 1 — small local ingestion and parser modules

M01/M02/M03 now form the integrated Phase 1 module: `ingestion/downloader` discovers/retrieves all six streams, `validator` checks and preserves archive evidence, `publisher` parses and publishes acknowledged Kafka batches, and `replay` selects historical Bronze with configurable rate and resumable progress. Existing pure parser and immutable local storage helpers are retained. Historical download does not publish; incremental ingestion and replay use the same publisher. The only local service added is a minimal Kafka broker through Compose. See [module interfaces](../modules/ingestion.md), [operations](../operations/ingestion.md) and README for exact setup/test commands. Phase 1 adds no Spark/Silver/Gold deployment. M04/M05 bounded paths and coverage/repair contracts now have local service evidence; see the [Phase 2 overview](../modules/phase2.md) and [verification/addendum](../../storage/docs/phase2-final-verification.md). Full original acceptance is still incomplete.

### First task — M02 offline Events-row parser

Status: completed for this scoped row parser; all 11 unit tests and Python compilation pass. See the [implemented contract](../data/preliminary_data_model.md#implemented-m02-events-projection). The broader local ingestion work is now implemented as described above.

Implement a small Python module with one pure interface:

```text
parse_event_row(raw_row: bytes, *, source_id: str, row_number: int)
    -> ParsedEvent | RejectedRow
```

**Input:** one headerless GDELT 2.0 Events TSV row and caller-supplied source identity/1-based row number. The caller owns file iteration; this module does not download files, open ZIP archives or mutate storage.

**Parsed output:** event ID, reported occurrence date, UTC first-observation timestamp, event/base/root codes as strings, all 61 source fields, and source/row provenance. Verify the positions of only these projected fields against the existing codebook/sample evidence during implementation. Keep other fields as strings until their consumers need typed mappings.

**Rejected output:** source/row provenance, original row bytes, a stable reason code and concise diagnostic. Reject invalid UTF-8, incorrect field count, invalid/missing event ID, or invalid/missing required date/time. Preserve optional blanks and leading-zero event codes. Handle LF/CRLF record terminators without stripping field content. Do not replace bad timestamps with arrival time.

**Tests:** a valid row with independently specified expected values; optional/trailing blanks; leading-zero codes; LF/CRLF/no final newline; invalid UTF-8; too few/many columns; bad/missing ID/date/time; occurrence date older than observation time; and deterministic results/provenance on repeated input. Construct small edge fixtures honestly and add checksum/provenance for a real source fixture when used. Source observations inform tests; do not label synthetic rows as downloaded data.

**Acceptance:** every supplied row yields one typed result or explicit rejection; projected fields and UTC semantics match independent fixture expectations; raw rejected bytes are recoverable; repeated input is deterministic; relevant unit tests and Python compilation pass offline. Report exact commands and results. Global deduplication/conflict resolution, geography normalization, other datasets and downstream analytics are separate work.

This is the exact first implementation task. A full typed positional mapping, seven-day dataset or storage prototype is not required to implement or test it. Refine the existing [data contract](../data/preliminary_data_model.md) only as source behavior/tests require; document minor details there rather than creating an ADR for each field.

### Subsequent Phase 1 work

Parser/retrieval integration, publisher/replay unit tests, offline CLI tests and the opt-in real local Kafka producer/consumer fixture tests cover the Phase 1 workflows. These are small correctness/recovery observations, not scalability benchmarks. Run the [workload profile](gdelt_workload_profiling.md) when ingestion is usable and local disk permits; reuse its evidence for sizing. Keep changes module scoped and documentation synchronized. Commit only when explicitly requested.

## Later implementation sequence

Phase 2's approved documentation baseline is the [storage module](../../storage/README.md), with detailed [module acceptance criteria](../../storage/docs/implementation-plan.md). The owner-approved [prototype amendment](../architecture/adr/ADR-002-prototype-bronze-append-only.md) retains SeaweedFS with application append-only Bronze. Practical M04b handoff and M04c native smoke/rebuild tests pass; full recovery/restore acceptance remains incomplete. Minimum bounded M05 is implemented. The [final verification and 2026-11-22 addendum](../../storage/docs/phase2-final-verification.md) record locally verified coverage reconstruction and bounded correction/dependency revisions. Representative real historical baseline, full restore/maintenance and broader fault-qualification gaps remain. The [Phase 2 overview](../modules/phase2.md) indexes requirements, contracts and runbooks; M06 remains outside this implementation. No further storage-backend evaluation is required for prototype progress.

| Phase | Work |
| --- | --- |
| 2: storage foundation/history/reference | M04a compatibility/catalog → M04b durable Bronze/publication handoff → M04c canonical Silver/rebuild → M05 bounded Gold/baselines; refine field mappings and measure storage/resource behavior |
| 3: streaming processing | M06 Spark micro-batches consuming Phase 1 Kafka, late repair and recovery; compare with the bounded reference |
| 4: serving | M07 accepted-Gold export and query visibility; M08 required dashboard views |
| 5: distributed integration | M10 multi-node deployment, persistent state, replication and placement evidence on confirmed resources |
| 6: experiments | M09 throughput/window/scale/fault experiments and measured optimization decisions |
| 7: reproducibility | Clean reproduction, final requirement evidence and operational documentation |

Phase 3's agreed implementation scope, milestones and open decisions are in the
[M06 implementation guide](../modules/phase3.md), with current preparation commands
and current streaming interfaces in the [operational runbook](../operations/phase3.md).
The owner has subsequently authorized implementation and real local verification.
All six milestones passed local execution gates, including five controlled failure/restart
boundaries, retained real-source replay and independent frozen-Bronze reference parity.
The agreed local Phase 3 scope is complete; see the [verification report](../modules/phase3-verification.md).
Multi-node deployment, unbounded acquisition and representative real historical qualification remain outside this acceptance.

Monitoring hooks and configuration portability accompany each module. Seven-day profiling and storage compatibility are implementation/validation tasks, not retrospective Phase 0 blockers. Final infrastructure access, data volume and performance remain unverified; address them in the corresponding work. Candidate B is historical reference only. Preserve [experiment plans](experiment_plan.md) and technical semantics; significant changes to the accepted baseline use follow-on ADRs.

## Phase 4 implementation status

M07/M08 are implemented under `serving/`; the [module guide](../modules/phase4.md),
[operations](../operations/phase4.md) and [verification report](../modules/phase4-verification.md)
record actual gates. The corrected Kafka/M06/ClickHouse/Grafana run passed, including
separate-process serving recovery, late repair, idle advancement, browser smoke and
local latency measurements. Deterministic local acceptance passed. The owner subsequently required real-source
data; real M06 passed, and the export memory/Float64 issues were resolved in the verified 2026-11-27 continuation.
See the [low-battery handoff](../modules/phase4-handoff-20261123.md). No M09/M10 or
distributed-deployment completion is implied.

Real-data continuation passed on 2026-11-27: all 100,296 real Gold rows were verified and served, with actual Grafana and Firefox checks. See the [completion evidence](../modules/phase4-real-verification-20261127.md). The earlier low-battery handoff is superseded; M09/M10 remain outside scope.

## Phase 6 design preparation

The [Phase 6 documentation package](../modules/phase6.md) specifies E01 input throughput,
E02 window size, E03 distributed scale-out and E04 genuine data volume, with a shared
methodology, artifact schemas, instrumentation gap analysis and operational guide.
Status: **documentation prepared, experiments not executed**. M09 has partial component
telemetry only; M10 multi-node deployment remains incomplete. Neither module is marked
complete by this preparation. The [implementation gates](phase6/implementation-roadmap.md)
sequence corpus/correctness, run artifacts, measurement collection, local experiments,
M10 distributed readiness, scale-out and reporting.

E03 waits for Phase 5/M10 placement and distributed smoke evidence. E02 isolated width
measurement requires a reviewed M05 diagnostic boundary; existing production computation
still computes all three widths. Real historical coverage, volume and pacing levels
require profiling before selection. Preserve the [legacy fault/recovery protocol](experiment_plan.md#experiment-4--fault-tolerance-and-recovery):
the [coursework statement](../../problem.md) requires it and the replay-to-dashboard
emerging-event demonstration independently of the additional E04 volume experiment.
