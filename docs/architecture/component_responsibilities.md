# Component responsibilities and interfaces (B′)

**Status:** module boundaries for the B′ target under [ADR-008](adr/ADR-008-continuous-slot-incremental-spark.md).
- Module IDs M01–M10 are kept for continuity.
- These are responsibilities, not necessarily separate services.
- The legacy frozen-epoch responsibilities (writer fencing, generation acceptance, epoch Jobs) are in the version at
  Git commit `2c4a751` and in [ADR-003](adr/ADR-003-frozen-epoch-kubernetes-deployment.md).

| Module | Owns in B′ | Inputs → outputs | Key validation |
|---|---|---|---|
| M01 source discovery/download | `lastupdate*.txt` polling; `masterfilelist` gap recovery (`index_cache`); download, MD5 and ZIP validation; explicit missing slots | GDELT → Bronze objects on GCS + slot-ledger `ACQUIRED` / `MISSING` | Gap recovery after downtime; changed content; corrupt ZIP |
| M02 contracts/normalization | Parsers, typed equality, deterministic `row_id` and `business_key` (ADR-004), Silver locators | Raw rows → typed facts or quarantine | Codebook fixtures; identity stability |
| M03 broker publication | Idempotent publication; per-partition delivery ranges; completion markers written after flush | Bronze → Kafka topics + ledger `PUBLISHED` | Partial publish and restart; duplicate re-send; identical repeated markers |
| M04 storage / Silver | One Silver namespace per domain; locator partitioning; thin observation index (ADR-010) with dedup append; key-scoped canonical with merge-on-read; `Q*`; stage markers; Iceberg maintenance | Kafka micro-batches, or the Bronze batch bootstrap → Silver | Equivalence with full `canonical_sql`; replay after a crash at each commit; measured scan and rewrite amplification |
| M05 analytics/Gold | `m05-v1` formulas (unchanged), `m05-v2` quality, `m05-v3` outputs; `occ` / `evidence` / cells; gap algorithm; endpoint assembler; full single-pass oracle and densifier | Canonical Silver → Gold tables and endpoint revisions | [Window computation tests](window_computation.md#10-required-tests) R1–R5 |
| M06 incremental processing | The long-running Structured Streaming application; `foreachBatch` stage order; ledger consumption; dirty-endpoint scheduling; corrections; independent width publication | Kafka + Silver + Gold → revisions | Checkpoint replay; ledger-gated finalization; late data |
| M07 serving publication | ClickHouse revisions, evidence, releases, `released_*` views, deterministic attempts, off-path clean-up | Gold revisions → released ClickHouse data | [Serving contract](../modules/phase4.md#b-target-serving-contract-m05-v3) tests |
| M08 dashboard | Grafana panels over `released_*` views; document drill-down panel; no metric recomputation | Released views → dashboard | Panels read only released revisions; drill-down count equals released count |
| M09 observability/experiments | `gdelt_ops` stage events: t0–t8 per endpoint and width; Kafka lag; resources; qualification protocol | Telemetry → evidence | [Qualification protocol](../planning/experiment_plan.md#b-latency-and-qualification-protocol) |
| M10 deployment | GKE; Spark Standalone workers on separate nodes; persistent volumes; Workload Identity; long-running Deployments for ingest and streaming; batch applications for bootstrap, reconciliation and maintenance | Images and configuration → environment | Persistence across pod replacement; placement |

## Control-plane boundaries

- **Slot ledger (PostgreSQL):** expected source versions, delivery ranges and consumption. This is completeness
  evidence, not analytical truth.
- **Iceberg catalog:** table visibility.
- **Kafka:** offsets within retention.
- **Canonical Silver:** deduplicated facts.
- **Gold:** endpoint revisions and their snapshot provenance.
- **ClickHouse:** a disposable projection. Visibility is granted only by a release row.
- **Grafana:** read-only. It must not contain correction or analytical logic.

**Writers.** There is one writer per state ([data flow §5](data_flow.md#5-state-ownership)):
- the streaming application after handoff;
- the historical batch application only before handoff, or with the stream stopped.

Historical and live writers never run concurrently on one Silver namespace.

## Contract review checklist

Every module change specifies:
- schema and envelope version;
- identity and grain;
- timestamp meaning;
- producer and consumer ownership;
- validation and error outcomes;
- retry and idempotency behaviour;
- configuration;
- telemetry;
- representative fixtures.

Changes to `m05-v2` / `m05-v3` semantics require an ADR amendment.

## Minimal observability contract

- **Per module:** processed, valid, invalid and duplicate counts; failures and retries; run, batch and revision IDs.
- **Ingestion:** expected, verified and missing files, and availability delay.
- **Streaming:** offsets, lag and batch duration.
- **Serving:** publication duration, query latency and visible source cutoff.
- **Experiments:** CPU, memory, disk and network.

Use low-cardinality labels. Completeness derives from the slot ledger, not from a health check.
