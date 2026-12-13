# Architecture decision records

ADRs are never rewritten silently. Superseded decisions keep their text and carry a status note that links to the
superseding record.

| ADR | Title | Status | Notes |
|---|---|---|---|
| [ADR-001](ADR-001-spark-hybrid-baseline.md) | Spark hybrid working architecture baseline | Accepted | Engine choice. Refined by ADR-008 |
| [ADR-002](ADR-002-prototype-bronze-append-only.md) | Application append-only Bronze for the prototype (SeaweedFS) | Superseded for new deployments by ADR-005 | Governs legacy SeaweedFS Bronze (attempt 8 and earlier) |
| [ADR-003](ADR-003-frozen-epoch-kubernetes-deployment.md) | Kubernetes deployment with explicit frozen epochs | **Superseded as the live processing model** by ADR-008 | Frozen epochs remain for migration and experiments. Its deployment facts (GKE, Spark Standalone, guarded image update) still describe the running attempt-9 cluster |
| [ADR-004](ADR-004-validation-and-identity-contracts.md) | Source-row accounting, GKG identity, bounded reference validation | Accepted; amended by ADR-008 and ADR-010 (D3 V2) | Identities unchanged. Reference validation becomes periodic reconciliation (A18); V2 re-derives full rows from Bronze |
| [ADR-005](ADR-005-bronze-on-gcs.md) | Bronze on Google Cloud Storage | Accepted (2026-12-11, via ADR-008) | Was deployed in attempt 9 while still Proposed |
| [ADR-006](ADR-006-incremental-gold.md) | True incremental Gold computation | Option A accepted for the legacy epoch path. Options B–D superseded by ADR-008 | B′ uses slot cells, the gap algorithm and endpoint revisions |
| [ADR-007](ADR-007-window-scoped-quality.md) | Window-scoped Gold quality | **Accepted** as `m05-v2` (2026-12-11) | Mention-row attribution; slot proxy for rejected rows (assumption) |
| [ADR-008](ADR-008-continuous-slot-incremental-spark.md) | Continuous slot-incremental Spark architecture (B′) | **Accepted** target (2026-12-11) | Decision register A1–A20. Performance not yet demonstrated |
| [ADR-009](ADR-009-accuracy-first-performance.md) | Accuracy first; performance from removing redundant work | **Accepted** principle (2026-12-12); O1 accepted for the experimental replay path only; O2–O3 Proposed; O4 resolved by ADR-010 | Replay objective 20–100 GB in ≈120 s is a project objective, not an SLA |
| [ADR-010](ADR-010-thin-silver-observation-index.md) | Thin Silver observation index; Bronze is the payload evidence | **Accepted** (2026-12-13); implemented, **not qualified** | Resolves ADR-009 O4; amends ADR-004 D3 V2; canonical schemas drop `equality_payload`/`raw_b64` |
| [ADR-011](ADR-011-canonical-gkg-field-retention.md) | Canonical GKG field retention | **Accepted** (2026-12-13); implemented, **not qualified** | Canonical GKG `source_fields` keep 14 of 27 positions; Bronze keeps all |
| [ADR-012](ADR-012-natural-cadence-bootstrap-outputs.md) | Natural output cadence for the M6 bootstrap | **Accepted** (2026-12-13); implemented, **not qualified** | Bootstrap windows/baselines/bursts at natural cadence (15m, 1h at :00, 24h at 00:00); quarter tables every quarter; live path full cadence; pruning deferred |
