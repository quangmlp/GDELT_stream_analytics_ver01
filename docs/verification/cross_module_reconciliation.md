# Cross-module reconciliation

Fresh read-only audit, 2026-11-29, of the retained real execution documented in
[2026-11-27 verification](../modules/phase4-real-verification-20261127.md).
Raw evidence: `real-audit-v3.json`, `real-dashboard-v3.json` and audit-only source
`audit_real_v3.py` in the [execution directory](test_execution_evidence.md#artifact-location).
This does not claim a newly executed full streaming replay.

## Bound dataset and generations

- Six HTTP-source archive versions, main/translingual Events/Mentions/GKG,
  source slot `20261106001500`; target `2026-11-06T00:30:00Z`.
- Frozen input: `.local-data/phase4/real-20261123-v2/input.json` and `contract.json`;
  all six current SQL registrations/publications matched retained bindings.
- Silver `p4_live_53a55e97c388`; Gold `p4_real_53a55e97c388`.
- Accepted generation `ed0e057f64b1635719d0a5796e3ea033184e6ebaaaa0e415c44cc43ab4e7943e`.
- Active publication `3346702a1284def4df9f2c2beab495e90675a2bc9c7a8a274b57856830f341e0`.

## Counts by boundary and grain

“—” means not applicable or not directly reread, not zero. Rejected/duplicate columns
refer to the named grain and evidence, not an attempt to equate unrelated counts.

| Stage | Input | Output | Rejected | Duplicate | Identifier/evidence; expected invariant | Actual result/status |
| --- | --- | --- | --- | --- | --- | --- |
| M01 retained acquisition | 6 selected archives | 6 verified ZIPs | 0 archive validation failures | 0 selected versions duplicated | Six SHA-256s/member CRCs and SQL source manifests; every selected file accounted for | VERIFIED now; original HTTP retrieval is prior evidence |
| M02 source parsing | 8,559 raw rows | 8,559 parser- and typed-accepted rows | 0 by fresh parser/normalizer pass and immutable publication counts | 0 repeated business keys in this corpus | Events 2,380; Mentions 3,878; GKG 2,301; `parsing-real.json` and independent raw projection agree | VERIFIED now on retained clean source bytes |
| M03 durable publication | 8,559 accepted source rows | 8,559 acknowledged records | 0 failed completion records | 0 injected redeliveries in this run | Six COMPLETE SQL publications, source counts/output bindings/barriers unchanged | VERIFIED retained producer evidence, not fresh replay |
| M06 committed transport | 8,559 Kafka log positions from declared zero offsets | 5 checkpoint commits; exclusive distances total 8,559 | 0 recorded malformed messages | 0 declared injections | Last Spark offsets equal durable processed head and satisfy source barriers | VERIFIED retained logs/control; broker retention/content not reread |
| M04 occurrence history | 8,559 occurrences | 8,559 prior observations | 0 quarantine in retained head/report | 0 per canonical receipt | Complete source set equals all six frozen versions; no partial source certified | PARTIALLY VERIFIED: head/receipts now, physical Silver reread blocked |
| M04 canonical facts | Events 2,380 / Mentions 3,878 / GKG 2,301 | Same VALID business-key counts | 0 disputed per head | 0 duplicate occurrences per head | Independent source identity counts equal retained canonical counts | PARTIALLY VERIFIED: native table read not repeated |
| M05 A01/A02/A05 | 2,380 eligible events per tested width | E=2,380; dimensional distributions and geography | 0 strict exclusions in this corpus | Event distinctness applied | Country/category totals, HHI/coverage/coordinates computed independently from source fields | VERIFIED served values at all widths |
| M05 A03 | 2,301 eligible WEB GKG facts | N=2,301 distinct documents; overlapping label memberships | 0 non-WEB rows in this corpus | 0 document collisions in this corpus | Denominator includes unlabeled docs; labels/evidence/source sets match independent calculation | VERIFIED served values at all widths |
| M05 A04 | 3,878 canonical Mentions | M=3,860 event-document pairs; A=798 WEB documents | Non-WEB excluded if present; no fabricated per-stage rejection count | 18 occurrences collapse at pair grain; not Silver duplicate facts | Exact pair/document sets and per-event attention, separate from GKG N | VERIFIED served values at all widths |
| M05 Gold bundle | 3 widths, one target, real labels and empty history support | 44,730 windows + 27,783 baselines + 27,783 bursts | No ranked rows | 0 duplicate dimensional keys in audited sets | All dimensional keys/end/generation, counts, arrays, values, support/cutoffs and statuses checked | VERIFIED independent values; original native acceptance prior evidence |
| M06 acceptance | Three complete output inventories | One accepted SQL head/manifest | No rejected candidate substituted | — | Operation COMPLETE/ACCEPTED, manifest checksum and source generation match | VERIFIED current control/object bindings |
| M07 serving | 100,296 accepted analytical rows | 100,296 active typed rows | 0 payload mismatches | Retry physical duplicates hidden by FINAL; no claim about physical storage count | Active generation equals accepted head; each typed inventory count/hash exact | VERIFIED read-only content and activation |
| M08 dashboard | Pinned real publication | Required panel/filter results and time-series values | No query errors | Multiplicity checked for series | Grafana responses match direct serving SQL and population/time labels | VERIFIED API checks and fresh real Firefox smoke; no exhaustive rendering claim |

For all three widths in this selected corpus E/N/M/A happen to agree because all
available facts fit the retained quarter-hour. **That does not make the 1h/24h source
coverage complete.** Missing source counts per dataset: 0 at 15m, 6 at 1h, 190 at 24h.
Source-complete is true only at 15m. Broader windows retain partial flags.

## Ten invariant decisions

| Invariant | Assessment |
| --- | --- |
| 1. Selected downloads accounted for | VERIFIED retained source bytes/manifests; no new HTTP availability claim |
| 2. Inputs classified | VERIFIED clean real corpus and fresh mixed valid/rejected Kafka fixtures; arbitrary dirty full-row reference limited by F02 |
| 3. Publication/acks reconcile | VERIFIED fresh standalone Kafka fixtures and retained real durable counts |
| 4. Consumer offsets reconcile | VERIFIED retained five-commit arithmetic; fresh connector consumption NOT VERIFIED due F01 |
| 5. Bronze provenance resolves originals | VERIFIED six remote archives and source/member/version checksums |
| 6. Silver identity/dedup | PARTIALLY VERIFIED: independent source keys and prior native parity plus current tests; F03 across-batch risk outstanding |
| 7. Bounded/incremental equivalence | PARTIALLY VERIFIED: retained independent reference evidence inspected; fresh native comparison blocked; new independent source arithmetic matches served Gold |
| 8. Late repair revises correctly | VERIFIED retained initial/corrected scalar outcomes by hand arithmetic; fresh M06 repair execution NOT VERIFIED |
| 9. Only accepted Gold visible | VERIFIED real accepted→active bindings and isolated M07 rejection/order tests, with mocked-authority limitation stated |
| 10. ClickHouse/Grafana agree | VERIFIED API scalar/series/subset checks for same pinned populations/releases |

No counts were forced across grains. Label memberships and 100,296 Gold rows are not
input throughput. Lost/duplicate analytical facts require canonical/reference comparison,
not subtracting pair/document/output-row totals. Full reference/recovery limitations
are in [semantics](processing_semantics_and_recovery.md) and [findings](module_findings.md).
