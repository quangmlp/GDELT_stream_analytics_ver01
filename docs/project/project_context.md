# Project context

**Phase 0 completed on 2026-11-09 by explicit owner instruction. Candidate A is the accepted working baseline; Phase 1 now implements local download/validation, Kafka publication and historical replay as described in the [module documentation](../modules/ingestion.md); later work remains in the [roadmap](../planning/development_roadmap.md).**

Global News Event Stream Analytics with GDELT is a distributed platform for historical exploration and near-real-time monitoring of global news. It must integrate automated ingestion, distributed messaging/storage/compute, Bronze/Silver/Gold, analytical serving, visualization, monitoring and measurable recovery/scalability experiments.

The central question is how to detect emerging topics and changes in attention with low processing latency and correct recovery behavior. [Requirements](requirements.md) own coursework constraints; [business problem](business_problem.md) owns analytical definitions. [ADR-001](../architecture/adr/ADR-001-spark-hybrid-baseline.md) records architecture approval, and the [README](../../README.md#authoritative-documentation) indexes authoritative topic documents.

## Environment and evidence

- User-reported development host: Ubuntu, approximately 6.6 GiB RAM and 7.6 GiB swap. CPU/free disk remain unverified. Run small components incrementally; swap is not processing capacity.
- Final multi-host Kubernetes/cloud access, storage capacity and budget are unconfirmed. Paid resources are not assumed; local development can proceed meanwhile.
- [Dataset analysis](../data/gdelt_dataset_analysis.md) records the source investigation. The [Phase 2 overview](../modules/phase2.md) links implemented Bronze/Silver/Gold, durable coverage and bounded repairs. [Dated verification/addendum](../../storage/docs/phase2-final-verification.md) records local Spark/S3/JDBC and recovery-fixture evidence; full restore, representative real historical baseline qualification, distributed throughput and scale-out evidence remain incomplete. The seven-day profile is not established by those small fixtures.
- Completing discovery accepts architectural direction; it does not certify an implementation or experimental outcome. The former [completion plan](../planning/phase0_completion_plan.md) is superseded, not a remaining entry requirement.

Distinguish verified source/sample facts, estimates, hypotheses and working contract rules. Update implementation-facing contracts from real files and tests; use ADRs for significant architectural changes. No architecture comparison is being reopened.
