# M07 serving and M08 dashboard

All Phase 4 implementation lives here. M07 consumes only the existing accepted-Gold
head/manifests and pinned relations, projects unchanged analytical values into
ClickHouse and authorizes complete-generation visibility. M08 is a provisioned Grafana
dashboard querying read-only serving views, with no direct M06 access.

- [Contract, structure and boundaries](../docs/modules/phase4.md)
- [Operations and reproduction](../docs/operations/phase4.md)
- [Actual verification, failures and limitations](../docs/modules/phase4-verification.md)
- [Analytical authority](../docs/project/business_problem.md)

From the repository root: `.venv/bin/python -B -m serving --help`.
The owner starts containers manually; application commands never invoke Docker.
No new Python dependency is required. Keep private environment files, exports,
checkpoints, browser profiles and large verification artifacts outside Git.

Historical stop point: [2026-11-23 low-battery handoff](../docs/modules/phase4-handoff-20261123.md). The pending real export was completed on 2026-11-27.

The real-data export retry passed: [2026-11-27 verification](../docs/modules/phase4-real-verification-20261127.md). The earlier handoff is historical.
