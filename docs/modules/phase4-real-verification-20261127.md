# Phase 4 real-data recovery and verification — 2026-11-27

Status: **PASS for the local real-data serving requirement.** This completes the
real-source extension left in the [shutdown handoff](phase4-handoff-20261123.md).
The [original report](phase4-verification.md) retains deterministic E2E/recovery,
benchmark and failure evidence; none of those historical results were overwritten.

## Preserved input and processing

Resumed from accepted Gold, without Kafka replay or M06 recomputation. The unchanged
generation is `ed0e057f64b1635719d0a5796e3ea033184e6ebaaaa0e415c44cc43ab4e7943e`,
scope **`p4_real_53a55e97c388`**. Input remains six verified HTTP GDELT archives for
2026-11-06 00:15 UTC: Events, Mentions and GKG, main and translingual feeds.
Their immutable versions/checksums/publications are in
`.local-data/phase4/real-20261123-v2/input.json`. All five M06 checkpoint commits and
8,559 consumed records were retained: 2,380 valid Events, 3,878 valid Mentions and
2,301 valid GKG facts. No synthetic record was substituted for this verification.

The owner started ClickHouse/Grafana and recreated ClickHouse after the memory
adjustment. The agent ran no Docker commands, migrations, system installations,
data deletions, commits or pushes.

## Export failures and fixes

The bounded-input settings alone still failed full evidence-array read-back at
512 MiB. A confirmed hot reload to 640 MiB cleared that boundary but did not fit
the complete workload. The owner then applied the updated Compose limit of
**1536 MiB**, with a **1024 MiB** ClickHouse server limit. This is a local resource
adjustment within `serving/`, not an architecture change or scalability claim.

A separate failure exposed JSON numeric ingestion changing a real longitude from
`-1.52472` to `-1.5247199999999999`. Read-only bit-level experiments confirmed the
different Float64 representation; toggling precise JSON parsing did not fix it on
ClickHouse 25.8.4.13. We did not loosen equality checks or overwrite conflicting
staging. `serving/clickhouse/binary.py` now encodes the three Gold relations with
typed RowBinary, preserving Float64 bits, integer counts, nullable values, UTF-8
strings, arrays and UTC microsecond timestamps. Control/status markers still use
JSON. The real ClickHouse regression now includes that exact longitude and share.
See the [official RowBinary wire format](https://clickhouse.com/docs/interfaces/formats/RowBinary).

Failed staging remains unactivated under its original publication identities.
The corrected serving artifact received a distinct identity; no historical binding
was rewritten. All original retry/diagnostic logs remain under `.local-data/phase4/`:
`real-publish-retry-20261127*.log`, `conflict-diagnostic-20261127*.log`.

## Actual successful execution

Using the private environment and Java/UTC settings in the [runbook](../operations/phase4.md):

```bash
.venv/bin/python -B -m serving publish --gold-namespace p4_real_53a55e97c388 --directory .local-data/phase4/real-20261123-v2/publication > .local-data/phase4/real-publish-retry-20261127-v4.log 2>&1
.venv/bin/python -B -m serving.real verify --directory .local-data/phase4/real-20261123-v2 > .local-data/phase4/real-verify-20261127.log 2>&1
```

Both exited 0. Export took **36.139s**, including Spark startup/pinned reads and
complete serving verification. Verification-only mode took **8.898s**, reusing the
recorded upstream run and leaving its original failed M07 log intact.

Publication: `3346702a1284def4df9f2c2beab495e90675a2bc9c7a8a274b57856830f341e0`.
All **100,296** rows passed exact typed content/inventory verification before activation:

| Relation | Verified rows |
| --- | --- |
| windows | 44,730 |
| baselines | 27,783 |
| bursts | 27,783 |

Result: `.local-data/phase4/real-20261123-v2/verification-result.json`. The publisher's
JSON receipt records timestamps, command, duration, activation, source generation and
counts. Real Grafana panel/filter queries passed scalar parity and populated country,
topic, media-attention and rolling views. Median query time was **46.788ms**, maximum
**382.769ms** for this sequential local check; these are not concurrent-user SLOs.

Real Firefox smoke passed using the actual top theme **TAX_FNCACT, count 1909**,
with a separate profile and screenshots in `.local-data/phase4/real-browser-20261127/`.
The test verifies initial real analytical text/count and scrolls lower panels without
query errors; it is not exhaustive pixel-level validation of every visualization.

## Analytical qualification

This is a retained historical replay, not live November 27 news. Select endpoint
**2026-11-06 00:30 UTC**, width **15 minutes**. Both feeds cover that quarter-hour;
the 1h/24h populations are partial and their flags remain visible. Historical support
is zero: 9,261 burst rows are INSUFFICIENT_HISTORY and 18,522 are
INCOMPLETE_OR_DEGRADED. No row is RANKED. The real source populates A01–A06, entities,
sources and supporting evidence; it does not prove historical burst eligibility or
detection accuracy. The deterministic fixture remains the separate numerical reference.

## Regression and remaining limits

- Real ClickHouse protocol/coordinate regression: **11 passed**, 0.852s;
  `resume-20261127-integration-final.log`.
- Existing offline regression: **153 discovered, 130 passed, 23 opt-in skips**,
  4.398s; `resume-20261127-regression.log`.
- The full earlier M06 batch-reference/fault matrix was not repeated. Upstream code,
  accepted snapshots and checkpoint bindings were unchanged; actual pinned Gold
  reads and all serving relations were reverified.
- Local single-node routing, bounded export size, broader PostgreSQL runtime
  credentials, replica consistency, protected restore, automatic failover and M09/M10
  remain subject to the original documented limits. No later phase is claimed complete.

All application changes remain under `serving/`. Project-wide edits are documentation.
See the runbook for the direct real dashboard link and reproduction commands.

Final checks: serving source compilation, 92 local file references, syntax of 13
Bash blocks and `git diff --check` passed. `final-state-20261127.json` confirms the
real serving generation equals accepted Gold, canonical owner STOPPED and no
unfinished native operations. No commit or push was made.
