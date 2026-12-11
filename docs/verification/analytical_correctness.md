# Analytical correctness and independent references

Authority: [A01–A07 and A03/A07 definitions](../project/business_problem.md),
[window contract](../architecture/window_computation.md), implemented
[Gold](../../storage/gold.py). No metric definition was changed for this audit.
See [execution evidence](test_execution_evidence.md) for current versus historical runs.

## Independent reference layers

1. **Executed Spark numerical fixture:** `tests/test_gold.py:GoldSparkTests` constructs
   declared facts and hand expectations. It calls production compute but compares to
   explicit independently specified answers, not another call to production compute.
   Boundary events at T−60m/T−15m are included where appropriate; exactly T is excluded.
   Conflicted events, WEB/non-WEB observations, repeated documents/pairs, unknown
   country, overlapping labels and empty results are checked. This suite passed 8/8,
   including its contract/publication tests; it is not a native storage test.
2. **Fresh real-source Python reference:** `audit_real_v3.py` independently reads the
   six checksum-bound Bronze ZIPs and projects source positions directly. It uses Python
   sets/counters and arithmetic, not `Gold.compute`, `burst_values`, production SQL or
   streaming Silver, to calculate all retained current-window relations. Every window
   key/end/generation, count/denominator, share, source/evidence set, geography and
   coverage/population flag matches serving. Inventory checks separately verify exact
   typed export content. The script is deliberately limited to this clean corpus,
   whose business keys are unique; it is not an alternative production parser.
   A separate `audit_parsing.py` pass freshly ran the actual parsers and pure typed
   normalizer on all 8,559 source rows: zero parser/typed rejects, exact occurrence
   provenance, expected unique business keys and zero disputes. This does not substitute
   for the independent arithmetic or for a physical Silver reread.
3. **Fresh independent hand scoring:** `audit_history.py` uses the declared deterministic
   seven-window X/Y fixture and ordinary arithmetic against three retained releases.
   It verifies mean/sample standard deviation, support, explicit training ends/cutoff,
   current x/N, expected/excess/lift/score, eligibility and rank. No metric helper is
   imported. All 18 combinations (3 releases × 3 widths × 2 labels) passed.
4. **Retained direct-Bronze bounded parity:** Phase 3 independently ingested frozen
   archives into reference Silver and compared all canonical relations and M05 outputs.
   Raw results/logs were inspected; native execution was not repeated due F01. This
   shared-metric path checks transport/state integration but alone cannot detect a
   shared formula bug. The three layers above provide separate expectations.

Analytical float comparisons retain approved `atol=1e-10`, `rtol=1e-9`. Identities,
counts, dimensions, flags, support/training endpoints, eligibility and ranks are exact.
Typed serving inventories require exact value preservation. No tolerance was loosened;
no new canonical exclusions were introduced.

## Real-source expectations and observations

Target `2026-11-06 00:30 UTC`; half-open observation-time intervals. Events use
DATEADDED first observation, Mentions their observation timestamp, and GKG its declared
document-observation proxy. Acquisition/publication time does not replace event time.

| Measure | 15m | 1h | 24h | Interpretation |
| --- | --- | --- | --- | --- |
| Event E | 2,380 | 2,380 | 2,380 | Distinct eligible event IDs, not independent real-world incidents |
| GKG WEB document N | 2,301 | 2,301 | 2,301 | Exact collection/document identity; unlabeled documents included |
| Mentions WEB event-document M | 3,860 | 3,860 | 3,860 | Pair grain, separate from GKG population |
| Mentions WEB document A | 798 | 798 | 798 | One document can mention multiple events |
| Missing files per dataset | 0 | 6 | 190 | Both feeds expected for every slot in the width |
| Source completeness | true | false | false | Broader windows are correctly partial |

All **44,730** window rows match independent arithmetic. Country buckets sum to E,
category levels separately use E, unknown country is retained, and known-country HHI
and coordinate coverage preserve their own denominators. Distinct topic/person/org
document counts and sources/evidence match; label totals need not sum to N.

All **27,783** baseline rows have support 0, null mean/stddev, empty training endpoints
and the proper `T-W` exclusive cutoff. All **27,783** burst rows have exact current x/N,
null expected/excess/lift/score/rank, with 9,261 INSUFFICIENT_HISTORY and 18,522
INCOMPLETE_OR_DEGRADED. These are correct unavailable scores, not zero surprise.
No real row is RANKED; this sample cannot demonstrate representative historical bursts.

The three widths have equal available counts because of the selected quarter-hour,
not because their intervals or processing costs are interchangeable. Additional
`followups.json` checks quantify occurrence→WEB pair reduction and verify actual
Grafana width/category/entity results against serving values.

## Positive scoring and correction expectations

Deterministic target: `2026-10-09 01:00 UTC`, scope `p3_gold_6eb45d355188`.
Seven daily historical samples have N=20 and X counts `[0,2,4,0,2,4,2]`.
Zero X with positive N is a genuine eligible topic zero. Y has 10 documents in each
historical window. Initial current X=15, Y=2, N=20.

Mean X share initially is 0.1; expected X=2, excess=13. Sample standard deviation
uses denominator n−1. Lift `(p+.0001)/(mu+.0001)-1` is approximately 6.4935064935;
score `(p-mu)/max(s,.0001)` is approximately 7.9608416640. X is rank 1. Y is
BELOW_THRESHOLD, rank null; its available negative score is not a ranked burst.

Later delivery adds one older current X document and one previous-day training X
document. Training sample 0/20 becomes 1/21; Y's sample becomes 10/21, preserving
its denominator. The old current observation belongs to the 24h window but not the
15m/1h windows at T. Independent checks against serving observed:

| Release / width | X/N | Support | Expected | Excess | Score | Rank |
| --- | --- | --- | --- | --- | --- | --- |
| Initial, all widths | 15/20 | 7 | 2 | 13 | 7.9608416640 | 1 |
| Corrected, 15m/1h | 15/20 | 7 | 2.1360544218 | 12.8639455782 | 8.7501296912 | 1 |
| Corrected, 24h | 16/21 | 7 | 2.2428571429 | 13.7571428571 | 8.9120834401 | 1 |

The subsequent quiet-endpoint release retains these corrected values at T. Exact
daily endpoints T−k*24h for k=1..7 and training cutoff T−W were checked for both
labels/all widths. No current-window data leaks into training. Initial versus corrected
release checks demonstrate retained repair outcomes, not newly executed repair jobs.

## Missing/null/empty and remaining limits

- Current tests check N=0, insufficient support, degraded/missing sources, empty
  generations, null geography and unavailable shares. Absent files are not empty ZIPs.
- Non-UTC host export regression passed both UTC and Asia/Ho_Chi_Minh, including
  microseconds, timestamp arrays and nulls; non-UTC Spark sessions fail closed.
- Typed-invalid raw-row representation differs by processing path (F02); blank-source
  diagnostics undercount empty strings (F04). Neither was hidden by altering comparisons.
- Ranking tie order is implemented as score descending, excess descending, stable
  dimension identifier. This audit's positive fixture has one ranked theme; no fresh
  multi-ranked exact-tie numerical fixture was executed. Add that focused verification
  when qualifying broader ranking workloads rather than claiming tie coverage here.
- Complete eligible real 24h/prior-28-day behavior, detection accuracy and later-stage
  deployment/performance remain deferred. Shared-code parity is not sole correctness
  evidence, and correct arithmetic is not evidence of real-news detection usefulness.
