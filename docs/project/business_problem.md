# Business problem and analytical meaning

Status: working analytics specification for the accepted Candidate A baseline. Refine against implementation/reference tests; detection quality and performance remain unvalidated. Bounded M05 is implemented; [Phase 2 status](../modules/phase2.md) and the [verification/addendum](../../storage/docs/phase2-final-verification.md) distinguish numerical fixtures/real window checks from unqualified representative real historical scoring.

> **B′ note (2026-12-11).** The metric definitions and the baseline and burst formulas here are **unchanged** under [ADR-008](../architecture/adr/ADR-008-continuous-slot-incremental-spark.md). Two things change:
> - which windows count as degraded follows the window-scoped policy `m05-v2` ([ADR-007 §7](../architecture/adr/ADR-007-window-scoped-quality.md#7-accepted-policy-m05-v2-2026-12-11-normative));
> - storage and serving follow `m05-v3`: sparse baseline and burst rows, and document evidence in drill-down tables instead of arrays ([window computation](../architecture/window_computation.md)).

News analysts, media intelligence teams, geopolitical researchers, and monitoring organizations need to distinguish a real increase in news attention from normal fluctuations in publishing volume. The primary question is: **Which topics increased most strongly in the latest window relative to historical behavior?**

The platform should return a ranked list containing topic/entity, window boundaries, current article count, share of coverage, expected count, absolute excess, relative lift, baseline support, score, source diversity, representative source identifiers, and data-completeness status. Users must be able to inspect the supporting country, category, time, and outlet distributions.

## Definitions proposed for the initial system

- A topic is a GKG theme code; an entity is a person or organization label extracted upstream. Identifying entirely new semantic topics using embeddings or clustering is a stretch goal.
- Event activity counts unique GDELT event identifiers first observed in a window. It does not count independently verified real-world incidents.
- Topic/entity attention counts distinct source documents containing each label, once per document per window. Mention attention counts distinct event-document pairs; these are different measures and must be named separately.
- Country activity uses action location; actor affiliation and all countries mentioned in a document are separate dimensions. Geographic concentration initially reports country share and a concentration index, with a map for valid coordinates.
- Rolling views cover `[T-W, T)` for W = 15 minutes, 1 hour, or 24 hours, advancing every 15 minutes in UTC. A one-hour tumbling bucket alone does not satisfy the rolling-view requirement.
- News-observation timestamps drive low-latency monitoring; reported occurrence date supports historical event-date exploration. Preserve both. Do not infer sub-day occurrence times from a day field.

These working definitions follow the [dataset findings](../data/gdelt_dataset_analysis.md). Record significant changes to metric meaning explicitly; do not reopen discovery to implement routine details.

## Mandatory analytics catalogue

This is the authoritative working metric specification; the [data model](../data/preliminary_data_model.md) owns keys/types/eligibility and [window computation](../architecture/window_computation.md) owns scheduling/recomputation. Build and test these metrics in their analytical modules. A01–A07 have a bounded implementation with numerical/reference evidence; this does not establish detection accuracy, representative eligible real historical baselines or performance. The definitions below remain authoritative and are not changed by implementation status.

For each result select one population, UTC `[T-W,T)` interval, canonical input vector and publication. All mandatory rolling outputs use W=15m/1h/24h and 15m steps; filter observations to the interval **before** taking distinct identities or unioning labels. Required-field-invalid/disputed records are excluded with counts; optional missing dimensions are retained as unknown. Partial results disclose coverage and do not masquerade as complete zeroes.

| Metric ID / requirement | Definition and denominator | Required output / edge behavior |
| --- | --- | --- |
| A01: country/time event activity | `count(distinct event_id)` by action country using `event_first_observed_at`, population `events_feed_union_v1` | Country counts plus unknown bucket and total E; counts sum to E. Actor affiliation is a separate optional view; daily occurrence-date exploration uses a different time-basis label |
| A02: category distribution | Same eligible E, grouped separately by EventRootCode, EventBaseCode or EventCode; initial dashboard root-level, drill-down base/action | Count and share `category_count/E`; unknown code is retained. With E=0, counts are zero and shares unavailable. Do not combine hierarchy levels into one denominator |
| A03: theme/entity attention and emergence | For each theme/person/org label d, `x_d=count(distinct document_key containing d)` in `web_documents_v1`; `N=count(distinct eligible WEB document_key)` including documents without labels | Count/share `x_d/N`, label kind, source diversity and evidence identifiers. Sum across labels may exceed N. Count rankings are separate from burst rankings; unsupported/new labels remain labeled as new/insufficient-history |
| A04: media-attention trends | From WEB Mentions, `m_e=count(distinct (event_id,document_key))` for each event within `mention_observed_at`; total pairs M and distinct WEB documents A also reported | Per-event `m_e`, M, A and distinct source identifiers; one document mentioning two events contributes two pairs but one to A. Raw occurrence counts are diagnostics, not article attention. Topic coverage-share series use A03's independent GKG denominator, never M or A |
| A05: geographic concentration | From A01, known-country total K, country share `n_c/K`, and `HHI=sum((n_c/K)^2)` | Counts, shares, HHI and coverage `K/E`, with unknown E-K. K=0 makes HHI/shares unavailable; E=0 makes coverage unavailable. Map distinct events with valid action coordinates, preserving coordinate/unknown coverage; no spatial-cluster algorithm is implied |
| A06: rolling views | Re-evaluate A01–A05 and A07 for the three declared widths at every aligned end | Expose width/start/end, observation time basis, input cutoff, source/quality status and revision. A tumbling 1h/24h result does not replace these overlapping views |
| A07: relative-attention burst ranking | Apply the baseline formula below to A03's x and N for each label kind/width; exclude incomplete/degraded current and historical windows | Score, count/share, expectation, excess, lift, baseline support/version and stable rank. Answer “which topics increased most strongly?” using eligible **theme** scores; person/org lists are separate. N=0 or insufficient support returns unavailable, not zero surprise |

For source diversity, use distinct upstream `SourceCommonName` (GKG) or `MentionSourceName` (Mentions) strings among eligible observations; missing names are counted separately, not invented as domains. Any derived URL-domain normalization is a separately versioned optional projection. A04's strict event-linked list excludes disputed event identities and retains unmatched non-disputed IDs as unenriched, matching the data contract. Confidence filtering is off initially; report quality rather than silently selecting a threshold.

A03/A07 initially use the base GKG Themes, Persons and Organizations lists, parsed with the frozen field grammar and exact-label policy. Enhanced offset lists do not create extra label observations; proximity-only enrichment and entity aliases are optional later policies. N is still based on all eligible documents, not only those containing the selected label. Baseline support n counts eligible historical windows with N>0, including genuine zero-count windows for d; it is not the number of days in which d was mentioned.

## Hand-calculated acceptance fixture

These are symbolic normalized facts, **not sampled news or executed test results**. Assume required source intervals are complete, all facts WEB where applicable, and no other observations in the previous 24h. For T=01:00 UTC on a chosen date:

- Events: ID 1 at 00:00, country US, root 01; ID 2 at 00:15, US, root 14; ID 3 at 00:45, unknown country, root 14. An event at exactly 01:00 is outside all windows ending T.
- Mentions: (1,A) at 00:00 and 00:15; (2,A) at 00:15; (2,B) at 00:45. An identical transport retry does not add a canonical occurrence or pair.
- GKG: document A at 00:00 and 00:15 has theme X/person P; B at 00:45 has themes X,Y/person P/organization O; C at 00:45 has no labels. A/B/C denote exact document keys, not resolved stories.

Expected 1h: E=3, US=2, unknown=1; root shares 01=1/3 and 14=2/3; K=2, coverage=2/3, HHI=1. Mentions M=3 pairs, A=2 documents, event-1 attention=1 and event-2 attention=2. GKG N=3, theme-X x=2, theme-Y x=1, person-P x=2, organization-O x=1. The 24h values are identical under the stated empty-history assumption. Expected 15m: E=1 (unknown country), K=0/HHI unavailable; Mentions M=1/A=1; GKG N=2, X=1/Y=1/P=1/O=1. Never sum A's repeated per-cell document counts to get the 1h count.

Extend fixtures while implementing the relevant module: boundary timestamps, missing/empty slots, invalid fields, cross-feed repeats, conflicting IDs, removed labels and corrections changing window membership. These analytical fixtures do not block the initial Events parser. Keep independent expected values alongside the relevant test/metric version.

## Baseline and burst proposal

For a dimension d and a complete window ending T, let `x` be its distinct-document count and `N` the count of all eligible distinct documents in that window. Let `p=x/N`. Candidate comparison ends are exactly `T-k*24h` for integer k=1..28, with the same width/population/identity policy and no current-window overlap. Exclude incomplete/degraded prior windows and those with N=0, whose coverage share is undefined; include a zero topic count when N>0 and the topic is absent. Missing files are not zero observations. For W=24h the most recent comparison ends at the current window start, so its exclusive cutoff may equal that start without future-data leakage.

From these prior coverage shares calculate mean `mu`, sample standard deviation `s`, and support `n`. Report:

- Expected count: `N * mu`; excess: `x - N * mu`.
- Relative lift: `(p + epsilon) / (mu + epsilon) - 1`.
- Ranking score: `(p - mu) / max(s, sigma_floor)`.

Initial experimental settings: `epsilon=0.0001`, `sigma_floor=0.0001`, `x>=10`, excess `>=5`, and at least seven complete baseline observations. These are tunable hypotheses, not calibrated thresholds or statistical significance guarantees. With `N=0`, return unavailable, not a burst. Newly appearing topics lacking baseline support go to a separate new-topic list. Sort by score, then excess, then stable topic identifier; retain lift so analysts can compare interpretations of “strongest.”

A synthetic illustration: if current coverage is 50/1,000 articles and baseline mean share is 0.01 with standard deviation 0.005, expected count is 10, excess is 40, and score is 8. This is arithmetic, not an observed GDELT result.

Pin the baseline version, eligible source population, normalization rules, and input cutoff for every score. A live query must use a complete baseline snapshot whose exclusive training cutoff is at or before its window start. Replaying history must reproduce the baseline available at that simulated time; using later data would introduce leakage. The 7-day workload profile does not establish a 28-day analytical baseline or detection accuracy.

## Interpretation and evaluation

Higher attention is not proof of increased event severity. Translation, syndication, outlet coverage changes, entity ambiguity, geocoding, and extraction errors can create apparent bursts. Source-normalized shares reduce one source of bias but do not remove these effects. Display counts and completeness alongside rankings; do not claim causal or predictive validity.

Evaluate usefulness with a small, documented set of known news periods and analyst inspection of ranked themes and supporting documents. Evaluate numerical correctness separately against a bounded batch reference. Candidate quality measures are top-k agreement, ranking stability under replay, alert frequency, and sensitivity to thresholds, source outages, and syndicated coverage. No labeled ground truth or detection accuracy has yet been established.
