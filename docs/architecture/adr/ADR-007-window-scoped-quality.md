# ADR-007: Window-scoped Gold quality (separating generation completeness from window quality)

**Status:** **Accepted** (2026-12-11) as quality policy **`m05-v2`**, with the amendment in §7. The decision is
recorded in [ADR-008](ADR-008-continuous-slot-incremental-spark.md) (A11).
- Sections 1–6 are the original analysis (Proposed, 2026-12-10) and are kept unchanged for traceability.
- **§7 is normative.** Where §3 and §7 differ, §7 governs. The mention-dispute attribution is the one place they
  differ.
- Implementation has not started. Deployed code still runs `m05-v1` with the global rules.

**Related:** ADR-006 (incremental Gold), ADR-008 (B′), P11 record in the
[hardening log](../../verification/stage_c_hardening_log.md).

## 1. Observation (P11, attempt 9)

- Epoch 2 (`8bb9ab9aa30f`) admitted 3 `INVALID_UTF8` rows, in GKG translingual slots 02:45 and 03:00. Epoch 1 had
  none.
- At epoch 1's endpoint 02:45, every one of the 93,065 window rows changed `quality_complete` from true to false.
- 51,406 bursts changed eligibility from `INSUFFICIENT_HISTORY` to `INCOMPLETE_OR_DEGRADED`.
- All counts, shares, baselines and burst values were identical.
- All 211,116 epoch-2 windows are quality-incomplete.
- P10 (one slot, 14 rejects) was likewise incomplete everywhere.

## 2. Why: two global rules in `storage/gold.py`

1. **Lines 195–202 (population level).**
   - If any canonical row of a dataset is non-VALID (`DISPUTED`, …) or any quarantine row exists, the whole population
     (`events_feed_union_v1`, `web_mentions_v1`, `web_documents_v1`) is marked `quality_complete = false` in
     **every** window.
   - Event disputes also degrade mentions.
2. **Lines 303–305 (scope level).** If **any** parser rejection exists in the pinned Silver head, every coverage row
   (every window end, width and dataset) gets `quality = False`. The comment cites the bounded path's "conservative
   global quarantine quality policy".

Neither rule looks at **where** the problem is. A rejected row in one 15-minute file degrades every window of the
cumulative scope, including windows that end before that file's slot, and it stays degraded for every successor
epoch of the domain.

**Consequences for continuous operation:**
- Baseline training samples require `h.quality_complete` (`gold.py:220`), and burst eligibility requires
  `t.quality_complete` (`gold.py:236`).
- Once any reject exists in a cumulative domain, every baseline loses its eligible history and every burst becomes
  `INCOMPLETE_OR_DEGRADED`, so **A07 can never rank again** in that domain.
- Rejects are common in real data: P10's slot had 14 and P11's eight slots had 3. Over a 28-day baseline horizon the
  rule effectively disables A07.
- This is a semantic property of the current policy, not a computation defect.

## 3. Proposed model

Separate two concepts that the current flag conflates.

**Generation-level input completeness** (property of the whole generation; already partly recorded):
- Every admitted source version is complete (C4 gate); this is unchanged.
- Parser rejects, quarantine and non-VALID counts per dataset and per source slot, recorded in the manifest
  (`pinned_input_quality` already holds totals) and exposed on the serving status.
- It describes the generation and **does not alter per-window flags**.

**Window-level quality** `quality_complete(T, W, population)` is false only if a problem is attributable to the
window interval `[T − W, T)` for the datasets feeding that population:
- **Canonical non-VALID rows:** attributed by their `observed_at`, exactly as they are counted.
- **Parser-rejected and quarantine rows:** they have no trusted parsed time, so they are attributed to their **source
  file slot** `[slot, slot + 15 min)`.
  - This is a proxy: GDELT stamps a file's rows at or near the file timestamp. Verify it against GDELT's field
    definitions per dataset before adoption.
- **Event disputes:** still degrade mentions, but only in windows containing the disputed event's observation.
- Source completeness (`source_complete`, `missing_sources`) is unchanged.

**Baselines and bursts:** no formula change. Their existing eligibility tests read the window-level flags, so a
reject removes only the affected training samples and current windows.

## 4. Predicted effect on P11 (estimate from the live epoch-2 publication; not a measurement)

| Endpoint | Width | Population | Rows | Quality-complete now | Window-scoped (predicted) |
|---|---|---|---|---|---|
| 02:45 | all | all | 93,065 | 0 | **93,065** (same as epoch 1) |
| 03:45 | 15 | all | 12,083 | 0 | 12,083 |
| 03:45 | 60 / 1,440 | events, mentions | 40,109 | 0 | 40,109 |
| 03:45 | 60 / 1,440 | `web_documents_v1` (GKG) | 65,859 | 0 | **0** (the interval contains slots 02:45 and 03:00) |
| **Total** | | | **211,116** | **0** | **145,257** |

Query and output: `.local-data/optA-20261210/q1-scoped-quality-prediction.jsonl`.

## 5. Risks and requirements

- **Semantic change:** published flags, burst eligibility and ranks change for affected windows. Historical
  publications are not rewritten; new generations differ from old ones. It needs a policy version (`m05-v2`) and
  disclosure in the dashboard text.
- **Attribution proxy:** a rejected row's true observation time is unknown. If GDELT emits rows whose times differ
  from the file slot, the proxy could leave a degraded window flagged complete. Mitigations:
  - verify per dataset;
  - widen attribution to the file's span of observed times;
  - keep the generation-level counts visible.
- **One policy everywhere:** M06 streaming, the B3 batch reference and the bounded path must implement the identical
  rule, or B3 parity fails. Reference parity stays the acceptance gate.
- **Tests:** rejects inside, before and after each window width; disputes; quarantine without a time; mentions via
  event disputes; baselines losing only affected samples; and a P11 replay reproducing the §4 prediction.
- **ADR-006 dependency:** with the global rule, the first reject forces a full recompute of every cell. Window
  scoping is a prerequisite for any benefit from incremental Gold (option B).

## 6. Decision requested

1. Adopt window-scoped quality as policy `m05-v2`, or keep the global rule and accept that A07 cannot rank in
   cumulative domains with rejects.
2. If adopted: approve the GDELT field verification for the slot-attribution proxy and the implementation across all
   three Gold paths, with B3 parity and the P11 replay as acceptance gates.

## 7. Accepted policy `m05-v2` (2026-12-11, normative)

**Decision:** window-scoped quality replaces both global rules. Item 1 of §6 is resolved in favour of window scoping.

### 7.1 Scope of a window

Window `(E, w, population)` covers the quarters `Q(E, w) = {E − w + i·15 min | i = 0 … w/15 − 1}`. These partition
the half-open interval `[E − w, E)`.

Populations map to datasets as follows:

| Population | Dataset |
|---|---|
| `events_feed_union_v1` | events |
| `web_documents_v1` | gkg |
| `web_mentions_v1` | mentions |

The source slots that affect the window are the `main` and `translingual` file versions of that dataset for every slot
`s ∈ Q(E, w)`. These are the existing `coverage_rows` slots.

### 7.2 Rule

`quality_complete(E, w, population) = false` if and only if at least one of these holds:

- **(a)** An affecting source file version has parser rejects, or quarantined rows attributed to its slot.
- **(b)** A canonical `DISPUTED` row of the population's dataset has `floor15(observed_at) ∈ Q(E, w)`.
- **(c)** Mentions population only: a VALID, collection-1 mention row with `floor15(observed_at) ∈ Q(E, w)`
  references an event whose canonical status is `DISPUTED`.

**Rule (c) amends §3.** Quality degradation is attributed to the windows containing the affected mention rows. It is
not applied globally to every window, and not only to the disputed event's observation window. These are exactly the
windows whose counts lost rows to the existing `NOT EXISTS` disputed-event exclusion.

**Removed:**
- the population-level global rule (`storage/gold.py` 195–202);
- the parser-rejection global override (`storage/gold.py` 303–305).

**Preserved:**
- `source_complete` and `missing_sources`;
- every metric filter (VALID, collection 1, disputed-event exclusion);
- every formula, threshold, epsilon and sigma floor;
- score, excess and ranking semantics.

**Visibility of reject counts.** Generation-level and slot-level reject, quarantine and non-VALID counts stay visible on
the operational dashboards and status surfaces. They no longer change window flags.

### 7.3 Historical baseline samples

The formula is unchanged. A training endpoint `h` is an eligible sample only when
`source_complete(h) ∧ quality_complete(h) ∧ N_h > 0`.
- Missing or incomplete samples are **excluded**. They are never treated as zero.
- A zero share is used only for a label absent from an eligible `h`.
- One bad slot removes at most one sample per `(time of day, width)`: the day whose window contains it. `support` drops
  by at most 1.
- `INSUFFICIENT_HISTORY` applies when fewer than 7 eligible samples remain.

### 7.4 When a result can be RANKED again

A result can be RANKED when all of the following hold:
- the current window no longer contains the affected slot or rows: the next endpoint for 15 min, after 1 h for 1 h,
  after 24 h for 24 h;
- `support ≥ 7`;
- `count ≥ 10 ∧ excess ≥ 5`.

When a quality problem is corrected (for example a dispute resolved by later evidence), the affected endpoints and their
baseline dependents are recomputed through the correction path in [window computation](../window_computation.md). They
may become eligible again.

### 7.5 Rejected-row attribution: an assumption, not proven

Parser-rejected and quarantined rows have no trusted parsed time. The policy **assumes** that their true observation
times lie within their source file slot `[slot, slot + 15 min)`.
- This must be verified per dataset against GDELT field definitions (`DATEADDED`, the mention time, the GKG date) and
  against real Bronze files.
- **If verification fails for a dataset,** the conservative fallback is to attribute that dataset's rejected rows to
  every window overlapping the span of observed times in the same file version. If that span can't be determined, use
  the file slot plus the 2-hour lateness horizon. This over-degrades rather than under-degrades.

### 7.6 Required implementation and acceptance

- All Gold paths implement the identical rule:
  - the B′ incremental assembler;
  - the full single-pass reference oracle (`Gold.compute`, policy `m05-v2`);
  - any legacy epoch path still in use.
- Acceptance:
  - rejects inside, before and after each width;
  - quarantine slot attribution;
  - DISPUTED attribution by quarter;
  - mention degradation through disputed events (rule c);
  - a baseline losing exactly one sample;
  - support 6 versus 7;
  - **a P11 replay reproducing §4: 145,257 of 211,116 rows quality-complete.** P11 had no disputes, so rule (c) does
    not change that prediction.
- Policy version: `m05-v2` is recorded in Gold plans and outputs. Historical publications are not rewritten.
