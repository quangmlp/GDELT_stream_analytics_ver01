# ADR-012: Natural output cadence for the M6 historical bootstrap

- Status: **Accepted** (2026-12-13).
- Decision owner: project owner/user.
- Approval evidence: owner instruction, 2026-12-13: "M6 historical bootstrap outputs (`windows`, `baselines`,
  `bursts`) use natural cadence (`15m` every 15 min, `1h` at `:00`, `24h` at `00:00`). All intermediate quarter
  tables (`occ`, `evidence`, `cells_distinct`, `cells_event_counts`, `cells_event_coords`) MUST still be computed
  and persisted for every quarter (96/day) so live incremental runs (which will stay on full cadence) can assemble
  off-cadence 28-day baselines directly from `cells`. Do NOT implement pruning/TTL of live full-cadence rows back to
  natural cadence yet; document it explicitly as deferred."
- Relates to: [window computation](../window_computation.md) §3 and §5; the requirement for overlapping views in
  [business problem](../../project/business_problem.md) lines 15/24/33 applies to the live path, which keeps full
  cadence.

## Context
The bootstrap produced every width at every quarter end. For a 2-day range that is 123.8 M window rows and the
24-hour windows dominate the assembly and the oracle reconciliation, which ran out of executor heap on GKE (attempt e).

## Decision
1. **Bootstrap outputs, natural cadence.** A window (E, w) is produced only when E is a multiple of w (UTC):
   15 min at every quarter end, 1 h at :00, 24 h at 00:00 (`storage.gold_assembly.on_cadence`). Spec
   `gold_cadence: natural` is the bootstrap default; `full` stays available.
2. **Exactness.** The cadence restricts the request grid only. A 28-day training end is the current end minus whole
   days, so it is on the cadence of its current end: every natural window, baseline and burst equals its
   full-cadence value (test: natural bulk = full bulk restricted to on-cadence windows).
3. **Quarter tables: every quarter.** `occ`, `evidence`, `cells_distinct`, `cells_event_counts` and
   `cells_event_coords` are computed and stored for all 96 quarters per day whatever the output cadence, so the live
   incremental path (full cadence) can assemble any off-cadence end and its 28-day baseline from `cells`.
4. **Live path unchanged:** full cadence. The Gold core default stays `full`; each manifest records `output_cadence`.
5. **Deferred, not implemented:** pruning or TTL of live full-cadence output rows back to natural cadence.

## Consequences
- After the bootstrap, off-cadence historical ends (e.g. a 24 h window at 13:15 inside the bootstrap range) are not
  stored; a consumer needing one assembles it from `cells` or waits for the live path, which writes full cadence
  from the handoff onward.
- The bootstrap oracle reconciliation and R5 compare the produced cadence only (all three widths at 00:00).
