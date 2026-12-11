# Module findings and prioritized follow-ups

Inspection/execution date: 2026-11-29. Evidence root and exact commands are in
[execution evidence](test_execution_evidence.md). Severity concerns impact on this
audit/Phase 6 admission, not an unsupported claim of production incidents.
No Critical analytical defect was observed. No fix was applied.

## F01 — High — Environment: exact Java pin drift blocks native integration

- **Module/category:** M04/M06/M07; confirmed environmental limitation, not a wrong
  analytical-result defect.
- **References:** [storage/config.py](../../storage/config.py), lines 62–67 `check_jvm`;
  [runtime pin](../../storage/runtime-versions.json); [storage/spark.py](../../storage/spark.py)
  session validation; [native regression](../../tests/test_storage_native_merge.py), line 38.
- **Expected:** the runtime used for native/source export matches the frozen supported
  Java/Spark/Scala tuple, or a reviewed compatibility update is explicitly qualified.
- **Actual:** Java `17.0.21.1+2-1-26.04.1-Ubuntu` is installed; the pin is
  `17.0.21.0.3+1-1-26.04.1-Ubuntu`. Spark 4.1.3 / Scala 2.13.17 match. The guard rejects
  both the native regression and actual connector spike before their assertions/consumption.
- **Evidence:** `spark-native-merge.log` (one test ERROR), `connector-spike.log`, their
  execution JSON and 12 producer receipts. No matching Java 17 installation was found
  in inspected JVM/local dependency locations. Java 8 is not a compatible alternative.
- **Reproduce:** set the documented Java 17 home and run the recorded native regression
  or `processing spike` in a fresh directory; exact invocation is in the evidence guide.
- **Impact:** fresh canonical Silver reads/writes, full M06→M07 replay, native checkpoint/
  repair/recovery/reference requalification cannot pass now. Direct numerical Spark
  fixtures use their own session and do not exercise this guard; their success does
  not remove the blocker.
- **Recommendation:** owner chooses restoration of the matching runtime or an explicitly
  reviewed pin/compatibility update. Do not monkeypatch `VERSIONS`, spoof the JVM version
  or disable validation. Then rerun the native and full integration/recovery gates.

## F02 — Medium — Dirty-source full-row reference has incompatible representations

- **Module/category:** M02/M04/M06 reference; confirmed validation limitation, already
  acknowledged in [Phase 6 methodology](../planning/phase6/methodology.md). Not evidence
  of wrong eligible facts or lost original Bronze bytes.
- **References:** [normalize.py](../../storage/normalize.py), lines 104–107;
  [envelopes.py](../../processing/streaming/envelopes.py), lines 29–40;
  [publication.py](../../storage/publication.py) parser-reject handling;
  [reference.py](../../processing/batch/reference.py), lines 33–39;
  [existing typed-reject test](../../tests/test_processing_envelopes.py), lines 43–59.
- **Expected:** an audit claiming full canonical-row equivalence must define how raw
  rejected-row evidence and parser-rejected source rows are represented on both paths.
- **Actual:** for the same parser-accepted but typed-invalid latitude `999`, archive
  normalization stores `raw_b64`; Kafka normalization intentionally preserves Bronze
  provenance and stores null. The audit reproduced identical row ID/reason/fields with
  exactly one differing field, `raw_b64`. Full `exceptAll` cannot regard them as equal.
  Source-parser rejects are not published at all; bounded archive ingest can have extra
  quarantine rows, while streaming records rejection counts/source provenance instead.
- **Evidence:** `contract-edge-probes.json`; existing typed-reject test passes, confirming
  that provenance-only behavior is intentional. This is not a complete dirty-corpus
  native reference run; that remains blocked by F01.
- **Reproduce:** use `EnvelopeTests.fixture('events')`, set source position 56 to `999`,
  reparse/rebuild its valid transport envelope, and compare `normalize(raw,...)` with
  `decode(envelope,...)` using the same batch timestamp. The only changed field is
  `raw_b64`. For invalid UTF-8, compare publication rejection accounting with direct
  archive quarantine rather than expecting a Kafka message.
- **Impact:** existing parser-clean parity results remain valid. Arbitrary dirty-corpus
  full-row parity is NOT VERIFIED and cannot be admitted merely by relaxing float
  tolerance or dropping rejected rows.
- **Recommendation:** approve the narrow reference evidence-equivalence/reconstruction
  and rejection-accounting rule before dirty-corpus experiments. Preserve identities,
  statuses, dispositions and Bronze recoverability; no silent operational exclusions.

## F03 — Medium — Cross-batch conflicting occurrence needs native verification

- **Module/category:** M04/M06; static correctness risk / missing regression, **not a
  dynamically confirmed native corruption defect**.
- **References:** [Silver.apply](../../storage/silver.py), lines 179–182 and 209–215;
  [envelope self-consistency](../../processing/streaming/envelopes.py), lines 29–40;
  [consumer digest/barriers](../../processing/streaming/control.py), `source_digests`
  and `completed_source`.
- **Expected:** repeated source occurrence identity must either have identical content
  or fail closed, independent of micro-batch fragmentation.
- **Actual inspection:** unequal payloads are checked within `incoming` only. The
  occurrence MERGE inserts unmatched row IDs and has no matched-payload comparison;
  its desired-state check tests presence of row IDs. An unequal later occurrence
  appears able to be ignored rather than rejected. No inspected regression tests
  this in two native `apply` calls.
- **Evidence:** `contract-edge-probes.json` proves two individually self-consistent
  envelopes can decode to the same occurrence ID with unequal equality payloads.
  Native two-batch behavior was **not** executed because of F01. Whole-source digests
  protect completeness; do not infer incorrect complete Gold from this probe alone.
- **Reproduce after F01:** in a fresh namespace/frozen batch, apply original occurrence
  in batch 0 and its self-consistent altered-country payload in batch 1. Check for
  rejection before acceptance and preservation of canonical values. Repeat with both
  payloads in one batch to compare the existing guard.
- **Impact:** adversarial/conflicting-input guarantees may depend on batch boundaries;
  clean deterministic source replay conclusions are not disproved.
- **Recommendation:** run that minimal native regression, then fix only the demonstrated
  comparison gap or explicitly constrain the supported producer contract through review.
  Do not change business-key dispute semantics or claim transport hashes authenticate
  source bytes per row before the whole-source proof completes.

## F04 — Low — Blank source names are omitted by a null-only diagnostic

- **Module/category:** M02/M05; confirmed diagnostic predicate mismatch by source
  inspection and pure normalization probe; full native manifest reproduction blocked.
- **References:** [normalization](../../storage/normalize.py), lines 87–100;
  [Gold manifest diagnostic](../../storage/gold.py), lines 373–378;
  [analytical definition](../project/business_problem.md), source-diversity paragraph.
- **Expected:** missing upstream source names are counted separately in pinned input
  quality evidence, including empty TSV fields.
- **Actual:** a valid GKG row with an empty source field normalizes to `source_name=''`.
  Gold's `web_observations_without_source_name` counts only `source_name IS NULL` and
  omits that row. Valid Mentions use the same blank-string convention.
- **Evidence/reproduction:** `contract-edge-probes.json`; set GKG source position 3 to
  empty, normalize, and inspect the predicate above. The row remains valid, has blank
  source name and does not satisfy the null-only predicate.
- **Impact:** input-quality/source-diversity disclosure undercounts missing names.
  No change to document/event counts, denominators or burst scores was observed.
- **Recommendation:** after approval, include blanks in this diagnostic and add a focused
  regression. Preserve upstream source strings and the existing analytical populations.

## F05 — Medium — Historical scoring qualification remains deferred

- **Module/category:** M05/M08; intentionally deferred acceptance, not a defect.
- **References:** [real verification](../modules/phase4-real-verification-20261127.md#analytical-qualification),
  [business definition](../project/business_problem.md#baseline-and-burst-proposal),
  [Phase 6 E02](../planning/phase6/E02-window-size.md).
- **Expected:** real eligible historical scoring requires comparable complete prior
  windows, not merely a nonempty dashboard or correct synthetic formula.
- **Actual/evidence:** fresh real audit confirms support 0, no ranks, 9,261
  INSUFFICIENT_HISTORY rows and 18,522 INCOMPLETE_OR_DEGRADED rows. The deterministic
  fixture supplies seven eligible comparisons and positive X ranking instead.
- **Reproduce:** rerun the read-only real/history audit sources from the evidence index.
- **Impact:** current outputs are correctly labeled, but real detection quality and
  representative 24h/history workload conclusions remain DEFERRED.
- **Recommendation:** profile/freeze sufficient real history before making those claims;
  keep smaller clean/partial diagnostics explicitly qualified. Do not fabricate zeros.

## F06 — Medium — Distributed/hard-failure and restore qualification is deferred

- **Module/category:** M04/M06/M09/M10; intentional scope/verification gap.
- **References:** [Phase 2 gaps](../../storage/docs/phase2-final-verification.md),
  [Phase 3 verification](../modules/phase3-verification.md),
  [problem sections 6.3–6.4](../../problem.md), [Phase 6 roadmap](../planning/phase6/implementation-roadmap.md).
- **Expected:** independent-node scale/failure evidence and explicit source-to-sink
  semantics before distributed or exactly-once claims.
- **Actual/evidence:** retained M06 failures are controlled exceptions followed by Spark
  stop and explicit owner-token recovery; checkpoints are host-local. Complete restore,
  SIGKILL/node-loss/partition, replication and complete continuous M09 measurements
  are not established by this audit. ADR-002 intentionally does not enforce Bronze WORM.
- **Reproduce:** inspect the retained five-case proof/commands and placement inventory;
  there is no new destructive probe in this task.
- **Impact:** local correctness does not qualify E03, production failover or full
  coursework recovery completion. These missing tests are not unexpected local failures.
- **Recommendation:** retain the existing local acceptance; implement authorized M09/M10
  dependencies and safe distributed failure campaigns separately. No new monitoring
  stack or architecture redesign is required by this finding.

## F07 — Low — Exact-tie ranking fixture remains unexecuted

- **Module/category:** M05; missing focused numerical test, not a confirmed sort defect.
- **References:** [Gold.compute ranking](../../storage/gold.py), final burst SQL;
  [numerical test](../../tests/test_gold.py); audit `history-arithmetic.json`.
- **Expected:** equal score/excess resolves reproducibly by the stable label identifier.
- **Actual/evidence:** source SQL orders by score descending, excess descending and
  dimension; the executed positive corpus has one ranked X, so it does not test a tie.
- **Reproduction:** after runtime qualification, use two eligible labels with identical
  current/history shares and excess, vary input partition/order and compare exact ranks.
- **Impact:** implementation is consistent by inspection, but an exact-tie execution
  claim is NOT VERIFIED. This does not invalidate the observed X/Y ranks.
- **Recommendation:** add/run that narrow fixture when qualifying broader ranking
  workloads; no production metric or ranking-rule change is proposed.

## Documentation consistency

Module boundaries and A03/A07 semantics agree with inspected code. The Phase 3/4
verification reports accurately delimit parser-clean/synthetic/local and controlled
exception evidence; their dated PASS is not current-environment proof. The exact Java
pin and current installed runtime now disagree (F01), not the recorded historical
results. Phase 6 already flags F02/history/instrumentation/placement dependencies.

Keep general “full-row parity” statements conditional on the supported representation
and clean fixture until F02 is resolved; add the cross-batch qualification once F03 is
executed. Missing `phase1.md`/`phase5.md` files are documentation organization, not proof
of missing M01 or completed M10. The dashboard's explicit endpoint filtering and global
time-picker behavior agree with its runbook. No unrelated historical document was edited.
