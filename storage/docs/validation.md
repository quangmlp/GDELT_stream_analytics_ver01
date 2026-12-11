# M04 validation and evidence

**Evidence archive:** latest consolidated verification is [Phase 2 final verification plus the 2026-11-22 prerequisite addendum](phase2-final-verification.md). It records local coverage/repair tests and the still-incomplete original Phase 2 acceptance. These are dated executions, not a statement that services are currently available. Dated evidence and original failures below are preserved; undated mandatory-criterion/runtime/limitations summaries near the end belong to the earlier audit baseline, not current service availability.

## Prototype M04b acceptance — 2026-11-21

The owner approved application-level append-only Bronze in [ADR-002](../../docs/architecture/adr/ADR-002-prototype-bronze-append-only.md), retaining SeaweedFS. Historical strict C06 remains FAIL / INCOMPLETE and is not a prototype gate. All dated results below remain historical; no past failure is relabelled.

| Executed check | Actual result |
| --- | --- |
| Clean-environment full unittest discovery | 100 discovered: **84 passed, 16 skipped**, zero errors/failures, 1.446 s. `/tmp/m04b-prototype-offline.log`. |
| `M04_TEST_BRONZE_HANDOFF=1 python -B -m unittest discover -s tests -p test_bronze_append_only.py -v` with existing private configuration | **9 passed**, 0.477 s: eight offline regressions plus the real SQL/S3 fixture. No Spark starts. |
| Prototype setup | Backed up and removed only the exact historical deny-only bucket policy; readback confirmed `NoSuchBucketPolicy`. Existing identity grants and credential files unchanged. No replacement protection policy. |
| New synthetic source/batch | Source `4cd3dfd916ff611005f2fcd323d7d8d02a66ef4e419b69117340c4347eff660d` REGISTERED; batch `m04b_prototype_dbd2e5caf7e64b9a80cebd3f2201f8ec` READY. Three BRONZE PUT API calls; matching retries/conflicts made zero additional PUT calls. OWNER read/normalized one accepted row. |
| Preservation verification | Full SHA-256 readback of 48 pre-existing archive/source-manifest objects matched. Earlier sources, batches, owners, operations, heads and publications were identical; exactly one synthetic source and batch were added. Private environment/identity files unchanged. |

The executed M04b artifact is `9530a175f7a2172fe719b5e24fac66eee77c9bbc5e21cefb83c2d1c4b7d043a1` on base revision `6bcf6171314bdfa257d22d4664d5d181605193cc`. Source and batch manifest bindings were not rewritten. Manifest URI: `s3://gdelt-bronze/manifests/batches/m04b_prototype_dbd2e5caf7e64b9a80cebd3f2201f8ec.json`; SHA-256 `7672da10dbaddeb316147cabbfaf3d4a3b5b4d71240d4a918bc8f7917a2e0126`.

Evidence: `.local-data/m04b-prototype/20261121T094151Z/{setup-result.json,historical-policy-before.json,control-before.json,handoff-tests.log,preservation-result.json}` and `.local-data/m04b-prototype/handoff-dbd2e5caf7e64b9a80cebd3f2201f8ec.json`. Synthetic records/objects are retained. No historical object or owner marker was a fault fixture. One early offline fixture run failed because its S3 double raised Python KeyError for missing objects; the double was corrected to model S3 NoSuchKey, and the final results above passed.

**Practical M04b storage/handoff gate: PASS.** This does not establish backend immutability, the full original durable-coverage contract, Kafka broker qualification, Spark/Iceberg execution, M04c/M05 completion or Phase 2 closure. Continue the existing M04c then M05 sequence; do not reopen backend selection.

**Latest authorization verification: 2026-11-16 — canonical PostgreSQL ownership tested; full M04 acceptance remains incomplete.** PostgreSQL and S3 are user-operated. Earlier missing-service/runtime observations below are historical, not current availability checks. The agent did not operate infrastructure or change system packages/permissions. SeaweedFS remains a candidate; M05/M06 are outside this fix.

## Prototype M04c native smoke and rebuild — 2026-11-21

Following the practical M04b gate, only the existing downstream compatibility path changed: the runtime pin now selects the already-installed `17.0.21.0.3+1-1-26.04.1-Ubuntu`; Spark's runtime row-level operation group filter is disabled for the reproduced MERGE planner failure; pinned reads use the supported `versionAsOf` option. No package/JDK installation or dependency upgrade occurred. A focused native regression was recovered from the preserved work, not the larger Phase 2 framework.

| Executed check | Actual result |
| --- | --- |
| `RUN_PHASE2_NATIVE_MERGE=1` isolated Spark/Iceberg regression with cached JARs and explicit JDK/bridge | **1 PASS**, 16.932 s. Reproduced the default TableReference planning failure, then verified conflict/deduplication, repeated MERGE, actual commit properties, and both pinned read APIs after a later append. Temporary local files only. |
| Existing owner release | The previously approved token `85989bd540ed4c30b66a699a5fd1e6e3` was rechecked with no unfinished operations, then released through the existing command. No other stale marker was released. |
| `M04_TEST_PROTOTYPE_SILVER=1` existing-service test using the new synthetic source | **1 PASS**, 36.161 s: native ingest, coherent pinned read, same-operation retry with unchanged receipts, isolated rebuild and bidirectional full-row parity. |

Batch `m04c_prototype_81237b076941` is READY, bound to artifact `1ff277e0fa2d91df209ae5bd896c69e478be9f43a025a7f231fec2e92efe7122`. Its new Bronze batch manifest SHA-256 is `add5ad9e46e47db3b2776e15d6110869fd93433484354e09bb6f5486b4b3c3f1`. The earlier M04b/historical bindings were not rewritten. Silver namespace `m04c_prototype_81237b076941` and rebuild namespace `m04c_rebuild_81237b076941` use the existing database/catalog/warehouse.

Actual counts: observations 1, events 1, quarantine 0, mentions 0, GKG 0. COMPLETE operation `df0be02800e82ce5e2aec70e7f432a87d9eca144b2e7e1ab628912aa5c9bcaaa` records all five native receipts and a canonical head; COMPLETE rebuild operation `9335c66191cab6762ae12d852e87f14d7662ff8ab8894c862a18ab574065e347` matches its logical rows. No rebuild cutover or historical table cleanup was performed.

Evidence: `.local-data/m04b-prototype/20261121T094151Z/{approved-owner-release.json,m04c-native-regression.log,m04c-services.log}` and `.local-data/m04c-prototype/81237b076941.json` (complete UUID/snapshot vector and head). The smoke fixture does not establish full fault/restore/lifecycle acceptance, M05 completion, distributed readiness or Phase 2 closure. Continue bounded Gold implementation without another storage-backend evaluation.

Final clean-environment discovery after adding the Silver smoke fixture: **102 discovered, 84 passed, 18 skipped, no failures/errors**, 1.351 s; `.local-data/m04b-prototype/20261121T094151Z/offline-final.log`. Both opt-in native/service tests above ran separately and passed; their default skips do not erase those executions. All 59 Python files compiled in memory, 120 local Markdown links/anchors checked with no issues, and `git diff --check` passed. Current source digest still matches the executed M04c artifact. Final read-only SQL confirmed both new operations COMPLETE and the canonical owner STOPPED; see `m04c-final-state.json` in the same evidence directory.

## User-reported SeaweedFS allocation incident (2026-11-15)

**FAIL (before correction):** promotion raised S3 `InternalError` during conditional PutObject. User topology showed `hdd(volume:2/2 active:2 free:0)` with volume IDs 1 and 2, default collection, `ReadOnly:false`, combined size 5,632 bytes. User `/data` filesystem output showed 28.9 GB available; container state was `running`, `OOMKilled=false`, `RestartCount=0`. A broader retained-log scan reported `puttofiler:4`, `assign volume:8`, `failed to find writable volumes:12`, `no writable volumes:12`, `no free volumes left:12`, `chunked upload failed:8`. These are marker occurrence counts, not independent request counts or a complete timeline.

This supports backend volume allocation/slot exhaustion as the cause of this upload failure. It is not evidence that S3 permissions failed or that all permission checks passed. Existing writable default-collection volumes alone did not guarantee eligibility for this request. The exact allocator placement decision was not captured.

**Correction prepared, NOT RUN against services:** `storage/compose.yaml` raises the volume-slot maximum from 2 to 32, preserving the size threshold, image, memory limit, authentication and persistent mounts. The value is fixture headroom rather than a validated production sizing choice. [Operations](operations.md#diagnosing-promotion-putobject-internalerror) gives the manual service recreation and topology/retry procedure. The agent did not run Docker, change services or retry uploads. Acceptance remains pending until the user observes maximum 32, successful conditional upload/hash verification and `REGISTERED` for the failed source. C02/B01/C06 are not promoted to PASS by this diagnosis.

## Canonical owner authorization correction (2026-11-16)

**Root cause:** CLI configuration selected only `M04_CONTROL_DSN`, ignoring the already configured canonical workflow DSN. Live sessions verified `current_user=session_user=m04_ingestion` for the supplied generic/ingestion DSNs, and `m04_canonical` for `M04_CANONICAL_DSN`. Silver uses the same `Control` instance constructed in CLI, and requests owner key `canonical`. Ingestion has INSERT/UPDATE privileges, but its `FOR ALL` RLS policy accepts only `publication:%`. Both the INSERT `WITH CHECK` and conflict-UPDATE `USING`/`WITH CHECK` are relevant to `Control.put`'s UPSERT. The canonical policy already accepts `canonical` in both expressions. No faulty current/session-user predicate or role-membership bypass was found: `m04_ingestion` is not a usable member of `m04_canonical`; all six named application roles are non-superuser/non-BYPASSRLS. The owner table belongs to `m04_control`, with RLS enabled and FORCE false (schema owner administration remains separate).

**Fix:** `Settings.environment(control_role=...)` selects the nonempty canonical/ingestion role DSN before the generic fallback; CLI chooses the intended scope before constructing Control or Spark. No administrative DSN fallback was added. Credential selection for S3 and Spark/catalog behavior are unchanged. Three known owner policies and owner-only grants are reconciled by new `sql/owner-access.sql`, invoked transactionally by `init-control`. No policy scope was broadened. Reapplying general grants no longer raises duplicate-policy errors. Fresh installations get the policies during initialization; existing installations use the same explicit schema-owner initialization command. Bootstrap role/database creation remains fresh-install-only.

**Database upgrade executed:** `Control(M04_CONTROL_ADMIN_DSN).initialize()` ran twice on the existing database as `m04_control`. It reconciled the three known owner policies with RLS continuously enabled; it did not change roles, release/delete owners, edit source/batch manifests, or mutate Iceberg catalog internals. Post-upgrade policy introspection confirmed `canonical_owners ALL TO m04_canonical`, `ingestion_owners ALL TO m04_ingestion`, and SELECT-only `owner_inspection TO m04_worker,m04_readonly` with their original predicates.

| Exact check | Observed result |
| --- | --- |
| `.venv/bin/python -m unittest discover -s tests -p test_storage_control_authorization.py -v` without opt-in | PASS: 3 offline routing tests, 6 live cases skipped |
| Same module with `M04_TEST_POSTGRES_RLS=1` and existing role/test-admin DSNs | PASS: all 9 tests executed, including 6 real PostgreSQL cases |
| Canonical role through `Settings.environment('CANONICAL')` | PASS: actual login current_user is `m04_canonical`; owner INSERT, UPSERT update and STOP executed, then rolled back |
| Ingestion role | PASS: publication owner INSERT/UPSERT update succeeds; canonical owner creation rejected |
| Unauthorized conflict update | PASS: test-only canonical row seeded in a rollback transaction; ingestion UPSERT rejected and row unchanged |
| Worker / readonly / catalog roles | PASS: owner writes and attempts to disable RLS rejected; readonly/catalog use test-admin `SET LOCAL ROLE` solely inside rollback tests |
| Fresh isolated policy table and second application | PASS: three expected policies installed/reconciled twice; transaction rolled back the temporary test schema |
| Existing full suite with production profile loaded | FAIL: 86 total, 12 failures, 6 skipped; legacy Phase 1 local publication fixtures were correctly refused by inherited `M04_REQUIRE_DURABLE=1` |
| Full suite with PostgreSQL tests enabled and that flag cleared only inside the test process | PASS: 86 total, 80 executed, 6 skipped, 2.566 seconds |
| `.venv/bin/python -m compileall -q storage tests` | PASS |
| `.venv/bin/python -m storage ingest --help`; `init-control --help`; `git diff --check` | PASS; no ingestion/initialization performed by the help checks |

No Phase 1 code or production environment flag was changed to make the suite pass. Raw full-suite outputs are `.local-data/m04-rls-tests-20261116T074334800544Z.log` (failed environment-contaminated run) and `.local-data/m04-rls-tests-final-20261116T074454214478Z.log` (passing final run). Test credentials were loaded into that process only, never written to reports or printed. Normal canonical testing used its real login credentials; superuser test credentials were used only for restricted role-impersonation/rollback fixtures, not application ingestion.

**State/retry result:** before and after tests `m04.owners` was empty, and no `m04.operations` rows referenced `history_001`. No release/delete is needed. `history_001` is READY with one pinned source (`fe57b6ed866aca9614ce4b550affeb72fc3f12b05aa8d41523eb470881f7ed6e`), but its artifact digest does not match the corrected source tree. No original manifest was changed. Running unchanged `storage ingest history_001` against this code would fail the existing artifact guard before ownership; a real Spark ingestion was therefore NOT RUN. Preserve the old batch and freeze a new batch with the same inspected source set, as shown in [operations](operations.md#canonical-owner-rls-correction-2026-11-16), or use the preserved original artifact with canonical credentials. This is an immutable-input constraint, not remaining owner-state corruption.

The PostgreSQL owner-registration defect is fixed and live-tested. Full C06 (including S3 and executor permissions), end-to-end Silver processing and full fresh-database/service deployment remain unverified. The fresh-policy schema test is not a claim that a whole database/container was reset or redeployed.

## Status meanings

- **PASS:** the named test/procedure actually ran and its declared expected results matched.
- **FAIL:** an executed test did not meet its declared expectation; retain failure evidence even after correction.
- **NOT RUN:** no execution evidence exists for that test/procedure.
- **BLOCKED:** prerequisites prevent executing/completing the criterion. Passing an offline subtest does not promote a service criterion to PASS.

## Read this first

**There is no complete working-stack acceptance evidence yet.** Live PostgreSQL owner authorization/initialization and the scoped S3/Iceberg checks below have executed; prior user-reported Bronze promotion is separate evidence. Bronze overwrite/delete are now contained by denying BRONZE uploads entirely; conditional-create acceptance remains blocked. Durable publication and remote historical rebuild have not been validated here. Earlier wording such as “implemented” describes source code that was written; it must not be read as evidence those workflows work.

What is verified: the scoped live tests below, offline tests, Python syntax, CLI argument discovery, deterministic manifest bytes/hash and local parsing of a retained real archive. The compatibility/acceptance matrix remains incomplete; in particular, Bronze's required positive create-only workflow remains blocked. Historical audit sections describe the environment at their recorded dates, not current missing dependencies.

## Bronze policy enforcement investigation (2026-11-16)

**Current status: overwrite/delete containment PASS for tested APIs; new conditional uploads BLOCKED; full Bronze immutability/create-only acceptance and C06 remain FAIL/incomplete.** The earlier FileIO investigation below records the original policy failures; this section supersedes its current enforcement status.

The installed policy matched the repository before changes. All five role pairs matched the existing static identity file; authenticated clients used explicit role credentials, SigV4 and path-style access at `http://127.0.0.1:8333`. No secrets were printed. Two independent defects were proven:

| Live procedure | Actual result |
| --- | --- |
| Append a temporary DeleteObject deny restricted to a unique fixture key; vary only principal; restore original policy afterward | `bronze`, `arn:aws:iam::bronze:user/bronze` and `arn:aws:iam::admin:user/bronze` did not deny deletion. `arn:aws:iam::000000000000:user/bronze` returned AccessDenied. |
| Correct principal, fixture-prefix-only original `StringNotEquals` condition on `s3:if-none-match`; restore original afterward | Conditional and unconditional PUT both returned AccessDenied. Header extraction in the pinned source does not provide that condition key. Principal correction alone would block all uploads rather than enable create-only writes. |
| Install tracked fail-closed policy via ADMIN PutBucketPolicy, then GetBucketPolicy | Exact readback match. No reload/restart or identity-file change required. Policy contains only denies, scoped to the proven BRONZE ARN and Bronze object resources. Original retained at `.local-data/m04-bronze-policy-before.json`; restoring it would reopen the bypass. |
| `M04_TEST_S3_AUTH=1 python -m unittest discover -s tests -p test_storage_iceberg_authorization.py -v` (live run selected `SeaweedAuthorizationTests` only) | 2 methods executed: curated method PASS; Bronze method reports 1 positive-create subtest ERROR (`AccessDenied`). All negative subtests PASS: conditional/unconditional overwrite, single/bulk deletion, OWNER/WORKER/READER Bronze writes. ADMIN seeded/cleaned only the unique unregistered fixture after BRONZE creation was denied. Final bytes matched; BRONZE credentials performed every Bronze probe. |
| OWNER curated metadata/multipart fixture in same live run | HEAD, PUT, GET, LIST, multipart complete/abort and cleanup PASS; BRONZE/WORKER/READER curated writes and WORKER/READER curated deletes denied. |
| Before/after read-only PostgreSQL and S3 evidence around final live tests | All 24 registered source records unchanged; GET-SHA256 equality for 48 archive/manifest objects; `history_002` and canonical owner payloads unchanged. No original data/manifests, owner markers, batches, Iceberg tables or snapshots were changed. |
| `.venv/bin/python -m unittest discover -s tests -v` | PASS offline: 91 tests, 76 executed, 15 skipped. Skipped live tests are not claimed PASS. |

Raw evidence: `.local-data/m04-bronze-containment-final.log`, `.local-data/m04-bronze-containment-validation.log`, `.local-data/m04-bronze-containment-offline.log`. The temporary probes added only fixture-specific denies and restored the original policy before permanent containment was installed. Only uniquely created, unregistered fixtures were cleaned up. No Docker/service commands, downloads of runtime artifacts, installations, ingestion retries or replacement batch creation occurred.

Required next decision: validate a minimal server fix/version exposing `If-None-Match` to policy evaluation **and** enforcing atomic conditional creation, or evaluate another ordinary S3-compatible backend. Neither is adopted here. Include concurrent duplicate conditional writes and alternate write/delete APIs in that validation. Do not replace backend enforcement with client HEAD checks, registration checks or ADMIN ingestion. See [operations](operations.md#bronze-immutability-containment-2026-11-16) and linked pinned upstream sources for rationale.

## Canonical FileIO authorization fix (2026-11-16)

Scope: `storage/spark.py` now binds the canonical Iceberg S3FileIO to the existing OWNER pair rather than the Java default credential chain, requires the complete pair and redacts its configuration keys. No permissions, generated identity JSON, bucket policies or service configuration were changed. PostgreSQL role selection is independent. See [operational procedure and exact repeat commands](operations.md#canonical-iceberg-s3-credentials-2026-11-16).

| Check / procedure | Observed result |
| --- | --- |
| Controlled pre-fix Spark session, ambient BRONZE, unique table CREATE | **PASS reproduction:** JVM default identity mapped to BRONZE; actual Java exception stack identified `putObject`, HTTP 403, at `s3://gdelt-curated/warehouse/m04_auth_before_98ae373c8b73/table/metadata/`. Original user's terminated JVM identity and randomized metadata filename remain unknown. |
| `.venv/bin/python -m unittest discover -s tests -p test_storage_iceberg_authorization.py -v` without opt-ins | **PASS:** 5 discovered, 2 executed, 3 skipped. Tests assert explicit OWNER properties, required credentials, endpoint/warehouse and redaction without printing secrets. |
| Same test module's `IcebergInitializationTests`, `M04_TEST_ICEBERG_AUTH=1`, existing profile/JDK17/bridge and `M04_TEST_CACHED_JARS` | **PASS:** actual `Silver.initialize()` created all five tables in isolated namespace `m04_auth_a807004b9c9e`; fixture INSERT/read matched `(1, 'fixture')` despite ambient BRONZE keys. Table UUID `03d142ee-349f-44c1-a36f-a58bab949a88`, snapshot `807050154516109508`. Spark/Scala/Java guards passed; no JAR resolution/download was used. |
| Module's `SeaweedAuthorizationTests`, `M04_TEST_S3_AUTH=1` | **Mixed:** OWNER HEAD/PUT/GET/LIST, multipart complete/abort and fixture cleanup passed; BRONZE/WORKER/READER curated writes denied, WORKER/READER curated deletes denied. OWNER/WORKER/READER Bronze writes denied. BRONZE conditional upload succeeded. **FAIL:** BRONZE unconditional overwrite and DELETE both succeeded against a disposable unregistered fixture despite the installed policy. 2 test methods, 2 failing subtests in the Bronze method, no errors. |
| `.venv/bin/python -m unittest discover -s tests -v` | **PASS offline:** 91 tests, 15 skipped, 76 executed. Opt-in integration tests are not counted as passing. |
| `.venv/bin/python -m compileall -q storage tests/test_storage_iceberg_authorization.py`; `git diff --check` | **PASS:** compilation/whitespace only. |
| Read-only control/catalog/object inspection | `history_002` READY, frozen artifact differs from current code; no matching operation; canonical owner RUNNING since `2026-11-16T07:53:27.162190+00:00`. Before test fixtures, catalog had no tables and curated `warehouse/` had no objects. No surviving local Spark JVM observed. Existing owner/manifests/operations were not altered. |
| Full `storage ingest history_002` / replacement batch | **NOT RUN:** immutable artifact mismatch, retained owner marker and unresolved Bronze protection. No canonical head/records were created by this task. |

Raw local evidence: `.local-data/m04-iceberg-beforefix-probe.log`, `.local-data/m04-s3-fix-iceberg-tests.log`, `.local-data/m04-s3-fix-live-policy-tests.log`, `.local-data/m04-s3-fix-offline-tests.log`. Live tests loaded the private existing profile inside the application process; only role matches and nonsecret resources/results were reported. Unique Iceberg fixture namespaces were retained. Test cleanup touched only its newly created unregistered objects; ADMIN was used only to remove the synthetic Bronze fixture.

**C06 remains FAIL/incomplete.** The writer credential defect is corrected and actual Silver initialization now passes, but this does not establish immutable Bronze enforcement, independent executor isolation, restarts/restores or full M04 acceptance. Do not bypass or remove the failing Bronze test. Resolving that separate server-policy enforcement defect is required before resuming normal ingestion. No Docker/service commands, downloads, dependency installations or destructive resets were run.

## Storage refactor verification (2026-11-13)

The [audit](refactor-audit.md) was written before implementation changes. It covers every module/configuration/document, local caches, existing `.venv`, runtime assets and workflow dependencies. No environment, dataset, runtime binary, user configuration or existing log was deleted or recreated during this task. No dependencies were installed or downloaded. Phase 1 source and the accepted logical contracts/ADR were not modified.

Changes: runtime configuration merged into `config.py`; `runtime.py` removed; shared artifact hashing moved from CLI to manifests; archive iteration and rebuild activation moved to Silver; repeated atomic-write code and unused imports removed. Python dependency versions are unchanged, with the root Kafka pin reused by `-r`. Spark/Py4J values are derived from that requirements file rather than duplicated in JSON. The bridge builder is now compile-only with local JAR/checksum inputs; `--help` works without PySpark. Its default automatic-download behavior was intentionally removed and is documented in [operations](operations.md#jvm-bridge-and-spark).

| Check / exact command | Result and limit |
| --- | --- |
| `.venv/bin/python -m unittest discover -s tests -v` before edits | PASS: 65 total, 6 skipped, 59 executed |
| `.venv/bin/python -m unittest discover -s tests -p test_storage.py -v` | PASS: 20 offline tests; includes atomic replacement failure, archive provenance and activation guards |
| `.venv/bin/python -m unittest discover -s tests -p test_storage_runtime.py -v` | PASS: 8 total, 1 skipped, 7 executed; Spark worker remains skipped |
| `.venv/bin/python -m unittest discover -s tests -v` after edits | PASS: 73 total, 6 skipped, 67 executed |
| `.venv/bin/python -m compileall -q ingestion storage tests` | PASS: Python compilation only |
| `.venv/bin/python -m pip check` | PASS for the installed environment (pip/Kafka client only); does not establish that missing M04 dependencies are installed |
| `.venv/bin/python -m storage --help`, `-m storage.acceptance --help`, `-m storage.build --help` | PASS; no connections or preparation work |
| `.venv/bin/python -m storage COMMAND --help` for all ten commands | PASS; `init-control`, `inspect`, `promote`, `freeze`, `publish`, `ingest`, `rebuild`, `activate-rebuild`, `release-owner`, `resolve-source` |
| Fresh subprocess `import MODULE` for all 17 importable storage modules, excluding executable `__main__` | PASS in the existing environment; optional clients are imported lazily |
| AST import-graph traversal, including deferred imports | PASS: no internal storage cycles; Silver/acceptance no longer import CLI |
| `check_python()`, `Settings.environment()`, pin/image checks | PASS for Python 3.14.4 and the unchanged selected dependency matrix |
| Local-link/anchor checker over `storage/README.md` and all storage documents; `git diff --check` | PASS: 68 local references, no missing files/anchors; no whitespace errors |
| `check_java_home()` against actual host configuration | BLOCKED as intended: `JAVA_HOME` selects Java `1.8.0_504`; PATH separately selects installed `17.0.20.1+1` |

The original runtime preflight implementation inspected a JDK `release` file; inspection showed this host's Java 8 installation has no such file. The check now reads the selected binary's `-version` output, and the negative test covers that case without a release file. The final host probe correctly rejects Java 8. The guard does not mutate `JAVA_HOME` or start Spark.

Baseline raw output is retained in `.local-data/storage-refactor-before-20261113T040802593757Z.log`. The first post-refactor suite is in `.local-data/storage-refactor-after-20261113T041340763106Z.log`; the final suite (including the provenance/dependency regression) is `.local-data/storage-refactor-final-20261113T041711662967Z.log`, 73 tests in 2.180 seconds, 6 skipped. No pre-existing logs were overwritten. Fixture logs may describe simulated downloads; no real GDELT retrieval was enabled.

### Integration not executed and exact manual follow-up

Activate `.venv`, select the existing JDK 17 as described in [operations](operations.md), prepare missing pinned dependencies and the local bridge manually, and load scoped credentials. PySpark, boto3/botocore and psycopg are absent; Iceberg/JDBC/bridge artifacts are absent. No service availability or mutation probe was required to establish these blockers. These are source/fixture checks, not a compatibility certificate.

The commands below are **NOT RUN / BLOCKED**, with fresh disposable namespaces/buckets required. Replace placeholder IDs/counts with independent fixture evidence. Full criteria and restart/permission procedures remain in the mandatory matrix below and the runbook.

| Coverage | Manual command after prerequisites |
| --- | --- |
| Python worker, no services | `SPARK_LOCAL_IP=127.0.0.1 RUN_M04_SPARK_SMOKE=1 python -m unittest discover -s tests -p test_storage_runtime.py -v` |
| Bridge compilation | `python -m storage.build --iceberg-jar /path/to/iceberg-spark-runtime-4.1_2.13-1.12.0.jar --sha256 PUBLISHER_SHA256` |
| C01 lifecycle | `M04_NAMESPACE=m04_c01 python -m storage.acceptance --case C01 --output .local-data/c01.json` |
| C02 S3 | `python -m storage.acceptance --case C02 --output .local-data/c02.json` (admin test-bucket credentials; needs separate restart evidence) |
| C03 mutations | `M04_NAMESPACE=m04_c03 python -m storage.acceptance --case C03 --output .local-data/c03.json` |
| C04 snapshots/schema | `M04_NAMESPACE=m04_c04 python -m storage.acceptance --case C04 --output .local-data/c04.json` |
| C07 commit metadata | `M04_NAMESPACE=m04_c07 python -m storage.acceptance --case C07 --output .local-data/c07.json` |
| C08 unknown outcome | `M04_NAMESPACE=m04_c08 python -m storage.acceptance --case C08 --output .local-data/c08.json` |
| C05 restart/restore | `M04_NAMESPACE=m04_c01 python -m storage.acceptance --case C05 --phase before --output .local-data/c05-before.json`; after user-operated restart/restore repeat with `--phase after --output .local-data/c05-after.json` |
| C06 permissions | `python -m storage.acceptance --case C06 --version SYNTHETIC_DISPOSABLE_VERSION --output .local-data/c06.json` |
| B01 / C09 real Bronze | `python -m storage.acceptance --case B01 --version REAL_VERSION --output .local-data/b01.json`; repeat with `C09` and `.local-data/c09.json` |
| B02 registration gate / R01 interruption | `python -m storage.acceptance --case B02 --output .local-data/b02.json`; repeat with `R01` and `.local-data/r01.json` (requires separate canonical/owner evidence) |
| S01 ingestion | `M04_NAMESPACE=m04_s01 python -m storage.acceptance --case S01 --batch BATCH --expected-accepted N --expected-rejected R --output .local-data/s01.json` |
| S02 rebuild | `M04_NAMESPACE=m04_s02 python -m storage.acceptance --case S02 --batch BATCH --reference-namespace m04_s01 --expected-accepted N --expected-rejected R --output .local-data/s02.json` |
| S03 invalid/empty | `M04_NAMESPACE=m04_s03 python -m storage.acceptance --case S03 --output .local-data/s03.json` |
| R02 progress | `python -m storage.acceptance --case R02 --output .local-data/r02.json` after populated Bronze/Silver progress |

Contract gaps identified by the audit (range/coverage manifests, publication parsing-batch binding, availability tracking) remain explicit follow-up work. This refactor does not silently change identity or contract semantics to make them appear complete. Missing permissions, real commit metadata and restart/restore evidence remain blockers to M04 completion.

## Python 3.14 migration verification

Historical results from the preceding migration review; the current refactor results and environment recommendation are above.

The **candidate pending validation** profile selected by the earlier migration targets Python 3.14.4, Spark 4.1.3, Scala 2.13.17, Iceberg 1.12.0 and Py4J 0.10.9.9. Java 17.0.20.1+1, JDBC 42.7.8 and PostgreSQL/SeaweedFS/Kafka service pins are unchanged. [Operations](operations.md#python-314-runtime-migration-2026-11-13) records upstream sources, the dependency matrix and manual follow-up.

Source-level changes centralize runtime checks/Maven coordinates, isolate bridge builds by profile and select a consistent Python worker executable. No architecture or logical data contract changed. The Compose review required explanatory comments only: its services do not embed Python/Spark.

| Executed command | Result | Boundary |
| --- | --- | --- |
| `python3 -m unittest discover -s tests -v` before edits | PASS: 61 total, 5 skipped, 56 executed | Existing baseline on Python 3.14.4 |
| `python3 -m unittest discover -s tests -p test_storage_runtime.py -v` | PASS: 4 total, 1 skipped, 3 executed | Offline version/artifact/image consistency and mismatch rejection; actual Spark worker skipped |
| `python3 -m unittest discover -s tests -v` after edits | PASS: 65 total, 6 skipped, 59 executed | Existing offline suite plus new runtime checks; final run 2.391 seconds |
| `python3 -m unittest discover -s tests -p 'test*smoke*.py' -v` | NOT RUN: only discovered live-source test skipped | Requires explicitly enabled real-source access; skipped per the owner's offline-only instruction |
| `python3 -m compileall -q ingestion storage tests` | PASS: exit 0 | Python syntax compilation only |
| `python3 -m storage --help` and `python3 -m storage.acceptance --help` | PASS: exit 0 | CLI discovery, no services |

The owner stopped download/installation work and requested code review, refactoring and offline tests only. Previously fetched PySpark/Iceberg artifacts and `python314-*.log` files were removed. Dependency installation did not complete; no storage application dependencies were installed by this review. **Dependency installation/import checks, Java bridge compilation, actual Spark workers and all C01–C09 service acceptance remain NOT RUN/BLOCKED.** No Docker, Compose, Kubernetes, sudo or user-service operations ran. Fixture logs from offline ingestion tests simulate downloads; they do not establish live GDELT access.

The opt-in Spark worker test is supplied for later manual validation; it is not counted as passed. It exercises canonical normalization/explicit schema serialization without PostgreSQL/S3 and still cannot substitute for remote Bronze or Iceberg acceptance. New snapshots/offsets/remote hashes are unavailable and are not fabricated.

## Historical retest results (2026-11-12)

The retained machine-readable evidence is `.local-data/m04-retest/results.json`; it records exact argument vectors, exit codes, durations, Python version and installed dependencies. Per-command stdout/stderr is retained in `final-01.log` through `final-06.log` in the same directory. These generated files are ignored by Git; this document records their results for reviewers.

| Exact command / procedure | Observed result | What it establishes |
| --- | --- | --- |
| `python3 -m unittest discover -s tests -p test_storage.py -v` | PASS: 16 tests, 0 failures | Offline tests using in-memory control/S3 doubles and mocked snapshot boundaries |
| `python3 -m unittest discover -s tests -v` | PASS: 61 total, 5 skipped, 56 executed | Existing local regression tests plus M04 offline tests; skipped broker/live-source tests are not passes |
| `python3 -m compileall -q ingestion storage tests` | PASS: exit 0 | Python compilation only; no Java/SQL/Spark validation |
| `python3 -m storage --help` | PASS: exit 0 | CLI argument parsing without service connections |
| `python3 -m storage.acceptance --help` | PASS: exit 0 | Acceptance CLI argument parsing, not execution of its cases |
| `git diff --check` | PASS: exit 0 | Tracked diff whitespace check |
| `sha256sum` of literal manifest fixture | PASS: expected hash below | Independent command confirms exact fixture bytes/hash |
| `sha256sum` of retained Events ZIP, then local archive validation/normalization | PASS: expected hash, 2,591 accepted, 0 rejected | Original local bytes and pure parsing only; neither B01 nor S01 |

### Defect reproduced and fixed during this retest

`test_freeze_retry_returns_reconciled_ready_state` uses in-memory object/control doubles to simulate an upload/receipt recovery boundary: a manifest exists while the control record still says `PLANNED`. Before the fix, recovery updated that control record to `READY` but returned the old `PLANNED` dictionary. This reproduced an application return-value bug; it did not exercise a real PostgreSQL transaction. The added test failed exactly on that returned state. `Bronze._freeze` now reloads the reconciled control record before returning. The final 16/61-test runs include this regression.

Failing evidence is retained in `.local-data/m04-retest/before-recovery-fix.log`; final passing evidence is in `final-01.log` and `final-02.log`. The before-fix failure is not hidden or counted as a final pass. Earlier development also corrected a wrong literal hash and a string/Path mismatch; those were coding errors, not successful integration results.

### Independent data checks

`data-checks.json` in the retest directory records the timestamp, archive path/member and counts. The exact UTF-8 manifest fixture is `{"a":1,"b":"x"}` followed by LF. Its SHA-256, independently checked with `sha256sum`, is `2ab52f950a71d1e5f94d20b173018ba634a1eea2e9ea6803af994a20158fc247`.

The retained real HTTP archive is `20261106000000.export.CSV.zip`, member `20261106000000.export.CSV`, SHA-256 `4965bd64019cbc1198564a6444dfd2533b8592c1c2fcab5635b704036b164495`. The local probe verified the archive hash and applied M04 normalization row by row, yielding 2,591 accepted and zero rejected. It did not upload bytes, access a catalog or write Silver.

### Prerequisites inspected on 2026-11-12 (historical profile)

| Component | Current tested interpreter/environment |
| --- | --- |
| Python | 3.14.4; then-selected Spark profile required 3.11.14 (superseded by the candidate above) |
| `confluent-kafka` | Installed: 2.16.1; no real broker used in this retest |
| `pyspark` | NOT INSTALLED |
| `boto3` / `botocore` | NOT INSTALLED |
| `psycopg` | NOT INSTALLED |
| PostgreSQL / S3 services | User confirmed not running; agent did not operate them |
| JVM bridge | NOT COMPILED; no runtime evidence |

No dependencies were installed during the retest. No Docker, Compose, Kubernetes, sudo or service start/stop commands ran.

## Mandatory criterion status

**Historical matrix:** use the [current verification matrix](phase2-final-verification.md#acceptance-checklist) for present results. Do not reinstall containment or resume backend evaluation from these earlier prerequisites.

All service-dependent cases currently lack actual snapshot IDs/logs/remote hashes. Do not populate them from examples. [Operations](operations.md) defines credentials, setup, exact harness commands and multi-phase manual procedures. Run each case in a fresh disposable namespace and retain its JSON output plus logs.

| Criterion | Status | Test/procedure prepared | Evidence still required |
| --- | --- | --- | --- |
| C01 catalog lifecycle | BLOCKED | `storage.acceptance --case C01`; writes and launches a fresh application/JVM process to reopen | Actual catalog/table UUID, location/schema/rows and fresh-process log |
| C02 object semantics | BLOCKED | `--case C02` with admin test-bucket identity, plus C05 restart procedure | PUT/HEAD/GET/range/LIST/DELETE, multipart complete/abort, hashes and restart persistence |
| C03 mutations | BLOCKED | `--case C03`: `{1:A,2:B}` → repeated `{2:B2,3:C}` MERGE → delete 1 | Final `{2:B2,3:C}`, snapshots and repeat count evidence |
| C04 evolution | BLOCKED | `--case C04`: old/current snapshot, nullable field, UTC/string/array fixture | Executed round trips and old snapshot reads |
| C05 restart/restore | BLOCKED | `--case C05 --phase before/after`; manual quiesced backup, service restart, disposable metadata/object restore | Separate restart, metadata restore, object restore and mismatch evidence; harness alone cannot attest operator actions |
| C06 permissions | FAIL / incomplete | Original BRONZE overwrite/delete bypass is contained by denying PUT/deletion; required conditional creation is now blocked; full C06 remains pending | Validate a supported create-only enforcement path; retain scoped evidence and separately validate driver/executor distinction |
| C07 write metadata | BLOCKED | `--case C07`: actual append/MERGE/delete wrapped by Java CommitMetadata | Per-operation/table-step/input snapshot summaries on chosen runtime |
| C08 unknown commit | BLOCKED | `--case C08` plus canonical operation lost-receipt test; no Kafka involved | Actual snapshot-based reconstruction or explicit unresolved state, without blindly repeating append |
| C09 ZIP objects | BLOCKED | `--case C09 --version REAL_VERSION` and S01 source-row checks | Remote checksum/member plus parsed row provenance in Silver |
| B01 real promotion | BLOCKED | `storage promote`, `--case B01 --version REAL_VERSION` | Registered SQL state and remote byte/hash comparison for real source |
| B02 durable handoff | BLOCKED | `--case B02`: real SQL/S3 registration-boundary fault and publisher eligibility rejection; offline rejection PASS | Actual SQL/S3 fault boundary and no premature publisher access |
| S01 canonical real ingestion | BLOCKED | `--case S01 --batch BATCH --expected-accepted N --expected-rejected R` in fresh namespace | Explicit schema, independent counts, quality/provenance and global business-key checks |
| S02 historical rebuild | BLOCKED | `storage rebuild` then `--case S02 --reference-namespace REF` with same batch/count flags | Isolated-table row equality and idempotency from remote Bronze, no Kafka source |
| S03 invalid/empty | BLOCKED | `--case S03`: actual uploaded empty/malformed/header/missing/corrupt fixtures and canonical quarantine checks; offline classification PASS | Durable error/quarantine/counts, valid-empty completion versus missing/header/corrupt source |
| R01 interruption | BLOCKED | Offline state/receipt faults PASS; repeat at SQL/Iceberg service boundaries | Actual operations/receipts/owner tokens/snapshot reconciliation and stopped-owner evidence |
| R02 progress | BLOCKED | `storage inspect` and `--case R02` | Populated states, transition/error histories, counts and pending/failed/unresolved operations |

## Runtime and resource evidence

Selected exact pins and upstream/license references are in [runtime-versions.json](../runtime-versions.json) and [requirements.txt](../requirements.txt). Image digests and downloaded JAR hashes are **NOT RUN**, not fabricated. The current compile-only builder records hashes of supplied local JARs after verification; the user records image digests before validation.

Observed host inspection: Python 3.14.4, OpenJDK `17.0.20.1+1-1-26.04-Ubuntu`, no `spark-submit`, existing venv has only confluent-kafka/pip. `free -h` reported 6.6 GiB total and approximately 3.3 GiB available RAM, 7.6 GiB swap; `df -h .` reported approximately 35 GiB free. These are transient observations, not the M04 processing budget. The historical Python 3.11.14/Spark profile was not installed. Current candidate JVM/service RSS, spill, object allocation, restoration cost and runtime limits remain unmeasured.

## Known limitations and follow-up

**Historical follow-up list:** service availability, native commits and minimum M05 have since been verified. The [current report](phase2-final-verification.md) supersedes these operational directions; strict C06 is outside the approved prototype gate. Past failures remain unchanged.

1. No end-to-end service result exists; M04's definition of done is not met until blocked criteria are executed and defects addressed. No scalability, production readiness or end-to-end exactly-once guarantee is claimed.
2. SeaweedFS bucket principal/conditional-create policy semantics and candidate Compose flags must pass actual startup/C02/C06 tests; if incompatible, report evidence and review the smallest supported alternative. Do not bypass the policy with administrative credentials.
3. Spark SQL/JVM metadata bridge, physical JDBC permissions and artifact checksums are implemented/prepared but uncompiled/unexecuted in this environment.
4. The canonical reference recomputes full dataset relations and conservatively invalidates all dependent analytics. Exact dirty-window optimization is not implemented. No snapshot expiry is enabled; protect old evidence before future maintenance.
5. Unprojected nested GKG source fields remain lossless strings; no ISO country crosswalk, entity resolution or implicit source-conflict precedence is introduced. Source-version resolution requires an isolated rebuild; canonical payload disputes remain visible and excluded from strict analytics.
6. M04 imports completed Phase 1 landing registrations. It records acquisition history but does not replace the downloader or continuously mirror discoveries before import. Standalone legacy publication remains local-only unless `M04_REQUIRE_DURABLE=1` is loaded; the durable profile enforces the M04 entry point.
7. Querying current physical fact tables can expose a partially finished multi-table operation. Consumers must use the complete `heads` snapshot vector and reject unresolved operations; no multi-table Iceberg atomicity is claimed.
8. Restore objectives/durations and automatic failover remain unselected. Persistent owner markers require confirmation that old processes/tasks stopped; an advisory lock alone is not fencing.

Next action: follow manual setup and permission gates, compile the bridge, run C01–C09, then real-source B/S/R cases, recording independent expected counts and all failures. Fix observed incompatibilities before adopting the backend or starting M05/M06.
