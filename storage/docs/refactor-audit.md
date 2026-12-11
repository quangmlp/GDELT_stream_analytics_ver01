# Storage refactor audit

## Audit baseline (before implementation edits, 2026-11-13)

Inspected every source/configuration/document file under `storage`, all three SQL files, the Java bridge, and the 19 ignored Python bytecode files (headers/sizes, not executable loading). There are 19 Python files including package entry points. Git already contained the preceding Python 3.14 review changes; preserve those changes. No tracked runtime archives/JARs exist. No runtime assets were found under `.local-data` by the bounded runtime-name/JAR scan. Existing data, logs and environments will remain untouched; normal Python verification may refresh ignored bytecode caches.

The accepted [ADR](../../docs/architecture/adr/ADR-001-spark-hybrid-baseline.md), [contracts](data-contracts.md) and [recovery boundaries](recovery-and-consistency.md) remain unchanged. This audit distinguishes source paths from operational evidence: PostgreSQL/S3/Spark/Iceberg workflows have no service acceptance evidence.

## Responsibility and import map

| File | Actual responsibility and callers | Classification / action |
| --- | --- | --- |
| `__init__.py`, `__main__.py` | Package marker; `python -m storage` dispatches CLI | KEEP; correct the local-only package description |
| `cli.py` | Arguments, resource lifetime, dispatch; also owns artifact hashing and rebuild activation | SIMPLIFY; move shared hashing to manifests and activation to Silver; preserve commands/options and the `cli.artifact` imported name |
| `acceptance.py` | Separate opt-in service fixtures, restart/reopen probes and JSON evidence; invoked with `python -m storage.acceptance` | KEEP / SIMPLIFY unused imports; do not mix into production workflows or split into a new framework |
| `build.py` | JVM bridge compiler and exact Maven downloads; manual module entry point | SIMPLIFY; use shared configuration and existing artifacts, remove implicit downloads; compile against a supplied/reused, checksum-verified Iceberg runtime JAR; keep build output/profile stable |
| `config.py` | Environment-derived endpoints, credentials, namespace/scratch settings; used by CLI, acceptance and tests | KEEP; consolidate runtime configuration here without importing optional clients |
| `runtime.py` | JSON pins, Maven coordinate construction and runtime guards; used by build, Spark and tests | MERGE into `config.py`, then REMOVE this internal helper file after updating callers |
| `control.py` | PostgreSQL JSON state, transactions, advisory locks and persistent owner markers | KEEP; reuse existing UTC helper and expose one table-name inventory to the CLI |
| `local.py` | Phase 1 JSON/text atomic replace, serialization, locks and UTC clock | KEEP / SIMPLIFY repeated atomic-write body; heavily used outside M04 |
| `manifests.py` | Canonical bytes, identities and manifest verification; Bronze/publication/normalization/CLI/tests | KEEP; absorb shared artifact hashing rather than add another helper module |
| `normalize.py` | Pure typed equality/projection, but also remote ZIP I/O | SIMPLIFY; move executor archive iteration to Silver, retain pure projection and identical identity/quality rules |
| `objects.py` | Scoped S3 client, conditional creation, streaming verification and disk spool; Bronze/publication/Silver/acceptance | KEEP; intentional boundary, not a redundant wrapper |
| `prepare.py` | Exclusive, mode-0600 SeaweedFS credential-file creation; manual entry point | KEEP; separate provider-specific preparation from business logic |
| `publication.py` | Registered-source parsing, acknowledged-batch progress, barriers and destination checks | KEEP / SIMPLIFY unused imports and dynamic hashlib import; retain conservative failure behavior |
| `spark.py` | Session configuration, SQL commit bridge, table identity and snapshot reconciliation | KEEP; consume unified config and reject Java 8 `JAVA_HOME` before launching Spark |
| `silver.py` | Canonical tables, global resolution, table-step reconciliation, heads and rebuild ingestion | KEEP; own archive execution and rebuild activation; remove dependency back into CLI |
| `bronze/__init__.py` | Exports Phase 1 `archive_source` / `registrations` | KEEP; these exports are used APIs, not unused imports |
| `bronze/local.py` | Phase 1 immutable landing ZIPs, validation/registration/conflict evidence | KEEP unchanged; `ingestion.coordinator`, replay and tests depend on it |
| `bronze/remote.py` | Remote promotion, source selection/conflict resolution, frozen batches | KEEP; no duplicate of local acquisition; remove unused import only |

Important dependencies before refactoring:

```text
ingestion -> storage.bronze.local / storage.local
CLI -> config + control + objects + Bronze -> manifests + Phase 1 validation
CLI -> publication -> Phase 1 parser/publisher/rate limiter
CLI -> Silver -> Spark + normalization -> Phase 1 parsers
Silver / acceptance -> CLI.artifact          [wrong dependency direction]
Spark / build -> runtime + config           [split configuration ownership]
```

Lazy CLI/Silver imports currently avoid an import-time crash but leave a dependency cycle. Move shared functions to their responsible modules. The local and immutable-manifest serializers deliberately differ (date/bytes support versus strict canonical JSON); do not merge their encodings.

## Runtime compatibility and environment

| Component | Selected profile / actual host | Assessment |
| --- | --- | --- |
| CLI/control Python | 3.14.4; global and `.venv` both 3.14.4 | Reuse `.venv`; non-Spark commands need their own clients, not Java/PySpark |
| Driver/worker Python | Same selected 3.14.4; PySpark 4.1.3 absent | Spark 4.1 explicitly supports Python 3.14 Classic; workers must use matching Python and deployed dependencies |
| Java | Profile 17.0.20.1+1; PATH Java/javac match | **Conflict:** `JAVA_HOME` selects installed Java 8 (`1.8.0_504`); user must select existing Java 17 in the shell |
| Scala | 2.13.17, binary `2.13` | Matches Spark 4.1.3 source build; no separate Scala installation needed |
| Iceberg | 1.12.0 runtime `4.1_2.13`, matching AWS bundle | Upstream-supported engine combination; local commit/API behavior NOT RUN |
| Py4J | 0.10.9.9 | Inside PySpark 4.1.3's `>=0.10.9.7,<0.10.9.10` requirement; absent locally |
| boto3 / botocore | 1.40.61 / 1.40.61; absent | Declared Python >=3.9 and mutually matching dependency ranges; 3.14 imports/S3 behavior NOT RUN |
| Psycopg binary | 3.2.13; absent | Python 3.14 support added in 3.2.10; pinned installation/import/database validation NOT RUN |
| Kafka client | 2.16.1 installed only in `.venv` | Phase 1 requirement reused; broker tests remain opt-in |
| PostgreSQL/JDBC | 16.10 / 42.7.8 | Server/Java dependency, independent of Python ABI; catalog/grants NOT RUN |
| SeaweedFS | 4.53 candidate | S3 protocol, not Python ABI; persistence/policy/resource validation BLOCKED |

Sources: [Spark 4.1 Python support](https://spark.apache.org/releases/spark-release-4.1.0.html), [Spark runtime requirements](https://spark.apache.org/docs/4.1.3/index.html), [Spark Scala pin](https://github.com/apache/spark/blob/v4.1.3/pom.xml), [PySpark packaging](https://github.com/apache/spark/blob/v4.1.3/python/packaging/classic/setup.py), [Iceberg support matrix](https://iceberg.apache.org/multi-engine-support/), [Psycopg release notes](https://www.psycopg.org/psycopg3/docs/news.html), [boto3 dependencies](https://github.com/boto/boto3/blob/1.40.61/setup.py), [botocore dependencies](https://github.com/boto/botocore/blob/1.40.61/setup.py).

Only `.venv/pyvenv.cfg` was found in the project environment scan; `.local-data/m04-venv` is absent. `.venv` contains pip 25.1.1 and confluent-kafka 2.16.1. No genuine dependency conflict requires isolation. Earlier extra-environment instructions came from the superseded Python 3.11 candidate; remove that setup requirement. Recommend `source .venv/bin/activate`. No environment will be created, deleted or modified here.

Use `storage/requirements.txt` as the sole Python pin list, including the root Kafka requirement by reference. Its transitive SDK/Py4J/typing/date/HTTP pins are reproducibility constraints, not additional frameworks. Keep them rather than introduce resolver drift. Remove duplicated Spark/Py4J values from runtime JSON; derive effective Spark from the PySpark pin. JSON owns non-package pins (Python profile, Java, Scala, Iceberg, JDBC, services); Compose owns executable image references, with tests detecting drift. Documentation tables describe this profile, not another configuration authority.

## Runtime assets and remaining files

- `jvm/Commit.java`: KEEP. It wraps Iceberg's actual SQL commit-metadata API; it is not a transaction engine. It is uncompiled/unvalidated here. No Spark/JVM distribution is needed in source; installed PySpark supplies Spark JARs and the host already has JDK 17. Build outputs belong in ignored `.local-data/m04-build/<profile>`; reused artifacts still need recorded/checkable hashes. The builder will only compile using local artifacts (`--iceberg-jar` / `--sha256` or adjacent publisher checksum); remove its downloader entirely. External acquisition remains an explicit manual prerequisite. This is simpler than adding a download subcommand and prevents accidental network setup.
- `sql/bootstrap.sql`, `control.sql`, `grants.sql`: KEEP / INVESTIGATE actual grants. These separate catalog/control ownership and constrain workflow state. No schema rewrite or generic migration framework is warranted.
- `compose.yaml`, `env.example`, `bronze-policy.json`: KEEP / INVESTIGATE actual startup/authorization. Service image pins are independent of Python. Update environment guidance only; do not alter user credentials/configuration.
- `docs/architecture.md`, `data-contracts.md`, `recovery-and-consistency.md`: KEEP accepted design. `implementation-plan.md`: KEEP scope; clarify runtime ownership. `operations.md`, `validation.md`, `README.md`: SIMPLIFY environment instructions and report exact evidence. This audit is the only new design document.
- `__pycache__/` and `bronze/__pycache__/`: ignored, untracked Python 3.14 caches; KEEP ignored without deleting them. No generated archive/binary removal is needed or authorized. REMOVE only proven-unused imports, duplicated helper bodies/pins, and the merged `runtime.py` source file.

## Workflow findings and unresolved issues

1. Bronze imports completed Phase 1 registrations; acquisition history is reconstructed during promotion, not a distributed downloader. Upload/verify/manifest/register ordering exists in code, with conditional S3 create and read-back checks. Immutability still depends on untested candidate permissions. Repeated verification across transitions is deliberate recovery evidence, not safe to remove indiscriminately.
2. Publication gates on remote registration, parses from remote ZIPs and checkpoints acknowledged batches. Kafka/S3/SQL are separate boundaries. `PENDING` is an in-memory initialization, not a persisted observation before `PUBLISHING`; publication identity pins a parser label and output hash, not the documented full parsing-batch reference. INVESTIGATE contract completion separately; do not change identities in a structural refactor.
3. Batch manifests currently record explicit selections and a selection-only coverage disclaimer. Required complete range/feed/gap coverage is not implemented. Do not claim a complete historical interval or silently weaken the contract.
4. Silver uses explicit schemas, full-relation global deduplication, quarantine and disputes. PostgreSQL receipts follow Iceberg snapshots; persistent owners require stopped-process confirmation. Isolated rebuild reuses ingestion; activation belongs to that workflow, not argument parsing. Actual MERGE/metadata/permission/restart behavior remains BLOCKED.
5. Late changes currently invalidate all dependent analytics. Precise window enumeration, production schema/maintenance automation and M05/M06 are future work. Missing/corrupt remote data fails readers, but automatic durable availability-degradation tracking remains incomplete.
6. Acceptance is a prepared harness, not evidence. C04's old-snapshot count check cannot distinguish two different two-row snapshots; strengthen its expected-row assertion. C05/C06/R01 deliberately require manual evidence beyond harness results. Retain that distinction.
7. Every code refactor changes the frozen artifact digest. Existing parsing batches must run with their pinned revision or a newly frozen batch; never edit old immutable manifests to make them fit refactored code.

## Target structure and verification plan

Keep the current flat layout and `bronze/`, `sql/`, `jvm/`, `docs/`. Remove only `runtime.py`; use `config.py` for settings/runtime checks, `manifests.py` for shared provenance hashing, and `silver.py` for rebuild/ZIP execution. Preserve `python -m storage`, `.acceptance`, `.prepare`, `.build` and Phase 1 exports. Do not merge transport, persistence and canonical policy into a large utility file.

Risks: changed source digests; atomic file-write equivalence; accidentally importing optional clients at CLI-help time; lost owner/recovery guards; dependency pin drift. Verify old tests before/after, deterministic manifest bytes, atomic local write failure/replacement, activation with in-memory control, module imports in isolated processes, import-cycle analysis, settings and runtime guards (including Java 8 home), CLI help for every command, dependency-file consistency, syntax, links and Git diff. Run only installed-environment checks. Do not install dependencies or operate services. Append measured results and exact manual commands to [validation](validation.md); do not mark unavailable integration PASS.

## Refactor outcome

Completed the focused target: 18 Python files instead of 19, one configuration loader, no internal storage import cycle, shared provenance helper outside CLI, compile-only bridge setup, and one documented `.venv`. No architecture/data-identity/CLI-command changes. The builder gained local artifact/checksum options and intentionally lost implicit downloading. Dependencies retain their previous versions; only duplicated definitions were consolidated. SQL, Java bridge source, raw S3 adapter, Phase 1 landing code and credential generator were retained.

Verification: existing-environment suite 73 total / 67 executed / 6 skipped; 20 storage offline tests; runtime suite 8 total / 7 executed / 1 skipped; 17 fresh-process module imports; 13 help paths; no internal cycles; compilation and 68 local documentation references checked. The actual Java 8 `JAVA_HOME` is rejected after probing the binary's version, including installations without a `release` file. See [validation](validation.md#storage-refactor-verification-2026-11-13) for exact commands, raw evidence paths and all NOT RUN/BLOCKED integration prerequisites. No downloads, installations, service operations or environment deletion/recreation occurred during this audit/refactor.
