# A1 image build and runtime qualification — 2026-12-04

Assessment: **QUALIFIED WITH LIMITATIONS**. This record concerns the packaged image/runtime only;
it does not qualify A2, service integration, Kubernetes or multi-node execution.
The owner explicitly authorized safe A1 builds/tests and approval requests for
Docker/network access. No commit, push or deployment is authorized.

## Environment and evidence

Evidence root **R**: `.local-data/deployment/a1-qualification-20261204/` (ignored).
`execute.py` preserves exact argv, working directory, UTC start/end, duration,
exit code and raw log in `<label>-command.json` / `<label>.log`. Input retrieval
records contain upstream URLs, hashes and retained metadata. Large files/logs
are not duplicated in this report.

Host: Ubuntu 26.04, Linux/amd64. Docker client/server 29.9.0, buildx 0.38.0;
full versions in `docker-version.log`. Initial unprivileged daemon access failed;
approved escalation provided access. There were approximately 13 GiB free on
the shared filesystem initially; free space was monitored. No existing image,
container, volume, dataset, checkpoint or serving release was removed or rebound.

## Frozen build inputs

| Input | Verified identity / evidence |
|---|---|
| Official Ubuntu amd64 image | `ubuntu:26.04@sha256:59ece4bf6b7ecc5850550e13c2703fd252715fa4b0108bddb402651f68274c4c`; platform descriptor selected from official registry index; direct manifest bytes hash to that digest. `base-image-resolution.json`, `ubuntu-amd64.raw.json`, `pull-base-command.json` |
| Dated APT source | `https://snapshot.ubuntu.com/ubuntu/20261203T000000Z/`; explicit suite/component sources. The earlier `20261129T000000Z` probe failed. No live-version fallback adopted. |
| Ubuntu signature | `gpgv` verified the retained InRelease against Ubuntu archive key `F6ECB3762474EDA9D21B7022871920D1991BC93C`; signed InRelease SHA-256 `45f95ce276cdba3e41870516a130e03c58b8b7a79e9546b0efe9e526d255740c`. `apt-signature-command.json` |
| Python source | 3.14.4; official source SHA-256 `d923c51303e38e249136fc1bdf3568d56ecb03214efdef48516176d3d7faaef8`; downloaded bytes match the existing pin. `python-source.json` |
| Exact JDK | Both retained Launchpad build 33884705 DEBs match the SHA-256 values in the [packaging guide](../operations/deployment_packaging.md); runtime pin unchanged. `resolved-inputs-v4.json` |
| Bootstrap public roots | Ubuntu `ca-certificates` 20260223, SHA-256 `f7025ab9b24cd73215510931037b02d6960d89584d0d00afba81851abdbe6ef1`, verified against the selected snapshot's signed package index. Index fetched from official archive only after matching the frozen signed SHA-256. DEB fetched from the snapshot. `ca-bootstrap-input.json` |
| Runtime wheels | Twelve exact downloaded distributions match their public PyPI release SHA-256 values. `verified-downloads.json`; no host environment upgrade. |
| PySpark wheel | 4.1.3 built offline from official source SHA-256 `b600238e771e45618a58beaf9d63cfd9aa06f61ce193244cedf890a04a4409f7`; resulting wheel SHA-256 `cc45370d2fc5319d88d4c46666c7c8162db4c75d7c385d66053f9dc77ed130c2`. `build-pyspark-wheel-command.json` |
| Isolated wheel builder | Host Python 3.14.4 / pip 25.1.1; setuptools 80.9.0, wheel 0.45.1, packaging 25.0 installed only into R's builder directory, with upstream wheel hashes verified; no dependency download during PySpark wheel build. `install-builder-command.json`, `resolved-inputs-v4.json` |
| Connector closure | Fifteen cached JARs and their resolution copies match Maven Central SHA-256 or a SHA-256 of the exact upstream byte stream when no sidecar exists. `verified-jars.json`, `verify-jars-v2-command.json` |
| Processing artifact | `661a40789feba11b1bd59e062863a5cbd3ebd2c8a927bf2118edbb2cde7bea73`; runtime/application pins and processing contracts unchanged. |
| Source revision / context | Git HEAD `d6d092d9dfc6e017af96612df25764d231c39f86` plus manifest-listed uncommitted A1 source. Context-v4 manifest SHA-256 `f60e3160fd0b0cc70c08d24f72171f08a0f9a3a37c9d903e94e90dddb7c8dc50`; every context file checksum verified. Full revision/files in `context-v4/build-manifest.json`. |

The small versioned [qualified-input manifest](../../deployment/images/a1-qualified-inputs.json)
records upstream wheel/JAR URLs and hashes, source/builder identities and image
digests. `image-os-download-plan.txt` preserves exact OS package URLs and SHA-256
selected by the frozen signed indexes. Payloads may come from the official Ubuntu
archive only if they match those hashes; installation then uses `--no-download`.
Backports, restricted and multiverse are unnecessary for this build profile.

The wheel/cache inputs are build artifacts, not host environments mounted into
containers. The context excludes host `.venv`, `.local-data`, private `.env`,
Compose credentials and host Git configuration. Image-local `.local-data` is
created by bridge compilation and compatibility links; it is not host data.

## Execution and findings

1. Inspected implementation, runtime pins, dependency inputs, daemon/buildx access
   and disk availability. Resolved base registry manifests and verified source
   metadata before downloading large inputs.
2. Downloaded the pinned runtime wheels and verified their upstream hashes;
   built only PySpark's wheel using isolated fixed builder versions. Retained
   original input archives, wheels, public metadata and checksums.
3. Verified the complete existing Maven closure. The first evidence helper
   omitted Ivy's `bundles/` directory and correctly refused its inventory count;
   the second helper includes it. This is a verification-helper correction, not
   a native application defect.
4. Prepared immutable context-v1 and ran `build-image-v1`. It failed during APT
   setup: the minimal base had no usable HTTPS trust roots. APT tolerated failed
   index requests before the subsequent missing-package failure. No image was
   qualified and the failed context/log remain preserved.
5. Corrected A1 packaging only: require a trusted bootstrap CA DEB/hash, extract
   public roots temporarily, set explicit dated HTTPS repository URLs and make
   APT index errors fatal. TLS hostname/chain checks and Ubuntu signatures remain
   enabled. Added regression coverage for CA checksum/symlink rejection and
   rendered repository/security options. Thirteen packaging tests pass; seven
   existing runtime tests pass and one opt-in native test is skipped.
6. Context-v2 reached verified HTTPS indexes but encountered terminal snapshot
   HTTP 503 package errors. Only that uniquely tagged build client was interrupted
   (exit 130); no daemon or service was stopped. This was an infrastructure failure.
7. A network-disabled native APT probe verified SHA-256 output from the signed
   indexes. The new `fetch-apt.sh` downloads only those selected packages from the
   official archive, checks SHA-256, falls back to the same snapshot/hash if needed,
   then installs offline. It rejects weak hashes, changed snapshot URLs and unsafe
   filenames. Context-v3 passed downloads but exposed an offline APT/local-DEB
   integration defect: local JDK archives also needed staging in APT's archive
   cache. An inert native fixture reproduced failure without staging (exit 100)
   and success with staging (exit 0). The minimal cache-staging fix changes no JDK bytes.
8. Context-v4 built successfully, including bridge compilation and 16 Python task
   partitions under BuildKit `RUN --network=none`. Build duration was 658.21 seconds,
   an execution diagnostic, not a performance result. `build-image-v4-command.json`
   records exit 0. Fresh-container fingerprint verification and host isolation pass.
9. A fresh `docker run --network none` Spark launch initially failed hostname
   resolution before gateway startup. Repeating that local smoke with public
   `SPARK_LOCAL_IP=127.0.0.1` passed all 16 partitions using two Python worker PIDs
   (204/206), distinct from the driver. No image patch, external networking or
   guard relaxation was used. Keep this local-only setting out of distributed
   driver defaults. Both the failed and successful logs remain.

Only duplicate dependency copies from failed contexts v1–v3 were removed after
hash comparison with retained context-v4. Sources/manifests/logs and all unique
inputs remain. `context_input_copies.py restore` reconstructs the failed contexts'
input trees; their `INPUTS_RECONSTRUCTION.json` files document this cleanup.
No existing project dataset or checkpoint was cleaned. `checksums.json` indexes
the retained command/source/evidence records.

## Exact build/test entry points

Run at repository root. Complete input arguments and command results are retained
in the named `*-command.json` files; the runner does not record private env files.

```bash
.venv/bin/python -B -m deployment.package prepare \
  --base-image ubuntu:26.04@sha256:59ece4bf6b7ecc5850550e13c2703fd252715fa4b0108bddb402651f68274c4c \
  --apt-snapshot 20261203T000000Z \
  --python-source .local-data/deployment/a1-qualification-20261204/Python-3.14.4.tar.xz \
  --jdk-directory .local-data/audits/native-unblock-20261129 \
  --wheelhouse .local-data/deployment/a1-qualification-20261204/wheels \
  --ivy .local-data/phase3/ivy \
  --ca-certificates-deb .local-data/deployment/a1-qualification-20261204/ca-certificates.deb \
  --ca-certificates-sha256 f7025ab9b24cd73215510931037b02d6960d89584d0d00afba81851abdbe6ef1 \
  --output .local-data/deployment/a1-qualification-20261204/context-v4

DOCKER_BUILDKIT=1 docker build --progress=plain --platform linux/amd64 \
  --tag gdelt-application:a1-qualification-20261204-v4 \
  --iidfile .local-data/deployment/a1-qualification-20261204/image-v4.id \
  .local-data/deployment/a1-qualification-20261204/context-v4

.venv/bin/python -B .local-data/deployment/a1-qualification-20261204/qualify_image.py \
  .local-data/deployment/a1-qualification-20261204/image-v4.id
# The initial harness retained a failed no-network hostname launch. Finish with:
.venv/bin/python -B .local-data/deployment/a1-qualification-20261204/finish_qualification.py
```

The original commands used `R/execute.py` for output/status retention. Repeating
preparation requires a new output path; never overwrite the frozen contexts.

## Qualification matrix

| Check | Expected | Observed |
|---|---|---|
| Build input provenance/integrity | Exact signed/checksummed inputs and complete connector closure | PASS as above |
| Local regressions | New packaging guards and existing runtime guards pass | PASS: 13 + 7 tests; 1 opt-in native test skipped; final regression command/log pairs retained |
| Native image build | Exact runtime installed, bridge compiled, build-time network-disabled Spark probe passes | PASS, `build-image-v4.log`: 16 partitions, guarded live Spark/JVM, required connector classes load |
| Fresh image fingerprint | Same source, Python/JVM/Scala/package versions and JAR/bridge hashes | PASS, `fresh-default-verify-command.json`; 327 fingerprinted files, including 302 JARs |
| Fresh Python worker | Actual project/boto3/pyspark imports in packaged Python task | PASS with explicit local loopback: 16 partitions, two worker PIDs; `fresh-python-worker-result.json` |
| Host isolation | Non-root image, no application mounts/credentials, network disabled | PASS, `host-isolation.json`: UID 10001, `/opt/python`, packaged module paths, loopback-only interface, no `.venv`/private `.env` or injected service credentials |
| Driver/worker image identities | Both role tags identify the same immutable runtime image | PASS, `inspect-driver.log` / `inspect-worker.log`; both resolve to the index below |

## Qualified image and runtime

| Identity | Actual value |
|---|---|
| Local image/index ID | `sha256:b81f6334839c1c6adee7a69217d1174483548acf57c2bfbf40e42a1d959bc3e8` |
| amd64 platform manifest | `sha256:30298bc05d006dca97d0efeebe28fa86523e657856667a2a4c5def5c8e755826` |
| Image configuration | `sha256:18b1632c679fb83772dce30dd17296a5f237c4be5f99b8a156ab43fde47cca07` |
| Driver alias | `gdelt-driver:a1-qualification-20261204` |
| Worker alias | `gdelt-worker:a1-qualification-20261204` |
| Docker-reported size | 4,266,729,881 bytes; one shared image, not two separate copies |
| Python / JVM / Scala / Spark | 3.14.4 / `17.0.21.0.3+1-1-26.04.1-Ubuntu` / 2.13.17 / 4.1.3 |
| Other Python distributions | All 13 match exact requirements, including boto3 1.40.61, psycopg and psycopg-binary 3.2.13, confluent-kafka 2.16.1 and Py4J 0.10.9.9; full inventory in `image-runtime.json` |
| Bridge SHA-256 | `ccf38a253097d8e191d7ecbc55f9ee86a44f3d70ab1ebe09827c8d8ef1726314` |
| Iceberg runtime 1.12.0 SHA-256 | `3123c3798af642dd537230923548e013ef41cc28b6626e5225808cf5670a0f82` |
| Iceberg AWS bundle 1.12.0 SHA-256 | `dd7e49ffa4ac9b215bed846581991259e3aec9bb2fa08d6cec029c46cd66d957` |
| PostgreSQL JDBC 42.7.8 SHA-256 | `2a32a9dcbc42d67a50ad3a0de5efd102c8d2be46720045f2cbd6689f160ab7c7` |
| Spark Kafka 4.1.3 SHA-256 | `cb31ffd9c8f5527dba061db8af671d295562092e4f3f5ff42fc249fab8a8fde6` |

Fresh smoke entry point, equivalent to the recorded payload-exporting Python
wrapper in `fresh-python-worker-probe-loopback-command.json`:

```bash
docker run --rm --network none --env SPARK_LOCAL_IP=127.0.0.1 \
  gdelt-driver:a1-qualification-20261204 \
  python -m deployment.runtime probe --master 'local[2]' --ivy /opt/ivy \
  --output /work/fresh-probe.json
```

`qualification-result.json` records **QUALIFIED WITH LIMITATIONS**. No user action
is needed to close this local A1 image gate. Rebuilding needs reachable signed
snapshot indexes and the retained verified inputs; public metadata availability
remains an external dependency. The image retains build tools/cache and is not
size-optimized. No image has been pushed to a registry.

Remote executor placement, Kubernetes, data-service integration, recovery, E2E
and Phase 6 are outside A1 and remain unqualified by this record. A registry push
is not authorized; local image identity and any registry identity must remain
distinct. Build outputs are reproducible by frozen inputs, not claimed bit-for-bit
deterministic OCI images.

## A1 source integrity and native storage qualification — 2026-12-07

This section extends A1; the record above is unchanged. Procedure and
interpretation: [packaging guide §§ Source integrity, 5](../operations/deployment_packaging.md).

### Why

The previously built Stage A v7 overlay recorded revision `d6d092d` while its
exported bytes were identical to HEAD `e8da1dc` (processing artifact
`8ed97716…`; verified file-by-file against the retained `stage-source.json`). The
recorded revision is bound into Bronze `freeze` and serving identity, so it must
name the code that is actually packaged. Separately, the image had only passed
import/class-loading probes; canonical Silver/Gold writes had only run from the host
`.venv`.

### Implemented and verified offline (no Docker)

| Item | Status | Evidence |
|---|---|---|
| Export refuses modified, staged, untracked, ignored, deleted or non-regular allowlisted source; verifies every copied byte against HEAD blobs; refuses a HEAD move; computes the artifact by executing the exported implementation | **IMPLEMENTED, TESTED LOCALLY** | `tests/test_deployment_packaging.py` against temporary clean clones |
| Overlay frontend `docker/dockerfile:1.7@sha256:a57df69d…dda33e` | **IMPLEMENTED**; digest verified read-only from the registry | `.local-data/deployment/frontend-resolution-20261207/` |
| `check_fresh_storage()` / `initialize_storage()` / `storage_health()` extracted and reused by the deployment initializer and the kit | **IMPLEMENTED, TESTED LOCALLY** | New ordering/region tests; the original HEAD `initialize()` and `health()` and the refactored ones produced **identical** recorded call sequences (SQL text and order) under the same mocks: 48/48 calls per region, 27/27 and 21/21 health calls. `.local-data/deployment/c4-a1-implementation-20261207/{compare.py,output.txt}` |
| `deployment.qualify_storage` kit preparation | **IMPLEMENTED, TESTED LOCALLY** (static) | `tests/test_deployment_storage_qualification.py` |
| Hand-calculated fixture expectations | **TESTED LOCALLY** against real `normalize`, `coverage_rows` and `Gold.compute` (local Spark, no Iceberg/S3) | Opt-in `RUN_M05_SPARK=1`; `kit-m05-spark.log` |

Exact offline commands (repository root; logs in
`.local-data/deployment/c4-a1-implementation-20261207/`):

```bash
env -u RUN_M05_SPARK PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -B -m unittest discover -s tests -p 'test_deployment*.py' -v
JAVA_HOME=$PWD/.local-data/runtimes/ubuntu-openjdk-17.0.21.0.3/usr/lib/jvm/java-17-openjdk-amd64 RUN_M05_SPARK=1 \
  .venv/bin/python -B -m unittest discover -s tests -p test_deployment_storage_qualification.py -k FixtureAnalytics -v
.venv/bin/python -B -m compileall -q deployment ingestion storage processing serving tests
git diff --check
```

Results: **71 deployment tests passed, 1 opt-in skipped** (previously 44); the
opt-in M05 fixture check **passed**. Related suites re-run unchanged and passing:
ingestion 20, events 11, publication 6, topic IDs 3, checkpoints 3, envelopes 3,
control 2, dispatcher 1, storage runtime 8 (1 skipped), Kafka 4 (4 opt-in
skipped), Gold 8 (1 skipped), coverage 9, repairs 8, storage 20, serving 17
(2 skipped). Compilation, generated-script `bash -n` and diff checks passed.
None of these is native image or storage evidence.

### Native storage gate — executed 2026-12-07

Executed by the assistant under the owner's local-only authorization (no cloud,
registry push or Compose stack). Each run used a fresh kit prepared from a clean
committed HEAD; memory was checked against the unchanged 3.5 GiB guard before every
Docker phase. The pinned frontend was pulled by digest; the PostgreSQL, SeaweedFS and
A1 parent images were already cached.

| Run | Revision | Outcome |
|---|---|---|
| `gdelt-a1s-020e2a4a7622` (`.local-data/deployment/stage-a-storage-20261207T141041Z/`) | `d58d791` | Overlay build and lineage PASS. **FAIL at bootstrap** (S3 wait `TimeoutError`): SeaweedFS exited with `mkdir /data/m9333: permission denied`; its `/data` was root `0755`. Cause: Docker volume **copy-up** copied the image directory's ownership onto the empty volume, discarding the fsGroup-style ownership applied by setup. A kit defect, not an application defect; PostgreSQL had already initialized and accepted the root-owned `0440` TLS key. Fixed in `f5d6df7` by mounting data volumes with `volume-nocopy=true` (Kubernetes PVCs have no copy-up) plus a regression assertion. Evidence and volumes retained |
| `gdelt-a1s-df5436c550ef` (`.local-data/deployment/stage-a-storage-20261207T141557Z/`) | `f5d6df7` | **PASS**: setup, bootstrap, register, write, verify |

Commands (repository root):

```bash
.venv/bin/python -B -m deployment.qualify_storage prepare --output .local-data/deployment/stage-a-storage-20261207T141557Z
bash .local-data/deployment/stage-a-storage-20261207T141557Z/run-native.sh --all   # exit 0
```

**Identities (passing run)**

| Item | Value |
|---|---|
| Source revision / processing artifact | `f5d6df7315d631781c89907b71eefb45357b7f5a` / `8ed97716ff36188a8f74e946a8b4bf8f2f50399bc792ef16f347eddd66314575` (verified inside the image and bound to the frozen batch) |
| Application overlay (local image/index ID) | `sha256:9afa7ae6359baf3a804f1991179b3d7c766eca41df30f40e9d92d0100cd0e3f4`, tag `gdelt-a1s-df5436c550ef:source-overlay`; local identity only, no registry digest |
| Lineage | Parent `sha256:b81f6334…bc3e8` unchanged before/after; its 10 layers are an exact prefix of the child |
| Runtime | Python 3.14.4; Java `17.0.21.0.3+1-1-26.04.1-Ubuntu`, binary SHA-256 `bb70208200cb…99196` |
| Dependencies | `postgres:16.10-bookworm` `sha256:38471f33…1c74`; `chrislusf/seaweedfs:4.53` `sha256:ccad23e1…94a0`; frontend `docker/dockerfile@sha256:a57df69d…a33e` |

**Checks (all from `results/result.json`)**

| Criterion | Observed |
|---|---|
| Clean image build | Overlay built from committed `f5d6df7`; network-disabled verify, `reseal` and 16-partition probe in `build.log`; image revision equals expected |
| TLS | `pg_stat_ssl` true, TLSv1.3; PostgreSQL plaintext, untrusted CA and hostname mismatch REFUSED; S3 untrusted CA REFUSED; S3 handshake verified; catalog JDBC URI `verify-full` |
| Bootstrap | Shared `check_fresh_storage` / `initialize_storage` / `storage_health`; buckets `gdelt-bronze`, `gdelt-curated`, `gdelt-staging`; catalog role `m04_catalog` |
| Bronze | Six archives REGISTERED via `promote_fixture`; batch `a1q_df5436c550ef` frozen with the image artifact |
| Silver | observations 12, quarantine 0, events 3, mentions 4, gkg 5 (= hand-calculated) |
| Gold | Generation accepted; windows 39, baselines 3, bursts 3 rows; all hand-calculated A01–A05 values match at 15/60/1440 m; theme X `INSUFFICIENT_HISTORY` (15 m), `INCOMPLETE_OR_DEGRADED` (60/1440 m), support 0 |
| Live implementation | `org.apache.iceberg.jdbc.JdbcCatalog` with `org.apache.iceberg.aws.s3.S3FileIO`, in both write and verify sessions |
| Restart and read-back | Both services restarted (new start timestamps); a new container and Spark session reproduced identical Silver/Gold counts, logical digests and generation |
| Catalog and objects | 8 tables in `iceberg_tables`; 8 metadata files, 8 manifest lists and 7 data files confirmed with `head_object` (empty `quarantine` has none) |
| Classes | `JdbcCatalog`, `S3FileIO` → `/opt/ivy/jars/org.apache.iceberg_iceberg-spark-runtime-4.1_2.13-1.12.0.jar`; `S3Client` → `…iceberg-aws-bundle-1.12.0.jar`; `Driver` → `…postgresql-42.7.8.jar`; `Commit` → `/opt/gdelt/.local-data/m04-build/…/m04-commit.jar`; each SHA-256 equals `/opt/a1/runtime.json` |
| Host independence | All Python modules under `/opt/python` or `/opt/gdelt`; no mount over `/opt`; only fixture/config/secret/evidence/work mounts |
| Evidence hygiene | None of the 25 generated test secret values appears in `results/` |

**Observation:** SeaweedFS plaintext S3 port 8333 is LISTENING with the rendered
arguments. Kubernetes exposure relies on the Service (8334 only) and NetworkPolicy;
removing `-s3.port` exposure is a separate deployment-hardening decision, not changed here.

**Deviations (isolated to this gate):** `local[2]` instead of the Standalone master;
driver memory 1g; role-separated containers share one isolated service pair. This is
storage/image qualification, not distributed, Kafka, serving or recovery evidence.

**Retained volumes** (not removed; remove only after review):

```bash
docker volume rm gdelt-a1s-020e2a4a7622-postgres-data gdelt-a1s-020e2a4a7622-seaweedfs-data gdelt-a1s-020e2a4a7622-postgres-secrets gdelt-a1s-020e2a4a7622-seaweedfs-secrets gdelt-a1s-020e2a4a7622-app-secrets gdelt-a1s-020e2a4a7622-work
docker volume rm gdelt-a1s-df5436c550ef-postgres-data gdelt-a1s-df5436c550ef-seaweedfs-data gdelt-a1s-df5436c550ef-postgres-secrets gdelt-a1s-df5436c550ef-seaweedfs-secrets gdelt-a1s-df5436c550ef-app-secrets gdelt-a1s-df5436c550ef-work
```

Registry publication: **NOT DONE** (no registry selected or authorized).

## Final local image for Stage A — 2026-12-07

Built once, after the local roadmap work was complete and committed. It supersedes
`f5d6df7` / `sha256:9afa7ae6…` as the deployment candidate, because packaged source
changed in `deployment/*.py` and `serving/real.py`. `ingestion/`, `storage/`,
`processing/`, the requirements, the runtime pins and the JVM bridge are unchanged, so
the processing artifact is identical. An earlier build attempt at `b07fee2`
(`stage-a-storage-20261207T144000Z`) was interrupted by the owner, was `CANCELED`
during the probe and produced no image; it is retained but is not evidence.

| Item | Value |
|---|---|
| Source revision / artifact | `4421bb4b2eddb6c70bc258f50f8d8947818fecb0` / `8ed97716ff36188a8f74e946a8b4bf8f2f50399bc792ef16f347eddd66314575` |
| Image (local ID) | `sha256:1cb8a0fe8d621d31c6af8ffe6572213e6b40fc364e2e15a53c0fb456da2c8b03`, tag `gdelt-a1s-d78467194370:source-overlay`; parent unchanged, 10-layer prefix (lineage PASS) |
| Storage qualification | `.local-data/deployment/stage-a-storage-20261207T144941Z/results/result.json`: **PASS** (setup, bootstrap, register, write, verify). Same checks as the earlier run: TLSv1.3 and the five refusals, Silver 12/0/3/4/5, all hand-calculated Gold values, JdbcCatalog plus S3FileIO, identical read-back after restart, 8 tables, 8 metadata files, 8 manifest lists, 7 data files, fingerprinted class locations, revision `4421bb4` inside the image |
| Spark Standalone qualification | `.local-data/deployment/stage-a-spark-20261207T145220Z/results/result.json`: **PASS**. Image identity; two workers registered with the rendered auth settings (`SecurityManager: authentication enabled`); probe tasks on two worker hostnames; executors 0 and 1 on two worker IPs read from the real master/worker JSON pages; a driver with a wrong secret failed with `Authentication failed` |

Commands:

```bash
.venv/bin/python -B -m deployment.qualify_storage prepare --output .local-data/deployment/stage-a-storage-20261207T144941Z
bash .local-data/deployment/stage-a-storage-20261207T144941Z/run-native.sh --all     # exit 0
.venv/bin/python -B -m deployment.qualify_spark prepare --output .local-data/deployment/stage-a-spark-20261207T145220Z \
  --expected-revision 4421bb4b2eddb6c70bc258f50f8d8947818fecb0 --artifact 8ed97716ff36188a8f74e946a8b4bf8f2f50399bc792ef16f347eddd66314575
bash .local-data/deployment/stage-a-spark-20261207T145220Z/run-native.sh sha256:1cb8a0fe8d621d31c6af8ffe6572213e6b40fc364e2e15a53c0fb456da2c8b03   # exit 0
```

Limitations: all containers ran on one host, so these are distinct hostnames, not
nodes. AES-GCM RPC encryption is configured but was not separately observed in the
logs. Driver and executor memory were 1g. Plaintext S3 port 8333 is LISTENING in the
pod (open hardening item). Retained volumes can be removed after review with:

```bash
docker volume rm gdelt-a1s-d78467194370-postgres-data gdelt-a1s-d78467194370-seaweedfs-data gdelt-a1s-d78467194370-postgres-secrets gdelt-a1s-d78467194370-seaweedfs-secrets gdelt-a1s-d78467194370-app-secrets gdelt-a1s-d78467194370-work
docker volume rm gdelt-a1k-289e9d79ec8f-secrets gdelt-a1k-289e9d79ec8f-master gdelt-a1k-289e9d79ec8f-worker-0 gdelt-a1k-289e9d79ec8f-worker-1 gdelt-a1k-289e9d79ec8f-driver gdelt-a1k-289e9d79ec8f-denied
```

Registry publication: **NOT DONE**.

## Final image with full initializer and Stage A material — 2026-12-07

This supersedes `4421bb4` / `sha256:1cb8a0fe…` as the Stage A candidate. Packaged
changes: `deployment/material.py`, `deployment/qualify_initializer.py`, and the
`cloud.xml` hardening in `deployment/kubernetes.py`. `ingestion/`, `storage/`,
`processing/`, the dependency and runtime pins and the bridge are unchanged
(artifact `8ed97716…6575`). Even so, all three native qualifications were repeated on
the new image identity.

| Item | Value |
|---|---|
| Source revision | `2135e4bf34d3cb187ea9be409960ba9e4239c6be` |
| Image (local ID) | `sha256:f5e289838a5f58b530fe45118670a8900471c1f024e836342da13efecec735d6`; lineage PASS (A1 parent, 10-layer prefix) |
| Storage | `gdelt-a1s-dbee64d61a54` (`stage-a-storage-20261207T151236Z`): **PASS**. Same checks and values as before; revision `2135e4b` in the image |
| Full initializer | `gdelt-a1i-8cdaeb001271` (`stage-a-initializer-20261207T151316Z`): **PASS**, detailed below |
| Spark Standalone | `gdelt-a1k-09b66dc3fde6` (`stage-a-spark-20261207T151557Z`): **PASS**. Two workers registered; probe on two hostnames; executors on 172.18.0.3 and 172.18.0.4; wrong secret `Authentication failed` |

**Full initializer results** (real `deployment.node initialize`; services
PostgreSQL 16.10, SeaweedFS 4.53, Kafka 3.9.1 `sha256:4ceccc57…`, ClickHouse 25.8.4.13
`sha256:c48c1ed0…`):

- **initialize:** READY.
- **PostgreSQL:** TLSv1.3. Roles `m04_{control,catalog,ingestion,canonical}` (login) and
  `m04_{worker,readonly}` (no login). Databases `control`/`iceberg` with the expected
  owners. 10 control tables. The `grants.sql` privilege matrix matched. Four role logins
  passed. Marker READY with this configuration's fingerprint.
- **SeaweedFS:** three buckets over HTTPS. BRONZE→curated and READER→bronze both
  refused with `AccessDenied`.
- **Kafka:** three topics × 3 partitions, retention 604800000 ms. ACLs exactly the 14
  `kafka_acls()` bindings. Producer write and consumer read passed. Producer topic
  creation and consumer write both refused with `TOPIC_AUTHORIZATION_FAILED`.
- **ClickHouse:** `gdelt_serving` with 14 tables/views; users `m07_publisher` and
  `m08_reader` (sha256_password). Reader insert refused with `497 ACCESS_DENIED`. Ports
  8123, 9000, 9004, 9005 and 9009 CLOSED.
- **READY rerun:** read-only health (`HEALTHY_DEPENDENCIES_ONLY`).
- **Changed configuration** (retention changed): refused (`ValueError`, exit 1).
- **After both reruns:** all 11 fingerprints unchanged (role verifiers, database and
  table OIDs, buckets, probe ETag, topic IDs, ACLs, configs, end offsets, ClickHouse
  tables, grants).

**First full-initializer run, retained as evidence:** `gdelt-a1i-b1380391a3d8` at
`93c9f22` (`stage-a-initializer-20261207T151044Z`). It reported PASS, but inspection
found three **false negative checks** and one **real hardening gap**:
- A destroyed temporary AdminClient (`_DESTROY`) was counted as a topic-creation denial.
- A READER denial was really an unmapped credential (`ValueError`).
- An unclassified ClickHouse error was counted as a permission denial.
- ClickHouse MySQL (9004), PostgreSQL (9005) and interserver HTTP (9009) listeners were
  open in plaintext.

`2135e4b` closed those listeners in the rendered `cloud.xml` and made every negative
check require the specific denial. That first run is not evidence of authorization
behaviour.

**Stage A material:** `deployment.material` generated and validated a stage-a profile
rehearsal: 25 generated Secrets, 144 public roots, truststore alias
`gdelt-internal-ca`, install-time validation PASS, `install-secrets` plan
`VALIDATED_ONLY`, owner-only permissions. Only value-free evidence is retained, in
`.local-data/deployment/stage-a-material-rehearsal-20261207/`. Incident: during the
rehearsal's leak scan, an unsafe `grep` invocation echoed the rehearsal private keys into
the session's tool output. That throwaway material was deleted immediately, was never
installed, and must not be reused. Real Stage A material must be generated fresh by the
owner.

Limitations: one host (container hostnames, not nodes); no Kubernetes scheduling,
NetworkPolicy, CSI or in-cluster DNS. SeaweedFS plaintext 8333 is still LISTENING in the
pod (open hardening item). Registry publication: **NOT DONE**.

## Final image after live Stage A attempt 1 — 2026-12-08

This supersedes `2135e4b` / `sha256:f5e28983…` as the Stage A image. The only
packaged change is `deployment/kubernetes.py` (`b4d712e`):
`enableServiceLinks: false` on every pod template, and Grafana's CA taken from
`gdelt-grafana-tls/ca.crt`. Both defects were found on GKE
([foundation guide](../operations/deployment_foundation.md)). The processing
artifact `8ed97716…6575` is unchanged.

| Item | Value |
|---|---|
| Source revision | `b4d712e9ec00e56e85b7dc340b5320306a017db7` |
| Image | `sha256:bacf9adf983cbde5b4e60819fb3abf0293dfcb679313b5022496aded459e264c`; the Artifact Registry digest is identical (OCI index: `linux/amd64` plus attestation) |
| Storage | `gdelt-a1s-dbcc48941f63` (`stage-a-storage-20261208T034753Z`): **PASS** |
| Spark Standalone | `stage-a-spark-20261208T035135Z`: **PASS** (two workers, probe and executors on two hosts, wrong secret refused) |
| Full initializer | `stage-a-initializer-20261208T035135Z`: **PASS** (initialize, READY rerun, changed config refused, checks before and after) |

The Docker kits cannot reproduce Kubernetes Service-link injection; the live
cluster is the gate for that (lessons L-010).

## Stage A images after the live GKE audit — 2026-12-08

Each revision changed only `deployment/kubernetes.py` (plus tests). The processing
artifact `8ed97716…6575` is unchanged throughout. Each image was built by the storage
kit from the A1 parent `b81f6334…` (10-layer prefix, lineage PASS), and its registry
digest equals the local ID.

| Image | Revision and change | Storage / Spark / initializer kits | Use |
|---|---|---|---|
| `sha256:044acfdb6416f1f5086076d41a458511dee54e71cdcbcfb084fe06970265ff00` | `097d0f2`: DNS policy allows NodeLocal DNSCache | `stage-a-storage-20261208T041338Z` / `stage-a-spark-20261208T041706Z` / `stage-a-initializer-20261208T041706Z`: all PASS | Live attempt 3; superseded |
| `sha256:eee8e19325d58af93cb51e17f4122911d31d71387075778d088dae6d480cb0bd` | `9e5d8f8`: workers set `spark.worker.preferConfiguredMasterAddress` | `stage-a-storage-20261208T050910Z` (`gdelt-a1s-477101108356`) / `stage-a-spark-20261208T051239Z` / `stage-a-initializer-20261208T051239Z`: all PASS | **Current live image** (attempt 4, config `989459a7…`) |

The five service mirrors in Artifact Registry have manifest digests **equal** to the
upstream linux/amd64 manifests of the local images the kits used: identical config and
layers (audit, 2026-12-08).
| `sha256:fd0eebb1007f977fd23127de021e93bb22ca63fbcfc4ce19a3252524f1a9ccf4` | `29cc26d`: stage-contract lock root is a `Path` | `stage-a-storage-20261208T101103Z` / `stage-a-spark-20261208T101332Z` / `stage-a-initializer-20261208T101332Z`: all PASS | Live attempt 5; superseded |
| `sha256:b4252303c2a6aa6ea6bf22fb1e2718ad24a140558720558bbde13abadb03f5d8` | `1a5a537`: package JARs registered on remote executors (`storage/spark.py`); **new processing artifact `6b1dd2ba…`** | `stage-a-storage-20261208T112600Z` / `stage-a-spark-20261208T112900Z` (incl. new `executor_kafka_read`: 30/30 records, 3 partitions) / `stage-a-initializer-20261208T112900Z`: all PASS | Live attempt 6; superseded |

The Spark kit's `executor_kafka_read` check (added in `d8f2174`/`ff2f1ab`) reproduced the GKE B2 defect on a red image
(`ClassNotFoundException: org.apache.spark.sql.kafka010.KafkaSourceRDDPartition` on the remote executor) and passes
with the fix.

| Image | Revision and change | Kits | Use |
|---|---|---|---|
| `sha256:499503b5db9d03ade8e77360e87df28964442ed2705f50b466968e491923cb66` | `9ae3ffe`: ADR-004 D1–D3 (source-row accounting, GKG identity `m04-v2`, bounded reference); **new processing artifact `a758851f…`** | `stage-a-storage-20261209T045148Z` / `stage-a-spark-20261209T045409Z` (`executor_kafka_read` 30/30) / `stage-a-initializer-20261209T045409Z`: all PASS | Live attempt 7 (config `8e778825…`); superseded |
| `sha256:ecce96883d2daf89b4b1945b9c3c146726369860709715c3fe58143a36f0f501` | `47368fe`: `deployment/node.py` dispatcher fix (`verify` mode was shadowed by a local import); processing artifact unchanged `a758851f…` | `stage-a-storage-20261209T085136Z` / `stage-a-spark-20261209T085455Z` (`executor_kafka_read` 30/30) / `stage-a-initializer-20261209T085455Z`: all PASS | **Current live image** (attempt 8, config `deb8eca7…`) |

Both registry digests equal the qualified local image IDs.
