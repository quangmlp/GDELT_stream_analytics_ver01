# A1 — Pinned application image packaging

Status: **QUALIFIED WITH LIMITATIONS — local A1 image/runtime**, 2026-12-04.
The owner approved A1 only, then explicitly authorized its Docker/network build
and runtime checks. The [qualification record](../verification/a1_image_qualification.md)
contains actual image IDs, frozen inputs, commands, failures and native results.
No Kubernetes, cloud deployment, pipeline service or performance experiment ran.
See the [roadmap](../planning/minimum_cloud_implementation.md) for scope and
[D01](../architecture/deployment_design.md) for design proposals. A2–A6 were subsequently approved; see the [foundation guide](deployment_foundation.md).
Cloud execution and Stages B–E remain separate approval gates. The image is built and qualified locally; it is not deployed.

**2026-12-07 (A1 continuation):** source-integrity export, digest-pinned overlay
frontend, shared storage bootstrap helpers and the native storage qualification kit
are implemented and offline-tested. The clean committed overlay build and the native
Silver/Gold storage gate **PASSED** locally at `f5d6df7` (run `gdelt-a1s-df5436c550ef`,
after one recorded kit defect was fixed). The **final Stage A candidate** is
`sha256:f5e28983…35d6` from `2135e4b`, which passed the storage, full-initializer and
Spark Standalone qualifications ([record](../verification/a1_image_qualification.md#final-image-with-full-initializer-and-stage-a-material--2026-12-07)).
Registry publication is **NOT DONE**. See [§ Source integrity](#source-integrity-exported-bytes-must-be-exactly-head-a1-2026-12-07),
[§5](#5-native-canonical-storage-qualification-owner-executed) and the
[qualification record](../verification/a1_image_qualification.md#a1-source-integrity-and-native-storage-qualification--2026-12-07).

Qualified aliases `gdelt-driver:a1-qualification-20261204` and
`gdelt-worker:a1-qualification-20261204` share immutable image/index ID
`sha256:b81f6334839c1c6adee7a69217d1174483548acf57c2bfbf40e42a1d959bc3e8`.
The [qualified input manifest](../../deployment/images/a1-qualified-inputs.json)
preserves public source/package hashes and full image identities.

## What is packaged

One Linux/amd64 image supports both client-mode Python drivers and Spark workers.
The [recipe](../../deployment/images/application.Dockerfile) installs the exact
retained Ubuntu JDK packages, compiles CPython 3.14.4 from its upstream source,
installs an offline hash-locked wheelhouse, copies a frozen Ivy cache, and builds
the existing Java commit bridge. It preserves the repository runtime guards and
M04/M06/M07 contracts; no analytical or processing code is changed by A1.

Paths are identical in driver/worker containers:

| Item | Image location |
|---|---|
| Python / executable | `/opt/python/bin/python3.14`; `python` resolves to this interpreter |
| JDK | `/usr/lib/jvm/java-17-openjdk-amd64` |
| Application and minimal Git metadata | `/opt/gdelt` |
| Spark distribution/scripts | `/opt/python/lib/python3.14/site-packages/pyspark` |
| Dependency cache | `/opt/ivy`; default M06 Ivy path links here |
| Commit bridge | `$M04_COMMIT_JAR`, under the existing build-profile path |
| Build manifest / installed fingerprint | `/opt/a1/build-manifest.json`, `/opt/a1/runtime.json` |
| OS package inventory | `/opt/a1/os-packages.tsv` |
| Scratch, worker logs/spill and probe output | `/work`; UID/GID 10001 |

The image defaults to read-only fingerprint verification, not ingestion or a
Spark daemon. The package uses no runtime credentials. The application source
and fingerprint record are root-owned; the runtime user can write scratch,
worker logs and its own Ivy resolution metadata. A2 must supply persistent mounts
for authoritative epoch/checkpoint state; `/work` alone is not durable storage.

The source export uses an allowlist, not a recursive repository copy. It includes
application Python/Java/SQL, requirements, runtime pins and dashboard provisioning.
It excludes `.venv`, `.local-data`, datasets, checkpoints, `.env`, local Compose
files, host Git configuration, hooks, remotes and history. It retains only the
HEAD commit object. The minimal `.git` is for provenance checks, not a development
checkout with complete history.

### Source integrity: exported bytes must be exactly HEAD (A1, 2026-12-07)

The recorded revision is bound into Bronze `freeze` and serving identities, so it
must identify the code that is actually packaged. `deployment.package.export_source()`
(used by `package prepare`, `stage_image snapshot/prepare/prepare-local` and both
native kits) therefore **refuses to export** unless all of the following hold:

| Check | Refusal condition |
|---|---|
| Clean exported paths | `git status --porcelain --untracked-files=all` reports any modified, staged or untracked entry under `ingestion/`, `storage/`, `processing/`, `serving/`, `deployment/` or `requirements.txt` |
| Tracked allowlist | An allowlisted working file is not in HEAD (including **ignored** files, which status does not show) or a tracked allowlisted file is missing |
| Regular committed files | A HEAD entry is a symlink/submodule rather than a regular blob |
| Bytes written | Any **copied** file's Git blob hash differs from its HEAD blob (detects edits made during the copy) |
| Revision | HEAD moved during the export, or the exported `.git` resolves a different revision |
| Artifact | Computed by **executing the exported** `storage.manifests.artifact()` on the exported bytes, not trusted from the working tree |

Refusal happens before any output is created. Untracked files outside the
allowlisted directories (for example notes under `docs/`) do not block export.
Consequence: **commit first, then package or build.** Images built before this
rule (including the 2026-12-05 v7 overlay, which recorded `d6d092d` for bytes
identical to `e8da1dc`) do not satisfy it and must not be used as deployment
evidence. Tests: `tests/test_deployment_packaging.py` (clean, modified, staged,
untracked, ignored, deleted, concurrent edit, HEAD move, artifact equality) using
temporary clones from `tests/git_fixtures.py`, never the developer tree.

## 1. Prepare immutable inputs on the control machine

The preparation tool does not download files, invoke Docker or change services.
Use a fresh ignored directory such as `.local-data/deployment/a1-inputs/`.

Required inputs:

1. A real **Ubuntu 26.04 linux/amd64 OCI digest**, written as
   `ubuntu:26.04@sha256:<actual-digest>`. Obtain/verify it through your trusted
   registry tooling. No digest is fabricated or selected by this package.
2. A frozen Ubuntu APT snapshot timestamp `YYYYMMDDTHHMMSSZ` that provides the
   required build/system libraries for that base. APT retains signed archive
   verification. The image checks Ubuntu version/architecture and records all
   installed OS package versions. Snapshot availability is a build gate, not
   already verified evidence. [Ubuntu snapshot documentation](https://ubuntu.com/server/docs/how-to/software/snapshot-service/).
3. `Python-3.14.4.tar.xz` from
   [the official 3.14.4 release](https://www.python.org/downloads/release/python-3144/),
   SHA-256 `d923c51303e38e249136fc1bdf3568d56ecb03214efdef48516176d3d7faaef8`.
4. Both retained Ubuntu OpenJDK packages below. The preparer checks these exact
   bytes, not only the package filenames. Prior native provenance is in
   `.local-data/audits/native-unblock-20261129/downloads.json` and the
   [reassessment evidence](../verification/module_reassessment_evidence.md).

| Package | SHA-256 / trusted source |
|---|---|
| `openjdk-17-jdk-headless_17.0.21.0.3+1-1~26.04.1_amd64.deb` | `f2ca258bc05fbefbffacd2c019011f76a64f51cb85bd4586d26c12374066cf74`; [Launchpad build](https://launchpad.net/~openjdk-security/+archive/ubuntu/ppa/+build/33884705) |
| `openjdk-17-jre-headless_17.0.21.0.3+1-1~26.04.1_amd64.deb` | `09b806fb68456085299d7b63686ba66a6c96fd06237b03c659168671507e28a1`; same build |

5. A wheelhouse containing exactly one compatible wheel for every exact
   requirement in the root/storage requirements, plus `psycopg-binary==3.2.13`
   for the existing `psycopg[binary]` extra. No sdists, duplicates, extra packages
   or wrong versions are accepted. A wheel's metadata is checked, then its bytes
   are hash-locked; `pip install --no-index --no-deps --require-hashes` and
   `pip check` run in the image.
6. The reviewed, complete Ivy `cache/` and `jars/` closure for Iceberg, AWS bundle,
   PostgreSQL JDBC and Spark Kafka. The existing local cache is
   `.local-data/phase3/ivy`. The preparer checks required root artifact filenames,
   allowlists cache files and freezes every copied checksum. Offline startup in
   the build is what tests closure completeness.
7. A public `ca-certificates` DEB with its SHA-256 verified through the signed
   selected Ubuntu snapshot's package index. The minimal Ubuntu image needs
   these public roots before fetching HTTPS repositories. Supply the DEB and
   trusted hash explicitly; never copy the host's private trust configuration.
   The recipe extracts public roots temporarily, uses explicit dated repository
   URLs, retains TLS/archive-signature verification, and makes index errors fatal.
   OS payloads can use the official Ubuntu archive only when their SHA-256 matches
   the frozen signed selection. `fetch-apt.sh` rejects changed URLs/weak hashes,
   stages local JDK DEBs in APT's cache and performs installation with `--no-download`.

For a trusted wheel download/build environment with Python 3.14.4 and compatible
Linux/amd64 ABI, the following is an input-preparation example. The qualified run
used upstream-hash-verified downloads and a separate fixed offline PySpark wheel
builder, recorded in the qualification report:

```bash
.venv/bin/python -m pip wheel --no-deps \
  -r storage/requirements.txt 'psycopg-binary==3.2.13' \
  --wheel-dir .local-data/deployment/a1-inputs/wheels
```

PySpark may require a substantial source download/wheel build. This step may use
the network/build backends; retain the resulting wheels and their upstream source
provenance. Wheel/Ivy hashes freeze operator-reviewed inputs; calculating their
hashes does not independently authenticate upstream provenance. Do not use a
private cache containing resolver credentials. The preparation tool neither
silently upgrades packages nor copies the host virtualenv into the image.

## 2. Generate and inspect a fresh build context

Run from the repository root, using the existing project environment. Values
below are paths/identities to supply, not working credentials or invented pins.

```bash
.venv/bin/python -B -m deployment.package prepare \
  --base-image "$A1_UBUNTU_IMAGE_DIGEST" \
  --apt-snapshot "$A1_APT_SNAPSHOT" \
  --python-source .local-data/deployment/a1-inputs/Python-3.14.4.tar.xz \
  --jdk-directory .local-data/audits/native-unblock-20261129 \
  --wheelhouse .local-data/deployment/a1-inputs/wheels \
  --ivy .local-data/phase3/ivy \
  --ca-certificates-deb "$A1_CA_CERTIFICATES_DEB" \
  --ca-certificates-sha256 "$A1_CA_CERTIFICATES_SHA256" \
  --output .local-data/deployment/a1-context
```

Add `--dry-run` to validate without creating output. Existing output is refused;
use a new name instead of deleting prior evidence. An interrupted preparation
retains `INCOMPLETE`; the recipe refuses that context. The generated context
contains only selected inputs, source, a rendered digest-pinned Dockerfile,
hash-locked Python requirements, `build-manifest.json` and `checksums.sha256`.
The recipe verifies checksums before installation. Input bytes use build-time
read-only mounts rather than becoming redundant image layers.

Source export can be inspected independently, without runtime downloads:

```bash
.venv/bin/python -B -m deployment.package export-source \
  --output .local-data/deployment/a1-source-review
```

Review the generated manifest before building. Its digest, actual source revision
and processing artifact identify the context; image identity must additionally
record the resulting OCI digest. Complete source and frozen dependency inputs
are reproducible, but bit-for-bit identical OCI output is not claimed: compiler
timestamps and build-engine behavior have not been qualified.

## 3. Image build and service-free qualification

These reference commands require BuildKit, the selected base image and snapshot
access. The authorized qualification used fresh versioned contexts/tags and
retained exact argv/status in its evidence root. Use a new context/tag for any
rebuild rather than overwriting a qualified binding. These commands do not deploy
or start the pipeline's data services.

```bash
DOCKER_BUILDKIT=1 docker build --platform linux/amd64 \
  --tag gdelt-application:a1 \
  .local-data/deployment/a1-context
docker run --rm --network none gdelt-application:a1
docker image inspect gdelt-application:a1
```

The build compiles the existing bridge and records effective Java configuration,
Python/package versions, source identity, interpreter/JDK/bridge/JAR hashes and
OS package inventory. Its final non-root `RUN --network=none` executes a local
Spark probe using all pinned connector coordinates, actual Python RDD imports and
JVM class loading. It fails if the cache is incomplete, the exact guard rejects,
or driver/worker identities differ. No Kafka, S3, catalog or ClickHouse service
is contacted by this probe. Do not bypass a failed probe to produce a qualified
image. The default run rechecks its installed fingerprint without starting Spark.

A fresh network-disabled local Spark smoke requires explicit launcher loopback
configuration in this Docker environment; setting driver SparkConf alone occurs
too late for JVM launcher hostname discovery:

```bash
docker run --rm --network none --env SPARK_LOCAL_IP=127.0.0.1 \
  gdelt-driver:a1-qualification-20261204 \
  python -m deployment.runtime probe --master 'local[2]' --ivy /opt/ivy \
  --output /work/fresh-probe.json
```

This public setting belongs to the local smoke command, not the shared image's
distributed driver defaults. A2 must qualify its routable driver/pod configuration.

The recipe retains build tools in this first image; runtime dependency/image-size
minimization is deferred until a real build inventory exists. Secrets and host
environments are not build arguments. Do not add private endpoint credentials to
the Dockerfile, Python requirements or Ivy cache.

The tag is convenient locally but insufficient evidence. Record the actual image
ID and, when later publishing is authorized, its immutable registry digest, along
with `build-manifest.json`, `/opt/a1/runtime.json`, OS inventory and build logs.
No image push is authorized by A1.

### Source-only overlay and Dockerfile frontend pin

Stage A application changes are packaged as a source-only overlay of the qualified
A1 image (`deployment.stage_image`); A1's runtime/dependency build is not repeated.
The overlay recipe's frontend is pinned by digest:

```text
# syntax=docker/dockerfile:1.7@sha256:a57df69d0ea827fb7266491f2813635de6f17269be881f696fbfdf2d83dda33e
```

Resolved read-only on 2026-12-07 from `registry-1.docker.io` (anonymous pull token,
`GET /v2/docker/dockerfile/manifests/1.7`, OCI index media type). The
`Docker-Content-Digest` header equals the SHA-256 of the returned index bytes;
linux/amd64 manifest `sha256:b5f3b260a9678e1d83d2fce86eeddf79420b79147eaba2a25986f47133d73720`.
Evidence: `.local-data/deployment/frontend-resolution-20261207/`. The overlay
recipe contains only `FROM <pinned parent>`, a network-disabled runtime verify,
`COPY source/` and `COPY stage-source.json`, a network-disabled `reseal` that
refuses changed runtime pins/JVM bridge/installed runtime files, and a
network-disabled probe: no `pip`, package manager, host paths or undeclared inputs.
BuildKit still needs the pinned frontend image; the native kits require it to be
cached and never pull it implicitly.

## 4. Remote worker check after A2 approval

Use the same image digest for driver/workers. Inside the future driver container:

```bash
python -m deployment.runtime probe \
  --master spark://spark-master:7077 --ivy /opt/ivy \
  --partitions 32 --min-hosts 2 --output /work/remote-runtime-probe.json
```

This probe records application ID and observed container hostnames, PIDs, actual
imports, Python prefix/executable, selected Java runtime/binary hash, package versions
and source artifacts. It fails
unless matching tasks are observed on at least two worker hostnames. Container
hostnames are **not physical node identity**: A2 must additionally map worker pods
to distinct Kubernetes node UIDs/hosts and record the actual executor placement.
The probe validates the driver's live Spark/Scala/JVM and frozen image artifacts;
it does not independently query each running executor JVM's properties or qualify
Kafka/S3/persistence/recovery. Those are separate deployed gates. Local `[2]`
success never satisfies the two-node requirement.

## 5. Native canonical storage qualification (owner-executed)

Class loading is not storage qualification. This gate runs the **actual application
image** through canonical Bronze → Silver → Gold against isolated,
deployment-equivalent PostgreSQL (JDBC catalog, `sslmode=verify-full`) and
SeaweedFS (HTTPS S3FileIO), restarts both services, and re-reads everything from a
new container and Spark session. No Kafka, ClickHouse, Grafana, Compose stack,
cloud resource or existing project data is involved.

**Automated (no Docker):** preparation and its tests. **Owner-executed:** the
generated script, which builds the overlay and starts containers.

### Prerequisites

- A **clean committed** HEAD (preparation refuses otherwise, before writing output).
- Docker Engine ≥ 26 (volume-subpath mounts) with BuildKit; `openssl` on the host.
- Locally cached images; the script stops with an explicit `docker pull` hint
  instead of pulling: the qualified A1 parent
  `gdelt-driver@sha256:b81f6334839c1c6adee7a69217d1174483548acf57c2bfbf40e42a1d959bc3e8`,
  `postgres:16.10-bookworm`, `chrislusf/seaweedfs:4.53` and the pinned frontend above.
- **MemAvailable ≥ 3.5 GiB** (`--build-only`: 2 GiB). Rationale: application JVM
  1 GiB heap plus Python/off-heap (~2 GiB cap), PostgreSQL 512 MiB and SeaweedFS
  768 MiB caps, plus page-cache headroom on a ~6.6 GiB host. The script stops
  before any Docker action if the guard fails; never bypass it.

### Prepare and execute

```bash
.venv/bin/python -B -m deployment.qualify_storage prepare \
  --output .local-data/deployment/stage-a-storage-$(date -u +%Y%m%dT%H%M%SZ)
# Review the printed directory's run-native.sh, then (owner):
bash .local-data/deployment/stage-a-storage-<id>/run-native.sh
```

Preparation creates, under the new ignored directory: the overlay build context
(exported from HEAD), a test-only CA plus PostgreSQL/SeaweedFS server certificates
whose SANs are the Kubernetes service names, an untrusted CA for negative checks,
random role passwords/S3 keys/Spark auth secret (directories `0700`, files `0600`),
a schema-valid synthetic deployment configuration, the **rendered** ConfigMaps
(`pg_hba.conf`, `filer.toml`, `spark.json`) and `fixture/public/fixture.json`
(expected revision/artifact, namespaces, hand-calculated values, deviations).

The script: memory guard → refuse existing names → check cached inputs → build
overlay (`--pull=false --network=none`) with the existing parent-ID and
layer-ancestry checks → create labelled volumes → a network-less root **setup**
container reproduces Kubernetes Secret volumes (`root:<fsGroup>`, mode `0440`),
builds the JKS truststore with the image's `keytool` and sets fsGroup data-volume
ownership → new **internal** network (no published ports) → PostgreSQL and SeaweedFS
with the exact rendered user/args/env/mounts and DNS aliases equal to the
Kubernetes service names (so the unchanged `deployment.node.configure()` applies) →
four application containers, each with only its role's credentials:

| Step | Role credentials | Work |
|---|---|---|
| `bootstrap` | initializer (PostgreSQL admin, role passwords, object ADMIN) | `runtime.verify()`; TLS positive and negative checks; the shared `check_fresh_storage()` + `initialize_storage()` + `storage_health()` used by the deployment initializer |
| `register` | ingestion (SQL ingestion, object BRONZE) | Six synthetic archives via `processing.fixtures.promote_fixture`; `Bronze.freeze` with the image's artifact |
| `write` | canonical (SQL canonical, catalog, object OWNER, Spark secret) | `Silver.ingest` → `read_head`; `Gold.run` → `Gold.read`; counts, logical digests, hand-calculated checks, live catalog identity |
| — | — | `docker restart` PostgreSQL and SeaweedFS on their retained volumes |
| `verify` | canonical | New container and Spark session: re-read and compare digests; JDBC `iceberg_tables`; `head_object` for every metadata file, manifest list and `all_data_files` entry; class/JAR locations against `/opt/a1/runtime.json`; Python module and mount locations; revision/artifact |

**Fixture and expected values** (slot 2026-11-01 00:00Z, window end T=00:15Z).
Main feed: 3 Events (US, root 14), 4 Mentions of one event in 4 distinct WEB
documents, 5 GKG WEB documents with theme `X`; translingual feeds are valid empty
archives. Expected Silver: observations 12, quarantine 0, events 3, mentions 4,
gkg 5. Expected Gold at T for **every** width: A01 total/US 3/3, A02 root 14 3/3,
A03 total 5/5, theme X 5/5, A04 pairs 4/4, documents 4/4, A05 concentration 3/3 with
HHI 1.0. Theme-X burst support 0: `INSUFFICIENT_HISTORY` at 15 m (complete two-feed
coverage, no history), `INCOMPLETE_OR_DEGRADED` at 60/1440 m (earlier slots absent).
These values were checked offline against the real `normalize`, `coverage_rows` and
`Gold.compute` with local Spark (opt-in `RUN_M05_SPARK=1` test in
`tests/test_deployment_storage_qualification.py`); persistence is what the native run adds.

**Documented, isolated deviations:** `local[2]` instead of the Standalone master
(storage gate, not distribution); `spark.driver.memory=1g` instead of the rendered
`3g`; one image and isolated service pair shared by role-separated containers.

### Evidence and interpretation

`results/` survives cleanup: `input-images.txt`, `build.log`, `lineage.json`,
`application-image-id.txt`, per-step `<step>.json` or `failure-<step>.json` (error
type and frames only; driver messages can contain DSNs), container logs,
`restart-before/after.txt`, and the host-side `result.json` (summarized on exit).
`result.json` is PASS only if setup and all four steps passed. Evidence contains no
passwords, keys or DSNs. TLS evidence includes `pg_stat_ssl`, refusal of plaintext,
untrusted-CA and hostname-mismatch PostgreSQL connections, refusal of an untrusted
S3 CA, and an **observation** of whether plaintext S3 port 8333 listens (the
rendered SeaweedFS arguments open it in-pod; Kubernetes relies on Service and
NetworkPolicy scope to exclude it).

### Cleanup

On exit the script removes only its own containers and internal network. Labelled
volumes (`$run-postgres-data`, `$run-seaweedfs-data`, three secret volumes and
`$run-work`) and evidence are **retained**; the exact `docker volume rm …` command is
printed for the owner to run after review. No prune or broad cleanup is ever run.

## 6. Local Spark Standalone qualification (same image)

`deployment.qualify_spark` checks, on one host, the Standalone mechanics the cluster
relies on, using the **same image** already built by §5. It does not rebuild.

- It runs `deployment.node spark-master` and two `spark-worker` containers with the
  rendered `spark.json`: authenticated RPC with AES-GCM encryption and no SASL
  fallback, the deployment ports, and the `spark-master` / `spark-driver`
  service-name aliases. The only deviations are 1g driver and executor memory.
- It runs the existing probe Job entry point (`deployment.node probe`,
  `min_hosts=2`).
- It reads executor placement from the real master and worker JSON pages using the
  same `executor_placement` code as the driver Job.
- It requires a driver holding a **wrong** Spark secret to be refused.

```bash
.venv/bin/python -B -m deployment.qualify_spark prepare --output .local-data/deployment/stage-a-spark-<id> \
  --expected-revision <committed HEAD> --artifact <processing artifact>
bash .local-data/deployment/stage-a-spark-<id>/run-native.sh <application image ID>
```

Before starting containers it checks the image's recorded revision and artifact
against the committed HEAD. It uses the same 3.5 GiB memory guard and an internal
network, publishes no ports and never pulls. Containers are separate hostnames on one
host, **not** separate nodes: two-node placement remains a cluster gate.

## 7. Full deployment initializer qualification (same image)

`deployment.qualify_initializer` runs the **real** `python -m deployment.node initialize`
(`deployment.initialize.initialize`), exactly as the Kubernetes initialize Job does,
against isolated PostgreSQL, SeaweedFS, Kafka 3.9.1 (mTLS, StandardAuthorizer ACLs) and
ClickHouse 25.8.4.13 (HTTPS only). It uses the rendered arguments and configuration and
test-profile material from the shared `deployment.material` generator.

```bash
.venv/bin/python -B -m deployment.qualify_initializer prepare --output .local-data/deployment/stage-a-initializer-<id> \
  --expected-revision <committed HEAD> --artifact <processing artifact>
bash .local-data/deployment/stage-a-initializer-<id>/run-native.sh <application image ID>
```

Sequence:
1. A readiness wait.
2. **initialize** (must report READY).
3. **check-initial**: PostgreSQL TLS, roles, databases and owners, control tables, the
   grant matrix from `grants.sql`, role logins and the READY marker; S3 buckets, the
   BRONZE→curated and READER→bronze writes refused with `AccessDenied`; the three topics
   with configured partitions and retention, ACLs equal to `kafka_acls()`, producer write,
   consumer read, producer topic creation and consumer write refused with
   `TOPIC_AUTHORIZATION_FAILED`; ClickHouse schema, users and grants, reader insert
   refused with `ACCESS_DENIED`, every plaintext listener (8123/9000/9004/9005/9009)
   closed. It records value-free fingerprints (password verifier hashes, database/table
   OIDs, bucket creation times, a probe object's ETag, topic IDs, ACLs, configs, end
   offsets, ClickHouse table UUIDs and modification times, grants).
4. **initialize again**: must take the READY path and report read-only health.
5. **initialize with a changed configuration** (one valid field changed): must be
   refused.
6. **check-after**: all fingerprints must be identical.

Negative checks pass only on the specific denial: a local client error such as
`_DESTROY` or a missing credential never counts. Same 3.5 GiB guard, internal network,
no published ports, no pulls; every image-declared volume path is mounted, so no
anonymous volumes are left. Kafka heap is 512m instead of the rendered 1g (recorded
deviation).

## Verification record and remaining gates

Repository checks executed during A1 preparation:

```bash
.venv/bin/python -B -m unittest discover -s tests -p test_deployment_packaging.py
.venv/bin/python -B -m unittest discover -s tests -p test_storage_runtime.py
git diff --check
```

Packaging tests cover real source export/artifact agreement with sanitized Git,
exclusion of host state/configuration, tamper/path rejection, exact wheel inventory,
wrong runtime checksum rejection, immutable base/snapshot validation, preservation
of existing output, dry-run behavior and worker identity/observed-host rejection.
They do not simulate a passing native image check.

Initial preparation results: **11 packaging tests passed; 7 existing runtime tests passed,
1 opt-in native test skipped**. Python syntax, CLI help, documentation links/fences
and diff checks passed. A read-only host import probe confirmed all required
distribution versions (including `psycopg-binary`); this is host evidence only.
Both retained JDK package files matched the trusted SHA-256 constants above.
The existing Ivy cache contained only supported metadata/JAR file types. No
Python source archive/wheelhouse context or OCI image was prepared during these
checks; the full-input and native-build gates remain below.

Qualification continuation: **13 packaging tests passed; 7 runtime tests passed,
1 opt-in native test skipped**. The built image passed its network-disabled
16-partition Spark probe and a fresh-container repeat with explicit loopback.
Fresh fingerprint and host isolation checks passed without host mounts or service
credentials. The bridge and all 302 fingerprinted JARs have retained hashes.

A1 continuation (2026-12-07): **71 deployment tests passed, 1 opt-in skipped**;
the opt-in M05 fixture check (`RUN_M05_SPARK=1`) passed. Exact commands and logs are
in the [qualification record](../verification/a1_image_qualification.md#a1-source-integrity-and-native-storage-qualification--2026-12-07).

**A1 is QUALIFIED WITH LIMITATIONS** for this local image/runtime scope. No owner
action remains for that gate. Registry publication, actual remote worker placement,
private-service integration, persistence and recovery require separate approval
and A2/later execution. They are not inferred from the local probe. The image's
build tools and size remain known optimization opportunities.
