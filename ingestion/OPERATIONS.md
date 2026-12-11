# Operating local Phase 1 ingestion

Run commands from the repository root. The [technical design](DESIGN.md) explains interfaces and delivery semantics; [module overview](README.md) lists default paths. The only service needed in Phase 1 is Kafka.

## Prerequisites and setup

Use Ubuntu/local Linux, Python 3.10+ syntax support (previous verification used Python 3.14.4), Docker with Compose and permission to access its daemon. Install the pinned `confluent-kafka` client from root `requirements.txt`. Download-only and offline parsing commands do not require a running Kafka broker.

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
source .venv/bin/activate
docker compose up -d --wait
docker compose ps
```

Compose pins `apache/kafka:3.9.1`, one KRaft broker/controller, three default topic partitions, replication factor one, 256MiB JVM heap and a 768MiB container limit. It exposes plaintext only at host `127.0.0.1:9092` and retains logs in a named Docker volume. These are development settings, not production/distributed guarantees. The configuration follows the [Apache Kafka Docker examples](https://github.com/apache/kafka/tree/3.9.1/docker/examples). Stop the development broker with `docker compose stop`; `docker compose down` removes its containers/network while preserving the named volume. Removing volumes deletes local topic data, so keep progress consistent with the broker's retained history.

## Download and ingest

```bash
# No Kafka connection or publication occurs here.
python3 -m ingestion historical --start 2026-11-06 --end 2026-11-06T01:00:00Z
# Select only one stream:
python3 -m ingestion historical --start 2026-11-06 --end 2026-11-06T00:15:00Z --datasets events --feeds main
# One recent scan, followed by publication of intervals not completed at this destination:
python3 -m ingestion incremental --hours 1 --bootstrap-servers localhost:9092
# Explicitly reconcile an older range after an outage/delayed source:
python3 -m ingestion incremental --start 2026-11-06 --end 2026-11-06T00:15:00Z --bootstrap-servers localhost:9092
```

Ranges are end-exclusive UTC and quarter-hour aligned. Date-only inputs are midnight UTC. Historical selection must be explicit; incremental defaults to one hour and accepts lookbacks up to 168 hours. Manifests may be large even for a small selection. Existing archives with matching checksums are reused; source versions with conflicting content remain blocked with both versions retained. A 404/410 remains unavailable, and missing manifest entries remain missing; neither is marked completed. Retry transient HTTP failures with global `--timeout`/`--retries` before the command. Repeated one-time incremental scans provide polling; there is no background daemon.

## Parse downloaded archives locally — reprocess

After `historical` (or resuming a historical run), seeing only ZIP archives in Bronze and no intermediate output is expected. Each ZIP contains the original tab-separated CSV data. The parser reads it directly from the ZIP; it does not extract persistent `.csv` files. Intermediate output is **JSONL**, not CSV.

To inspect parsed data without Kafka, run:

```bash
python3 -m ingestion reprocess
# Or parse only Events from the main feed:
python3 -m ingestion reprocess --datasets events --feeds main
```

`reprocess` validates and parses already registered Bronze archives. It does not download data, alter ZIPs or publish messages. It covers **all registered archives** matching the filters; it has no `--start`/`--end` options. Use the same global runtime paths as the download if you customized them.

For each source file, inspect:

```text
.local-data/intermediate/local-v1/<dataset>/<feed>/<slot>/<file-version-id>/
  valid.jsonl       One accepted parsed record per line, with provenance
  rejected.jsonl    Rejected rows, reasons and original bytes encoded as base64
  summary.json     Total, accepted/rejected counts and output checksums
```

The command prints a new run ID. Use `python3 -m ingestion --details summary RUN_ID` to find its counts and artifact paths. Rerunning verifies identical outputs; different output under the same version fails rather than overwriting it. No standalone CSV is needed by the pipeline. To list the original CSV inside an archive without extracting it, use `python3 -m zipfile -l ZIP_PATH` (replace `ZIP_PATH` with an actual archive path).

Choose the command by the output you need:

| Command | Result |
| --- | --- |
| `historical` | Original validated ZIPs and registrations; no intermediate parsing output |
| `resume RUN_ID` | Continues the original operation; resuming historical still only archives ZIPs |
| `reprocess` | Local valid/rejected JSONL and summaries; no Kafka required |
| `replay` | Parses archived data and publishes accepted rows to Kafka; also creates intermediate JSONL |
| `incremental` | Retrieves available sources, parses them and publishes pending records to Kafka |

## Replay and resume

```bash
python3 -m ingestion replay --start 2026-11-06 --end 2026-11-06T01:00:00Z --rate 100 --bootstrap-servers localhost:9092
python3 -m ingestion replay --start 2026-11-06 --end 2026-11-06T01:00:00Z --rate 0 --datasets gkg --feeds translingual
python3 -m ingestion resume RUN_ID
python3 -m ingestion summary RUN_ID
python3 -m ingestion --details summary RUN_ID
```

Replay reads only registered, revalidated Bronze archives. Missing selected archives make the run incomplete. `--rate 0` is unlimited; a positive rate spaces accepted messages using a monotonic clock across files. Slow validation or Kafka backpressure can lower throughput. Rate is independent of the original source timestamps. Default replay topics are `gdelt-replay.events/mentions/gkg`; use `--topic-prefix experiment1` to isolate another replay. `--batch-size` bounds application checkpoint batches and `--delivery-timeout-ms` bounds delivery waits. Start with small fixtures; this implementation does not claim tuned throughput.

Resume uses the saved selection, destination and rate. Fully committed batches are skipped. A partially failed batch is retried, so acknowledged members may be duplicated. A fresh replay creates a new namespace and intentionally republishes. Incremental completion is shared across runs for the configured destination and file/parser version. Retain the ledger; resetting it or changing the bootstrap-server string/prefix can cause republication. See [local parsing with reprocess](#parse-downloaded-archives-locally--reprocess) when you only need inspectable output without Kafka.

## Inspect artifacts and consume records

Global options such as `--root /tmp/gdelt`, `--log-dir /tmp/gdelt-logs`, `--bronze-dir`, `--manifest-dir` and `--intermediate-dir` precede the command. Relative paths resolve against the repository root. Use the same paths when resuming or asking for a summary.

| Artifact | Default location / inspection |
| --- | --- |
| Original ZIP | `.local-data/bronze/<dataset>/<feed>/<slot>/<sha256>.zip`; `python3 -m zipfile -l ZIP_PATH` |
| Invalid/partial ZIP and diagnostics | `.local-data/bronze/_invalid/...`, `.local-data/manifests/invalid/...`; never a completed source |
| Source registration | `.local-data/manifests/sources/.../source.json`; includes validation result, checksum, byte sizes and source URL |
| Parsed/rejected rows | `.local-data/intermediate/local-v1/.../valid.jsonl`, `rejected.jsonl`; raw rejection bytes are base64 |
| Run report and readable summary | `.local-data/manifests/runs/RUN_ID/report.json`, `summary.txt`; inspect via CLI or `python3 -m json.tool` |
| Publication checkpoints / receipts | `.local-data/manifests/publication/.../progress.json`, `deliveries-N.jsonl`; receipts include source row, Kafka offset or error |
| Logs | `logs/ingestion/ingestion.log`, `logs/ingestion/runs/RUN_ID.log`; progress, retries, failures and final counts |

Choose the topic for the operation that actually published your data:

| Operation | Default Events topic |
| --- | --- |
| `replay` | `gdelt-replay.events` |
| `incremental` | `gdelt.events` |
| `historical`, `reprocess` | No publication and no topic creation |

List existing topics first, then consume from the matching topic:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --list
# After historical replay:
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:19092 --topic gdelt-replay.events --from-beginning --max-messages 1 --timeout-ms 10000 --property print.key=true
# After incremental publication:
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:19092 --topic gdelt.events --from-beginning --max-messages 1 --timeout-ms 10000 --property print.key=true
```

For Mentions/GKG, replace the final `events` with `mentions`/`gkg`. If you supplied `--topic-prefix`, use that prefix instead. The run report's `kafka.topic_prefix` and delivery receipts' `topic` field identify the actual destination.

`UNKNOWN_TOPIC_OR_PARTITION` followed by zero messages and a timeout can mean the chosen topic does not exist. Check the topic list and publication receipts before changing broker configuration. An empty topic can also time out: starting Kafka or downloading/parsing archives does not publish records. Do not start a new ingestion run merely to inspect a replay topic that already contains data.

Console consumer output is only a quick check; the real-broker test below verifies complete counts, payload provenance and partition/offset receipts. Topics are automatically created on publication in the local development setup; other brokers may require an administrator to create the three dataset topics first.

## Tests and fixture-only source retrieval

```bash
.venv/bin/python -m unittest discover -s tests -v
.venv/bin/python -m compileall -q ingestion storage tests
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 KAFKA_TEST_ARTIFACT_ROOT=.local-data/phase1-e2e .venv/bin/python -m unittest discover -s tests -p test_kafka.py -v
```

Regular tests are offline with temporary artifact/log directories. The opt-in Kafka suite requires the real local broker and uses fixed synthetic source archives, never external GDELT. It covers historical download/validation, replay pacing, consumer verification, repeat incremental scans, publication failures and interruption/resume. It retains `evidence.json`, `consumed.jsonl`, ZIPs, reports, checkpoints and logs below the configured artifact root, and deletes only its unique test topics afterward. The evidence includes exact CLI commands and measured rates. The separate real-source smoke remains opt-in and is not a prerequisite for the fixture suite.

To inspect the same pipeline manually without GDELT retrieval, use a retained fixture directory from the Kafka suite:

```bash
python3 -m ingestion --root /tmp/gdelt-fixture --log-dir /tmp/gdelt-fixture-logs --fixture-dir FIXTURE_DIRECTORY --retries 0 historical --start 2026-11-06 --end 2026-11-06T00:15:00Z
python3 -m ingestion --root /tmp/gdelt-fixture --log-dir /tmp/gdelt-fixture-logs replay --start 2026-11-06 --end 2026-11-06T00:15:00Z --rate 4
```

Fixture mode maps URL basenames to local manifest/ZIP files and has no network fallback for retrieval. Kafka publication still uses a real broker. Reports label the source transport `fixture`.

## Troubleshooting

- **Kafka connection/delivery failure:** check `docker compose ps` and `docker compose logs kafka`, bootstrap address and topic permissions. Inspect failed receipt rows. No checkpoint advances for a failed batch; resume after restoring the same destination. This local CLI currently supports plaintext Kafka only; TLS/SASL deployment is not configured.
- **Missing/unavailable source:** inspect source statuses and HTTP retry logs. Run fresh discovery later or specify an older incremental recovery range; frozen missing entries do not change on resume.
- **Invalid archive:** inspect retained `_invalid` ZIP and diagnostic JSON. It is not a valid Bronze registration and cannot be published. A valid empty CSV is recorded as `VALID_EMPTY` and is distinct from a broken/zero-byte ZIP.
- **Interrupted run:** use its run ID and original runtime paths with `resume`. Partial HTTP bytes restart from zero; acknowledged publication batches are skipped. A crash in the acknowledgement/checkpoint gap can duplicate messages.
- **Conflicting content or intermediate checksum mismatch:** retain evidence and resolve the input/version or parser discrepancy explicitly. Do not overwrite immutable archives or edit a checkpoint to force success.
- **Lock busy:** another local writer owns that manifest root. Stop/wait for it; do not delete state to bypass it. Independent processes sharing archive paths must also share the manifest root.
- **Oversized message:** delivery failures retain row provenance and raw evidence; align client/broker message-size limits with measured rows before retrying. No lossy truncation is performed.
- **Disk pressure:** stop ingestion and inspect archive/intermediate/log sizes and the Kafka volume. No automatic raw-data deletion or retention manager is implemented.

## Configuration reference

The application reads CLI options, not an `.env` or YAML application configuration file. Run from the repository root so `python3 -m ingestion` can import the package; activating `.venv` makes that `python3` use the installed Kafka client.

| Global option (before command) | Default / meaning |
| --- | --- |
| `--root` | `.local-data`; runtime data root |
| `--bronze-dir`, `--intermediate-dir`, `--manifest-dir` | Subdirectories `bronze`, `intermediate`, `manifests` of root; each independently overridable |
| `--log-dir` | Repository `logs/ingestion` |
| `--timeout`, `--retries` | 30 seconds, 2 retries after the initial attempt; timeout positive, retries nonnegative |
| `--fixture-dir` | Disabled; local source-transport files by URL basename |
| `--details` | Disabled; print saved human-readable summary instead of concise JSON |

| Command options | Defaults / constraints |
| --- | --- |
| `--datasets`, `--feeds` | All `events mentions gkg` and `main translingual`; available on historical/incremental/replay/reprocess |
| `--start`, `--end` | Required on historical/replay; optional **together** on incremental; increasing quarter-hour-aligned range |
| `incremental --hours` | 1; greater than zero and at most 168; ignored with an explicit range |
| `replay --rate` | 0 (maximum speed); otherwise finite nonnegative accepted records/second |
| `--bootstrap-servers` | `localhost:9092`; incremental/replay only |
| `--topic-prefix` | `gdelt` for incremental, `gdelt-replay` for replay; incremental/replay only |
| `--batch-size` | 500, positive; incremental/replay only |
| `--delivery-timeout-ms` | 10000, minimum 1000; incremental/replay only |
| `resume RUN_ID`, `summary RUN_ID` | Existing run ID, with the same runtime directory settings |

The application requires no environment variables. These variables belong to tests only:

| Variable | Test behavior |
| --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | Enables `test_kafka.py` against a real broker |
| `KAFKA_TEST_ARTIFACT_ROOT` | Optional retained Kafka-test evidence root; otherwise temporary |
| `INGESTION_ARTIFACT_ROOT` | Optional retained offline CLI-test artifacts in `test_runtime.py` |
| `GDELT_SMOKE_ROOT` | Enables the opt-in live-source smoke and selects its runtime root |

Run the live-source smoke explicitly only when external GDELT retrieval is intended:

```bash
GDELT_SMOKE_ROOT=/tmp/gdelt-smoke .venv/bin/python -m unittest discover -s tests -p test_live_smoke.py -v
```

The smoke currently selects six fixed archives at `20261106000000`; it is not a current-date or seven-day profile. Test expectations and environment guards are in [tests](../tests). The regular discovery command above runs parser, retry, validation, publication/checkpoint and offline CLI tests together; Kafka and live-source tests skip unless their enabling variables are set. The real Kafka suite combines integration and end-to-end verification; no separate mocked-only E2E is presented as broker evidence.

CLI logs go to stderr and summaries to stdout. Exit 0 means complete; 1 means a reported incomplete/discovery-failed run; 2 covers handled usage/configuration errors. Ctrl-C propagates after state cleanup; unexpected uncaught errors can also produce a traceback. To check available arguments without starting ingestion, use `python3 -m ingestion --help` and, for example, `python3 -m ingestion replay --help`.
