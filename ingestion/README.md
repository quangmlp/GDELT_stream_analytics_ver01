# Phase 1 — Data Ingestion

Local ingestion of GDELT Events, Mentions and GKG from both main and translingual feeds. This independently testable component discovers sources, preserves validated original ZIPs in Bronze, parses records and transports accepted rows to Kafka. Rejected bytes and source provenance remain inspectable.

| Workflow | Behavior |
| --- | --- |
| Historical download | Source discovery → download → validation → Bronze; no parsing/publication |
| Incremental ingestion | Recent or explicit source range → validated Bronze → parser → Kafka, with destination progress |
| Historical replay | Registered Bronze range → parser → paced Kafka publication; no downloading |
| Offline reprocess | Registered Bronze → deterministic valid/rejected JSONL; no Kafka |

```text
ingestion/
  README.md          Module entry point
  DESIGN.md          Interfaces, contracts and recovery semantics
  OPERATIONS.md      Setup, commands, inspection and troubleshooting
  downloader/        Six-stream manifest discovery, HTTP retrieval/retries
  validator/         Checksums, ZIP integrity and structured diagnostics
  publisher/         Archive parsing, acknowledged Kafka batches/checkpoints
  replay/            Historical archive selection and record-rate pacing
  parsers/           Pure Events/Mentions/GKG row parsers and result types
  coordinator.py     Connects workflows and persists run reports
  config.py          Configurable runtime paths
  logging_setup.py   Console and persistent run logging
  cli.py             CLI argument handling
  __main__.py        python3 -m ingestion entry point
```

The archive boundary is implemented by [storage/bronze](../storage/bronze); tests live in [tests](../tests). Run from the repository root with the environment prepared as described in [OPERATIONS.md](OPERATIONS.md).

Main entry points are `python3 -m ingestion historical`, `incremental`, `replay`, `reprocess`, `resume RUN_ID` and `summary RUN_ID`. Historical/replay require explicit `--start` and `--end`; use `python3 -m ingestion --help` for the command list and subcommand help for arguments.

After a historical download, run `python3 -m ingestion reprocess` to generate local parsed output without Kafka. The source CSV stays inside its Bronze ZIP; parsed outputs are `valid.jsonl`, `rejected.jsonl` and `summary.json`, not extracted CSV files. See [the reprocess guide](OPERATIONS.md#parse-downloaded-archives-locally--reprocess) for filters and output locations.

The four modules and their integrated fixture/Kafka test paths are implemented. Incremental scans are one-shot, publication is at-least-once with resume and possible duplicates, and Kafka configuration currently supports local plaintext operation. The component is sequential/local; it does not implement global deduplication, Silver/Gold, analytics or distributed processing. Small-fixture test coverage does not establish scalability or current upstream availability.

Read [DESIGN.md](DESIGN.md) for component interactions and data semantics, and [OPERATIONS.md](OPERATIONS.md) for practical use. The accepted project architecture remains [ADR-001](../docs/architecture/adr/ADR-001-spark-hybrid-baseline.md).
