# Repository Working Instructions

## 1. Project Context and Objectives

Build a reproducible distributed platform for GDELT global news analytics, covering historical and streaming workloads, Bronze/Silver/Gold data layers, and insights into emerging events and changes in news attention. Treat this as a substantial Big Data Engineering system with explicit interfaces, correct recovery behavior, and measurable performance.

Develop initially on local Ubuntu; design for eventual Kubernetes or cloud deployment. This file governs how to work; keep detailed requirements and architecture in `docs/`.

## 2. Core Coursework Requirements

Preserve these constraints when evaluating or implementing designs:

- Automated, reproducible historical and incremental GDELT ingestion through Kafka or equivalent distributed messaging.
- Distributed storage and batch/stream processing, with immutable raw Bronze, validated Silver, and analytical Gold layers.
- Event-time windows, late-data handling, historical baselines, burst detection, checkpointing, and recovery.
- Analytics covering country/time counts, event categories, emerging themes/entities, media attention, geographic concentration, and 15-minute, 1-hour, and 24-hour rolling views.
- Historical and near-real-time analytical serving, a dashboard, and pipeline monitoring.
- Quantitative throughput, window-size, scale-out, and fault-injection experiments, including loss/duplication and recovery analysis.
- Actual distributed execution and storage on Kubernetes or cloud; single-machine Docker Compose alone is insufficient.

Prioritize mandatory requirements over stretch goals. Investigate actual dataset characteristics before choosing data volume or capacity targets.

## 3. Working Principles

- Communicate in English with concise, concrete, technically accurate explanations.
- Inspect relevant code, configuration, dependencies, and documentation before proposing changes.
- Ask for clarification when ambiguity materially affects scope, correctness, or design; state reasonable routine assumptions explicitly.
- Prefer minimal, focused changes that follow existing conventions. Avoid unnecessary dependencies, complexity, and premature optimization.
- Distinguish verified facts, assumptions, estimates, and hypotheses. Never fabricate implementation details, measurements, test results, or experimental evidence.

## 4. Architecture Exploration and Governance

- During discovery, act as a solution architect: explore alternatives, compare trade-offs against requirements, and explain recommendations.
- Treat every proposed architecture as unapproved until the user explicitly approves it. Discovery authorizes research and documentation, not application implementation or deployment.
- Obtain explicit approval before adopting major architectural decisions or changing approved architecture or module contracts. Present the concrete proposal, rationale, and impact first.
- Cite official technical documentation for important technology claims; identify unresolved questions and validation needed.
- Do not turn routine implementation choices within approved scope into additional approval gates.

## 5. Modular Development and Integration

- Work incrementally on one clearly scoped module at a time: design, implement, independently test, integrate, evaluate performance where relevant, and document.
- Define module responsibilities, dependencies, interfaces, and versioned data contracts before implementation. Specify schemas, identifiers, time semantics, validation, and failure behavior.
- Test components independently before integration; verify boundaries and end-to-end behavior afterward.
- Identify contract incompatibilities explicitly and propose migration or compatibility handling before changing consumers or producers.

## 6. Coding and Configuration Standards

- Follow the approved architecture and existing coding conventions; keep application logic independent of local infrastructure paths and endpoints.
- Externalize environment-specific configuration. Never commit credentials, tokens, or secret values; provide safe examples when needed.
- Handle malformed data, duplicates, retries, partial failures, and resource cleanup explicitly. Document idempotency and delivery guarantees rather than assuming them.
- Pin relevant runtime and dependency versions; document configuration defaults and required settings.

## 7. Testing and Validation

- Run relevant tests and appropriate build/compilation checks after implementation changes. For documentation-only work, perform proportionate content and diff checks.
- Verify parsing, contracts, analytical correctness, event-time behavior, late data, replay, and recovery as applicable to the module.
- Validate integration and distributed behavior in suitable environments; local success alone does not establish scalability or fault tolerance.
- Report exactly which verification commands ran and their outcomes. State skipped checks, limitations, and unverified assumptions explicitly.
- Compare experimental output against a defined correctness reference; investigate lost/duplicate records and observed processing semantics.

## 8. Logging, Observability, and Reproducibility

- Use structured logs and traceable source, batch, run, and record identifiers where applicable; keep secrets out of logs.
- Expose relevant throughput, processing latency, input freshness, Kafka lag, error, resource, and checkpoint/recovery metrics.
- Preserve immutable source provenance and version parsing/transformation rules so ingestion and derived data can be reproduced.
- Record experiment commands, configuration, code revision, dataset selection and checksums, replay rate, topology, resource limits, timestamps, and raw results. Label estimates separately from measurements.

## 9. Documentation and ADR Management

- Use `docs/` as the authoritative location for project documentation; keep it synchronized with implementation.
- Organize implementation notes, testing evidence, and experiment results by module and phase. Create directories only as needed for authorized work.
- Record significant architectural decisions in `docs/architecture/adr/` using numbered ADRs with status, context, alternatives, decision, consequences, and approval evidence.
- Mark draft decisions as proposed. After explicit approval, mark them accepted; preserve history by superseding accepted ADRs rather than silently rewriting decisions.
- Link to authoritative requirements and architecture instead of duplicating them in this file.

## 10. Git and Version Control

- Inspect `git status` before modifying files; preserve all existing user changes.
- Keep diffs scoped and review them before completion. Do not discard unrelated changes or perform destructive Git operations without explicit authorization.
- Do not commit or push unless explicitly requested. When requested, use focused commits with clear messages and include relevant documentation and verification evidence.
- Exclude generated datasets, checkpoints, credentials, and bulky experiment artifacts from Git; version their manifests and retrieval instructions instead.

## 11. Definition of Done

A scoped task is complete when its authorized deliverables meet applicable requirements, interfaces and approved decisions are respected, relevant verification has run, and documentation is current. Report changed files, exact checks and results, material limitations, and unresolved questions.

For implemented modules, include independent testing and applicable integration/recovery evidence. For discovery tasks, deliver sourced alternatives and explicit assumptions; approval remains a separate review step. Do not claim measured performance or distributed readiness without supporting evidence, or advance into the next phase without authorization.
