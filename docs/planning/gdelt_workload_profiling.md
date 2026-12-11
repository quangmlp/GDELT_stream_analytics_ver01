# GDELT workload profiling follow-up

Status: deferred ingestion/capacity investigation; not executed and **not a Phase 1 entry requirement**. Start with the [offline Events parser](development_roadmap.md#first-task--m02-offline-events-row-parser). Use this procedure once retrieval/parsing are usable; [dataset analysis](../data/gdelt_dataset_analysis.md) retains the existing small-sample evidence.

## Run selection and controls

Freeze a completed seven-day UTC interval, main/translingual historical manifests and their hashes. Profile Events, Mentions and GKG: six streams, 672 expected quarter-hour slots per stream, 4,032 expected logical files overall. These are schedule expectations, not measured availability. The earlier proposed 2026-11-02 through 2026-11-09 interval may be reused if available; record actual selection and gaps instead of silently substituting files.

Record run/utility revision, parser/identity policies, commands, environment, retries, source URLs, selected content versions and local retention/scratch limits. Use the existing [file/row identity rules](../data/preliminary_data_model.md#source-population-and-file-identity). No independent approval register or Phase 0 exit gate is attached to this work.

## Procedure

1. Build the expected six-stream file grid from the fixed interval and frozen manifests. Track missing-in-list, unavailable, corrupt, disputed-version, verified and valid-empty states separately.
2. Retrieve with bounded concurrency and explicit retry/timeout settings. Verify supplied size/MD5, ZIP integrity and actual SHA-256. Capture attempts; retries do not add input volume. Check actual disk before retaining archives; manifest-only reproduction depends on later source availability and must disclose that limitation.
3. Stream raw rows, preserving trailing empty fields and invalid bytes. Measure widths/row sizes, parse-valid/invalid occurrences and optional nulls. Classify each occurrence once for totals even if multiple rules fail; preserve all error reasons.
4. Audit within/across-file/feed identities and full typed payload conflicts using disk-backed narrow projections as necessary. Do not assume equal real-world incidents, aliases or syndicated URLs are resolved identities. Distinguish exact counts from approximate/sketch measurements.
5. Measure label fan-out/skew, country/source coverage, timestamp anomalies and same-slot/whole-week joins. Earlier event references may fall outside the interval; flag boundary limits instead of calling all unmatched IDs errors.
6. During storage implementation, measure representative normalized Parquet sizes with the validated writer/layout. Fixed sample slots 00:00/06:00/12:00/18:00 each day across six streams provide up to 168 file samples; report missing strata. Sample bytes are measured; whole-week Silver size extrapolated from them is estimated. Do not require this writer to build the first parser.
7. Reconcile raw rows = parse-valid + parse-invalid occurrences, regenerate summaries from file-level evidence and repeat a deterministic subset against retained hashes. Preserve material gaps/limitations rather than filling them with zeroes.

Historical downloads do not recover original publication latency or live lateness. Any prospective observation records its own polling period/uncertainty. The two-hour hot horizon and source-delay targets remain hypotheses until suitable live evidence exists.

## Evidence and capacity calculations

Keep one run manifest, file/attempt profiles, daily dataset/feed summaries, identity/dimension/join summaries and capacity scenarios. Include archive hashes, actual bytes/rows, quality/disputed counts, unique documents/events, row-size/fan-out distributions, missing slots, exact matching scope, optional-field absence, and measured storage samples when available. Large artifacts stay outside Git with versioned retrieval references/checksums.

| Quantity | Calculation / interpretation |
| --- | --- |
| Coverage | Verified versus expected files per stream/day; separate source availability from quality eligibility |
| Natural/replay reference rate | Complete-week raw rows / 604800 seconds, with byte rate and per-update bursts; partial totals are observed lower bounds |
| Source expansion | Expanded bytes / ZIP bytes; this is not Parquet compression or Kafka wire overhead |
| Silver estimate | Sample output/input ratios weighted by represented strata; disclose missing strata, small-file and cross-day-dedup uncertainty |
| Final volume interval | Target unique Silver bytes / estimated daily Silver bytes; keep source, membership, replica and replay accounting separate |
| Broker/cluster disk | Serialized retained log and replicated Bronze/Silver/Gold/serving, plus shuffle/checkpoints/staging/headroom; label every assumed factor |
| Repeated scans | Use the existing [window cost model](../architecture/window_computation.md#repeated-24h-scan-cost); actual pruning/cache/throughput belongs to Experiment 2A |

Label values as measured, estimated or unavailable, including quantile/cardinality methods and sample counts. Do not replace absent results with the earlier one-slot extrapolation. Use the resulting evidence to refine ingestion/storage configuration and corpus size; no benchmark or compatibility claim is made here.
