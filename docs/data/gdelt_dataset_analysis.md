# GDELT dataset analysis — Phase 0.1

Status: retained Phase 0 small-sample evidence; Phase 0 is complete and Candidate A is accepted. Larger workload profiling and parser/volume refinements continue during implementation. No seven-day profile or capacity result is implied. Research date: 2026-11-09. GB below is decimal (10^9 bytes); GiB is binary.

## Sources and scope

Primary references: [GDELT data access](https://gdeltproject.org/data.html), [2.0 release and feed links](https://blog.gdeltproject.org/gdelt-2-0-our-global-world-in-realtime/), [Events/Mentions codebook](https://data.gdeltproject.org/documentation/GDELT-Event_Codebook-V2.0.pdf), [GKG 2.1 codebook](https://data.gdeltproject.org/documentation/GDELT-Global_Knowledge_Graph_Codebook-V2.1.pdf), and [official cross-table join example](https://blog.gdeltproject.org/complex-queries-combining-events-eventmentions-and-gkg/). The old release documentation contains historical plans, including a proposed older backfile; these are not evidence that a complete 2.0 archive back to 1979 is available now. Verify actual manifest coverage for the chosen interval; do not mix 1.0 with 2.0 silently.

The release specifies 15-minute publication for Events and GKG and introduces Mentions. Main and translingual feeds have separate [main latest](https://data.gdeltproject.org/gdeltv2/lastupdate.txt) and [translation latest](https://data.gdeltproject.org/gdeltv2/lastupdate-translation.txt) manifests, plus [main history](https://data.gdeltproject.org/gdeltv2/masterfilelist.txt) and [translation history](https://data.gdeltproject.org/gdeltv2/masterfilelist-translation.txt). Historical master lists were not downloaded in full in this investigation. Samples below use direct archive URLs and are not a completeness audit of the archive.

## Dataset roles and schema

All sampled archives contain headerless, tab-separated rows despite CSV filenames, compressed in ZIP. Widths below were measured on the sampled files. Keep positional schemas versioned and split tabs while preserving empty trailing fields.

| Dataset | Sampled width and grain | Useful fields/dimensions | Advantages and limitations |
| --- | --- | --- | --- |
| Events | 61 columns; coded event record | GLOBALEVENTID; SQLDATE/Day; DATEADDED; Actor1/Actor2 names and affiliations; EventCode/Base/Root; QuadClass; GoldsteinScale; NumMentions/Sources/Articles; AvgTone; action/actor geography; SOURCEURL | Compact category/location facts. Actors are not a complete entity inventory; extraction can duplicate a real incident. Missing geography and daily occurrence dates constrain interpretation. |
| Mentions | 16 columns; event mention occurrence in a document | GLOBALEVENTID, EventTimeDate, MentionTimeDate, MentionType, MentionSourceName, MentionIdentifier, sentence/character offsets, InRawText, Confidence, MentionDocLen/Tone, translation info, Extras | Tracks event coverage and links to articles. Multiple mentions are not necessarily distinct documents; joining requires explicit grain and duplicate policy. |
| GKG 2.1 | 27 columns; document extraction record | GKGRECORDID, DATE, collection, source, DocumentIdentifier; Counts/EnhancedCounts; Themes/EnhancedThemes; Locations/EnhancedLocations; Persons/EnhancedPersons; Organizations/EnhancedOrganizations; Tone, EnhancedDates, GCAM, imagery/media, names, amounts, translation, ExtrasXML | Supplies themes/entities beyond event actors. Nested delimiters and repeated offsets require parsing; name strings do not establish resolved identity. Large optional content dominates bytes. |

Field meanings are documented in the two codebooks above. In Events, the coverage counters describe the initial update rather than a lifetime coverage counter; use Mentions for trajectories. Event codes must retain leading zeros. Goldstein measures category-associated potential impact, not observed casualties or severity. Event day has daily precision; DATEADDED supports observation-time windows. In Mentions, EventTimeDate corresponds to first event observation and MentionTimeDate to the current update. The GKG codebook describes DATE as document publication time while also describing a common file-level timestamp; treat it as an upstream observation/publication proxy, not independently verified publisher time. These distinctions constrain the proposed [time contract](preliminary_data_model.md).

## Essential versus optional

**Recommend all three datasets as essential for this project's complete scope.** Events supply country/category activity; GKG supplies themes/persons/organizations; Mentions supply continuing event attention and the event-to-document bridge. Events alone do not meet the emerging-theme requirement. A topic-only product could omit Events/Mentions, but that would leave coursework analytics unmet.

Recommend profiling both main and translingual feeds, retaining feed and translation provenance. English-only samples can bootstrap parsers but must be labeled as a restricted population. Validate ID overlap and cross-feed duplication before unioning. Do not assume language coverage is exhaustive or unbiased.

Optional initial parsing: GCAM dimensions, quotes, images/video/social URLs, amounts, full ExtrasXML and fine-grained proximity associations. Preserve their original bytes in Bronze even if Silver initially retains them as opaque fields or omits projections. Additional NLP, semantic entity linking and story clustering are stretch work, not prerequisites for theme-code burst analytics.

## Actual sample observations

Temporary Python standard-library probes retrieved public HTTPS archives, read ZIP members, checked field widths and hashes, and attempted strict UTF-8 decoding. The first probe began at **2026-11-09 07:59:27 UTC**. It examined three complete main-feed slots: Friday 2026-11-06 00:00 and 12:00 UTC, and Sunday 2026-11-08 12:00 UTC; an additional latest slot was incomplete at access. Translation probing used the first historical slot. This convenience sample is too small for daily averages, tail sizing or cross-feed uniqueness guarantees.

| Slot UTC | Feed | Events rows / ZIP bytes | Mentions rows / ZIP bytes | GKG rows / ZIP bytes |
| --- | --- | --- | --- | --- |
| 2026-11-06 00:00 | Main | 2,591 / 164,585 | 3,804 / 125,728 | 1,308 / 5,663,845 |
| 2026-11-06 12:00 | Main | 1,002 / 63,443 | 3,001 / 92,458 | 1,077 / 4,641,302 |
| 2026-11-08 12:00 | Main | 566 / 33,351 | 2,095 / 57,777 | 531 / 2,420,112 |
| 2026-11-09 08:00 | Main, latest | HTTP 404 | HTTP 404 | 764 / 3,204,569 |
| 2026-11-06 00:00 | Translingual | 859 / 65,567 | 964 / 51,205 | 1,440 byte-delimited rows / 6,042,215 |

The latest main manifest advertised the 08:00 Events and Mentions files, but both requests returned 404 during the probe. Its GKG archive matched the advertised size and MD5. The translation manifest advertised 07:45, a different slot. This demonstrates one observed availability mismatch; it does not establish permanent loss or a typical publication-delay distribution. Discovery, download readiness and completeness must be separate states.

Additional measured findings:

- All 4,159 Events rows in the complete main slots had 61 fields; all 8,900 Mentions rows had 16. All 3,680 main GKG rows, including the extra slot, had 27 fields. All sampled translation rows had the respective widths when inspected as bytes.
- In complete main Events, 187/4,159 (4.50%) lacked action country and coordinates. In the first slot, the earliest reported event day was 2016-11-08 despite DATEADDED being 2026-11-06. Monitoring by reported event day would misclassify these newly observed records as extremely late.
- Across the four main GKG files: 293/3,680 lacked themes, 718 lacked people and 885 lacked organizations. Their measured largest row was 85,044 bytes before transport encoding. A nested-field expansion may be much larger than its row count suggests.
- No duplicate event IDs or GKG record IDs occurred within individual valid main sample files; no exact duplicate Mentions rows occurred within those files. This does **not** establish uniqueness across files, feeds, replays, or real-world events.
- All 646, 462 and 258 distinct mention document identifiers in the complete main slots respectively matched an exact GKG document identifier in the same slot. Do not assume this 100% small-sample match rate holds over longer periods or delayed inputs. Many GKG documents have no corresponding coded event in those slots.
- The translingual GKG archive expanded to 19,366,761 bytes. Whole-file strict UTF-8 decoding failed. A byte-level follow-up at 08:02:47 UTC found 1 invalid UTF-8 row (row 625) among 1,440 rows, all 27 fields; all IDs contained the translated-record marker. Preserve that row's raw bytes and quarantine it until an encoding policy is reviewed. Do not infer a file-wide alternative encoding from one byte error.

## Volume estimates and decision boundary

Using the mean of the **three complete main-feed** slots and multiplying by 96 updates/day gives these scenario estimates, not observed daily totals:

| Dataset | ZIP GB/day | Expanded TSV GB/day | Rows/day |
| --- | --- | --- | --- |
| Events | 0.0084 | 0.0542 | 133,088 |
| Mentions | 0.0088 | 0.0622 | 284,800 |
| GKG | 0.4072 | 1.2617 | 93,312 |

The one matched main+translation historical slot gives a different scenario: `(sum of six archive sizes) * 96` = **1.163 GB/day ZIP**, **3.771 GB/day expanded TSV**, and **1,052,736 raw rows/day** (about 12.2 rows/s averaged over a day). This is one slot extrapolated, not a credible sustained-rate forecast. It shows why English-only estimates cannot determine a global collection interval. Publication arrives in bursts; article-to-theme expansion and replay can multiply processing load.

Under that paired-slot scenario, 20–100 GB of expanded source TSV spans about 5.3–26.5 days. It is **not** a prediction of compressed Silver size. If Silver retains fraction `f` of expanded bytes physically, `days = target_GB / (3.771 * f)`: illustrative `f=0.25` implies about 21–106 days. No Parquet conversion or retained-column compression was measured, so `f` is an assumption, not a compression result.

The later [workload profile](../planning/gdelt_workload_profiling.md) uses six streams, frozen manifests, expected-file accounting, identity audits and capacity calculations once ingestion is usable. It has **not** been executed and does not block Phase 1. Historical archive retrieval cannot establish live upstream publication/lateness distributions. Preserve this document's measured values and extrapolations as historical evidence; a 28-day analytical baseline is separate from seven-day workload sizing.

## Quality and evolution risks

| Risk | Proposed handling |
| --- | --- |
| Machine extraction, ambiguous people/org labels and translation variation | Preserve raw labels and provenance, conservative normalization, inspect samples; no claim of resolved identity |
| Missing or ambiguous geography; different country code systems | Null/unknown buckets, explicit action versus actor dimensions and versioned crosswalks |
| Duplicate files/producer retries versus repeated stories | Transport IDs, canonical fact keys and distinct-document metrics; syndication remains a disclosed limitation |
| File order is not chronological occurrence order | Use declared observation timestamps; track occurrence date independently |
| Delayed files, partial source slots, idle inputs and historical replay | Gap reconciliation, per-dataset/feed completeness, bounded lateness plus durable correction path, isolated replay generations |
| Positional schema drift and nested delimiter changes | Width/schema checks, versioned parser, raw retention, quarantine; never auto-shift fields |
| Evolving themes/GCAM dictionaries and optional ExtrasXML | Preserve unknown values, version taxonomy/metric definitions; do not enable XML external entities |
| File changes under an existing URL | Checksum-addressed Bronze versions and conflict alert; never overwrite prior evidence |

## Reproduction and audit

No research utility is application code or part of the proposed runtime. The following read-only investigation procedure reproduces byte sizes, checksums, field widths and invalid UTF-8 row counts for the audited URLs. Network access is required; verify a retrieved hash against the table before comparing results. It retains no archives on disk.

```bash
python3 - <<'PY'
import collections, hashlib, io, urllib.request, zipfile
names = []
for stamp in ('20261106000000', '20261106120000', '20261108120000'):
    names += [stamp + '.' + s for s in
              ('export.CSV.zip', 'mentions.CSV.zip', 'gkg.csv.zip')]
names += ['20261109080000.gkg.csv.zip']
names += ['20261106000000.translation.' + s for s in
          ('export.CSV.zip', 'mentions.CSV.zip', 'gkg.csv.zip')]
for name in names:
    url = 'https://data.gdeltproject.org/gdeltv2/' + name
    with urllib.request.urlopen(url, timeout=60) as response:
        blob = response.read()
    with zipfile.ZipFile(io.BytesIO(blob)) as archive:
        raw = b''.join(archive.read(n) for n in archive.namelist())
    rows = raw.splitlines()
    bad = 0
    for row in rows:
        try:
            row.decode('utf-8', errors='strict')
        except UnicodeDecodeError:
            bad += 1
    print(name, len(blob), len(raw), len(rows),
          dict(collections.Counter(len(r.split(b'\t')) for r in rows)),
          bad, hashlib.sha256(blob).hexdigest())
PY
```

The byte-level procedure deliberately differs from whole-file decoding: it can inspect structural widths even when a row cannot be decoded. The original successful text probes also checked per-file identifier duplicates, optional field presence and exact same-slot joins using the positional fields above. These are limited sample diagnostics, not validated parser tests or runtime performance measurements.

### Archived sample identity

Each link below identifies an actual downloaded archive. SHA-256 and expanded byte counts were measured locally; no checksums are inferred from filenames.

| Archive | Expanded bytes | SHA-256 |
| --- | --- | --- |
| [20261106000000.export.CSV.zip](https://data.gdeltproject.org/gdeltv2/20261106000000.export.CSV.zip) | 1,048,647 | `4965bd64019cbc1198564a6444dfd2533b8592c1c2fcab5635b704036b164495` |
| [20261106000000.mentions.CSV.zip](https://data.gdeltproject.org/gdeltv2/20261106000000.mentions.CSV.zip) | 833,639 | `8d0395ed7657525099f45f80f68cb5a61c500abca8d8f9b3303543e6f4f25b0d` |
| [20261106000000.gkg.csv.zip](https://data.gdeltproject.org/gdeltv2/20261106000000.gkg.csv.zip) | 17,482,864 | `e30105fce1789a03511386932b68ae45c820dd2d0ed85e765d624739dcd6f3de` |
| [20261106120000.export.CSV.zip](https://data.gdeltproject.org/gdeltv2/20261106120000.export.CSV.zip) | 403,347 | `9c46e0549dca0767d6b53d8e56ea1c3ef4b329cd046abfaca6da1bca19e512f5` |
| [20261106120000.mentions.CSV.zip](https://data.gdeltproject.org/gdeltv2/20261106120000.mentions.CSV.zip) | 640,649 | `f33acdb5b2aa3d78e17a501c3294082b2aab31d17dcab21db4f8dc5bf351740a` |
| [20261106120000.gkg.csv.zip](https://data.gdeltproject.org/gdeltv2/20261106120000.gkg.csv.zip) | 14,421,525 | `ae8fc323fb876193edb81d83330f38f5fc6379b85b4b450f0c8006a250499cd2` |
| [20261108120000.export.CSV.zip](https://data.gdeltproject.org/gdeltv2/20261108120000.export.CSV.zip) | 242,477 | `8601fe7925d246d0b4c355a427a9cead2808cd354d895a6bc5bcc56e8da03d31` |
| [20261108120000.mentions.CSV.zip](https://data.gdeltproject.org/gdeltv2/20261108120000.mentions.CSV.zip) | 469,973 | `55dc40cbe6a5b3f05eefc677d7c8a95e789f10559310bb4a91f4eef47ef8dc79` |
| [20261108120000.gkg.csv.zip](https://data.gdeltproject.org/gdeltv2/20261108120000.gkg.csv.zip) | 7,522,839 | `6e7f8db399b5768282620e350befafcc16e60842e2e8dcf172a4ac3bbb8fcb10` |
| [20261109080000.gkg.csv.zip](https://data.gdeltproject.org/gdeltv2/20261109080000.gkg.csv.zip) | 9,899,150 | `f62f10f874d13d53e5aaaea7f4d4fac533820d30ecf17e1ba6a91227b45710a3` |
| [20261106000000.translation.export.CSV.zip](https://data.gdeltproject.org/gdeltv2/20261106000000.translation.export.CSV.zip) | 323,654 | `f94238f537320ec7facc3d834b8dc74e87711764180c95bea8cf47b4f101853e` |
| [20261106000000.translation.mentions.CSV.zip](https://data.gdeltproject.org/gdeltv2/20261106000000.translation.mentions.CSV.zip) | 229,161 | `327387d55b8a5389b0c6caf66cabd5d8e87b3f304d8e793da8e112308ff295c9` |
| [20261106000000.translation.gkg.csv.zip](https://data.gdeltproject.org/gdeltv2/20261106000000.translation.gkg.csv.zip) | 19,366,761 | `85fa0ea2d9f103c27e7cc275ba92b831632e3f00d986ddf2ece8f20550f48898` |
