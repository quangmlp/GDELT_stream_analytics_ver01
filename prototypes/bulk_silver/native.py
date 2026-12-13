"""Native Spark Bronze->Silver prototype (bulk historical). ISOLATED: not used by production.

Stage A (Python, C-level only, one record per archive): verify the archive SHA-256, read the single ZIP member once
(zipfile verifies the CRC on read), check UTF-8 once per file. One Python->JVM transfer per file, no per-row Python
work except in the rare files that are not entirely valid UTF-8: there the invalid lines are found, sent separately
as raw bytes, and blanked in the transferred text so row numbers stay aligned.
Lines are split in the JVM exactly like iterating the member (b'\\n' only, terminator kept, row numbers 1-based).
Stage B (JVM): every parse/normalize/validate/quarantine rule of storage.normalize.normalize as Spark SQL
expressions, for rows inside a conservative "fast-path" grammar. Rows outside it (unusual numeric spellings,
control characters, very long numbers, negative zero) are routed to the existing Python normalize(): the
current parser stays the semantic authority for every edge case it handles that is not reproduced here.
"""
import hashlib
import io
import zipfile

ROW_ID_POLICY = 'm04-v2'
WIDTH = {'events': 61, 'mentions': 16, 'gkg': 27}
EVENT_NUMERIC = {0: 'int', 2: 'int', 3: 'int', 4: 'decimal', 25: 'int', 29: 'int', 30: 'decimal', 31: 'int',
                 32: 'int', 33: 'int', 34: 'decimal', 35: 'int', 40: 'decimal', 41: 'decimal', 43: 'int',
                 48: 'decimal', 49: 'decimal', 51: 'int', 56: 'decimal', 57: 'decimal'}
MENTION_NUMERIC = {0: 'int', 3: 'int', 6: 'int', 7: 'int', 8: 'int', 9: 'int', 10: 'int', 11: 'int', 12: 'int',
                   13: 'decimal'}
NUMERIC = {'events': EVENT_NUMERIC, 'mentions': MENTION_NUMERIC, 'gkg': {2: 'int'}}
# Fast-path numeric grammar: plain ASCII decimal, <=18 integer and <=18 fraction digits, optional '-'.
PLAIN = r'^-?[0-9]{1,18}(\.[0-9]{0,18})?$'
NEG_ZERO = r'^-0*(\.0*)?$'
FILE_SCHEMA = ('file_version_id string, expanded binary, invalid_rows array<bigint>, invalid_entries array<string>, '
               'clean boolean')
import re as _re
CONTROL = _re.compile(rb'[\x00-\x08\x0b-\x1f]')  # any C0 control except TAB/LF (includes CR)


# ---------------------------------------------------------------- Stage A: archives -> raw lines (Arrow)
def split_member(data):
    """Lines exactly as iterating a binary file member yields them (b'\\n' only, terminator kept)."""
    if not data:
        return []
    lines = data.split(b'\n')
    if lines[-1] == b'':
        lines.pop()
        return [x + b'\n' for x in lines]
    return [x + b'\n' for x in lines[:-1]] + [lines[-1]]


def archive_lines(manifest, read=lambda m: open(m['path'], 'rb').read(), split=True):
    data = read(manifest)
    if hashlib.sha256(data).hexdigest() != manifest['sha256']:
        raise ValueError('Archive checksum mismatch')
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        members = archive.infolist()
        if (len(members) != 1 or members[0].is_dir() or members[0].flag_bits & 1
                or members[0].filename != manifest['zip_member'] or not members[0].filename.lower().endswith('.csv')
                or '/' in members[0].filename):
            raise ValueError('Expected one unencrypted CSV member at the ZIP root')
        expanded = archive.read(members[0])  # CRC verified by zipfile on complete read
    if expanded.split(b'\n', 1)[0].split(b'\t', 1)[0].upper() in (b'GLOBALEVENTID', b'GKGRECORDID'):
        raise ValueError('UNSUPPORTED_HEADER: GDELT sources are headerless')
    try:
        expanded.decode('utf-8')
        whole_ok = True
    except UnicodeDecodeError:
        whole_ok = False
    return expanded, (split_member(expanded) if split else None), whole_ok


def archive_records(partition):
    """RDD body: one record per archive (file_version_id, valid-UTF-8 member text, invalid row numbers, their raw bytes)."""
    for m in partition:
        expanded, _, whole_ok = archive_lines(m, split=False)
        if whole_ok:  # clean: no CR/control characters anywhere -> per-row scans are skipped in the JVM
            yield (m['file_version_id'], bytearray(expanded), [], [], CONTROL.search(expanded) is None)
            continue
        import base64
        kept, rows, entries = [], [], []
        for number, line in enumerate(split_member(expanded), 1):
            try:
                line.decode('utf-8')
                kept.append(line)
            except UnicodeDecodeError:
                rows.append(number)
                entries.append(f'{number}\t{base64.b64encode(line).decode()}')  # exact bytes, decoded in the JVM
                kept.append(b'\n' if line.endswith(b'\n') else b'')  # placeholder keeps row numbering
        text = b''.join(kept)
        yield (m['file_version_id'], bytearray(text), rows, entries, CONTROL.search(text) is None)


# ---------------------------------------------------------------- Stage B: native expressions
def _expressions(dataset):
    from pyspark.sql import functions as F
    col, lit, when = F.col, F.lit, F.when
    width = WIDTH[dataset]
    numeric = NUMERIC[dataset]
    f = lambda i: F.get(col('fields'), lit(i))
    digits = lambda c: c.rlike('^[0-9]+$')

    def pos64(c):  # _ascii_digits, len<=19, 0 < v <= 2**63-1
        return digits(c) & (F.length(c) <= 19) & (c.cast('decimal(20,0)') > 0) & (
            c.cast('decimal(20,0)') <= lit(2**63 - 1).cast('decimal(20,0)'))

    def ts(c):
        return F.when(digits(c) & (F.length(c) == 14) & (F.substring(c, 1, 4) != '0000'),
                      F.try_to_timestamp(c, lit('yyyyMMddHHmmss')))

    def esc(c):  # Python json.dumps string body for text without control characters (fast-path guarantee)
        return F.replace(F.replace(c, lit('\\'), lit('\\\\')), lit('"'), lit('\\"'))  # literal, no regex

    def jstr(c):
        return F.concat(lit('"'), esc(c), lit('"'))

    text = col('text')  # computed once per row in normalize_native (exactly one terminator removed)
    # ---- parser (ingestion.parsers) reject reasons, in the parser's own check order
    if dataset == 'events':
        sqldate = f(1)
        added = f(59)
        parse_checks = [
            (~pos64(f(0)), 'INVALID_EVENT_ID'),
            (~(digits(sqldate) & (F.length(sqldate) == 8) & (F.substring(sqldate, 1, 4) != '0000')
               & F.try_to_date(sqldate, 'yyyyMMdd').isNotNull()), 'INVALID_SQLDATE'),
            (ts(added).isNull(), 'INVALID_DATEADDED'),
            (~digits(f(26)), 'INVALID_EVENT_CODE'), (~digits(f(27)), 'INVALID_EVENT_BASE_CODE'),
            (~digits(f(28)), 'INVALID_EVENT_ROOT_CODE')]
    elif dataset == 'mentions':
        parse_checks = [(~pos64(f(0)), 'INVALID_EVENT_ID'), (ts(f(1)).isNull(), 'INVALID_EVENT_TIME_DATE'),
                        (ts(f(2)).isNull(), 'INVALID_MENTION_TIME_DATE'), (~pos64(f(3)), 'INVALID_COLLECTION_ID'),
                        (f(5) == '', 'INVALID_DOCUMENT_IDENTIFIER')]
    else:
        parse_checks = [(~(f(0).rlike('^[0-9]{14}-T?[0-9]+$') & ts(F.substring_index(f(0), '-', 1)).isNotNull()),
                         'INVALID_RECORD_ID'), (ts(f(1)).isNull(), 'INVALID_GKG_DATE'),
                        (~pos64(f(2)), 'INVALID_COLLECTION_ID'), (f(4) == '', 'INVALID_DOCUMENT_IDENTIFIER')]
    parse_reason = when(~col('utf8'), lit('INVALID_UTF8')) \
        .when(~col('clean') & (text.contains('\r') | text.contains('\n')), lit('INVALID_ROW_STRUCTURE')) \
        .when(F.size(col('fields')) != width, lit('INVALID_COLUMN_COUNT'))
    for condition, reason in parse_checks:
        parse_reason = parse_reason.when(condition, lit(reason))

    # ---- normalize_parsed typed projection (storage.normalize.typed_fields)
    def typed(i, kind):
        v = f(i)
        sign = F.when(v.startswith('-'), lit('-')).otherwise(lit(''))
        body = F.when(v.startswith('-'), v.substr(lit(2), F.length(v))).otherwise(v)
        ip = F.ltrim(F.substring_index(body, '.', 1), lit('0'))
        ip = F.when(ip == '', lit('0')).otherwise(ip)
        frac = F.when(body.contains('.'), F.rtrim(F.substring_index(body, '.', -1), lit('0'))).otherwise(lit(''))
        if kind == 'int':
            value = F.concat(sign, ip)  # JSON number text of int(Decimal(v))
            value = F.when((ip == '0') & (sign == '-'), lit('0')).otherwise(value)
            bad = frac != ''
        else:
            value = jstr(F.concat(F.when(ip.eqNullSafe('0') & (frac == ''), lit('')).otherwise(sign), ip,
                                  F.when(frac != '', F.concat(lit('.'), frac)).otherwise(lit(''))))
            bad = lit(False)
        return F.when(v == '', lit('null')).otherwise(value), F.when(v == '', lit(False)).otherwise(bad), \
            F.when(v == '', lit(None).cast('decimal(38,0)')).otherwise(F.concat(sign, ip).cast('decimal(38,0)'))

    json_values, typed_reason, ints = [], None, {}
    for i in range(width):
        if i in numeric:
            js, bad, as_int = typed(i, numeric[i])
            json_values.append(js)
            ints[i] = as_int
            cond = bad
            typed_reason = (when(cond, lit(f'Invalid numeric source position {i}')) if typed_reason is None
                            else typed_reason.when(cond, lit(f'Invalid numeric source position {i}')))
        else:
            json_values.append(jstr(f(i)))
    values_json = F.concat(lit('['), F.concat_ws(',', *json_values), lit(']'))
    payload = F.concat(lit('{"policy":"m04-v2","values":'), values_json, lit('}\n'))
    payload_hash = F.sha2(F.concat(lit('["payload-v1","'), F.replace(esc(col('equality_payload_text')), lit('\n'), lit('\\n')),
                                   lit('"]')), 256)

    # Domain/semantic checks after typed fields (normalize_parsed order)
    if dataset == 'events':
        domain = when(~(ints[25].isNull() | ints[25].isin(0, 1)) | ~(ints[29].isNull() | ints[29].isin(1, 2, 3, 4)),
                      lit('Invalid IsRootEvent/QuadClass domain')) \
            .when((ints[31] < 0) | (ints[32] < 0) | (ints[33] < 0), lit('Negative coverage counter'))
        lat, lon = f(56).cast('double'), f(57).cast('double')
        lat_bad = (f(56) != '') & ((lat < -90) | (lat > 90))
        lon_bad = (f(57) != '') & ((lon < -180) | (lon > 180))
        coord = when(lat_bad | lon_bad, lit('Coordinate out of range'))
        pre_reason = typed_reason
    elif dataset == 'mentions':
        collection_bad = f(3).cast('decimal(20,0)') > lit(2**31 - 1)
        domain = when(~(ints[10].isNull() | ints[10].isin(0, 1)) | ~(ints[11].isNull() | ints[11].between(0, 100)),
                      lit('Invalid InRawText/confidence domain'))
        pre_reason = when(collection_bad, lit('Collection ID exceeds Silver INT range')).otherwise(typed_reason)
        coord = None
    else:
        collection_bad = f(2).cast('decimal(20,0)') > lit(2**31 - 1)
        domain = None
        pre_reason = when(collection_bad, lit('Collection ID exceeds Silver INT range')).otherwise(typed_reason)
        coord = None
    typed_error = F.coalesce(*[x for x in (pre_reason, domain, coord) if x is not None])

    # Fast-path eligibility: everything outside it goes to the Python oracle.
    numeric_ok = F.lit(True)
    for i in numeric:
        numeric_ok = numeric_ok & ((f(i) == '') | (f(i).rlike(PLAIN) & ~f(i).rlike(NEG_ZERO)))
    if dataset == 'events':  # coordinates are float() parsed as well
        numeric_ok = numeric_ok & ((f(56) == '') | f(56).rlike(PLAIN)) & ((f(57) == '') | f(57).rlike(PLAIN))
    no_controls = col('clean') | ~text.rlike('[\\x00-\\x08\\x0b-\\x1f]')  # per-row scan only in unclean files
    return dict(text=text, parse_reason=parse_reason, typed_error=typed_error, payload=payload,
                payload_hash=payload_hash, values_json=values_json, fast=numeric_ok & no_controls, f=f, ts=ts,
                lat_ok=(f(56) != '') & ~((lat < -90) | (lat > 90)) if dataset == 'events' else None,
                lat=lat if dataset == 'events' else None, lon=lon if dataset == 'events' else None)


def file_lines(files):
    """files: FILE_SCHEMA -> (file_version_id, row_number, raw, utf8). One native generator, no lambdas.

    Content lines (pos < n) and the few invalid-UTF-8 entries (pos >= n: 'row<TAB>base64(raw)') are exploded together.
    """
    from pyspark.sql import functions as F
    col, lit = F.col, F.lit
    # Materialize the per-file arrays BELOW the generator: a non-generator expression in the same select is
    # evaluated once per exploded row, which re-split every file once per line (quadratic; observed, jstack).
    split = files.select('file_version_id', 'invalid_rows', 'clean',
                         F.split(col('expanded').cast('string'), '\n', -1).alias('parts'), 'invalid_entries')
    split = split.select('file_version_id', 'invalid_rows', 'clean', F.size('parts').alias('n'),
                         F.concat('parts', 'invalid_entries').alias('all'))
    rows = split.select('file_version_id', 'invalid_rows', 'clean', 'n', F.posexplode('all').alias('pos', 'line'))
    content = col('pos') < col('n')
    keep = ~content | ~(((col('pos') == col('n') - 1) & (col('line') == ''))
                        | F.array_contains(col('invalid_rows'), col('pos') + 1))
    return rows.filter(keep).select(
        'file_version_id',
        F.when(content, col('pos') + 1).otherwise(F.substring_index(col('line'), '\t', 1).cast('bigint')).alias('row_number'),
        F.when(~content, F.unbase64(F.substring_index(col('line'), '\t', -1)))
         .when(col('pos') == col('n') - 1, col('line').cast('binary'))
         .otherwise(F.concat(col('line'), lit('\n')).cast('binary')).alias('raw'),
        content.alias('utf8'), 'clean')


def normalize_native(lines, manifests, dataset, ingested_at):
    """lines: DataFrame(file_version_id, row_number, raw, utf8) of one dataset -> Silver SCHEMA + _fast + _raw."""
    from pyspark.sql import functions as F
    from storage.silver import SCHEMA
    spark = lines.sparkSession
    meta = spark.createDataFrame([(m['file_version_id'], m['dataset'], m['feed'], m['file_id'], m['object_uri'],
                                   m['sha256'], m['zip_member']) for m in manifests if m['dataset'] == dataset],
                                 'file_version_id string, dataset string, feed string, file_id string, '
                                 'source_uri string, source_sha256 string, member string')
    e = _expressions(dataset)
    col, lit, when = F.col, F.lit, F.when
    f, ts = e['f'], e['ts']
    line = col('raw').cast('string')
    staged = lines.join(F.broadcast(meta), 'file_version_id').withColumn('text', F.when(
        line.endswith('\r\n'), line.substr(lit(1), F.length(line) - 2)).when(
        line.endswith('\n'), line.substr(lit(1), F.length(line) - 1)).otherwise(line))
    staged = staged.withColumn('fields', F.split(col('text'), '\t', -1))
    staged = staged.withColumn('parse_reason', e['parse_reason'])
    accepted_text = staged.parse_reason.isNull()
    s = staged.withColumn('fast', when(accepted_text, e['fast']).otherwise(lit(True))) \
        .withColumn('typed_error', when(accepted_text, e['typed_error']))
    s = s.withColumn('equality_payload_text', when(col('fast') & accepted_text & col('typed_error').isNull(), e['payload']))
    parse_rejected = col('parse_reason').isNotNull()
    typed_rejected = col('parse_reason').isNull() & col('typed_error').isNotNull()
    ok = col('parse_reason').isNull() & col('typed_error').isNull()
    raw_b64 = F.replace(F.base64(col('raw')), lit('\r\n'), lit(''))  # Spark chunks base64 at 76 characters
    null = lambda t: lit(None).cast(t)
    out = {
        'row_id': F.sha2(F.concat(lit('["silver-occurrence-v1","'), col('file_version_id'), lit('",'),
                                  col('row_number').cast('string'), lit(f',"{ROW_ID_POLICY}"]')), 256),
        'dataset': col('dataset'), 'feed': col('feed'), 'file_id': col('file_id'),
        'file_version_id': col('file_version_id'), 'source_uri': col('source_uri'),
        'source_sha256': col('source_sha256'), 'member': col('member'), 'row_number': col('row_number'),
        'parser_version': lit('local-v1'), 'policy_version': lit(ROW_ID_POLICY),
        'ingested_at': lit(ingested_at).cast('timestamp'),
        'business_key': null('string'), 'equality_payload': col('equality_payload_text'),
        'payload_hash': when(ok, e['payload_hash']), 'observed_at': null('timestamp'), 'occurred_on': null('date'),
        'event_id': null('bigint'), 'gkg_record_id': null('string'), 'collection_id': null('int'),
        'document_identifier': null('string'), 'source_name': null('string'), 'event_code': null('string'),
        'event_base_code': null('string'), 'event_root_code': null('string'), 'action_country': null('string'),
        'action_latitude': null('double'), 'action_longitude': null('double'),
        'themes': F.array().cast('array<string>'), 'persons': F.array().cast('array<string>'),
        'organizations': F.array().cast('array<string>'),
        'source_fields': when(parse_rejected, F.array().cast('array<string>')).otherwise(col('fields')),
        'quality_flags': F.array().cast('array<string>'),
        'rejection_reason': when(parse_rejected, col('parse_reason'))
                            .when(typed_rejected, F.concat(lit('INVALID_TYPED_FIELD: '), col('typed_error'))),
        'raw_b64': when(~ok, raw_b64)}
    if dataset == 'events':
        coord_failure = typed_rejected & (col('typed_error') == 'Coordinate out of range')
        projected = ok | coord_failure  # row.update ran before the coordinate check
        out.update(
            business_key=when(ok, f(0).cast('bigint').cast('string')), event_id=when(projected, f(0).cast('bigint')),
            observed_at=when(projected, ts(f(59))), occurred_on=when(projected, F.try_to_date(f(1), 'yyyyMMdd')),
            event_code=when(projected, f(26)), event_base_code=when(projected, f(27)),
            event_root_code=when(projected, f(28)),
            action_country=when(projected & (f(53) != ''), f(53)),
            action_latitude=when(projected & e['lat_ok'], e['lat']),
            action_longitude=when(ok & (f(57) != ''), e['lon']),
            quality_flags=when(ok & (f(53) == ''), F.array(lit('UNKNOWN_ACTION_COUNTRY')))
                          .otherwise(F.array().cast('array<string>')))
    elif dataset == 'mentions':
        out.update(business_key=when(ok, F.sha2(F.concat(lit('["mention-v1",'), e['values_json'], lit(']')), 256)),
                   event_id=when(ok, f(0).cast('bigint')), observed_at=when(ok, ts(f(2))),
                   collection_id=when(ok, f(3).cast('int')), source_name=when(ok, f(4)),
                   document_identifier=when(ok, f(5)))
    else:
        labels = lambda c: when(c == '', F.array().cast('array<string>')).otherwise(F.array_sort(F.array_distinct(
            F.array_remove(F.split(F.when(c.endswith(';'), c.substr(lit(1), F.length(c) - 1)).otherwise(c), ';', -1), ''))))
        esc = lambda c: F.replace(F.replace(c, lit('\\'), lit('\\\\')), lit('"'), lit('\\"'))
        out.update(business_key=when(ok, F.sha2(F.concat(lit('["gkg-v2","'), esc(f(0)), lit('",'), f(2).cast('bigint').cast('string'),
                                                          lit(',"'), esc(f(4)), lit('"]')), 256)),
                   gkg_record_id=when(ok, f(0)), observed_at=when(ok, ts(f(1))), collection_id=when(ok, f(2).cast('int')),
                   source_name=when(ok, f(3)), document_identifier=when(ok, f(4)),
                   themes=when(ok, labels(f(7))).otherwise(F.array().cast('array<string>')),
                   persons=when(ok, labels(f(11))).otherwise(F.array().cast('array<string>')),
                   organizations=when(ok, labels(f(13))).otherwise(F.array().cast('array<string>')))
    columns = [c.split()[0] for c in SCHEMA.replace('\n', ' ').split(', ')]
    # One output: fast rows fully normalized; routed rows carry only their raw line for the Python oracle.
    return s.select(*[when(col('fast'), out[c]).alias(c) if c not in ('file_version_id', 'row_number') else out[c].alias(c)
                      for c in columns], col('fast').alias('_fast'), when(~col('fast'), col('raw')).alias('_raw'))


def python_fallback(parsed, manifests, ingested_at):
    """Existing parser for the routed rows (exact by definition)."""
    from storage.normalize import normalize
    from storage.silver import SCHEMA
    by_version = {m['file_version_id']: m for m in manifests}

    def rows(part):
        for r in part:
            yield normalize(bytes(r._raw), by_version[r.file_version_id], r.row_number, ingested_at)
    routed = parsed.filter('NOT _fast').select('file_version_id', 'row_number', '_raw')
    return parsed.sparkSession.createDataFrame(routed.rdd.mapPartitions(rows), SCHEMA)


def silver_rows(spark, manifests, ingested_at, partitions):
    """Bulk normalization of all three datasets: per-dataset Arrow line extraction + native expressions.

    Returns one frame (Silver SCHEMA + _fast + _raw). Each archive is decompressed exactly once per action.
    """
    out = None
    for dataset in ('events', 'mentions', 'gkg'):
        chosen = sorted((m for m in manifests if m['dataset'] == dataset), key=lambda m: -m['compressed_size_bytes'])
        if not chosen:
            continue
        records = spark.sparkContext.parallelize(chosen, min(partitions, len(chosen))).mapPartitions(archive_records)
        files = spark.createDataFrame(records, FILE_SCHEMA)
        rows = normalize_native(file_lines(files), manifests, dataset, ingested_at)
        out = rows if out is None else out.unionByName(rows)
    return out
