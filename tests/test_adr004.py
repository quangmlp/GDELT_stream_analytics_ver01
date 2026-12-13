"""ADR-004 D1/D2/D3 contract tests that need no Spark (Spark-level tests: test_adr004_spark.py)."""
import copy
from dataclasses import asdict
from datetime import datetime, timezone
import hashlib
import io
import json
import os
from pathlib import Path
import unittest
import zipfile

from ingestion.downloader.sources import expected_source
from ingestion.parsers import PARSER_VERSION, RejectedRow
from ingestion.publisher.kafka import message
from ingestion.publisher.parsing import PARSERS
from processing.streaming.envelopes import decode
from storage.local import dumps
from storage.manifests import identity
from storage.normalize import POLICY, normalize, normalize_parsed

ROOT = Path(__file__).resolve().parents[1]
NOW = datetime(2026, 12, 7, 12, 30, tzinfo=timezone.utc)
CANARY = ROOT / '.local-data/audits/r03-identity-audit-20261208/data/20261207120000.translation.gkg.csv.zip'
CANARY_SHA = '6d71f0f118bc4698149d0244fdc6f5046d2bb1f4efb53953df78848020bbddae'


def gkg_line(record_id, document, themes='T1;', date='20261207120000', collection='1'):
    f = [''] * 27
    f[0], f[1], f[2], f[3], f[4], f[7] = record_id, date, collection, 'example.org', document, themes
    return '\t'.join(f).encode()


def manifest(dataset='gkg', feed='translingual', version='v1', slot='20261207120000'):
    source = expected_source(dataset, feed, slot)
    return {'dataset': dataset, 'feed': feed, 'file_id': source.file_id, 'file_version_id': version,
            'object_uri': 's3://bronze/' + version, 'sha256': hashlib.sha256(version.encode()).hexdigest(),
            'zip_member': source.filename[:-4], 'source_slot_utc': slot, 'source_filename': source.filename,
            'source_url': source.url}


def gkg_row(record_id, document, themes='T1;', version='v1', row=1):
    return normalize(gkg_line(record_id, document, themes), manifest(version=version), row, NOW)


class IdentityPolicyTests(unittest.TestCase):
    """D2: GKG business identity and identity policy versioning."""

    def test_policy_is_v2_and_drives_source_row_identity(self):
        self.assertEqual(POLICY, 'm04-v2')
        row = gkg_row('20261207120000-T0', 'https://a.example/1')
        self.assertEqual(row['policy_version'], 'm04-v2')
        self.assertEqual(row['row_id'], identity('silver-occurrence-v1', 'v1', 1, 'm04-v2'))

    def test_gkg_key_includes_collection_and_document(self):
        a = gkg_row('20261207120000-T0', 'https://a.example/1')
        b = gkg_row('20261207120000-T0', 'https://b.example/2', row=2869)
        self.assertEqual(a['business_key'], identity('gkg-v2', '20261207120000-T0', 1, 'https://a.example/1'))
        self.assertNotEqual(a['business_key'], b['business_key'])           # serial restart: two documents
        self.assertEqual(a['gkg_record_id'], b['gkg_record_id'])             # source record ID preserved
        republished = gkg_row('20261207120000-T0', 'https://a.example/1', version='v2')
        self.assertEqual(a['business_key'], republished['business_key'])     # identical republish collapses
        self.assertEqual(a['payload_hash'], republished['payload_hash'])
        conflict = gkg_row('20261207120000-T0', 'https://a.example/1', themes='T9;', version='v2')
        self.assertEqual(a['business_key'], conflict['business_key'])         # true conflict: same key
        self.assertNotEqual(a['payload_hash'], conflict['payload_hash'])
        corrected = gkg_row('20261207120000-T0', 'https://a.example/1-corrected', version='v2')
        self.assertNotEqual(a['business_key'], corrected['business_key'])     # URL change: distinct (disclosed)

    def test_policy_literal_has_a_single_source(self):
        for path in ('storage/bronze/remote.py', 'processing/streaming/pipeline.py'):
            source = (ROOT / path).read_text()
            self.assertNotIn("'m04-v1'", source, path)
            self.assertIn('POLICY', source, path)


class AccountingTests(unittest.TestCase):
    """D1.4/D1.5: exactly one disposition per source row; rejects re-derived from Bronze."""

    def lines(self):
        good = [gkg_line(f'20261207120000-T{n}', f'https://d.example/{n}') for n in range(6)]
        lines = good[:2] + [b'\xff\xfe broken utf8'] + good[2:4] + [b'only-one-field'] + good[4:]
        return [l + b'\n' for l in lines]

    def truth(self):
        from processing.accounting import bronze_dispositions
        return bronze_dispositions(self.lines(), 'gkg', 'v1')

    def test_bronze_truth_and_clean_accounting(self):
        from processing.accounting import audit_source, completion_violations
        total, rejects = self.truth()
        self.assertEqual(total, 8)
        self.assertEqual(rejects, {3: 'INVALID_UTF8', 6: 'INVALID_COLUMN_COUNT'})
        silver = [1, 2, 4, 5, 7, 8]
        recorded = [[3, 'INVALID_UTF8'], [6, 'INVALID_COLUMN_COUNT']]
        self.assertEqual(completion_violations(total, silver, recorded, rejected_count=2), [])
        self.assertEqual(audit_source(self.lines(), 'gkg', 'v1', total, silver, recorded), [])

    def test_every_mutation_is_detected(self):
        from processing.accounting import audit_source
        total, _ = self.truth()
        silver = [1, 2, 4, 5, 7, 8]
        recorded = [[3, 'INVALID_UTF8'], [6, 'INVALID_COLUMN_COUNT']]
        mutations = {
            'm1_lost_row_disguised_as_reject': ([1, 2, 4, 7, 8], recorded + [[5, 'INVALID_UTF8']]),
            'm2_duplicated_accepted_row': (silver + [4], recorded),
            'm3_row_accepted_and_rejected': (silver + [3], recorded),
            'm4_total_mismatch': (silver, recorded, total + 1),
            'm5_reject_hidden': (silver, recorded[:1]),
            'm6_reject_reason_changed': (silver, [[3, 'INVALID_COLUMN_COUNT'], [6, 'INVALID_COLUMN_COUNT']]),
        }
        for name, case in mutations.items():
            rows, rejects = case[0], case[1]
            claimed_total = case[2] if len(case) > 2 else total
            with self.subTest(name):
                self.assertTrue(audit_source(self.lines(), 'gkg', 'v1', claimed_total, rows, rejects), name)

    def test_completion_check_without_bronze_catches_structural_violations(self):
        from processing.accounting import completion_violations
        recorded = [[3, 'INVALID_UTF8'], [6, 'INVALID_COLUMN_COUNT']]
        self.assertTrue(completion_violations(8, [1, 2, 4, 5, 7, 8, 8], recorded, 2))      # duplicate
        self.assertTrue(completion_violations(8, [1, 2, 3, 4, 5, 7, 8], recorded, 2))      # overlap
        self.assertTrue(completion_violations(8, [1, 2, 4, 5, 7, 8], recorded[:1], 2))     # count mismatch
        self.assertTrue(completion_violations(8, [1, 2, 4, 5, 7, 9], recorded, 2))         # outside 1..T
        self.assertTrue(completion_violations(8, [1, 2, 4, 5, 7, 8], None, 2))             # legacy: no identities


class CompletionTests(unittest.TestCase):
    """D1.4 inside M06 completion: rejects persisted, Silver rows disjoint from them."""

    def fixture(self, rejected=1):
        from processing.streaming.control import completed_source
        destination = {'epoch': 'p', 'cluster_id': 'c', 'topics': {'topic': {'partitions': [0]}}}
        digest = hashlib.sha256(b'rows').hexdigest()
        publication = {'state': 'COMPLETE', 'source_version': 's', 'destination': destination, 'cursor': 2,
                       'valid_empty': False, 'barriers': {'topic:0': 4}, 'first_offsets': {'topic:0': 2},
                       'bound': {'counts': {'accepted': 2, 'rejected': rejected, 'total': 2 + rejected},
                                 'output_sha256': digest, 'rejected': [[3, 'INVALID_UTF8']][:rejected]}}
        contract = {'destination': destination, 'initial_offsets': {'topic': {'0': 0}}}
        return completed_source, publication, digest, contract

    def test_requires_persisted_rejects_and_disjoint_rows(self):
        completed_source, publication, digest, contract = self.fixture()
        processed = {'topic': {'0': 4}}
        self.assertTrue(completed_source(publication, {'valid_empty': False}, (2, digest, 0), contract, processed))
        self.assertFalse(completed_source(publication, {'valid_empty': False}, (2, digest, 1), contract, processed))
        legacy = copy.deepcopy(publication)
        del legacy['bound']['rejected']
        self.assertFalse(completed_source(legacy, {'valid_empty': False}, (2, digest, 0), contract, processed))

    def test_source_digests_count_rows_inside_rejects_or_outside_source(self):
        from processing.streaming.control import source_digests
        m = manifest(version='v1')
        rows = []
        for n, (rid, doc) in enumerate([('20261207120000-T0', 'https://a/1'), ('20261207120000-T1', 'https://a/2')], 1):
            fields = PARSERS['gkg'](gkg_line(rid, doc), source_id='v1', row_number=n).source_fields
            rows.append(type('Row', (), {'file_version_id': 'v1', 'row_number': n if n == 1 else 3, 'source_fields': fields})())
        result = list(source_digests(iter(rows), {'v1': m}, {'v1': (3, {3})}))
        self.assertEqual(result[0][0], 'v1')
        self.assertEqual(result[0][3], 1)   # row 3 is a recorded reject


    def test_bronze_digests_reproduce_publisher_digest_and_detect_content_changes(self):
        """ADR-010: the completion proof re-derives the publisher output and payloads from Bronze, not Silver."""
        from processing.streaming.control import bronze_digests
        m = manifest(version='v1')
        lines = {1: gkg_line('20261207120000-T0', 'https://a/1'), 2: gkg_line('20261207120000-T1', 'https://a/2'),
                 3: b'not\ta\tgkg\trow\n'}
        read = lambda manifest_, numbers: {n: lines[n] for n in numbers if n in lines}
        publisher = hashlib.sha256()
        Row = lambda n, h=None, f=None: type('Row', (), {'file_version_id': 'v1', 'row_number': n,
                                                           'payload_hash': h, 'source_fields': f})()
        rows = []
        for n in (1, 2):
            parsed = PARSERS['gkg'](lines[n], source_id='v1', row_number=n)
            source = expected_source('gkg', m['feed'], m['source_slot_utc'])
            record = {'schema_version': PARSER_VERSION, 'dataset': 'gkg', 'feed': m['feed'], 'file_id': source.file_id,
                      'file_version_id': 'v1', 'source_url': source.url, 'source_sha256': m['sha256'],
                      'record': json.loads(dumps(asdict(parsed)))}
            from storage.manifests import serialize
            publisher.update(serialize(record))
            rows.append(Row(n, h=normalize(lines[n], m, n, NOW)['payload_hash']))
        bounds = {'v1': (3, frozenset({3}))}
        self.assertEqual(list(bronze_digests(iter(rows), {'v1': m}, bounds, read)), [('v1', 2, publisher.hexdigest(), 0)])
        tampered = [rows[0], Row(2, h='0' * 64)]
        self.assertEqual(list(bronze_digests(iter(tampered), {'v1': m}, bounds, read))[0][3], 1)
        quarantined = [rows[0], Row(2, f=['changed'])]
        self.assertEqual(list(bronze_digests(iter(quarantined), {'v1': m}, bounds, read))[0][3], 1)
        self.assertEqual(list(bronze_digests(iter([rows[0], Row(3, h='x')]), {'v1': m}, bounds, read))[0][3], 1)
        partial = list(bronze_digests(iter(rows[:1]), {'v1': m}, bounds, read))[0]
        self.assertEqual(partial[1], 1)
        self.assertNotEqual(partial[2], publisher.hexdigest())


class ParityTests(unittest.TestCase):
    """V5: the archive path and the Kafka transport path normalize every source row identically
    (except raw_b64), and parser rejects are reconciled by identity, never dropped."""

    def transport(self, raw, m, number):
        parsed = PARSERS[m['dataset']](raw, source_id=m['file_version_id'], row_number=number)
        if isinstance(parsed, RejectedRow):
            return ('PARSER_REJECT', parsed.reason_code)
        source = expected_source(m['dataset'], m['feed'], m['source_slot_utc'])
        record = {'schema_version': PARSER_VERSION, 'dataset': m['dataset'], 'feed': m['feed'],
                  'file_id': source.file_id, 'file_version_id': m['file_version_id'], 'source_url': source.url,
                  'source_sha256': m['sha256'], 'record': json.loads(dumps(asdict(parsed)))}
        _, value = message(record, source, 'run')
        return decode(value, {m['file_version_id']: m}, NOW)

    def compare(self, lines, m):
        recorded, mismatches, typed = [], [], 0
        for number, raw in enumerate(lines, 1):
            archive = normalize(raw, m, number, NOW)
            transport = self.transport(raw, m, number)
            if isinstance(transport, tuple):
                recorded.append([number, transport[1]])
                self.assertEqual(archive['rejection_reason'], transport[1])
                continue
            typed += bool(archive['rejection_reason'])
            diff = [k for k in archive if k not in ('raw_b64', 'ingested_at') and archive[k] != transport[k]]
            if diff:
                mismatches.append((number, diff))
        return recorded, mismatches, typed

    def test_dirty_fixture_parity(self):
        m = manifest()
        lines = [gkg_line('20261207120000-T0', 'https://a/1'), b'\xff bad', gkg_line('20261207120000-T1', 'https://a/2'),
                 gkg_line('20261207120000-T0', 'https://b/9', themes='T2;'),           # serial restart
                 gkg_line('20261207120000-T2', 'https://a/3', collection='99999999999'), # typed reject
                 gkg_line('20261207120000-T1', 'https://a/2')]                          # identical repeat
        recorded, mismatches, typed = self.compare(lines, m)
        self.assertEqual(recorded, [[2, 'INVALID_UTF8']])
        self.assertEqual(mismatches, [])
        self.assertEqual(typed, 1)

    @unittest.skipUnless(CANARY.is_file(), 'Real canary archive not present (offline audit data)')
    def test_real_canary_translingual_gkg_parity(self):
        raw = CANARY.read_bytes()
        self.assertEqual(hashlib.sha256(raw).hexdigest(), CANARY_SHA)
        archive = zipfile.ZipFile(io.BytesIO(raw))
        lines = archive.open(archive.namelist()[0]).readlines()
        recorded, mismatches, typed = self.compare(lines, manifest(version='canary'))
        self.assertEqual([n for n, _ in recorded], [85, 102, 118, 143, 158, 179, 237, 282, 318, 343, 384, 388, 422, 2527])
        self.assertEqual({r for _, r in recorded}, {'INVALID_UTF8'})
        self.assertEqual(mismatches, [])
        self.assertEqual(typed, 0)


class RenormalizationTests(unittest.TestCase):
    """V2a: a stored observation must re-normalize from its own source_fields."""

    def test_stored_row_renormalizes_and_tampering_is_detected(self):
        from processing.batch.reference import renormalization_mismatch
        m = manifest()
        row = gkg_row('20261207120000-T0', 'https://a/1')
        self.assertEqual(renormalization_mismatch(row, m), [])
        tampered = dict(row, themes=['FORGED'])
        self.assertIn('themes', renormalization_mismatch(tampered, m))
        tampered = dict(row, business_key='x')
        self.assertIn('business_key', renormalization_mismatch(tampered, m))


if __name__ == '__main__':
    unittest.main()
