"""Bulk-Silver prototype (prototypes/bulk_silver): line splitting, archive validation, and native-vs-oracle equivalence.

The Spark equivalence test is opt-in (RUN_BULK_SILVER=1, Java 17, local Iceberg runtime, local R03 GDELT archives).
"""
import hashlib
import io
import os
from pathlib import Path
import tempfile
import unittest
import zipfile

from prototypes.bulk_silver import native
from prototypes.bulk_silver.inputs import DATA


def archive(root, name, payload, members=None):
    path = Path(root) / (name + '.zip')
    with zipfile.ZipFile(path, 'w', zipfile.ZIP_DEFLATED) as z:
        for member, data in (members or [(name, payload)]):
            z.writestr(member, data)
    data = path.read_bytes()
    return {'path': str(path), 'sha256': hashlib.sha256(data).hexdigest(), 'zip_member': name,
            'file_version_id': 'v-' + name, 'compressed_size_bytes': len(data)}


class LineSplitTests(unittest.TestCase):
    def test_split_matches_binary_member_iteration(self):
        for data in (b'', b'a', b'a\n', b'a\nb', b'a\r\nb\n', b'\n\n', b'a\n\nb\r', b'x\ty\n' * 3):
            self.assertEqual(native.split_member(data), list(io.BytesIO(data)), data)


class ArchiveValidationTests(unittest.TestCase):
    def test_single_decompression_validation(self):
        with tempfile.TemporaryDirectory() as root:
            good = archive(root, 'a.export.CSV', b'1\t2\n')
            expanded, lines, ok = native.archive_lines(good)
            self.assertEqual((expanded, lines, ok), (b'1\t2\n', [b'1\t2\n'], True))
            with self.assertRaisesRegex(ValueError, 'checksum'):
                native.archive_lines({**good, 'sha256': '0' * 64})
            two = archive(root, 'b.export.CSV', None, [('b.export.CSV', b'1\n'), ('c.CSV', b'2\n')])
            with self.assertRaisesRegex(ValueError, 'one unencrypted CSV member'):
                native.archive_lines(two)
            header = archive(root, 'd.export.CSV', b'GLOBALEVENTID\tx\n1\t2\n')
            with self.assertRaisesRegex(ValueError, 'UNSUPPORTED_HEADER'):
                native.archive_lines(header)
            self.assertFalse(native.archive_lines(archive(root, 'e.export.CSV', b'\xff\n'))[2])

    def test_records_blank_invalid_lines_and_flag_unclean_files(self):
        with tempfile.TemporaryDirectory() as root:
            m = archive(root, 'f.gkg.csv', b'ok\n\xff bad\nlast')
            (version, text, rows, entries, clean), = native.archive_records([m])
            self.assertEqual((bytes(text), rows, clean), (b'ok\n\nlast', [2], True))
            self.assertEqual(entries, ['2\t/yBiYWQK'])  # base64(b'\xff bad\n'): exact bytes go to the JVM
            (_, _, _, _, clean), = native.archive_records([archive(root, 'g.gkg.csv', b'a\rb\n')])
            self.assertFalse(clean)


@unittest.skipUnless(os.environ.get('RUN_BULK_SILVER') == '1' and DATA.is_dir(),
                     'Opt-in local Spark (RUN_BULK_SILVER=1, Java 17, local Iceberg runtime, R03 archives)')
class NativeEquivalenceTests(unittest.TestCase):
    def test_edge_cases_equal_existing_parser(self):
        from prototypes.bulk_silver import equivalence
        from prototypes.bulk_silver.spark_common import session
        with tempfile.TemporaryDirectory() as root:
            spark = session(Path(root) / 'warehouse', 2, '2g', 'bulk-silver-test')
            try:
                report = equivalence.compare(spark, equivalence.edge_manifests(root), 2)
            finally:
                spark.stop()
        self.assertEqual((report['only_oracle'], report['only_native']), (0, 0), report)
        self.assertEqual(report['oracle_rows'], report['native_rows'])
        self.assertGreater(report['fast_rows'], 200)  # the native path, not the fallback, carries the cases
        self.assertGreater(len(report['rejections']), 20)


if __name__ == '__main__':
    unittest.main()
