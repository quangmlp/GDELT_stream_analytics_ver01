"""storage.silver.reader_groups: archive-reader tasks bounded by compressed size (cloud M6 attempt d OOM, 2026-12-13)."""
import unittest

from storage.silver import READ_TASK_BYTES, reader_groups

MB = 2**20


def manifests(*sizes):
    return [{'file_version_id': f'v{i}', 'compressed_size_bytes': s} for i, s in enumerate(sizes)]


class ReaderGroupTests(unittest.TestCase):
    def test_groups_are_bounded_ordered_and_complete(self):
        ms = manifests(*([3 * MB] * 40 + [9 * MB] * 10))
        groups = reader_groups(ms)
        self.assertEqual([m for g in groups for m in g], ms)              # every archive once, in order
        self.assertTrue(all(sum(m['compressed_size_bytes'] for m in g) <= READ_TASK_BYTES for g in groups))
        self.assertEqual(len(groups), 8 + 10)                            # 5 x 3 MB per group, then one 9 MB each

    def test_a_large_archive_is_its_own_group(self):
        groups = reader_groups(manifests(MB, 40 * MB, MB))
        self.assertEqual([[m['file_version_id'] for m in g] for g in groups], [['v0'], ['v1'], ['v2']])

    def test_partitions_only_raise_parallelism(self):
        ms = manifests(*([2 * MB] * 1152))                                # 2.25 GiB, as the cloud batch
        self.assertEqual(len(reader_groups(ms, 16)), len(reader_groups(ms)))  # 16 never enlarges a group
        self.assertGreater(len(reader_groups(ms, 1000)), len(reader_groups(ms)))
        self.assertEqual(len(reader_groups(manifests(MB, MB), 1)), 1)

    def test_unknown_sizes_and_empty_input(self):
        self.assertEqual(len(reader_groups([{'file_version_id': 'a'}, {'file_version_id': 'b'}])), 2)
        self.assertEqual(reader_groups([]), [])


if __name__ == '__main__':
    unittest.main()
