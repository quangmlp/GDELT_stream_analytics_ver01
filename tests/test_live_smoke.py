"""Opt-in real archives; regular tests never require network.

GDELT_SMOKE_ROOT=/tmp/gdelt-smoke python3 -m unittest discover -s tests -p test_live_smoke.py -v
"""
import json
import os
from pathlib import Path
import unittest
from ingestion.downloader.sources import BASE, DATASETS, FEEDS, expected_source, manifest_entry
from ingestion.downloader import Client
from ingestion.publisher.parsing import process_archive
from storage.bronze import archive_source
from storage.local import locked


@unittest.skipUnless(os.environ.get("GDELT_SMOKE_ROOT"), "explicit real-source smoke only")
class LiveSmoke(unittest.TestCase):
    def test_manifests_and_six_fixed_archives(self):
        root = Path(os.environ["GDELT_SMOKE_ROOT"])
        client = Client()
        with locked(root):
            for feed in FEEDS:
                url = BASE + ("lastupdate.txt" if feed == "main" else "lastupdate-translation.txt")
                entries = [manifest_entry(line) for line in client.lines(url, root / f"{feed}-latest.txt") if line.strip()]
                self.assertEqual({s.dataset for s in entries}, set(DATASETS))
                self.assertTrue(all(s.feed == feed for s in entries))
                historical = BASE + ("masterfilelist.txt" if feed == "main" else "masterfilelist-translation.txt")
                with client.opener(historical, timeout=client.timeout) as response:
                    prefix = response.read(8192)
                lines = prefix.decode("ascii").splitlines()[:-1]
                self.assertTrue(lines)
                self.assertTrue(all(manifest_entry(line).feed == feed for line in lines))
                (root / f"{feed}-historical-prefix.txt").write_bytes(prefix)
            results = []
            for dataset in DATASETS:
                for feed in FEEDS:
                    source = expected_source(dataset, feed, "20261106000000")
                    metadata, status = archive_source(root, client, source)
                    self.assertEqual(status, "archived")
                    summary = process_archive(root, metadata)
                    self.assertGreater(summary["accepted"], 0)
                    self.assertEqual(summary["total"], summary["accepted"] + summary["rejected"])
                    results.append(summary)
            (root / "smoke-results.json").write_text(json.dumps(results, indent=2))
