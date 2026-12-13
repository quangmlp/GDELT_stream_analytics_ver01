"""C1: verified incremental master-list cache against a local GCS-like HTTP server."""
import base64
from datetime import datetime, timedelta, timezone
import hashlib
import http.server
import json
from pathlib import Path
import tempfile
import threading
import unittest

from ingestion.downloader.index_cache import IndexCache


class Origin:
    """Mutable object served like GDELT's GCS-hosted lists (observed headers 2026-12-09)."""
    def __init__(self, body):
        self.body, self.generation = body, 1
        self.honor_range, self.send_hash, self.wrong_hash = True, True, False
        self.requests = []

    def etag(self):
        return '"' + hashlib.md5(self.body).hexdigest() + '"'

    def md5(self):
        return base64.b64encode(hashlib.md5(b'x' if self.wrong_hash else self.body).digest()).decode()


def server(origin):
    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def do_GET(self):
            origin.requests.append({'range': self.headers.get('Range'), 'inm': self.headers.get('If-None-Match')})
            if self.headers.get('If-None-Match') == origin.etag():
                self.send_response(304);self.send_header('ETag', origin.etag());self.end_headers();return
            body, status = origin.body, 200
            rng = self.headers.get('Range')
            if rng and origin.honor_range:
                start = int(rng.split('=')[1].rstrip('-'))
                if start > len(origin.body):
                    self.send_response(416);self.end_headers();return
                body, status = origin.body[start:], 206
            self.send_response(status)
            self.send_header('Content-Length', str(len(body)));self.send_header('ETag', origin.etag())
            self.send_header('x-goog-generation', str(origin.generation));self.send_header('Last-Modified', 'Wed, 09 Dec 2026 16:51:05 GMT')
            self.send_header('x-goog-stored-content-length', str(len(origin.body)))
            if origin.send_hash:
                self.send_header('x-goog-hash', 'crc32c=AAAAAA==');self.send_header('x-goog-hash', 'md5=' + origin.md5())
            self.end_headers();self.wfile.write(body)
    httpd = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    return httpd


LINE = '{size} {md5} http://data.gdeltproject.org/gdeltv2/{slot}.export.CSV.zip\n'


def listing(n, start=0):
    return ''.join(LINE.format(size=100 + i, md5='0' * 32, slot=f'2026120900{i:04d}') for i in range(start, start + n)).encode()


class IndexCacheTests(unittest.TestCase):
    def setUp(self):
        self.origin = Origin(listing(2000));self.httpd = server(self.origin);self.addCleanup(self.httpd.shutdown)
        self.url = f'http://127.0.0.1:{self.httpd.server_port}/gdeltv2/masterfilelist.txt'
        self.t = tempfile.TemporaryDirectory();self.addCleanup(self.t.cleanup)
        self.now = datetime(2026, 12, 9, 17, 0, tzinfo=timezone.utc)
        self.cache = IndexCache(Path(self.t.name), clock=lambda: self.now, keep_days=3)

    def fetch(self):
        path, prov = self.cache.fetch(self.url)
        self.assertEqual(path.read_bytes(), self.origin.body)  # the cache always equals the server object
        self.assertEqual(prov['sha256'], hashlib.sha256(self.origin.body).hexdigest())
        return prov

    def test_first_fetch_full_then_append_range_then_not_modified(self):
        first = self.fetch()
        self.assertEqual((first['status'], first['mode'], first['downloaded_bytes']), (200, 'full', len(self.origin.body)))
        self.assertTrue(first['server_md5_verified'])
        tail = listing(6, start=2000);self.origin.body += tail;self.origin.generation += 1
        second = self.fetch()
        self.assertEqual((second['status'], second['mode'], second['downloaded_bytes']), (206, 'appended', len(tail)))
        self.assertEqual(second['generation'], '2')
        self.assertEqual(self.origin.requests[-1]['range'], f'bytes={len(self.origin.body) - len(tail)}-')
        third = self.fetch()
        self.assertEqual((third['status'], third['downloaded_bytes']), (304, 0))

    def test_rewritten_list_is_never_extended_blindly(self):
        self.fetch()
        self.origin.body = listing(1990, start=5) + listing(20, start=9000)  # not an append of the cached prefix
        prov = self.fetch()
        self.assertEqual(prov['mode'], 'full')

    def test_missing_hash_or_ignored_range_falls_back_to_full(self):
        self.fetch()
        self.origin.body += listing(3, start=3000);self.origin.send_hash = False
        self.assertEqual(self.fetch()['mode'], 'full')
        self.origin.send_hash = True;self.origin.body += listing(3, start=4000);self.origin.honor_range = False
        self.assertEqual(self.fetch()['mode'], 'full')

    def test_wrong_server_hash_on_full_download_raises_and_keeps_cache(self):
        self.fetch();before = (Path(self.t.name) / 'masterfilelist.txt' / 'current.txt').read_bytes()
        self.origin.body = listing(10, start=7000);self.origin.wrong_hash = True
        with self.assertRaisesRegex(OSError, 'MD5 differs'):
            self.cache.fetch(self.url)
        self.assertEqual((Path(self.t.name) / 'masterfilelist.txt' / 'current.txt').read_bytes(), before)

    def test_inconsistent_cache_is_rebuilt(self):
        self.fetch()
        with (Path(self.t.name) / 'masterfilelist.txt' / 'current.txt').open('ab') as f:
            f.write(b'partial garbage')
        self.origin.body += listing(2, start=8000)
        self.assertEqual(self.fetch()['mode'], 'full')

    def test_daily_snapshots_are_bounded(self):
        snapshots = Path(self.t.name) / 'masterfilelist.txt' / 'snapshots'
        for day in range(6):
            self.now = datetime(2026, 12, 9, tzinfo=timezone.utc) + timedelta(days=day)
            self.origin.body += listing(1, start=10000 + day)
            prov = self.fetch()
        self.assertEqual(sorted(p.name for p in snapshots.glob('*.txt.gz')),
                         ['2026-12-12.txt.gz', '2026-12-13.txt.gz', '2026-12-14.txt.gz'])
        self.assertGreater(prov['retained_bytes'], 0)


class DiscoveryProvenanceTests(unittest.TestCase):
    def test_discovery_with_cache_keeps_provenance_not_full_copies(self):
        from ingestion.downloader import sources
        from ingestion.downloader.sources import discover
        from test_ingestion import Network, START, END
        net = Network()
        bodies = {u: v for u, v in net.data.items() if u.endswith('.txt')}
        origins, servers = {}, {}
        for u, body in bodies.items():
            origins[u] = Origin(body);servers[u] = server(origins[u]);self.addCleanup(servers[u].shutdown)

        class Cache(IndexCache):
            def fetch(self, url):  # route the real GDELT URL to its local origin
                return super().fetch(f'http://127.0.0.1:{servers[url].server_port}/{url.rsplit("/", 1)[-1]}')
        with tempfile.TemporaryDirectory() as t:
            run = Path(t) / 'run';run.mkdir()
            cached = discover(run, net.client(), START, END, index_cache=Cache(Path(t) / 'cache'))
            legacy_dir = Path(t) / 'legacy';legacy_dir.mkdir()
            legacy = discover(legacy_dir, net.client(), START, END)
            self.assertEqual(cached, legacy)  # same expected sources either way
            self.assertEqual(sorted(p.name for p in run.iterdir()), ['main-index.json', 'translingual-index.json'])
            prov = json.loads((run / 'main-index.json').read_text())
            self.assertEqual(prov['mode'], 'full');self.assertIn('sha256', prov)


if __name__ == '__main__':
    unittest.main()
