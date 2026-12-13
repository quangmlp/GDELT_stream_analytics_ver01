"""C4: system.metric_log merges must not exhaust ClickHouse's tracked memory (2026-12-09 regression)."""
import os
from pathlib import Path
import subprocess
import tempfile
import time
import unittest
import xml.etree.ElementTree as ET

from test_deployment_foundation import configuration
from deployment.kubernetes import render

IMAGE = 'clickhouse/clickhouse-server:25.8.4.13'


def rendered_xml():
    items = render(configuration())['foundation']['items']
    cm = next(i for i in items if i['kind'] == 'ConfigMap' and i['metadata']['name'] == 'gdelt-clickhouse')
    return cm['data']['cloud.xml']


def metric_log_fragment():
    """Only the rendered <metric_log> element (the HTTPS/TLS part needs deployment certificates)."""
    element = ET.fromstring(rendered_xml()).find('metric_log')
    return '<clickhouse>' + ET.tostring(element, encoding='unicode') + '</clickhouse>'


class RenderedConfigTests(unittest.TestCase):
    def test_metric_log_stays_enabled_and_merges_vertically(self):
        root = ET.fromstring(rendered_xml())
        element = root.find('metric_log')
        self.assertIsNotNone(element)
        self.assertNotIn('remove', element.attrib)  # not disabled
        settings = dict(s.split('=') for s in element.find('settings').text.replace(' ', '').split(','))
        self.assertEqual(settings, {'vertical_merge_algorithm_min_rows_to_activate': '1',
                                    'vertical_merge_algorithm_min_columns_to_activate': '1'})

    def test_https_only_listeners_unchanged(self):
        root = ET.fromstring(rendered_xml())
        for name in ('http_port', 'tcp_port', 'mysql_port', 'postgresql_port', 'interserver_http_port'):
            self.assertEqual(root.find(name).attrib.get('remove'), '1')
        self.assertEqual(root.find('https_port').text, '8443')


@unittest.skipUnless(os.environ.get('RUN_CLICKHOUSE_NATIVE') == '1', 'opt-in: needs Docker and the pinned ClickHouse image')
class MetricLogMergeNativeTests(unittest.TestCase):
    """Production-sized metric_log (about 20k rows in about 40 parts) merged under a 3 GiB limit."""

    def run_case(self, fragment):
        name = f'ch-c4-test-{os.getpid()}-{int(time.time())}'
        with tempfile.TemporaryDirectory() as t:
            args = ['docker', 'run', '--name', name, '--memory=3g', '--memory-swap=3g', '-d', '-e', 'CLICKHOUSE_SKIP_USER_SETUP=1']
            if fragment:
                path = Path(t) / 'zz-test.xml';path.write_text(fragment);path.chmod(0o644)
                args += ['-v', f'{path}:/etc/clickhouse-server/config.d/zz-test.xml:ro']
            subprocess.run(args + [IMAGE], check=True, capture_output=True)
            q = lambda sql: subprocess.run(['docker', 'exec', name, 'clickhouse-client', '-q', sql], capture_output=True, text=True)
            try:
                for _ in range(60):
                    if q('SELECT 1').returncode == 0:
                        break
                    time.sleep(1)
                q('SYSTEM FLUSH LOGS');time.sleep(2);q('SYSTEM FLUSH LOGS')
                q('SYSTEM STOP MERGES system.metric_log')
                for i in range(1, 41):
                    r = q(f'INSERT INTO system.metric_log SELECT * EXCEPT (number) REPLACE (event_time - toIntervalSecond({i}*1000 + number) '
                          'AS event_time) FROM (SELECT * FROM system.metric_log LIMIT 1) AS m CROSS JOIN numbers(500) AS n')
                    self.assertEqual(r.returncode, 0, r.stderr[:300])
                rows = int(q('SELECT count() FROM system.metric_log').stdout)
                q('SYSTEM START MERGES system.metric_log')
                merge = q('OPTIMIZE TABLE system.metric_log FINAL')
                parts = q("SELECT part_type, sum(rows) FROM system.parts WHERE database='system' AND table='metric_log' AND active "
                          "GROUP BY part_type FORMAT TSV").stdout
                return rows, merge, parts
            finally:
                subprocess.run(['docker', 'rm', '-f', name], capture_output=True)

    def test_default_settings_reproduce_the_failure(self):
        rows, merge, parts = self.run_case(None)
        self.assertGreater(rows, 20000)
        self.assertNotEqual(merge.returncode, 0)
        self.assertIn('Code: 241', merge.stderr)  # MEMORY_LIMIT_EXCEEDED: the test exercises the real failure path

    def test_rendered_settings_merge_without_exhausting_memory(self):
        rows, merge, parts = self.run_case(metric_log_fragment())
        self.assertEqual(merge.returncode, 0, merge.stderr[:300])
        wide = [line.split('\t') for line in parts.splitlines() if line.startswith('Wide')]
        self.assertTrue(wide and int(wide[0][1]) >= rows)  # one Wide part holds every row: nothing lost


if __name__ == '__main__':
    unittest.main()
