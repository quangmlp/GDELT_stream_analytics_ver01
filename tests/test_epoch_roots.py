"""C2/C4 epoch roots: per-epoch staging, execution and epoch-scoped Job prerequisites (synthetic)."""
import argparse
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from test_deployment_foundation import configuration
from deployment import node
from deployment.__main__ import job, succeeded

A, B = 'aaaaaaaaaaaa', 'bbbbbbbbbbbb'


def prepared(base, key, raw):
    d = base / 'prepared' / key;d.mkdir(parents=True)
    (d / 'contract.json').write_bytes(raw);(d / 'state.json').write_text(json.dumps({'state': 'COMPLETE'}))


class EpochRootTests(unittest.TestCase):
    def setUp(self):
        self.t = tempfile.TemporaryDirectory();self.addCleanup(self.t.cleanup);self.base = Path(self.t.name)

    def test_layout_and_argument_split(self):
        self.assertEqual(node.epoch_root(None, self.base), self.base)
        self.assertEqual(node.epoch_root(A, self.base), self.base / 'epochs' / A)
        self.assertEqual(node.prepared_root(self.base / 'epochs' / A), self.base / 'prepared')
        self.assertEqual(node.prepared_root(self.base), self.base / 'prepared')
        self.assertEqual(node.take_epoch(['--epoch', A, 'retry']), (A, ['retry']))
        self.assertEqual(node.take_epoch(['retry']), (None, ['retry']))
        for bad in ('../x', 'ABCDEFABCDEF', 'a' * 11):
            with self.assertRaises(ValueError):node.epoch_root(bad, self.base)

    def test_stage_into_epoch_root_requires_matching_complete_prepared_epoch(self):
        c = configuration();raw = json.dumps({'query_epoch': A}).encode()
        prepared(self.base, A, raw);source = self.base / 'cm.json';source.write_bytes(raw)
        with patch('deployment.contract.validate', return_value=None):
            out = node.stage_contract(c, source, node.epoch_root(A, self.base))
            self.assertTrue((self.base / 'epochs' / A / 'contract.json').is_file());self.assertIn('staged_sha256', out)
            with self.assertRaisesRegex(ValueError, 'differs from the epoch root'):
                node.stage_contract(c, source, node.epoch_root(B, self.base))
            self.assertFalse((self.base / 'contract.json').exists())  # legacy root untouched

    def test_completed_execution_reads_the_epoch_root(self):
        raw = json.dumps({'query_epoch': A}).encode();prepared(self.base, A, raw)
        root = node.epoch_root(A, self.base);(root / 'execution' / 'runs').mkdir(parents=True)
        (root / 'contract.json').write_bytes(raw)
        with self.assertRaisesRegex(ValueError, 'No M06 driver execution'):node.completed_execution(root)
        (root / 'execution' / 'runs' / 'r.json').write_text(json.dumps({'started_at': '1', 'exit_status': 0, 'spark_stopped': True, 'query_epoch': A}))
        self.assertEqual(node.completed_execution(root)[0]['query_epoch'], A)


class EpochJobTests(unittest.TestCase):
    def test_epoch_jobs_carry_key_and_annotation(self):
        spec = job(configuration(), 'serving', argparse.Namespace(execute=False, epoch=A, arguments=['--', 'publish']))['job']
        self.assertEqual(spec['spec']['template']['spec']['containers'][0]['args'], ['--epoch', A, 'publish'])
        self.assertEqual(spec['metadata']['annotations']['gdelt.io/epoch'], A)
        legacy = job(configuration(), 'driver', argparse.Namespace(execute=False))['job']
        self.assertEqual(legacy['metadata']['annotations']['gdelt.io/epoch'], 'legacy')
        with self.assertRaisesRegex(ValueError, 'applies only'):
            job(configuration(), 'probe', argparse.Namespace(execute=False, epoch=A))

    def test_prerequisites_must_belong_to_the_same_epoch(self):
        c = configuration()
        done = lambda epoch: {'metadata': {'annotations': {'gdelt.io/epoch': epoch}},
                              'status': {'completionTime': 't', 'succeeded': 1}}
        with patch('deployment.__main__.kube', return_value=done(A)):
            self.assertTrue(succeeded(c, 'gdelt-driver', A))
            self.assertFalse(succeeded(c, 'gdelt-driver', B))
            self.assertFalse(succeeded(c, 'gdelt-driver'))
        legacy = {'metadata': {}, 'status': {'completionTime': 't', 'succeeded': 1}}
        with patch('deployment.__main__.kube', return_value=legacy):
            self.assertTrue(succeeded(c, 'gdelt-driver'))
            self.assertFalse(succeeded(c, 'gdelt-driver', A))
        with patch('deployment.__main__.kube', side_effect=lambda c, args, **kw: done(A) if args[:2] == ['get', 'job'] else {'metadata': {'labels': {'gdelt.io/deployment': c['deployment_id']}, 'annotations': {'gdelt.io/config-sha256': __import__('deployment.settings').settings.fingerprint(c)}}}):
            with self.assertRaisesRegex(ValueError, 'M06 must complete'):
                job(c, 'serving', argparse.Namespace(execute=True, epoch=B, arguments=['--', 'publish']))


if __name__ == '__main__':
    unittest.main()
