import json
from pathlib import Path
import tempfile
import unittest

from processing.streaming.checkpoints import bind, boundary


class CheckpointTests(unittest.TestCase):
    def test_unbound_checkpoint_and_changed_partition_are_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'checkpoint'
            (path/'offsets').mkdir(parents=True)
            with self.assertRaisesRegex(ValueError,'no processing binding'):
                bind(path, {'query_epoch':'one'})
            (path/'offsets/0').write_text('v1\n{}\n'+json.dumps({'topic':{'0':7,'1':2}}))
            with self.assertRaisesRegex(ValueError,'inventory changed'):
                boundary(path,0,{'topic':{'0':0}})

    def test_processing_code_changes_artifact(self):
        from unittest.mock import patch
        from storage.manifests import artifact
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root/'storage').mkdir()
            (root/'processing').mkdir()
            (root/'requirements.txt').write_text('')
            code = root/'processing/job.py'
            code.write_text('version=1')
            with patch('storage.manifests.__file__',str(root/'storage/manifests.py')), patch(
                    'storage.manifests.subprocess.check_output',return_value='revision'):
                first=artifact()
                code.write_text('version=2')
                self.assertNotEqual(first,artifact())

    def test_partition_start_ranges_and_incompatible_reuse(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'checkpoint'
            contract = {'initial_offsets': {'topic': {'0':4,'1':0}}, 'query_epoch':'one'}
            bind(path, contract)
            bind(path, contract)
            with self.assertRaisesRegex(ValueError, 'Incompatible'):
                bind(path, {**contract,'query_epoch':'two'})
            (path/'offsets').mkdir(parents=True)
            (path/'offsets/0').write_text('v1\n{}\n'+json.dumps({'topic':{'0':7,'1':2}}))
            self.assertEqual(boundary(path,0,contract['initial_offsets']), {
                'start':contract['initial_offsets'],'end':{'topic':{'0':7,'1':2}}})
            (path/'offsets/1').write_text('v2\n{}\n{}')
            with self.assertRaisesRegex(ValueError,'Unsupported'):
                boundary(path,1,contract['initial_offsets'])
