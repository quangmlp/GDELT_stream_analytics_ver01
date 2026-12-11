"""A1 rejection, provenance and identity tests; no containers or services."""
import argparse
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
import zipfile

from deployment import package
from deployment.runtime import compare_workers, verify_files
from git_fixtures import clean_clone, commit, git


class PackagingTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def wheel(self, filename, name='example', version='1.0'):
        target = self.root / filename
        with zipfile.ZipFile(target, 'w') as archive:
            archive.writestr(f'{name}-{version}.dist-info/METADATA',
                             f'Metadata-Version: 2.1\nName: {name}\nVersion: {version}\n')
        return target

    def test_source_export_has_actual_artifact_and_no_host_config(self):
        output = self.root / 'source'
        repository = clean_clone(self.root)
        result = package.export_source(repository, output)
        observed = subprocess.check_output(
            [sys.executable, '-B', '-c',
             'import json; from storage.manifests import artifact; print(json.dumps(artifact()))'],
            cwd=output, text=True)
        self.assertEqual(json.loads(observed), [result['revision'], result['processing_artifact']])
        config = (output / '.git/config').read_text()
        self.assertNotIn('remote', config)
        self.assertFalse((output / '.git/hooks').exists())
        for forbidden in ('.local-data', '.venv', '.env', 'storage/compose.yaml', 'logs'):
            self.assertFalse((output / forbidden).exists(), forbidden)
        verify_files(output, result['files'])
        file = output / 'storage/spark.py'
        file.write_text(file.read_text() + '\n# changed\n')
        with self.assertRaisesRegex(ValueError, 'Packaged file differs'):
            verify_files(output, result['files'])
        with self.assertRaises(FileExistsError):
            package.export_source(repository, output)

    def test_clean_export_bytes_revision_and_artifact_equal_head(self):
        repository = clean_clone(self.root)
        output = self.root / 'export'
        result = package.export_source(repository, output)
        head = git(repository, 'rev-parse', 'HEAD')
        self.assertEqual(result['revision'], head)
        listing = {}
        for line in git(repository, 'ls-tree', '-r', 'HEAD').splitlines():
            meta, name = line.split('\t', 1)
            if package.allowlisted(name):
                listing[name] = meta.split()[2]
        self.assertEqual(result['git_blobs'], listing)
        exported = {str(p.relative_to(output)) for p in output.rglob('*') if p.is_file() and '.git' not in p.parts}
        self.assertEqual(exported, set(listing))
        for relative, blob in listing.items():
            self.assertEqual(package.git_blob((output / relative).read_bytes()), blob, relative)
        # The artifact equals the HEAD implementation run against the clean clone itself.
        observed = subprocess.check_output(
            [sys.executable, '-B', '-c', 'import json; from storage.manifests import artifact; print(json.dumps(artifact()))'],
            cwd=repository, text=True, env={'PYTHONPATH': str(repository), 'PATH': '/usr/bin:/bin'})
        self.assertEqual(json.loads(observed), [head, result['processing_artifact']])

    def assert_refused(self, repository, pattern):
        output = self.root / 'refused'
        with self.assertRaisesRegex(ValueError, pattern):
            package.export_source(repository, output)
        return output

    def test_modified_tracked_source_is_refused(self):
        repository = clean_clone(self.root)
        with (repository / 'storage/spark.py').open('a') as f:
            f.write('\n# uncommitted\n')
        output = self.assert_refused(repository, 'not clean at HEAD.*storage/spark.py')
        self.assertFalse(output.exists(), 'refusal must precede any output')

    def test_staged_change_is_refused(self):
        repository = clean_clone(self.root)
        with (repository / 'processing/evidence.py').open('a') as f:
            f.write('\n# staged\n')
        git(repository, 'add', 'processing/evidence.py')
        self.assert_refused(repository, 'not clean at HEAD.*processing/evidence.py')

    def test_untracked_source_and_untracked_file_in_exported_directory_are_refused(self):
        repository = clean_clone(self.root)
        (repository / 'storage/untracked_module.py').write_text('VALUE = 1\n')
        self.assert_refused(repository, 'untracked_module.py')
        (repository / 'storage/untracked_module.py').unlink()
        (repository / 'deployment/notes.txt').write_text('not allowlisted, but inside an exported directory\n')
        self.assert_refused(repository, 'deployment/notes.txt')

    def test_ignored_allowlisted_source_is_refused(self):
        repository = clean_clone(self.root)
        (repository / '.git/info/exclude').write_text('storage/ignored_module.py\n')
        (repository / 'storage/ignored_module.py').write_text('VALUE = 1\n')
        self.assertEqual(git(repository, 'status', '--porcelain', '--', 'storage'), '')
        self.assert_refused(repository, 'untracked or ignored: storage/ignored_module.py')

    def test_deleted_tracked_source_is_refused(self):
        repository = clean_clone(self.root)
        (repository / 'storage/objects.py').unlink()
        self.assert_refused(repository, 'storage/objects.py')

    def test_unrelated_untracked_file_outside_allowlist_is_allowed(self):
        repository = clean_clone(self.root)
        (repository / 'docs/planning/untracked-notes.md').write_text('planning only\n')
        result = package.export_source(repository, self.root / 'export')
        self.assertFalse((self.root / 'export/docs').exists())
        self.assertEqual(result['revision'], git(repository, 'rev-parse', 'HEAD'))

    def test_source_changed_during_copy_is_refused(self):
        repository = clean_clone(self.root)
        original = package.shutil.copyfile
        state = {'done': False}

        def concurrent_edit(source, target):
            if not state['done']:
                state['done'] = True
                with (repository / 'storage/spark.py').open('a') as f:
                    f.write('\n# concurrent edit\n')
            return original(source, target)
        with patch.object(package.shutil, 'copyfile', concurrent_edit):
            self.assert_refused(repository, 'changed during export.*storage/spark.py')

    def test_head_moving_during_export_is_refused(self):
        repository = clean_clone(self.root)
        original = package.shutil.copyfile
        state = {'done': False}

        def concurrent_commit(source, target):
            if not state['done']:
                state['done'] = True
                commit(repository, 'concurrent empty commit')
            return original(source, target)
        with patch.object(package.shutil, 'copyfile', concurrent_commit):
            self.assert_refused(repository, 'HEAD moved during export')

    def test_export_root_must_be_work_tree_top_level(self):
        repository = clean_clone(self.root)
        self.assert_refused(repository / 'storage', 'top level')

    def test_allowlist_predicate_matches_working_tree_selection(self):
        repository = clean_clone(self.root)
        selected = {str(p.relative_to(repository)) for p in package.source_paths(repository)}
        tracked = {name for name in git(repository, 'ls-files').splitlines() if package.allowlisted(name)}
        self.assertEqual(selected, tracked)
        for excluded in ('storage/compose.yaml', 'storage/env.example', 'serving/.env.example',
                         'deployment/kubernetes/config.example.json', 'docs/operations/deployment_packaging.md'):
            self.assertFalse(package.allowlisted(excluded), excluded)

    def test_wheel_metadata_and_complete_inventory_are_required(self):
        self.wheel('example-1.0-py3-none-any.whl')
        result = package.wheels(self.root, {'example': '1.0'})
        self.assertEqual(result['example']['sha256'], package.digest(result['example']['path']))
        with self.assertRaisesRegex(ValueError, 'wrong-version'):
            package.wheels(self.root, {'example': '2.0'})
        with self.assertRaisesRegex(ValueError, 'Missing wheels: another'):
            package.wheels(self.root, {'example': '1.0', 'another': '1.0'})
        self.wheel('second.whl')
        with self.assertRaisesRegex(ValueError, 'duplicated'):
            package.wheels(self.root, {'example': '1.0'})

    def test_wheelhouse_rejects_symlinks_and_nonwheels(self):
        target = self.wheel('example.whl')
        (self.root / 'linked.whl').symlink_to(target)
        with self.assertRaisesRegex(ValueError, 'regular wheels'):
            package.wheels(self.root, {'example': '1.0'})
        (self.root / 'linked.whl').unlink()
        (self.root / 'credentials.env').write_text('do not include')
        with self.assertRaisesRegex(ValueError, 'regular wheels'):
            package.wheels(self.root, {'example': '1.0'})

    def test_mutable_base_and_bad_snapshot_reject_before_output(self):
        args = argparse.Namespace(base_image='ubuntu:26.04', apt_snapshot='latest', output=self.root / 'out')
        with self.assertRaisesRegex(ValueError, 'immutable'):
            package.prepare(args)
        args.base_image = 'ubuntu:26.04@sha256:' + 'a' * 64
        with self.assertRaisesRegex(ValueError, 'APT snapshot'):
            package.prepare(args)
        self.assertFalse(args.output.exists())

    def test_trusted_runtime_bytes_are_not_inventory_only(self):
        path = self.root / package.PYTHON_SOURCE[0]
        path.write_bytes(b'wrong source')
        args = argparse.Namespace(base_image='ubuntu@sha256:' + 'a' * 64,
                                  apt_snapshot='20261129T000000Z', python_source=path,
                                  jdk_directory=self.root)
        with self.assertRaisesRegex(ValueError, 'Trusted runtime input checksum differs'):
            package.inputs(args)

    def test_bootstrap_ca_checksum_and_symlink_reject(self):
        source=self.root/package.PYTHON_SOURCE[0]
        source.write_bytes(b'fixture source')
        ca=self.root/'ca-certificates.deb'
        ca.write_bytes(b'fixture certificate package')
        args=argparse.Namespace(base_image='ubuntu@sha256:'+'a'*64,
            apt_snapshot='20261203T000000Z',python_source=source,jdk_directory=self.root,
            ca_certificates_deb=ca,ca_certificates_sha256='b'*64)
        with patch.object(package,'PYTHON_SOURCE',(source.name,package.digest(source))),patch.object(package,'JDK',{}):
            with self.assertRaisesRegex(ValueError,'Bootstrap CA package'):
                package.inputs(args)
            args.ca_certificates_sha256=package.digest(ca)
            link=self.root/'linked-ca.deb';link.symlink_to(ca)
            args.ca_certificates_deb=link
            with self.assertRaisesRegex(ValueError,'Bootstrap CA package'):
                package.inputs(args)

    def test_manifest_cannot_escape_root(self):
        with self.assertRaisesRegex(ValueError, 'Unsafe manifest path'):
            verify_files(self.root, {'../secret': 'a' * 64})
        with self.assertRaisesRegex(ValueError, 'Unsafe manifest path'):
            verify_files(self.root, {'/etc/passwd': 'a' * 64})
        outside = self.root / 'outside'
        outside.write_text('outside')
        inside = self.root / 'inside'
        inside.mkdir()
        (inside / 'link').symlink_to(outside)
        with self.assertRaisesRegex(ValueError, 'Packaged file differs'):
            verify_files(inside, {'link': package.digest(outside)})

    def test_malformed_wheel_has_actionable_rejection(self):
        with zipfile.ZipFile(self.root / 'broken.whl', 'w') as archive:
            archive.writestr('broken.dist-info/METADATA', 'Metadata-Version: 2.1\n')
        with self.assertRaisesRegex(ValueError, 'requires Name and Version'):
            package.wheels(self.root, {})

    def test_output_cannot_enter_runtime_sources(self):
        with self.assertRaisesRegex(ValueError, 'outside runtime source'):
            package.export_source(package.ROOT, package.ROOT / 'storage/a1-context')

    def test_interrupted_preparation_keeps_build_blocker(self):
        args = argparse.Namespace(output=self.root / 'partial', base_image='ubuntu@sha256:' + 'a' * 64,
                                  apt_snapshot='20261129T000000Z', dry_run=False,
                                  ca_certificates_sha256='b' * 64)
        missing = self.root / 'missing.whl'
        # A clean committed checkout; the developer tree may legitimately be dirty here.
        with patch.object(package, 'inputs', return_value=([(missing, 'inputs/missing.whl')], {})), \
                patch.object(package, 'ROOT', clean_clone(self.root)):
            with self.assertRaises(FileNotFoundError):
                package.prepare(args)
        self.assertTrue((args.output / 'INCOMPLETE').is_file())
        self.assertFalse((args.output / 'checksums.sha256').exists())

    def test_worker_probe_rejects_mismatch_and_insufficient_observed_hosts(self):
        driver = dict(python='3.14.4', executable='/opt/python/bin/python3.14', prefix='/opt/python',
                      machine='x86_64', packages={'boto3': '1.40.61'}, revision='abc', processing_artifact='def',
                      java_runtime='exact-reference', java_binary_sha256='java-bytes')
        worker = {**driver, 'host': 'worker-1'}
        self.assertEqual(compare_workers(driver, [worker], 1), ['worker-1'])
        with self.assertRaisesRegex(ValueError, 'Only 1 worker hosts'):
            compare_workers(driver, [worker, worker], 2)
        with self.assertRaisesRegex(ValueError, 'identity differs: packages'):
            compare_workers(driver, [{**worker, 'packages': {}}], 1)
        with self.assertRaisesRegex(ValueError, 'identity differs: java_runtime'):
            compare_workers(driver, [{**worker, 'java_runtime': 'different-build'}], 1)
        self.assertEqual(compare_workers(driver, [worker, {**worker, 'host': 'worker-2'}], 2),
                         ['worker-1', 'worker-2'])

    def test_apt_plan_allows_only_frozen_urls_and_strong_hashes(self):
        root='https://snapshot.ubuntu.com/ubuntu/20261203T000000Z/'
        argv=['bash',str(package.ROOT/'deployment/images/fetch-apt.sh'),'--check-plan',root]
        plan=f"Reading package lists...\n'{root}pool/main/p/pkg/pkg_1_amd64.deb' pkg_1_amd64.deb 100 SHA256:"+'a'*64+'\n'
        result=subprocess.run(argv,input=plan,text=True,capture_output=True)
        self.assertEqual(result.returncode,0,result.stderr)
        self.assertIn('SHA256:'+'a'*64,result.stdout)
        for bad in (plan.replace('SHA256:','MD5Sum:'),plan.replace('20261203T000000Z','20261204T000000Z'),
                    plan.replace(' pkg_1_amd64.deb ',' ../pkg.deb ')):
            result=subprocess.run(argv,input=bad,text=True,capture_output=True)
            self.assertNotEqual(result.returncode,0,bad)

    def test_generated_context_is_locked_and_existing_context_preserved(self):
        wheel = self.wheel('example.whl')
        selected = [(wheel, 'inputs/wheels/example.whl')]
        wheelset = {'example': {'path': wheel, 'version': '1.0', 'sha256': package.digest(wheel)}}
        args = argparse.Namespace(output=self.root / 'context', base_image='ubuntu@sha256:' + 'a' * 64,
                                  apt_snapshot='20261129T000000Z', dry_run=True,
                                  ca_certificates_sha256='b' * 64)
        with patch.object(package, 'inputs', return_value=(selected, wheelset)), \
                patch.object(package, 'ROOT', clean_clone(self.root)):
            self.assertEqual(package.prepare(args)['result'], 'VALIDATED_INPUTS')
            self.assertFalse(args.output.exists())
            args.dry_run = False
            result = package.prepare(args)
            self.assertEqual(result['result'], 'PREPARED')
            manifest = json.loads((args.output / 'build-manifest.json').read_text())
            verify_files(args.output, manifest['files'])
            self.assertNotIn('@@', (args.output / 'Dockerfile').read_text())
            recipe=(args.output / 'Dockerfile').read_text()
            self.assertIn('https://snapshot.ubuntu.com/ubuntu/20261129T000000Z/', recipe)
            self.assertIn('APT::Update::Error-Mode=any', recipe)
            self.assertIn('Acquire::https::CaInfo=/tmp/a1-ca.pem', recipe)
            self.assertNotIn('Verify-Peer=false', recipe)
            self.assertIn('example==1.0 --hash=sha256:', (args.output / 'inputs/python.lock').read_text())
            self.assertFalse((args.output / 'INCOMPLETE').exists())
            with self.assertRaisesRegex(ValueError, 'Output exists'):
                package.prepare(args)


if __name__ == '__main__':
    unittest.main()
