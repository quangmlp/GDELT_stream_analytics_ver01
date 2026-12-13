"""Stage A Secret/TLS material: inventory, generation, validation and install compatibility. Local only."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from deployment import material
from deployment.settings import SECRET_KEYS


def keytool():
    return material.PINNED_KEYTOOL if material.PINNED_KEYTOOL.is_file() else shutil.which('keytool')


@unittest.skipUnless(keytool() and shutil.which('openssl'), 'Requires openssl and a JDK keytool')
class MaterialTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory()
        cls.c = material.template_config()
        cls.output = Path(cls.temp.name) / 'material'
        material.generate(cls.output, cls.c, profile='test', keytool=keytool())

    @classmethod
    def tearDownClass(cls):
        cls.temp.cleanup()

    def copy(self):
        target = Path(tempfile.mkdtemp(dir=self.temp.name)) / 'material'
        shutil.copytree(self.output, target)
        for path in [target, *target.rglob('*')]:
            os.chmod(path, 0o700 if path.is_dir() else 0o600)
        return target

    def validate(self, directory):
        return material.validate(directory, self.c, profile='test', keytool=keytool())

    def test_inventory_is_derived_from_rendered_resources_and_complete(self):
        report = material.inventory(self.c)
        self.assertEqual((report['referenced_but_undefined'], report['defined_but_unused'], report['undefined_keys']), ([], [], []))
        self.assertEqual((report['kubernetes_secrets'], report['generated'], report['derived']), (27, 26, ['gdelt-s3-server']))
        referenced = set(material.references(self.c))
        self.assertEqual(referenced - set(SECRET_KEYS), {'gdelt-s3-server'})
        rows = {r['secret']: r for r in report['secrets']}
        self.assertEqual(rows['gdelt-object-worker']['consumers'], ['install-secrets -> gdelt-s3-server identity'])
        # M09: the telemetry collector reads Iceberg metadata with the existing read-only object identity.
        self.assertEqual(rows['gdelt-object-reader']['consumers'], ['Job/gdelt-telemetry', 'install-secrets -> gdelt-s3-server identity'])
        self.assertIn('Job/gdelt-verify', rows['gdelt-grafana-verifier']['consumers'])
        self.assertEqual(len([n for n in SECRET_KEYS if n.endswith('-tls')]), 8)

    def test_inventory_reports_missing_unused_and_undefined_keys(self):
        refs = material.references(self.c)
        refs['gdelt-unknown'] = {'keys': {'*'}, 'consumers': {'Job/x'}}
        refs['gdelt-spark'] = {'keys': {'not-a-key'}, 'consumers': {'Job/y'}}
        with patch.object(material, 'references', return_value=refs):
            report = material.inventory(self.c)
        self.assertEqual(report['referenced_but_undefined'], ['gdelt-unknown'])
        self.assertEqual(report['undefined_keys'], ['gdelt-spark'])
        with patch.dict(material.SECRET_KEYS, {'gdelt-obsolete': ['password']}):
            self.assertEqual(material.inventory(self.c)['defined_but_unused'], ['gdelt-obsolete'])

    def test_generated_material_validates_with_install_time_checks(self):
        report = self.validate(self.output)
        self.assertEqual((report['result'], report['install_time_validation'], report['secrets']), ('VALID', 'PASS', 26))
        self.assertEqual(report['truststore_aliases'], ['gdelt-internal-ca'])
        for name, spec in material.tls_specs(self.c).items():
            self.assertEqual(report['certificates'][name]['subject'], 'CN=' + spec['cn'])
            self.assertEqual(sorted(report['certificates'][name]['san']), sorted(spec['san']))
        for name in ('kafka-server', 'kafka-producer', 'kafka-consumer', 'kafka-initializer'):
            self.assertNotIn(',', report['certificates'][name]['subject'])  # CN-only subject
        self.assertEqual(report['certificates']['kafka-server']['eku'], ['serverAuth', 'clientAuth'])
        self.assertEqual(report['certificates']['kafka-producer']['eku'], ['clientAuth'])

    def test_output_is_exactly_the_install_secrets_layout_and_accepted_by_it(self):
        from deployment.__main__ import secrets
        secret = self.output / 'secrets'
        self.assertEqual({p.name: sorted(x.name for x in p.iterdir()) for p in secret.iterdir()},
                         {k: sorted(v) for k, v in SECRET_KEYS.items()})
        result = secrets(self.c, str(secret), False)
        self.assertEqual(result['action'], 'VALIDATED_ONLY')
        self.assertEqual(set(result['secrets']), set(SECRET_KEYS) | {'gdelt-s3-server'})

    def test_manifest_and_permissions_hold_no_values(self):
        manifest = (self.output / 'manifest.json').read_text()
        for path in (self.output / 'secrets').rglob('*'):
            if path.is_file() and path.suffix not in ('.crt',) and path.name != 'cacerts':
                self.assertNotIn(path.read_text(), manifest, path)
        self.assertNotIn('PRIVATE KEY', manifest)
        for path in [self.output, *self.output.rglob('*')]:
            self.assertEqual(os.stat(path).st_mode & 0o777, 0o700 if path.is_dir() else 0o600, path)

    def test_refuses_to_overwrite_existing_material(self):
        with self.assertRaises(FileExistsError):
            material.generate(self.output, self.c, profile='test', keytool=keytool())

    def resign(self, directory, name, subject, san=None, key_from=None):
        folder = directory / 'secrets' / f'gdelt-{name}-tls'
        authority = directory / 'authority'
        key = folder / 'tls.key' if key_from is None else directory / 'secrets' / f'gdelt-{key_from}-tls/tls.key'
        csr = Path(tempfile.mkdtemp(dir=self.temp.name)) / 'r.csr'
        subprocess.run(['openssl', 'req', '-new', '-key', str(key), '-subj', subject, '-out', str(csr)], check=True, capture_output=True)
        ext = csr.with_suffix('.ext')
        lines = ['basicConstraints=critical,CA:FALSE', 'extendedKeyUsage=' + ','.join(material.tls_specs(self.c)[name]['eku'])]
        if san:lines.append('subjectAltName=' + ','.join('DNS:' + s for s in san))
        ext.write_text('\n'.join(lines) + '\n')
        subprocess.run(['openssl', 'x509', '-req', '-in', str(csr), '-CA', str(authority / 'ca.crt'), '-CAkey', str(authority / 'ca.key'),
                        '-CAserial', str(csr.with_suffix('.srl')), '-CAcreateserial', '-days', '3', '-extfile', str(ext),
                        '-out', str(folder / 'tls.crt')], check=True, capture_output=True)
        os.chmod(folder / 'tls.crt', 0o600)

    def test_kafka_subject_must_be_cn_only(self):
        broken = self.copy()
        self.resign(broken, 'kafka-producer', '/CN=gdelt-producer/O=Example')
        with self.assertRaisesRegex(ValueError, 'CN-only|subject|TLS input'):
            self.validate(broken)

    def test_missing_san_and_key_mismatch_are_rejected(self):
        broken = self.copy()
        spec = material.tls_specs(self.c)['postgres']
        self.resign(broken, 'postgres', '/CN=' + spec['cn'], san=spec['san'][:1])
        with self.assertRaisesRegex(ValueError, 'SAN set differs'):
            self.validate(broken)
        broken = self.copy()
        shutil.copyfile(broken / 'secrets/gdelt-s3-tls/tls.key', broken / 'secrets/gdelt-postgres-tls/tls.key')
        with self.assertRaisesRegex(ValueError, 'TLS'):
            self.validate(broken)

    def test_truststore_must_hold_exactly_the_internal_ca(self):
        broken = self.copy()
        store = broken / 'secrets/gdelt-trust/cacerts';store.unlink()
        other = Path(tempfile.mkdtemp(dir=self.temp.name))
        subprocess.run(['openssl', 'req', '-x509', '-newkey', 'ec', '-pkeyopt', 'ec_paramgen_curve:P-256', '-nodes', '-keyout',
                        str(other / 'k'), '-out', str(other / 'c'), '-subj', '/CN=other', '-days', '1'], check=True, capture_output=True)
        subprocess.run([str(keytool()), '-importcert', '-noprompt', '-alias', 'other', '-file', str(other / 'c'), '-keystore', str(store),
                        '-storetype', 'JKS', '-storepass:file', str(broken / 'authority/truststore-password')], check=True, capture_output=True)
        os.chmod(store, 0o600)
        with self.assertRaisesRegex(ValueError, 'Truststore'):
            self.validate(broken)

    def test_layout_permissions_and_credential_reuse_are_rejected(self):
        broken = self.copy();(broken / 'secrets/gdelt-spark/extra').write_text('x');os.chmod(broken / 'secrets/gdelt-spark/extra', 0o600)
        with self.assertRaisesRegex(ValueError, 'Keys differ: gdelt-spark'):
            self.validate(broken)
        broken = self.copy();(broken / 'secrets/gdelt-canonical/password').unlink()
        with self.assertRaisesRegex(ValueError, 'Keys differ: gdelt-canonical'):
            self.validate(broken)
        broken = self.copy();os.chmod(broken / 'secrets/gdelt-catalog/password', 0o644)
        with self.assertRaisesRegex(ValueError, 'owner-only'):
            self.validate(broken)
        broken = self.copy()
        shutil.copyfile(broken / 'secrets/gdelt-canonical/password', broken / 'secrets/gdelt-catalog/password')
        with self.assertRaisesRegex(ValueError, 'reused'):
            self.validate(broken)
        broken = self.copy();(broken / 'secrets/gdelt-grafana-verifier/username').write_text('admin')
        with self.assertRaisesRegex(ValueError, 'not be admin'):
            self.validate(broken)

    @unittest.skipUnless(material.PUBLIC_ROOTS_DEB.is_file(), 'Pinned A1 ca-certificates package not retained locally')
    def test_stage_a_profile_includes_pinned_public_roots(self):
        roots = material.public_roots()
        self.assertGreaterEqual(len(roots), 100)
        with tempfile.NamedTemporaryFile() as wrong:
            wrong.write(b'not the package');wrong.flush()
            with self.assertRaisesRegex(ValueError, 'checksum differs'):
                material.public_roots(wrong.name)
        test_bundle = (self.output / 'secrets/gdelt-trust/ca-bundle.crt').read_text()
        self.assertEqual(test_bundle.count('BEGIN CERTIFICATE'), 1)  # test profile: internal CA only


if __name__ == '__main__':
    unittest.main()
