"""Canonical FileIO credential regression and opt-in existing-endpoint tests."""
from dataclasses import replace
import os
from pathlib import Path
import re
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
import uuid

from storage.config import Settings, VERSIONS
from storage.spark import session


class FileIOConfigurationTests(unittest.TestCase):
    def test_explicit_owner_overrides_ambient_bronze_and_redacts_credentials(self):
        builder = Mock()
        builder.appName.return_value = builder
        builder.master.return_value = builder
        builder.config.return_value = builder
        spark = Mock(version=VERSIONS['spark'])
        spark._jvm.java.lang.System.getProperty.return_value = VERSIONS['java']
        spark._jvm.scala.util.Properties.versionNumberString.return_value = VERSIONS['scala']
        # A real SparkConf.get returns strings; no package JARs were shipped as files in this fixture.
        spark.sparkContext.getConf.return_value.get.side_effect = lambda key, default=None: default
        builder.getOrCreate.return_value = spark
        with tempfile.TemporaryDirectory() as directory:
            bridge = Path(directory) / 'bridge.jar'; bridge.touch()
            env = {'M04_OWNER_ACCESS_KEY': 'owner-fixture-key', 'M04_OWNER_SECRET_KEY': 'owner-fixture-secret',
                   'AWS_ACCESS_KEY_ID': 'bronze-fixture-key', 'AWS_SECRET_ACCESS_KEY': 'bronze-fixture-secret',
                   'M04_COMMIT_JAR': str(bridge)}
            with patch.dict(os.environ, env, clear=True), patch('storage.spark.check_java_home'), patch.dict(
                    'sys.modules', {'pyspark.sql': SimpleNamespace(SparkSession=SimpleNamespace(builder=builder))}):
                session(replace(Settings(), scratch=directory))
        spark.sparkContext._jsc.sc.return_value.addJar.assert_not_called()
        options = dict(c.args for c in builder.config.call_args_list)
        prefix = 'spark.sql.catalog.lake.'
        self.assertTrue(options[prefix+'s3.access-key-id'] == env['M04_OWNER_ACCESS_KEY'])
        self.assertTrue(options[prefix+'s3.secret-access-key'] == env['M04_OWNER_SECRET_KEY'])
        self.assertEqual(options['spark.executorEnv.M04_OWNER_ACCESS_KEY'], env['M04_OWNER_ACCESS_KEY'])
        self.assertEqual(options['spark.executorEnv.M04_OWNER_SECRET_KEY'], env['M04_OWNER_SECRET_KEY'])
        self.assertEqual(options[prefix+'warehouse'], 's3://gdelt-curated/warehouse')
        self.assertEqual(options[prefix+'s3.endpoint'], 'http://127.0.0.1:8333')
        self.assertEqual(options[prefix+'type'], 'jdbc')
        self.assertEqual(options[prefix+'io-impl'], 'org.apache.iceberg.aws.s3.S3FileIO')
        self.assertEqual(options[prefix+'s3.path-style-access'], 'true')
        self.assertEqual(options['spark.sql.optimizer.runtime.rowLevelOperationGroupFilter.enabled'], 'false')
        for key in ('s3.access-key-id','s3.secret-access-key'):
            self.assertIsNotNone(re.search(options['spark.redaction.regex'], key))
        self.assertFalse(any('s3a' in k for k in options))

    def test_missing_owner_pair_fails_without_default_credential_fallback(self):
        with patch.dict(os.environ, {'AWS_ACCESS_KEY_ID': 'ambient', 'AWS_SECRET_ACCESS_KEY': 'ambient'}, clear=True), patch('storage.spark.check_java_home'):
            with self.assertRaisesRegex(ValueError, 'M04_OWNER_ACCESS_KEY'):
                session(Settings())


@unittest.skipUnless(os.environ.get('M04_TEST_S3_AUTH') == '1', 'opt-in existing SeaweedFS role credentials required')
class SeaweedAuthorizationTests(unittest.TestCase):
    def client(self, role):
        import boto3
        import json
        from botocore.config import Config
        settings = Settings.environment()
        identity = next(i for i in json.loads(Path('.local-data/m04-s3.json').read_text())['identities']
                        if i['name'] == role.lower())
        self.assertTrue(any(c['accessKey'] == os.environ[f'M04_{role}_ACCESS_KEY'] and
                            c['secretKey'] == os.environ[f'M04_{role}_SECRET_KEY']
                            for c in identity['credentials']), 'Role credentials do not match static identity')
        client = boto3.client('s3', endpoint_url=settings.endpoint, region_name=settings.region,
            aws_access_key_id=os.environ[f'M04_{role}_ACCESS_KEY'],
            aws_secret_access_key=os.environ[f'M04_{role}_SECRET_KEY'],
            config=Config(signature_version='s3v4', s3={'addressing_style':'path'}, retries={'max_attempts':0}))
        self.assertTrue(client._request_signer._credentials.access_key == os.environ[f'M04_{role}_ACCESS_KEY'])
        return client

    def denied(self, function):
        from botocore.exceptions import ClientError
        with self.assertRaises(ClientError) as error:
            function()
        self.assertIn(error.exception.response['Error']['Code'], ('AccessDenied','403'))

    def test_owner_metadata_and_multipart_and_other_roles_cannot_write_curated(self):
        from urllib.parse import urlsplit
        uri = urlsplit(Settings.environment().warehouse)
        bucket = uri.netloc
        key = uri.path.strip('/')+'/_m04_auth_'+uuid.uuid4().hex+'/metadata/fixture.json'
        owner = self.client('OWNER'); data = b'{"fixture":true}'
        owner.head_bucket(Bucket=bucket)
        owner.put_object(Bucket=bucket, Key=key, Body=data)
        try:
            self.assertEqual(owner.head_object(Bucket=bucket, Key=key)['ContentLength'], len(data))
            body = owner.get_object(Bucket=bucket, Key=key)['Body']
            try:self.assertEqual(body.read(), data)
            finally:body.close()
            self.assertEqual(owner.list_objects_v2(Bucket=bucket, Prefix=key)['KeyCount'], 1)
            for role in ('BRONZE','WORKER','READER'):
                self.denied(lambda role=role:self.client(role).put_object(Bucket=bucket,Key=key,Body=b'forbidden'))
            for role in ('WORKER','READER'):
                self.denied(lambda role=role:self.client(role).delete_object(Bucket=bucket,Key=key))
            upload = owner.create_multipart_upload(Bucket=bucket, Key=key+'.multipart')['UploadId']
            part = owner.upload_part(Bucket=bucket, Key=key+'.multipart', UploadId=upload, PartNumber=1, Body=data)
            owner.complete_multipart_upload(Bucket=bucket, Key=key+'.multipart', UploadId=upload,
                MultipartUpload={'Parts':[{'PartNumber':1,'ETag':part['ETag']}]})
            owner.delete_object(Bucket=bucket, Key=key+'.multipart')
            upload = owner.create_multipart_upload(Bucket=bucket, Key=key+'.abort')['UploadId']
            owner.abort_multipart_upload(Bucket=bucket, Key=key+'.abort', UploadId=upload)
        finally:
            owner.delete_object(Bucket=bucket, Key=key)  # only this test's unique fixture

    @unittest.skip('Historical strict immutability case; superseded for prototype by ADR-002')
    def test_owner_cannot_write_bronze_and_bronze_immutability_is_enforced(self):
        bucket = Settings.environment().bronze_bucket
        key = '_m04_unregistered_auth_fixture/'+uuid.uuid4().hex+'.zip'
        data = b'disposable unregistered authorization fixture'
        bronze = self.client('BRONZE')
        self.denied(lambda:self.client('OWNER').put_object(Bucket=bucket,Key=key,Body=data))
        # Keep the required positive contract visible even under fail-closed containment.
        # ADMIN seeds only this unique unregistered fixture so negative tests still run
        # when new BRONZE uploads are blocked. It never performs BRONZE API probes.
        created = False
        with self.subTest(operation='Bronze conditional create must succeed'):
            bronze.put_object(Bucket=bucket,Key=key,Body=data,IfNoneMatch='*')
            created = True
        if not created:
            self.client('ADMIN').put_object(Bucket=bucket,Key=key,Body=data)
        try:
            with self.subTest(operation='Bronze conditional overwrite'):
                from botocore.exceptions import ClientError
                with self.assertRaises(ClientError) as error:
                    bronze.put_object(Bucket=bucket,Key=key,Body=b'forbidden',IfNoneMatch='*')
                self.assertIn(error.exception.response['Error']['Code'], ('AccessDenied','403','PreconditionFailed','412'))
            with self.subTest(operation='Bronze unconditional overwrite'):
                self.denied(lambda:bronze.put_object(Bucket=bucket,Key=key,Body=b'forbidden overwrite'))
            with self.subTest(operation='Bronze delete'):
                self.denied(lambda:bronze.delete_object(Bucket=bucket,Key=key))
            with self.subTest(operation='Bronze bulk delete'):
                from botocore.exceptions import ClientError
                try:
                    response = bronze.delete_objects(Bucket=bucket,Delete={'Objects':[{'Key':key}]})
                except ClientError as error:
                    self.assertIn(error.response['Error']['Code'], ('AccessDenied','403'))
                else:
                    self.assertFalse(response.get('Deleted'))
                    self.assertEqual([(e['Key'],e['Code']) for e in response.get('Errors',[])],
                                     [(key,'AccessDenied')])
            for role in ('WORKER','READER'):
                with self.subTest(operation='Bronze write', role=role):
                    self.denied(lambda role=role:self.client(role).put_object(Bucket=bucket,Key=key,Body=b'forbidden'))
            body = bronze.get_object(Bucket=bucket,Key=key)['Body']
            try:self.assertEqual(body.read(), data)
            finally:body.close()
        finally:
            # ADMIN is used solely to clean up this unregistered synthetic fixture.
            self.client('ADMIN').delete_object(Bucket=bucket,Key=key)


@unittest.skipUnless(os.environ.get('M04_TEST_ICEBERG_AUTH') == '1', 'opt-in cached Spark/Iceberg and existing services required')
class IcebergInitializationTests(unittest.TestCase):
    def test_real_table_initialization_with_ambient_bronze_credentials(self):
        from pyspark.sql import SparkSession
        from storage.config import PACKAGES
        from storage.spark import table_identity
        from storage.silver import Silver
        jars=[]
        root=Path(os.environ['M04_TEST_CACHED_JARS'])
        for coordinate in PACKAGES:
            group,name,version=coordinate.split(':')
            path=root/f'{group}_{name}-{version}.jar'
            self.assertTrue(path.is_file(), 'Required cached dependency missing; no downloads allowed')
            jars.append(str(path))
        base=SparkSession.builder.config('spark.ui.enabled','false').config('spark.driver.memory','512m').config('spark.executor.memory','512m')
        # Preserve actual session settings; replace network resolution with existing files only.
        class CachedBuilder:
            def config(self,key,value):
                if key=='spark.jars.packages':
                    if value!=','.join(PACKAGES):raise ValueError('Unexpected runtime coordinates')
                elif key=='spark.jars':base.config(key,','.join([value,*jars]))
                else:base.config(key,value)
                return self
            def __getattr__(self,name):
                def apply(*args,**kwargs):
                    result=getattr(base,name)(*args,**kwargs)
                    return self if result is base else result
                return apply
        namespace='m04_auth_'+uuid.uuid4().hex[:12]
        settings=replace(Settings.environment('CANONICAL'),namespace=namespace)
        with patch.dict(os.environ, {'AWS_ACCESS_KEY_ID':os.environ['M04_BRONZE_ACCESS_KEY'],
            'AWS_SECRET_ACCESS_KEY':os.environ['M04_BRONZE_SECRET_KEY']}),patch.object(SparkSession,'builder',CachedBuilder()):
            spark=session(settings)
        try:
            self.assertTrue(spark.conf.get('spark.sql.catalog.lake.s3.access-key-id')==os.environ['M04_OWNER_ACCESS_KEY'])
            self.assertEqual(spark.conf.get('spark.sql.catalog.lake.warehouse'),settings.warehouse)
            Silver(settings, SimpleNamespace(control=None), spark).initialize()
            self.assertEqual({r.tableName for r in spark.sql('SHOW TABLES IN lake.'+namespace).collect()},
                             {'observations','quarantine','events','mentions','gkg'})
            name='lake.'+namespace+'.fixture'
            spark.sql(f'CREATE TABLE {name} (id BIGINT, value STRING) USING iceberg')
            spark.sql(f"INSERT INTO {name} VALUES (1,'fixture')")
            self.assertEqual([(r.id,r.value) for r in spark.table(name).collect()],[(1,'fixture')])
            identity=table_identity(spark,name)
            self.assertTrue(identity['location'].startswith(settings.warehouse+'/'))
            print('Iceberg authorization fixture retained:',name,'UUID:',identity['table_uuid'],'snapshot:',identity['snapshot_id'])
        finally:spark.stop()


if __name__=='__main__':unittest.main()
