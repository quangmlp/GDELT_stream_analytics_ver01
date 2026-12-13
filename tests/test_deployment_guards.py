"""Control-plane safety tests; synthetic API/SQL replies are not native evidence."""
import argparse
import base64
import copy
import json
import io
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch,Mock,MagicMock
from test_deployment_foundation import configuration
from deployment.__main__ import preflight,job,secrets,main
from deployment.settings import cpu,memory,SECRET_KEYS
from deployment.initialize import initialize
from git_fixtures import clean_clone,git


class GuardTests(unittest.TestCase):
    def test_lineage_parent_is_the_recorded_qualified_a1(self):
        from deployment.qualify_kafka import PARENT_IMAGE
        record=json.loads(Path('deployment/images/a1-qualified-inputs.json').read_text())
        self.assertEqual(PARENT_IMAGE,'gdelt-driver@'+record['image']['id'])

    def test_negative_probe_retains_async_client_until_future_finishes(self):
        import weakref
        from confluent_kafka import KafkaException,KafkaError
        from deployment.qualify_kafka import negative_metadata
        class Client:
            def __init__(self,*a,**kw):pass
            def describe_topics(self,*a,**kw):
                ref=weakref.ref(self)
                def result(timeout):
                    if ref() is None:raise AssertionError('Admin client destroyed before future completion')
                    raise KafkaException(KafkaError(KafkaError.TOPIC_AUTHORIZATION_FAILED))
                return {'test':type('Future',(),{'result':staticmethod(result)})()}
        with patch('confluent_kafka.admin.AdminClient',Client):
            value=negative_metadata(Mock(client=lambda:{}),'broker:9093','test',KafkaError.TOPIC_AUTHORIZATION_FAILED)
        self.assertEqual(value['error_code'],KafkaError.TOPIC_AUTHORIZATION_FAILED)

    def test_acl_readiness_requires_all_bindings_observed_on_broker(self):
        from deployment.initialize import kafka_acls,wait_acls
        bindings=kafka_acls(configuration());future=Mock()
        future.result.side_effect=[bindings[:-1],bindings]
        admin=Mock();admin.describe_acls.return_value=future
        with patch('time.sleep') as sleep:wait_acls(admin,bindings)
        self.assertEqual(admin.describe_acls.call_count,2)
        sleep.assert_called_once()

    def test_local_build_verifies_exact_parent_and_child_layer_ancestry(self):
        from deployment.qualify_kafka import verify_lineage,PARENT_IMAGE
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);before=root/'before';after=root/'after';child=root/'child'
            parent={'id':PARENT_IMAGE.split('@')[1],'layers':['parent-layer']}
            before.write_text(json.dumps(parent));after.write_text(json.dumps(parent))
            child.write_text(json.dumps({'id':'new-image','layers':['parent-layer','new-source-layer']}))
            self.assertEqual(verify_lineage(before,after,child)['result'],'PASS')
            child.write_text(json.dumps({'id':'wrong-image','layers':['foreign-layer','new-source-layer']}))
            with self.assertRaisesRegex(ValueError,'exact qualified parent'):verify_lineage(before,after,child)
            after.write_text(json.dumps({**parent,'id':'changed'}))
            with self.assertRaisesRegex(ValueError,'changed during build'):verify_lineage(before,after,child)

    def test_isolated_native_kit_uses_exact_local_images_and_no_host_ports(self):
        from deployment.qualify_kafka import prepare,transport_record,PARENT_IMAGE,KAFKA_IMAGE
        from deployment.kubernetes import kafka_files,render
        from deployment.initialize import kafka_acls
        import subprocess
        with tempfile.TemporaryDirectory() as tmp:
            repository=clean_clone(tmp)
            output=Path(tmp)/'native-kit';result=prepare(output,root=repository)
            plan=json.loads((output/'fixture/fixture.json').read_text())
            self.assertEqual(plan['parent_image'],PARENT_IMAGE)
            self.assertEqual(plan['kafka_image'],KAFKA_IMAGE)
            self.assertEqual(result['state'],'PREPARED_NOT_EXECUTED')
            self.assertTrue(plan['run_id'].startswith('gdelt-a4-'))
            key,value=transport_record(plan['run_id']);row=json.loads(value)
            self.assertEqual(key,b'123456789')
            self.assertEqual(row['envelope_version'],'gdelt-kafka-v1')
            self.assertEqual(row['record']['source_id'],row['file_version_id'])
            self.assertEqual((output/'fixture/config/server.properties').read_text(),kafka_files(plan['configuration'])['server.properties'])
            self.assertFalse((output/'fixture/trusted.key').exists())
            self.assertTrue((output/'issuers/trusted.key').exists())
            script=(output/'run-native.sh').read_text()
            subprocess.run(['bash','-n',str(output/'run-native.sh')],check=True)
            self.assertIn('docker network create --internal',script)
            self.assertIn('--pull=false --network=none',script)
            self.assertIn('verify-lineage --before',script)
            record=json.loads((Path(repository)/'deployment/images/a1-qualified-inputs.json').read_text())
            locator=next(t for t in record['image']['tags'] if t.startswith('gdelt-driver:'))
            self.assertIn('FROM '+locator,(output/'image-context/Dockerfile').read_text())
            self.assertIn('"$application_id" python -m deployment.qualify_kafka native',script)
            self.assertNotIn('docker push',script)
            self.assertNotIn('--publish',script)
            self.assertNotIn('docker compose',script)
            self.assertNotIn('dst=/opt/gdelt',script)
            broker_cm=next(x for x in render(configuration())['foundation']['items'] if x['kind']=='ConfigMap' and x['metadata']['name']=='gdelt-kafka')
            self.assertEqual(broker_cm['data'],kafka_files(configuration()))
            bindings=kafka_acls(plan['configuration'])
            self.assertEqual(len(bindings),14)
            self.assertTrue(all(x.principal in ('User:gdelt-producer','User:gdelt-consumer') for x in bindings))
            cluster=next(x for x in bindings if x.name=='kafka-cluster')
            self.assertEqual(cluster.restype_int,4)
            self.assertEqual(cluster.operation_int,12)
            self.assertEqual(cluster.principal,'User:gdelt-producer')
            with self.assertRaises(FileExistsError):prepare(output,root=repository)

    def test_source_snapshot_requires_no_registry_or_image_rebuild(self):
        from deployment.stage_image import snapshot
        with tempfile.TemporaryDirectory() as tmp:
            repository=clean_clone(tmp)
            output=Path(tmp)/'snapshot';result=snapshot(output,root=repository)
            manifest=json.loads((output/'stage-source.json').read_text())
            self.assertIsNone(manifest['parent_image'])
            self.assertEqual(result['state'],'SOURCE_FROZEN_IMAGE_BUILD_PENDING')
            record=json.loads((Path(repository)/'deployment/images/a1-qualified-inputs.json').read_text())
            self.assertEqual(manifest['qualified_parent_local_identity']['id'],record['image']['id'])
            self.assertFalse((output/'Dockerfile').exists())
            self.assertTrue((output/'source/deployment/node.py').is_file())
            self.assertFalse((output/'source/.local-data').exists())
            self.assertEqual(manifest['source']['revision'],git(repository,'rev-parse','HEAD'))
            with self.assertRaises(FileExistsError):snapshot(output,root=repository)
            (repository/'deployment/scratch_module.py').write_text('VALUE = 1\n')
            with self.assertRaisesRegex(ValueError,'scratch_module.py'):snapshot(Path(tmp)/'dirty',root=repository)
            self.assertFalse((Path(tmp)/'dirty').exists())
            from deployment.qualify_kafka import prepare as kafka_kit
            with self.assertRaisesRegex(ValueError,'scratch_module.py'):kafka_kit(Path(tmp)/'dirty-kit',root=repository)
            self.assertFalse((Path(tmp)/'dirty-kit').exists())

    def test_exact_provider_version_is_configurable_and_build_drift_rejected(self):
        from deployment.settings import validate
        c=configuration()
        for version in ('1.34.1-eks-example','1.34.1-gke.100','1.34.1+build.1'):
            c['kubernetes_version']=version;validate(c)
        c['kubernetes_version']='1.34.1+build.1'
        with patch('deployment.__main__.shutil.which',return_value='/kubectl'),\
                patch('deployment.__main__.kube',return_value={'serverVersion':{'gitVersion':'v1.34.1+build.2'}}):
            with self.assertRaisesRegex(ValueError,'version differs'):preflight(c,True)

    def test_staging_refuses_foreign_configmap_and_unresolved_preparation(self):
        c=configuration()
        with tempfile.TemporaryDirectory() as tmp:
            cfg=Path(tmp)/'deployment.json';cfg.write_text(json.dumps(c))
            contract=Path(tmp)/'contract.json';contract.write_text('{}')
            for scenario in ('foreign','mutable','prepare-active'):
                def reply(config,args,**kw):
                    if args[:3]==['get','job','gdelt-prepare'] and scenario=='prepare-active':return {'status':{'active':1}}
                    if args[1]=='configmap':return {'metadata':{'labels':{'gdelt.io/deployment':
                        'foreign' if scenario=='foreign' else c['deployment_id']}},
                        'immutable':scenario!='mutable','data':{'contract.json':'{}'}}
                    return None
                with self.subTest(scenario=scenario),patch('deployment.__main__.owned'),\
                        patch('deployment.contract.validate'),patch('deployment.__main__.kube',side_effect=reply) as api,\
                        patch('sys.stderr',new_callable=io.StringIO),self.assertRaises(SystemExit):
                    main(['--config',str(cfg),'stage-contract','--contract',str(contract),'--execute'])
                self.assertFalse(any(call.args[1][0]=='create' for call in api.call_args_list))

    def test_ingestion_destination_is_injected_and_global_options_cannot_bypass_it(self):
        c=configuration()
        for mode in ('incremental','replay'):
            args=argparse.Namespace(execute=False,arguments=['--',mode])
            plan=job(c,'ingestion',args)
            actual=plan['job']['spec']['template']['spec']['containers'][0]['args']
            self.assertEqual(actual,[mode,'--bootstrap-servers',
                f'kafka.{c["namespace"]}.svc.{c["cluster_dns"]}:9093','--topic-prefix',c['topic_prefix']])
        for extra in (['--details','incremental'],['incremental','--bootstrap-servers=foreign:9092'],
                      ['historical','--root','/foreign']):
            with self.subTest(arguments=extra),self.assertRaises(ValueError):
                job(c,'ingestion',argparse.Namespace(execute=False,arguments=extra))

    def test_full_contract_accepts_existing_shape_and_rejects_binding_drift(self):
        from deployment.contract import validate
        c=configuration();topic=c['topic_prefix']+'.events'
        value={'schema':'m06-checkpoint-v1','artifact':c['application_artifact'],
            'batch_id':'test-batch','query_epoch':'test-epoch',
            'bootstrap':f'kafka.{c["namespace"]}.svc.{c["cluster_dns"]}:9093',
            'cluster_id':c['kafka_cluster_id'],'silver_namespace':'cloud_silver','gold_namespace':'cloud_gold',
            'publications':{},'ends':['2026-01-01T00:00:00+00:00'],'as_of':'2026-01-01T00:00:00+00:00',
            'initial_offsets':{topic:{str(p):0 for p in range(3)}},
            'destination':{'cluster_id':c['kafka_cluster_id'],'epoch':'managed-test-epoch',
                'topics':{topic:{'id':'unavailable','partitions':[0,1,2]}}}}
        self.assertEqual(validate(c,value),value)
        for key,wrong in [('artifact','f'*64),('bootstrap','foreign:9093'),('cluster_id','foreign')]:
            changed=copy.deepcopy(value);changed[key]=wrong
            with self.subTest(field=key),self.assertRaises(ValueError):validate(c,changed)
        changed=copy.deepcopy(value);changed['destination']['epoch']=''
        with self.assertRaises(ValueError):validate(c,changed)
        changed=copy.deepcopy(value);changed['initial_offsets'][topic]['0']=-1
        with self.assertRaises(ValueError):validate(c,changed)

    def test_secret_rerun_reuses_identical_values_and_rejects_rotation(self):
        c=configuration()
        with tempfile.TemporaryDirectory() as tmp:
            for name,keys in SECRET_KEYS.items():
                folder=Path(tmp)/name;folder.mkdir()
                for key in keys:
                    p=folder/key;p.write_text('test-only-credential');p.chmod(0o600)
            installed={};writes=[]
            def reply(config,args,body=None,**kw):
                if args[0]=='get':return installed.get(args[2])
                self.assertEqual(args[0],'create');writes.append(body)
                installed[body['metadata']['name']]=copy.deepcopy(body)
                return body
            with patch('deployment.certificates.validate'),patch('deployment.__main__.owned'),patch('deployment.__main__.kube',side_effect=reply):
                result=secrets(c,tmp,True)
                self.assertEqual(len(writes),len(SECRET_KEYS)+1)
                secrets(c,tmp,True)
                self.assertEqual(len(writes),len(SECRET_KEYS)+1)
                self.assertNotIn('test-only-credential',json.dumps(result))
                self.assertTrue(all(x['immutable'] for x in writes))
                installed['gdelt-canonical']['data']['password']=base64.b64encode(b'different').decode()
                with self.assertRaisesRegex(ValueError,'rotation/adoption refused'):secrets(c,tmp,True)
                self.assertEqual(len(writes),len(SECRET_KEYS)+1)

    def test_preflight_owned_rerun_does_not_double_count_but_rejects_overlap(self):
        from deployment.settings import fingerprint
        c=configuration();pods=[]
        for role,node in [('spark-worker','a'),('spark-worker','b'),('driver','c'),('spark-master','c'),
                          ('postgres','c'),('seaweedfs','c'),('kafka','c'),('clickhouse','c'),('grafana','c')]:
            pods.append({'metadata':{'namespace':c['namespace'],'labels':{
                'gdelt.io/deployment':c['deployment_id'],'app.kubernetes.io/component':role}},
                'spec':{'nodeName':node,'containers':[{'resources':c['resources'][role]}]},'status':{'phase':'Running'}})
        def reply(config,args,**kw):
            if args[0]=='version':return {'serverVersion':{'gitVersion':'v1.34.1'}}
            if args[1]=='storageclass':return {'reclaimPolicy':'Retain'}
            if args[1]=='nodes':return {'items':[{'metadata':{'name':n,'labels':{'gdelt.io/pool':pool}},
                'spec':{},'status':{'allocatable':{'cpu':'2' if pool=='compute' else '7','memory':'6Gi' if pool=='compute' else '15Gi'},
                'conditions':[{'type':'Ready','status':'True'}]}} for n,pool in [('a','compute'),('b','compute'),('c','services')]]}
            if args[1]=='pods':return {'items':pods}
            if args[1]=='namespace':return {'metadata':{'labels':{'gdelt.io/deployment':c['deployment_id']},
                'annotations':{'gdelt.io/config-sha256':fingerprint(c)}}}
            raise AssertionError(args)
        with patch('deployment.__main__.shutil.which',return_value='/kubectl'),patch('deployment.__main__.kube',side_effect=reply):
            self.assertEqual(set(preflight(c,True)['worker_nodes']),{'a','b'})
            pods[0]['spec']['overhead']={'memory':'1Mi'}
            with self.assertRaisesRegex(ValueError,'exceed frozen resource profile'):preflight(c,True)
            del pods[0]['spec']['overhead']
            pods.append(copy.deepcopy(pods[2]))
            with self.assertRaisesRegex(ValueError,'overlapping'):preflight(c,True)

    def test_incomplete_contract_is_not_permanently_staged(self):
        from deployment.contract import validate
        c=configuration()
        with self.assertRaisesRegex(ValueError,'Incomplete'):validate(c,{'schema':'m06-checkpoint-v1','artifact':c['application_artifact']})

    def test_topic_names_preserve_existing_publisher_contract(self):
        from deployment.initialize import topics
        from ingestion.publisher.kafka import KafkaSettings
        c=configuration();settings=KafkaSettings(topic_prefix=c['topic_prefix'])
        self.assertEqual(topics(c),[settings.topic_prefix+'.'+dataset for dataset in ('events','mentions','gkg')])

    def test_node_quantities(self):
        self.assertEqual(cpu('0.5'),.5);self.assertEqual(cpu('500m'),.5)
        self.assertEqual(memory('1048576Ki'),1024**3);self.assertEqual(memory('1G'),1000000000)

    def test_preflight_accounts_for_existing_requested_resources(self):
        c=configuration()
        def reply(config,args,**kw):
            if args[0]=='version':return {'serverVersion':{'gitVersion':'v1.34.1'}}
            if args[1]=='storageclass':return {'reclaimPolicy':'Retain'}
            if args[1]=='nodes':
                return {'items':[{'metadata':{'name':name,'labels':{'gdelt.io/pool':pool}},'spec':{},'status':{
                    'allocatable':{'cpu':'4' if pool=='compute' else '8','memory':'16Gi' if pool=='compute' else '32Gi'},
                    'conditions':[{'type':'Ready','status':'True'}]}} for name,pool in [('a','compute'),('b','compute'),('c','services')]]}
            if args[1]=='pods':
                return {'items':[{'spec':{'nodeName':'a','containers':[{'resources':{'requests':{'cpu':'3','memory':'14Gi'}}}]},'status':{'phase':'Running'}}]}
            raise AssertionError(args)
        with patch('deployment.__main__.shutil.which',return_value='/kubectl'),patch('deployment.__main__.kube',side_effect=reply):
            with self.assertRaisesRegex(ValueError,'Insufficient'):preflight(c,True)

    def test_serving_cannot_run_before_successful_m06_job(self):
        with patch('deployment.__main__.owned'),patch('deployment.__main__.kube',return_value=None) as k:
            with self.assertRaisesRegex(ValueError,'M06 must complete'):job(configuration(),'serving',argparse.Namespace(execute=True,arguments=['publish']))
            self.assertFalse(any(x.args[1][0]=='create' for x in k.call_args_list))

    def test_initializer_ready_rerun_is_read_only_and_partial_state_blocks(self):
        c=configuration()
        for state in ('READY','INITIALIZING'):
            pg=Mock();queries=[]
            def execute(sql,*args):
                queries.append(str(sql));r=Mock()
                if 'pg_try_advisory_lock' in str(sql):r.fetchone.return_value=(True,)
                elif 'to_regclass' in str(sql):r.fetchone.return_value=('gdelt_deployment.installation',)
                else:
                    from deployment.settings import fingerprint
                    r.fetchone.return_value=(c['deployment_id'],fingerprint(c),state)
                return r
            pg.execute.side_effect=execute
            with patch('deployment.initialize.dsn',return_value='not-a-real-dsn'),patch('psycopg.connect',return_value=pg),patch('deployment.initialize.health',return_value={'state':'HEALTHY'}) as health:
                if state=='READY':initialize(c);health.assert_called_once_with(c,admin=True)
                else:
                    with self.assertRaisesRegex(ValueError,'Interrupted'):initialize(c)
                    health.assert_not_called()
            self.assertFalse(any(any(v in x for v in ('CREATE ','ALTER ','UPDATE ','INSERT ','DELETE ')) for x in queries))
            pg.close.assert_called_once()

    def test_check_fresh_storage_refuses_sql_state_before_creating_object_client(self):
        from deployment.initialize import check_fresh_storage
        pg=Mock();pg.execute.return_value.fetchone.return_value=(1,);factory=Mock()
        with self.assertRaisesRegex(ValueError,'Existing SQL state'):check_fresh_storage(pg,factory)
        factory.assert_not_called()
        pg.execute.return_value.fetchone.return_value=None
        factory.return_value.client.list_buckets.return_value={'Buckets':[{'Name':'foreign'}]}
        with self.assertRaisesRegex(ValueError,'Object service is not empty'):check_fresh_storage(pg,factory)
        factory.return_value.client.list_buckets.return_value={'Buckets':[]}
        self.assertIs(check_fresh_storage(pg,factory),factory.return_value)

    def test_initialize_storage_keeps_canonical_order_and_region_handling(self):
        from deployment import initialize as module
        for region,constraint in (('us-east-1',None),('eu-west-1','eu-west-1')):
            c=configuration();c['region']=region;calls=[]
            class Database:
                def __init__(self,dsn):self.dsn=dsn
                def execute(self,statement):calls.append(('db',self.dsn,str(statement)))
                def __enter__(self):return self
                def __exit__(self,*a):return False
            pg=Mock();pg.execute.side_effect=lambda statement:calls.append(('admin',statement.as_string(None)))
            obj=Mock();obj.client.create_bucket.side_effect=lambda **k:calls.append(('bucket',k))
            control=Mock();control.initialize.side_effect=lambda:calls.append(('control.initialize',))
            with patch.object(module,'dsn',lambda c,role,database='control':role+'/'+database),\
                 patch.object(module,'read',lambda path:'secret-for-'+path.split('/')[3]),\
                 patch('psycopg.connect',lambda dsn,**k:Database(dsn)),patch('storage.control.Control',lambda dsn:control):
                module.initialize_storage(c,pg,obj)
            admin=[x[1] for x in calls if x[0]=='admin']
            self.assertEqual([x.split()[2] for x in admin[:6]],['"m04_control"','"m04_catalog"','"m04_ingestion"','"m04_canonical"','"m04_worker"','"m04_readonly"'])
            self.assertIn("PASSWORD 'secret-for-control-owner'",admin[0])
            order=[x[0] if x[0]!='db' else 'db:'+x[1] for x in calls]
            self.assertLess(order.index('admin'),order.index('db:postgres-admin/control'))
            self.assertLess(max(i for i,x in enumerate(order) if x=='db:postgres-admin/iceberg' and 'DEFAULT PRIVILEGES' in calls[i][2]),order.index('control.initialize'))
            grants=[x for x in calls if x[0]=='db' and 'GRANT USAGE ON SCHEMA m04' in x[2]]
            self.assertEqual(len(grants),1);self.assertGreater(calls.index(grants[0]),order.index('control.initialize'))
            buckets=[x[1] for x in calls if x[0]=='bucket']
            self.assertEqual([b['Bucket'] for b in buckets],list(module.BUCKETS))
            self.assertTrue(all(b.get('CreateBucketConfiguration',{}).get('LocationConstraint')==constraint for b in buckets))
            self.assertEqual(order[-3:],['bucket']*3)

    def test_initializer_reuses_storage_helpers_in_original_position(self):
        from deployment import initialize as module
        c=configuration();events=[]
        pg=MagicMock()
        def execute(statement,*a):
            text=str(statement);events.append(('sql',text));r=Mock()
            r.fetchone.return_value=(True,) if 'advisory' in text else (None,)
            return r
        pg.execute.side_effect=execute
        admin=Mock();admin.list_topics.side_effect=lambda **k:(events.append(('kafka_check',)),Mock(cluster_id=c['kafka_cluster_id'],topics={}))[1]
        admin.create_topics.side_effect=lambda t:(events.append(('topics',)),{})[1]
        admin.create_acls.side_effect=lambda b:(events.append(('acls',)),{})[1]
        client=Mock();client.query.side_effect=lambda q:(events.append(('clickhouse_check',)),[])[1]
        with patch.object(module,'dsn',lambda *a,**k:'dsn'),patch('psycopg.connect',return_value=pg),\
             patch.object(module,'check_fresh_storage',side_effect=lambda p,f:events.append(('fresh_storage',)) or Mock()),\
             patch.object(module,'initialize_storage',side_effect=lambda *a:events.append(('initialize_storage',))),\
             patch.object(module,'kafka',return_value=admin),patch.object(module,'wait_acls',lambda a,b:events.append(('wait_acls',))),\
             patch.object(module,'health',side_effect=lambda c,admin=False:events.append(('health',admin))),\
             patch.object(module,'replace',lambda s,**k:s),patch('serving.clickhouse.client.Client',return_value=client),\
             patch('serving.config.Settings.environment',return_value=Mock()),\
             patch('serving.clickhouse.schema.initialize',side_effect=lambda s:events.append(('serving_init',))),\
             patch('storage.config.Settings.environment',return_value=Mock()):
            module.initialize(c)
        names=[e[0] if e[0]!='sql' else ('marker' if "'INITIALIZING'" in str(e) or 'INSERT INTO gdelt_deployment' in e[1] else
               'ready' if "SET state='READY'" in e[1] else 'sql') for e in events]
        names=[n for n in names if n!='sql']
        self.assertEqual(names,['fresh_storage','kafka_check','clickhouse_check','marker','initialize_storage',
                                'topics','acls','wait_acls','serving_init','health','ready'])

    def test_health_uses_shared_storage_health(self):
        from deployment import initialize as module
        with patch.object(module,'storage_health',side_effect=RuntimeError('storage checked first')) as shared:
            with self.assertRaisesRegex(RuntimeError,'storage checked first'):module.health(configuration(),admin=True)
            shared.assert_called_once()
            self.assertTrue(shared.call_args.kwargs['admin'])

    def test_s3_identities_reuse_storage_role_policy(self):
        from deployment.settings import s3_identities
        from storage.prepare import SCOPES
        keys={role:('access-'+role,'secret-'+role) for role in SCOPES}
        value=s3_identities(keys)
        self.assertEqual([x['name'] for x in value['identities']],[r.lower() for r in SCOPES])
        self.assertEqual(value['identities'][0],{'name':'admin','credentials':[{'accessKey':'access-ADMIN','secretKey':'secret-ADMIN'}],'actions':SCOPES['ADMIN']})
        with self.assertRaisesRegex(ValueError,'every object-storage role'):s3_identities({'ADMIN':('a','b')})


if __name__=='__main__':unittest.main()
