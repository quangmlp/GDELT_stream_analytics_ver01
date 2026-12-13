"""Stage A contracts/guards. No assertion here is native cluster evidence."""
import argparse
from dataclasses import asdict
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from deployment.settings import example,validate,fingerprint
from deployment.kubernetes import render
from deployment.__main__ import job,owned
from deployment.stage_image import prepare
from ingestion.publisher.kafka import KafkaSettings
from ingestion.publisher.security import Security
from storage.spark_config import options


def configuration():
    c=example();c.update(context='test-context',kubernetes_version='1.34.1',storage_class='retained-csi',
        application_artifact='a'*64,kafka_cluster_id='abcdefghijklmnopqrstuv')
    c['images']={k:('registry.example/'+k+(':'+v if k!='application' else ':stage-a')+'@sha256:'+'b'*64)
                 for k,v in {'application':'', 'kafka':'3.9.1','postgres':'16.10-bookworm',
                 'seaweedfs':'4.53','clickhouse':'25.8.4.13','grafana':'12.2.0'}.items()}
    return c


class SecurityTests(unittest.TestCase):
    def setUp(self):
        self.t=tempfile.TemporaryDirectory();self.addCleanup(self.t.cleanup)
        self.file=Path(self.t.name)/'tls';self.file.write_text('not a real certificate; unit path validation only')
        self.env=patch.dict(os.environ,{},clear=True);self.env.start();self.addCleanup(self.env.stop)

    def test_local_default_unchanged_and_reports_have_no_security_fields(self):
        self.assertEqual(Security.environment().client(),{})
        self.assertEqual(set(asdict(KafkaSettings())),{'bootstrap_servers','topic_prefix','batch_size','delivery_timeout_ms'})
        self.assertEqual(KafkaSettings().producer_config()['acks'],'all')

    def test_deployment_rejects_plaintext(self):
        os.environ['GDELT_DEPLOYMENT']='1'
        with self.assertRaisesRegex(ValueError,'authenticated TLS'):Security.environment()

    def test_pem_python_and_spark_translation_verifies_names(self):
        s=Security(protocol='SSL',ca=str(self.file),certificate=str(self.file),key=str(self.file),keystore=str(self.file))
        self.assertTrue(s.client()['enable.ssl.certificate.verification'])
        self.assertEqual(s.client()['ssl.endpoint.identification.algorithm'],'https')
        self.assertEqual(s.spark()['kafka.ssl.keystore.type'],'PEM')
        self.assertNotIn('kafka.ssl.keystore.key',s.spark())
        self.assertNotIn('password',str(s.spark()))

    def test_missing_spark_keystore_rejected(self):
        with self.assertRaisesRegex(ValueError,'keystore'):
            Security(protocol='SSL',ca=str(self.file),certificate=str(self.file),key=str(self.file)).spark()

    def test_scram_escaping_and_repr(self):
        s=Security(protocol='SASL_SSL',ca=str(self.file),username='user"x',password='private\\token')
        self.assertIn('username="user\\"x"',s.spark()['kafka.sasl.jaas.config'])
        self.assertNotIn('private',repr(s));self.assertNotIn('user"x',repr(s))
        with self.assertRaises(ValueError):Security(protocol='SASL_SSL',ca=str(self.file),username='u',password='a\nb').client()

    def test_secret_file_not_literal_configuration(self):
        password=Path(self.t.name)/'password';password.write_text('private-password\n')
        os.environ.update(KAFKA_SECURITY_PROTOCOL='SASL_SSL',KAFKA_SSL_CA_LOCATION=str(self.file),
            KAFKA_SASL_USERNAME_FILE=str(password),KAFKA_SASL_PASSWORD_FILE=str(password))
        self.assertEqual(Security.environment().client()['sasl.password'],'private-password')


class SparkTests(unittest.TestCase):
    def test_defaults_and_protected_keys(self):
        with patch.dict(os.environ,{},clear=True):self.assertEqual(options(),{})
        with tempfile.TemporaryDirectory() as t:
            conf=Path(t)/'config';conf.write_text(json.dumps({'spark.sql.session.timeZone':'Other'}))
            with patch.dict(os.environ,{'GDELT_SPARK_CONF_FILE':str(conf)},clear=True):
                with self.assertRaisesRegex(ValueError,'protected'):options()

    def test_deployed_crypto_and_secret(self):
        with tempfile.TemporaryDirectory() as t:
            conf=Path(t)/'config';secret=Path(t)/'secret'
            conf.write_text(json.dumps({'spark.authenticate':True,'spark.network.crypto.enabled':True,
                'spark.network.crypto.saslFallback':False,'spark.network.crypto.authEngineVersion':'2','spark.driver.port':7090}))
            secret.write_text('a'*64+'\n')
            with patch.dict(os.environ,{'GDELT_DEPLOYMENT':'1','GDELT_SPARK_CONF_FILE':str(conf),'GDELT_SPARK_AUTH_SECRET_FILE':str(secret)},clear=True):
                self.assertEqual(options()['spark.authenticate.secret'],'a'*64)
                secret.write_text('a'*31+'\\')
                with self.assertRaises(ValueError):options()


class FoundationTests(unittest.TestCase):
    def test_fail_closed_template_and_mutable_images(self):
        with self.assertRaises(ValueError):validate(example())
        c=configuration();validate(c);c['images']['application']='registry.example/gdelt:latest'
        with self.assertRaisesRegex(ValueError,'digest'):validate(c)

    def test_persistent_private_distinct_workers_and_no_auto_driver_retry(self):
        c=configuration();r=render(c);items=r['foundation']['items']
        self.assertEqual(len([x for x in items if x['kind']=='PersistentVolumeClaim']),6)
        for x in items:
            if x['kind']=='Service':self.assertEqual(x['spec']['type'],'ClusterIP')
        workers=next(x for x in items if x['kind']=='StatefulSet' and x['metadata']['name']=='spark-workers')
        self.assertEqual(workers['spec']['replicas'],2)
        self.assertIn('requiredDuringSchedulingIgnoredDuringExecution',workers['spec']['template']['spec']['affinity']['podAntiAffinity'])
        for j in r['jobs'].values():
            self.assertEqual(j['spec']['backoffLimit'],0)
            self.assertEqual(j['spec']['podReplacementPolicy'],'Failed')
            self.assertEqual(j['spec']['template']['spec']['restartPolicy'],'Never')
        self.assertNotIn('hostPath',json.dumps(r))
        for mode in ('driver','prepare','ingestion','serving','probe'):
            self.assertIn({'name':'data','persistentVolumeClaim':{'claimName':'epoch'}},r['jobs'][mode]['spec']['template']['spec']['volumes'])

    def test_scratch_size_is_rendered_from_configuration(self):
        # M6 2026-12-12: a kubectl patch to 20Gi was reverted to 8Gi by update-image, which re-renders the
        # StatefulSet; the size must come from the configuration.
        def scratch(r,kind,name):
            item=next(x for x in r['foundation']['items'] if x['kind']==kind and x['metadata']['name']==name)
            return next(v['emptyDir']['sizeLimit'] for v in item['spec']['template']['spec']['volumes'] if v['name']=='scratch')
        c=configuration();r=render(c)
        self.assertEqual(scratch(r,'StatefulSet','spark-workers'),'8Gi')
        c['scratch']={'spark-worker':'20Gi'};validate(c);r=render(c)
        self.assertEqual(scratch(r,'StatefulSet','spark-workers'),'20Gi')
        self.assertEqual(scratch(r,'Deployment','spark-master'),'8Gi')
        self.assertEqual({v['emptyDir']['sizeLimit'] for j in r['jobs'].values()
                          for v in j['spec']['template']['spec']['volumes'] if v['name']=='scratch'},{'8Gi'})
        for bad in ({},{'kafka':'20Gi'},{'spark-worker':'20G'},{'spark-worker':'65Gi'},{'spark-worker':20},['20Gi']):
            c['scratch']=bad
            with self.assertRaises(ValueError):validate(c)

    def test_no_service_link_environment_injection(self):
        # Live GKE Stage A 2026-12-08: the injected SPARK_MASTER_PORT=tcp://IP:7077 (from the
        # spark-master Service) crashed the Standalone master. Docker kits inject no such variables.
        r=render(configuration())
        templates=[x['spec']['template'] for x in r['foundation']['items'] if x['kind'] in ('StatefulSet','Deployment')]
        templates+=[j['spec']['template'] for j in r['jobs'].values()]
        self.assertGreaterEqual(len(templates),15)
        for t in templates:
            self.assertIs(t['spec']['enableServiceLinks'],False,t['metadata']['labels'])

    def test_grafana_trusts_only_the_internal_ca_without_oversized_environment(self):
        # Live GKE Stage A 2026-12-08: the Stage A gdelt-trust bundle (144 public roots, 217 KB) exceeded
        # Linux's 128 KiB per-string limit when passed as GDELT_CA_CERT ("argument list too long").
        r=render(configuration())
        grafana=next(x for x in r['foundation']['items'] if x['kind']=='StatefulSet' and x['metadata']['name']=='grafana')
        env={e['name']:e for e in grafana['spec']['template']['spec']['containers'][0]['env']}
        self.assertEqual(env['GDELT_CA_CERT']['valueFrom']['secretKeyRef'],{'name':'gdelt-grafana-tls','key':'ca.crt'})
        for x in r['foundation']['items']+list(r['jobs'].values()):
            if 'template' in x.get('spec',{}):
                for cont in x['spec']['template']['spec']['containers']:
                    for e in cont.get('env',[]):
                        ref=e.get('valueFrom',{}).get('secretKeyRef',{})
                        self.assertNotEqual((ref.get('name'),ref.get('key')),('gdelt-trust','ca-bundle.crt'))

    def test_dns_policy_allows_nodelocal_dns_cache(self):
        # Live GKE Stage A 2026-12-08: with NodeLocal DNSCache, a kube-dns-only rule dropped all lookups.
        r=render(configuration())
        policy=next(x for x in r['foundation']['items'] if x['kind']=='NetworkPolicy' and x['metadata']['name']=='gdelt-dns')
        (rule,)=policy['spec']['egress'];(peer,)=rule['to']
        self.assertEqual(peer['namespaceSelector'],{'matchLabels':{'kubernetes.io/metadata.name':'kube-system'}})
        self.assertEqual(peer['podSelector'],{'matchExpressions':[{'key':'k8s-app','operator':'In','values':['kube-dns','node-local-dns']}]})
        self.assertEqual(sorted((p['port'],p['protocol']) for p in rule['ports']),[(53,'TCP'),(53,'UDP')])

    def test_workers_reconnect_to_the_configured_master_name(self):
        # Live GKE 2026-12-08: after the master pod was replaced, workers retried the old pod IP for ~14 min
        # ("All masters are unresponsive! Giving up.") because Spark reconnects to the advertised address.
        r=render(configuration())
        workers=next(x for x in r['foundation']['items'] if x['kind']=='StatefulSet' and x['metadata']['name']=='spark-workers')
        env={e['name']:e.get('value') for e in workers['spec']['template']['spec']['containers'][0]['env']}
        self.assertEqual(env['SPARK_WORKER_OPTS'],'-Dspark.worker.preferConfiguredMasterAddress=true')
        master=next(x for x in r['foundation']['items'] if x['kind']=='Deployment' and x['metadata']['name']=='spark-master')
        self.assertNotIn('SPARK_WORKER_OPTS',{e['name'] for e in master['spec']['template']['spec']['containers'][0]['env']})

    def test_namespace_and_spark_identity_bindings(self):
        c=configuration();r=render(c)
        ns=r['foundation']['items'][0]
        self.assertEqual(ns['metadata']['annotations']['gdelt.io/config-sha256'],fingerprint(c))
        self.assertEqual(r['jobs']['driver']['spec']['template']['metadata']['labels']['app.kubernetes.io/component'],'driver')
        with patch('deployment.__main__.kube',return_value={'metadata':{'labels':{'gdelt.io/deployment':'foreign'}}}):
            with self.assertRaisesRegex(ValueError,'another deployment'):owned(c)

    def test_driver_create_only_and_unresolved_jobs_block(self):
        c=configuration();args=argparse.Namespace(execute=True)
        with patch('deployment.__main__.owned'),patch('deployment.__main__.kube',return_value={'status':{'failed':1}}) as k:
            with self.assertRaisesRegex(ValueError,'unresolved'):job(c,'driver',args)
            self.assertFalse(any(call.args[1][0] in ('delete','apply','create') for call in k.call_args_list))
        with patch('deployment.__main__.owned'),patch('deployment.__main__.kube',return_value=None) as k:
            job(c,'driver',args)
            self.assertEqual(k.call_args.args[1],['create','-f','-','-o','json'])

    def test_source_overlay_preserves_parent_and_pins(self):
        import re
        from deployment.stage_image import FRONTEND,FRONTEND_PATTERN
        from git_fixtures import clean_clone
        with tempfile.TemporaryDirectory() as t:
            out=Path(t)/'context';result=prepare('registry.example/a1@sha256:'+'c'*64,out,root=clean_clone(t))
            self.assertEqual(len(result['artifact']),64)
            recipe=(out/'Dockerfile').read_text()
            self.assertIn('python -m deployment.runtime verify',recipe)
            self.assertIn('--network=none',recipe)
            self.assertNotIn('pip install',recipe)
            self.assertFalse((out/'source/.local-data').exists())
            # Frontend pinned by the verified registry digest; no host paths or undeclared inputs.
            self.assertEqual(recipe.splitlines()[0],'# syntax='+FRONTEND)
            self.assertRegex(FRONTEND,'^'+FRONTEND_PATTERN+'$')
            self.assertEqual(FRONTEND,'docker/dockerfile:1.7@sha256:a57df69d0ea827fb7266491f2813635de6f17269be881f696fbfdf2d83dda33e')
            self.assertEqual(re.findall(r'^FROM (\S+)$',recipe,re.M),['registry.example/a1@sha256:'+'c'*64])
            for forbidden in ('.venv','/home/','ADD ','pip ','curl ','wget ','apt-get','--network=host'):
                self.assertNotIn(forbidden,recipe)
            self.assertEqual(re.findall(r'^COPY (.+)$',recipe,re.M),['source/ /opt/gdelt/','stage-source.json /opt/a1/stage-source.json'])
            self.assertEqual((out/'.dockerignore').read_text(),'*\n!source/\n!source/**\n!stage-source.json\n!Dockerfile\n')
        with self.assertRaisesRegex(ValueError,'Pinned A1 parent'):prepare('registry.example/a1:latest',Path(t)/'other')


class CertificateTests(unittest.TestCase):
    """Real OpenSSL checks with ephemeral test-only certificates, no services."""
    def test_correct_identity_and_wrong_key(self):
        import subprocess
        from deployment.certificates import validate as validate_certificates
        def openssl(*args):
            subprocess.run(['openssl',*map(str,args)],check=True,stdout=subprocess.PIPE,stderr=subprocess.PIPE)
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);ca=root/'ca.pem';cakey=root/'ca.key'
            openssl('req','-x509','-newkey','ec','-pkeyopt','ec_paramgen_curve:P-256','-nodes',
                '-keyout',cakey,'-out',ca,'-days','2','-subj','/CN=TEST-ONLY-CA','-addext','basicConstraints=critical,CA:TRUE')
            trust=root/'gdelt-trust';trust.mkdir();(trust/'ca-bundle.crt').write_bytes(ca.read_bytes())
            c=configuration();domain=f'{c["namespace"]}.svc.{c["cluster_dns"]}'
            for role in ('postgres','s3','clickhouse','grafana','kafka-server','kafka-producer','kafka-consumer','kafka-initializer'):
                folder=root/('gdelt-'+role+'-tls');folder.mkdir()
                cn={'kafka-server':'gdelt-kafka','kafka-producer':'gdelt-producer','kafka-consumer':'gdelt-consumer','kafka-initializer':'gdelt-initializer'}.get(role,role)
                names={'s3':['seaweedfs'],'kafka-server':['kafka','kafka-0.kafka-headless']}.get(role,[role])
                san=','.join('DNS:'+name+'.'+domain for name in names)
                openssl('req','-new','-newkey','ec','-pkeyopt','ec_paramgen_curve:P-256','-nodes','-keyout',folder/'tls.key',
                    '-out',folder/'request','-subj','/CN='+cn,'-addext','subjectAltName='+san)
                openssl('x509','-req','-in',folder/'request','-CA',ca,'-CAkey',cakey,'-CAcreateserial',
                    '-days','2','-copy_extensions','copy','-out',folder/'tls.crt')
                (folder/'ca.crt').write_bytes(ca.read_bytes())
            self.assertEqual(validate_certificates(root,c)['tls_files'],'VALID')
            (root/'gdelt-kafka-consumer-tls/tls.key').write_bytes((root/'gdelt-kafka-producer-tls/tls.key').read_bytes())
            with self.assertRaisesRegex(ValueError,'does not match'):validate_certificates(root,c)

if __name__=='__main__':unittest.main()
