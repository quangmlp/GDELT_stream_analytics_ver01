"""Actual broker capture, process restart and recreation; only new fixture topics."""
import os,sys,json,time,uuid,subprocess,tempfile,unittest
from pathlib import Path
from confluent_kafka import TopicCollection
from confluent_kafka.admin import AdminClient,NewTopic
from ingestion.publisher import KafkaPublisher,KafkaSettings
from storage.publication import destination
from processing.streaming.runtime import validate_source
from processing.streaming.checkpoints import bind

@unittest.skipUnless(os.environ.get('RUN_TOPIC_NATIVE')=='1','Opt-in actual Kafka isolated topic lifecycle')
class TopicNativeTests(unittest.TestCase):
    def test_capture_restart_and_recreation(self):
        parent=Path('.local-data/audits/identity-fix-20261129');parent.mkdir(parents=True,exist_ok=True)
        root=Path(tempfile.mkdtemp(prefix='topic-',dir=parent)).resolve()
        prefix='identity-test-'+uuid.uuid4().hex[:12];names=[prefix+'.'+d for d in ('events','mentions','gkg')]
        admin=AdminClient({'bootstrap.servers':'localhost:9092'})
        for f in admin.create_topics([NewTopic(n,1,1) for n in names]).values():f.result(15)
        publisher=KafkaPublisher(KafkaSettings(topic_prefix=prefix))
        try:frozen=destination(publisher,'managed-one')
        finally:publisher.close()
        self.assertTrue(all(t['id']!='unavailable' for t in frozen['topics'].values()))
        contract={'bootstrap':'localhost:9092','cluster_id':frozen['cluster_id'],'initial_offsets':{n:{'0':0} for n in names},'destination':frozen}
        path=root/'contract.json';path.write_text(json.dumps(contract));bind(root/'checkpoint',contract)
        validate_source(contract,root/'checkpoint')
        code="import json,sys; from pathlib import Path; from processing.streaming.runtime import validate_source; p=Path(sys.argv[1]); validate_source(json.loads(p.read_text()),p.parent/'checkpoint')"
        subprocess.run([sys.executable,'-B','-c',code,str(path)],check=True)
        changed=json.loads(json.dumps(contract));changed['destination']['epoch']='managed-two'
        with self.assertRaises(ValueError):bind(root/'checkpoint',changed)
        name=names[0];original=frozen['topics'][name]['id']
        admin.delete_topics([name],operation_timeout=10)[name].result(15)
        deadline=time.monotonic()+30
        while name in admin.list_topics(timeout=10).topics:
            if time.monotonic()>deadline:raise TimeoutError('fixture deletion not visible')
            time.sleep(.3)
        admin.create_topics([NewTopic(name,1,1)])[name].result(15)
        while True:
            try:
                actual=str(admin.describe_topics(TopicCollection([name]),request_timeout=5)[name].result(10).topic_id)
                if actual!=original:break
            except Exception:
                if time.monotonic()>deadline:raise
            if time.monotonic()>deadline:raise TimeoutError('replacement ID not visible')
            time.sleep(.3)
        with self.assertRaisesRegex(ValueError,'incarnation'):validate_source(contract,root/'checkpoint')
        legacy=json.loads(json.dumps(contract));legacy['destination']['topics'][name]['id']='unavailable'
        with self.assertRaisesRegex(ValueError,'unbound'):validate_source(legacy,root/'checkpoint')
        (root/'result.json').write_text(json.dumps({'result':'PASS','contract':contract,'recreated_topic':name,'old_id':original,'new_id':actual,'checks':['actual capture','same-topic separate-process preflight','changed epoch binding rejected','recreated topic rejected with unchanged epoch','legacy unbound identity rejected'],'limitation':'Broker supports IDs: unsupported capability fallback is unit-tested, not simulated as native broker evidence; fixture topics retained'},indent=2))
        print('Native topic identity evidence:',root)
