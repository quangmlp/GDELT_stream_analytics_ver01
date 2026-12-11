"""Real isolated Kafka/Spark/checkpoint experiment, without canonical writes."""
from ingestion.publisher.security import client_config
import json
import sys
import time
import uuid
from pathlib import Path

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from storage.config import Settings
from storage.local import atomic_json, now
from storage.manifests import artifact
from .streaming.checkpoints import bind
from .streaming.job import spark_session, start


def run(directory, bootstrap, ivy, phase):
    root = Path(directory).resolve()
    root.mkdir(parents=True, exist_ok=True)
    begun = time.monotonic()
    stamp = now()
    admin = AdminClient(client_config(bootstrap))
    manifest = root / 'input.json'
    if phase == 1:
        if manifest.exists():
            raise ValueError('Use phase 2 to resume an existing spike')
        topic = 'p3-spike-' + uuid.uuid4().hex[:12]
        admin.create_topics([NewTopic(topic, 3, 1)])[topic].result(15)
        contract = {'schema': 'm06-checkpoint-v1', 'query_epoch': uuid.uuid4().hex,
                    'bootstrap': bootstrap, 'cluster_id': admin.list_topics(timeout=10).cluster_id,
                    'artifact': artifact()[1], 'initial_offsets': {topic: {str(p): 0 for p in range(3)}}}
        from ingestion.publisher.kafka import topic_ids
        contract['destination'] = {'epoch': contract['query_epoch'], 'cluster_id': contract['cluster_id'],
            'topics': {topic: {'id': topic_ids(admin, [topic])[topic], 'partitions': [0, 1, 2]}}}
        atomic_json(manifest, contract)
    else:
        contract = json.loads(manifest.read_text())
        topic = next(iter(contract['initial_offsets']))
        if contract['artifact'] != artifact()[1]:
            raise ValueError('Spike code changed between checkpoint phases')
    checkpoint = root / 'checkpoint'
    from .streaming.runtime import validate_source
    validate_source(contract, checkpoint)
    # Intentionally test incompatible binding before starting any Spark job.
    bind(checkpoint, contract)
    try:
        bind(checkpoint, {**contract, 'query_epoch': 'wrong'})
    except ValueError:
        rejected = True
    else:
        raise AssertionError('Incompatible checkpoint accepted')
    producer = Producer({**client_config(bootstrap), 'acks': 'all'})
    receipts = []
    for partition in range(3):
        for n in range(4):
            producer.produce(topic, partition=partition, value=f'{phase}:{partition}:{n}'.encode(),
                             on_delivery=lambda err,msg: receipts.append((str(err) if err else None,msg.partition(),msg.offset())))
    if producer.flush(15) or len(receipts) != 12 or any(r[0] for r in receipts):
        raise RuntimeError('Spike publication incomplete')
    atomic_json(root / f'phase{phase}-producer.json', {'receipts': receipts})
    spark = spark_session(Settings.environment('CANONICAL'), ivy)
    batches = []
    try:
        def handle(frame, plan):
            rows = frame.select('topic','partition','offset','value').collect()  # 12-row spike only
            expected = set(range(4*(phase-1),4*phase))
            assert all(r.topic == topic and r.offset in expected for r in rows)
            for r in rows:
                assert plan['offsets']['start'][topic][str(r.partition)] <= r.offset < plan['offsets']['end'][topic][str(r.partition)]
            batch = {**plan, 'rows': [{'partition':r.partition,'offset':r.offset,'value':bytes(r.value).decode()} for r in rows]}
            batches.append(batch)
            atomic_json(root / f'phase{phase}-batch{plan["batch_id"]}.json', batch)
        query = start(spark, bootstrap, checkpoint, contract, handle, max_offsets=3, available_now=True)
        if not query.awaitTermination(180):
            query.stop()
            raise TimeoutError('Spike query did not finish')
        assert len(batches) >= 2 and sum(len(b['rows']) for b in batches) == 12
        assert {r['partition'] for b in batches for r in b['rows']} == {0,1,2}
        progress = [json.loads(p.json) for p in query.recentProgress]
        atomic_json(root / f'phase{phase}-progress.json', {'progress': progress})
        result = {'result':'PASS','phase':phase,'started_at':stamp,'finished_at':now(),
                  'command':sys.argv,'topic':topic,'partitions':3,'records':12,'micro_batches':len(batches),
                  'checkpoint':str(checkpoint),'incompatible_reuse_rejected':rejected,
                  'duration_seconds':time.monotonic()-begun,'spark':spark.version,
                  'scala':spark._jvm.scala.util.Properties.versionNumberString(), 'canonical_writes':0,
                  'exit_status':0,'input_manifest':str(manifest)}
        atomic_json(root / f'phase{phase}-result.json', result)
        print(json.dumps(result))
    finally:
        spark.stop()
