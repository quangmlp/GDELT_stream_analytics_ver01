"""Single Kafka source and persistent batch boundary evidence."""
import json
import time
from pathlib import Path

from storage.config import VERSIONS
from storage.local import atomic_json
from storage.manifests import serialize
from storage.spark import session
from .checkpoints import bind, boundary

KAFKA_PACKAGE = f"org.apache.spark:spark-sql-kafka-0-10_2.13:{VERSIONS['spark']}"


def spark_session(settings, ivy):
    return session(settings, extra_packages=(KAFKA_PACKAGE,), options={
        'spark.jars.ivy': str(Path(ivy).resolve()), 'spark.ui.enabled': 'false',
        'spark.driver.memory': '768m', 'spark.sql.shuffle.partitions': '2'})


def start(spark, bootstrap, checkpoint, contract, handler, *, max_offsets=1000,
          available_now=False, trigger='60 seconds'):
    from ingestion.publisher.security import Security
    checkpoint = bind(checkpoint, contract)
    evidence = checkpoint.with_name(checkpoint.name + '.batches')
    evidence.mkdir(parents=True, exist_ok=True)

    def process(frame, batch_id):
        begun = time.monotonic()
        ranges = boundary(checkpoint, batch_id, contract['initial_offsets'])
        plan = {'query_epoch': contract['query_epoch'], 'batch_id': batch_id, 'offsets': ranges}
        intent = evidence / f'{batch_id}.intent.json'
        if intent.exists() and json.loads(intent.read_text()) != plan:
            raise ValueError('Micro-batch retry input changed')
        if not intent.exists():
            intent.write_bytes(serialize(plan))
        handler(frame, plan)
        atomic_json(evidence / f'{batch_id}.complete.json', {
            **plan, 'duration_seconds': time.monotonic() - begun})

    reader = (spark.readStream.format('kafka').option('kafka.bootstrap.servers', bootstrap)
              .option('subscribe', ','.join(sorted(contract['initial_offsets'])))
              .option('startingOffsets', json.dumps(contract['initial_offsets']))
              .option('failOnDataLoss', 'true').option('maxOffsetsPerTrigger', max_offsets)
              .options(**Security.environment().spark()).load())
    writer = reader.writeStream.foreachBatch(process).option('checkpointLocation', str(checkpoint))
    return (writer.trigger(availableNow=True) if available_now else
            writer.trigger(processingTime=trigger)).start()
