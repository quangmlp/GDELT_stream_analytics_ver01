"""Small acknowledged, batched Kafka producer boundary."""
from dataclasses import dataclass
import hashlib
import json
import logging
import re
import time

from storage.local import dumps
from ingestion.parsers.common import timestamp

LOGGER = logging.getLogger("ingestion.publisher")


def topic_ids(admin, names):
    """Read broker identities; only unavailable API/version permits epoch fallback."""
    from confluent_kafka import TopicCollection, KafkaException, KafkaError
    if not hasattr(admin, 'describe_topics'):
        return {name: 'unavailable' for name in names}
    unsupported = (KafkaError.UNSUPPORTED_VERSION, KafkaError._UNSUPPORTED_FEATURE)
    try:
        descriptions = admin.describe_topics(TopicCollection(list(names)), request_timeout=10)
    except KafkaException as exc:
        if exc.args[0].code() not in unsupported:
            raise
        return {name: 'unavailable' for name in names}
    result = {}
    for name in names:
        try:
            value = getattr(descriptions[name].result(15), 'topic_id', None)
            result[name] = (str(value) if value is not None and
                            str(value) != 'AAAAAAAAAAAAAAAAAAAAAA' else 'unavailable')
        except KafkaException as exc:
            if exc.args[0].code() not in unsupported:
                raise
            result[name] = 'unavailable'
    return result



@dataclass(frozen=True)
class KafkaSettings:
    bootstrap_servers: str = "localhost:9092"
    topic_prefix: str = "gdelt"
    batch_size: int = 500
    delivery_timeout_ms: int = 10000

    def __post_init__(self):
        if not self.bootstrap_servers or not re.fullmatch(r"[a-zA-Z0-9_.-]{1,200}", self.topic_prefix):
            raise ValueError("Kafka bootstrap servers and valid topic prefix required")
        if self.batch_size < 1 or self.delivery_timeout_ms < 1000:
            raise ValueError("batch_size must be positive; delivery timeout must be >=1000ms")

    def producer_config(self):
        from .security import client_config
        return {**client_config(self.bootstrap_servers), "acks": "all",
                "enable.idempotence": True, "max.in.flight.requests.per.connection": 5,
                "linger.ms": 10, "batch.size": 65536,
                "message.timeout.ms": self.delivery_timeout_ms,
                "request.timeout.ms": min(5000, self.delivery_timeout_ms),
                "allow.auto.create.topics": True}

    def client_config(self):
        from .security import client_config
        return client_config(self.bootstrap_servers)


def message(record, source, run_id):
    """JSON transport projection; business identity is distinct from source-row identity."""
    row = record["record"]["row_number"]
    identity = ["gdelt-row-v1", source.dataset, source.feed, source.slot,
                source.filename, record["source_sha256"], row]
    record_id = hashlib.sha256(json.dumps(identity, separators=(",", ":")).encode()).hexdigest()
    parsed = record["record"]
    # Route related Events/Mentions by event ID; GKG by exact document identity.
    key = (str(parsed["event_id"]) if source.dataset != "gkg" else
           dumps([parsed["collection_id"], parsed["document_identifier"]])).encode()
    envelope = {**record, "envelope_version": "gdelt-kafka-v1", "record_id": record_id,
                "run_id": run_id, "row_number": row, "source_filename": source.filename,
                "file_update_time_utc": timestamp(source.slot).isoformat()}
    return key, dumps(envelope).encode("utf-8")


class KafkaPublisher:
    def __init__(self, settings: KafkaSettings, producer=None):
        if producer is None:
            try:
                from confluent_kafka import Producer
            except ImportError as exc:
                raise RuntimeError("Install requirements.txt in a virtual environment to publish to Kafka") from exc
            producer = Producer(settings.producer_config(), logger=LOGGER)
        self.settings, self.producer = settings, producer
        self.closed = False

    def publish_batch(self, records, *, limiter=None):
        """Return one delivery receipt per record; queue acceptance is not success."""
        if self.closed:
            raise RuntimeError("Kafka producer has unresolved deliveries; resume with a new producer")
        receipts = [None] * len(records)
        deadline = time.monotonic() + self.settings.delivery_timeout_ms / 1000 + 2
        for index, (topic, key, value, row_number) in enumerate(records):
            def delivered(error, msg, index=index, row_number=row_number, topic=topic):
                receipts[index] = {"row_number": row_number, "topic": topic,
                    "error": str(error) if error else None,
                    "partition": msg.partition() if not error else None,
                    "offset": msg.offset() if not error else None}
            try:
                if limiter:
                    limiter.wait()
                deadline = time.monotonic() + self.settings.delivery_timeout_ms / 1000 + 2
                while True:
                    try:
                        self.producer.produce(topic, key=key, value=value, on_delivery=delivered)
                        self.producer.poll(0)
                        break
                    except BufferError:
                        if time.monotonic() >= deadline:
                            raise TimeoutError("Kafka producer queue remained full")
                        self.producer.poll(.1)
            except Exception as exc:
                receipts[index] = {"row_number": row_number, "topic": topic, "error": str(exc),
                                   "partition": None, "offset": None}
        remaining = self.producer.flush(max(0, deadline - time.monotonic()))
        for index, receipt in enumerate(receipts):
            if receipt is None:
                topic, _, _, row = records[index]
                receipts[index] = {"row_number": row, "topic": topic,
                    "error": "Delivery unresolved at flush deadline", "partition": None, "offset": None}
            if receipts[index]["error"]:
                LOGGER.error("Kafka delivery failed topic=%s row=%s error=%s", records[index][0], records[index][3], receipts[index]["error"])
        if remaining:
            # Do not enqueue more work with an unresolved producer session.
            self.closed = True
        return receipts

    def close(self):
        if self.producer is not None:
            remaining = self.producer.flush(self.settings.delivery_timeout_ms / 1000 + 2)
            self.producer = None  # librdkafka has no separate Producer.close API
            self.closed = True
            if remaining:
                LOGGER.error("Producer closed with unresolved messages=%d; resume may duplicate delivery", remaining)

