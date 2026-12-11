"""Deterministic test double for the SDK boundary; real broker tests are separate."""
from types import SimpleNamespace
from ingestion.publisher import KafkaPublisher, KafkaSettings


class FakeProducer:
    def __init__(self, fail_rows=()):
        self.pending = []
        self.messages = []
        self.fail_rows = set(fail_rows)

    def produce(self, topic, key, value, on_delivery):
        import json
        row = json.loads(value)['row_number']
        self.messages.append((topic, key, value))
        self.pending.append((on_delivery, row))

    def poll(self, timeout):
        pass

    def flush(self, timeout):
        while self.pending:
            callback, row = self.pending.pop(0)
            callback('test delivery error' if row in self.fail_rows else None,
                     SimpleNamespace(partition=lambda:0, offset=lambda:len(self.messages)-1))
        return 0


def fake_publisher(fail_rows=(), batch_size=2):
    return KafkaPublisher(KafkaSettings(batch_size=batch_size), producer=FakeProducer(fail_rows))
