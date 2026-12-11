"""Capability fallback must not hide ordinary Kafka metadata failures."""
from types import SimpleNamespace
import unittest
from confluent_kafka import KafkaException,KafkaError
from ingestion.publisher.kafka import topic_ids

class TopicIdentityTests(unittest.TestCase):
    def test_available_and_missing_ids(self):
        for value,expected in [('real-id','real-id'),(None,'unavailable'),('AAAAAAAAAAAAAAAAAAAAAA','unavailable')]:
            admin=SimpleNamespace(describe_topics=lambda *a,**k:{'topic':SimpleNamespace(result=lambda timeout:SimpleNamespace(topic_id=value))})
            self.assertEqual(topic_ids(admin,['topic']),{'topic':expected})
        self.assertEqual(topic_ids(object(),['topic']),{'topic':'unavailable'})

    def test_only_unsupported_capability_falls_back(self):
        for code in (KafkaError.UNSUPPORTED_VERSION,KafkaError._UNSUPPORTED_FEATURE,KafkaError.TOPIC_AUTHORIZATION_FAILED,KafkaError._TIMED_OUT):
            def fail(*a,**k):raise KafkaException(KafkaError(code))
            admin=SimpleNamespace(describe_topics=fail)
            if code in (KafkaError.UNSUPPORTED_VERSION,KafkaError._UNSUPPORTED_FEATURE):
                self.assertEqual(topic_ids(admin,['topic']),{'topic':'unavailable'})
            else:
                with self.assertRaises(KafkaException):topic_ids(admin,['topic'])

    def test_partial_unsupported_does_not_discard_available_identity(self):
        def unsupported(timeout):raise KafkaException(KafkaError(KafkaError.UNSUPPORTED_VERSION))
        admin=SimpleNamespace(describe_topics=lambda *a,**k:{
            'known':SimpleNamespace(result=lambda timeout:SimpleNamespace(topic_id='actual-id')),
            'old':SimpleNamespace(result=unsupported)})
        self.assertEqual(topic_ids(admin,['known','old']),{'known':'actual-id','old':'unavailable'})
