"""Opt-in existing-service Silver smoke/rebuild; no infrastructure or old-data cleanup."""
from dataclasses import replace
import json
import os
from pathlib import Path
import unittest
import uuid

from storage.bronze.remote import Bronze
from storage.config import Settings
from storage.control import Control
from storage.manifests import artifact
from storage.objects import Objects
from storage.silver import Silver
from storage.spark import session


@unittest.skipUnless(os.environ.get('M04_TEST_PROTOTYPE_SILVER') == '1',
                     'Opt-in existing SQL/S3/Spark and explicitly selected synthetic source')
class PrototypeSilverTests(unittest.TestCase):
    def test_native_ingest_retry_pinned_read_and_rebuild_parity(self):
        key = uuid.uuid4().hex[:12]
        namespace = 'm04c_prototype_' + key
        candidate_namespace = 'm04c_rebuild_' + key
        settings = replace(Settings.environment('CANONICAL'), namespace=namespace)
        control = Control(settings.control_dsn)
        self.addCleanup(control.close)
        owner = control.get('owners', 'canonical')
        self.assertTrue(owner is None or owner['state'] == 'STOPPED', 'Release only an explicitly approved stopped owner first')
        self.assertFalse(any(r['state'] != 'COMPLETE' for r in control.rows('operations')),
                         'Reconcile unfinished work; do not use it as a test fixture')
        inputs = Bronze(settings, Objects(settings, role='BRONZE'), control)
        version = os.environ['M04_TEST_SOURCE_VERSION']
        source = inputs.registered(version)
        self.assertTrue(source['retrieval_transport'].startswith('synthetic'), 'Select a synthetic fixture only')
        ingestion_settings = Settings.environment('INGESTION')
        ingestion_control = Control(ingestion_settings.control_dsn)
        self.addCleanup(ingestion_control.close)
        writer = Bronze(ingestion_settings, Objects(ingestion_settings, role='BRONZE'), ingestion_control)
        batch = writer.freeze('m04c_prototype_' + key, [version], *artifact())
        spark = session(settings)
        try:
            engine = Silver(settings, inputs, spark)
            result = engine.ingest(batch['id'])
            self.assertEqual(result['state'], 'COMPLETE')
            self.assertEqual(result['counts'], {'ACCEPTED': 1})
            self.assertEqual(set(result['receipts']), {'observations', 'quarantine', 'events', 'mentions', 'gkg'})
            head, frames = engine.read_head()
            counts = {name: frame.count() for name, frame in frames.items()}
            self.assertEqual(counts, {'observations': 1, 'quarantine': 0, 'events': 1, 'mentions': 0, 'gkg': 0})
            repeated = engine.ingest(batch['id'])
            self.assertEqual(repeated['receipts'], result['receipts'])
            candidate = Silver(replace(settings, namespace=candidate_namespace), inputs, spark)
            rebuilt = candidate.ingest(batch['id'])
            _, rebuilt_frames = candidate.read_head()
            for name, frame in frames.items():
                self.assertEqual(frame.exceptAll(rebuilt_frames[name]).limit(1).count(), 0)
                self.assertEqual(rebuilt_frames[name].exceptAll(frame).limit(1).count(), 0)
            report = {'result': 'PASS', 'batch_id': batch['id'], 'artifact_digest': batch['bound']['artifact_digest'],
                      'manifest_ref': batch['manifest_ref'], 'namespace': namespace, 'candidate_namespace': candidate_namespace,
                      'operation_id': result['id'], 'rebuild_operation_id': rebuilt['id'],
                      'counts': counts, 'receipts': result['receipts'], 'head': head,
                      'retry_receipts_unchanged': True, 'rebuild_full_row_parity': True,
                      'limitation': 'Small synthetic fixture; not full fault/restore or Phase 2 acceptance'}
            evidence = Path('.local-data/m04c-prototype')
            evidence.mkdir(parents=True, exist_ok=True)
            target = evidence / (key + '.json')
            target.write_text(json.dumps(report, indent=2))
            print('Prototype Silver evidence: ' + str(target))
        finally:
            spark.stop()


if __name__ == '__main__':
    unittest.main()
