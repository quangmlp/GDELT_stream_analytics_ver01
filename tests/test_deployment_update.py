"""Guarded in-place application-image update (ADR-003 amendment). Synthetic kubectl replies only."""
import copy
import json
import unittest

from test_deployment_foundation import configuration
from deployment.settings import fingerprint
from deployment.update import update_image


class Cluster:
    """Minimal in-memory namespace: live config record, Jobs and pods; records mutations."""
    def __init__(self, live, jobs=(), job_pods=()):
        self.live = live
        self.annotation = fingerprint(live)
        self.label = live['deployment_id']
        self.jobs = [{'metadata': {'name': n}, 'status': s} for n, s in jobs]
        self.pods = [self.pod('spark-master-abc', 'spark-master', 'n1'), self.pod('spark-workers-0', 'spark-worker', 'n1'),
                     self.pod('spark-workers-1', 'spark-worker', 'n2'), self.pod('postgres-0', 'postgres', 'n1')]
        for name, phase in job_pods:
            p = self.pod(name, 'gdelt-driver', 'n2');p['metadata']['labels']['job-name'] = 'gdelt-driver';p['status']['phase'] = phase
            self.pods.append(p)
        self.calls = []

    def pod(self, name, component, node, image=None):
        return {'metadata': {'name': name, 'uid': name + '-uid', 'labels': {'app.kubernetes.io/component': component}},
                'spec': {'nodeName': node, 'containers': [{'image': image or (self.live['images']['application']
                         if component.startswith('spark') else 'service-image')}]},
                'status': {'phase': 'Running', 'containerStatuses': [{'ready': True, 'restartCount': 0}]}}

    def __call__(self, c, args, body=None, **kw):
        self.calls.append((args[0], args[1] if len(args) > 1 else None, body))
        if args[:2] == ['get', 'namespace']:
            return {'metadata': {'labels': {'gdelt.io/deployment': self.label},
                                 'annotations': {'gdelt.io/config-sha256': self.annotation}}}
        if args[:2] == ['get', 'configmap']:
            return {'data': {'deployment.json': json.dumps(self.live)}}
        if args[:2] == ['get', 'jobs']:
            return {'items': self.jobs}
        if args[:2] == ['get', 'pods']:
            return {'items': copy.deepcopy(self.pods)}
        if args[0] == 'apply':
            image = c['images']['application']
            for p in self.pods:
                if p['metadata']['labels']['app.kubernetes.io/component'] == 'spark-master':
                    p['spec']['containers'][0]['image'] = image;p['metadata']['uid'] += '-new'
            return body
        if args[:2] == ['delete', 'pod']:
            if kw.get('parse', True):
                raise ValueError('kubectl delete prints text, not JSON')
            for p in self.pods:
                if p['metadata']['name'] == args[2]:
                    p['spec']['containers'][0]['image'] = c['images']['application'];p['metadata']['uid'] += '-new'
            return None
        raise AssertionError(args)


def new_image(c):
    n = copy.deepcopy(c)
    n['images']['application'] = n['images']['application'].replace('b' * 64, 'c' * 64)
    return n


class UpdateImageTests(unittest.TestCase):
    def setUp(self):
        self.live = configuration()

    def test_plan_is_limited_to_namespace_config_and_spark_resources(self):
        cluster = Cluster(self.live)
        plan = update_image(new_image(self.live), False, cluster, sleep=lambda s: None)
        self.assertEqual(plan['action'], 'PLAN_ONLY')
        self.assertEqual(sorted(plan['resources']), sorted(['ConfigMap/gdelt-config', 'Deployment/spark-master',
                         'Namespace/' + self.live['namespace'], 'StatefulSet/spark-workers']))
        self.assertFalse([c for c in cluster.calls if c[0] in ('apply', 'delete')])

    def test_identical_configuration_is_no_change(self):
        self.assertEqual(update_image(self.live, True, Cluster(self.live))['action'], 'NO_CHANGE')

    def test_refuses_artifact_other_keys_and_service_images(self):
        cases = []
        n = new_image(self.live);n['application_artifact'] = 'f' * 64;cases.append((n, 'new frozen deployment'))
        n = new_image(self.live);n['topic_partitions'] = self.live['topic_partitions'] + 1;cases.append((n, 'topic_partitions'))
        n = new_image(self.live);n['images']['kafka'] = n['images']['kafka'].replace('b' * 64, 'd' * 64);cases.append((n, 'kafka'))
        cases.append((copy.deepcopy(self.live) | {'retention_hours': self.live['retention_hours'] + 1}, 'retention_hours'))
        for config, message in cases:
            with self.subTest(message=message), self.assertRaisesRegex(ValueError, message):
                update_image(config, True, Cluster(self.live))

    def test_scratch_size_may_change_with_the_image_and_stays_within_spark_resources(self):
        n = new_image(self.live);n['scratch'] = {'spark-worker': '20Gi'}
        cluster = Cluster(self.live)
        plan = update_image(n, True, cluster, sleep=lambda s: None)
        applied = next(body for call, _, body in cluster.calls if call == 'apply')
        workers = next(i for i in applied['items'] if i['kind'] == 'StatefulSet' and i['metadata']['name'] == 'spark-workers')
        self.assertIn({'name': 'scratch', 'emptyDir': {'sizeLimit': '20Gi'}}, workers['spec']['template']['spec']['volumes'])
        self.assertTrue({f"{i['kind']}/{i['metadata']['name']}" for i in applied['items']} <=
                        {'ConfigMap/gdelt-config', 'Deployment/spark-master', 'StatefulSet/spark-workers',
                         'Namespace/' + self.live['namespace']})
        self.assertEqual(plan['action'], 'UPDATED')
        only_scratch = copy.deepcopy(self.live);only_scratch['scratch'] = {'spark-worker': '20Gi'}
        with self.assertRaisesRegex(ValueError, 'Application image is unchanged'):
            update_image(only_scratch, True, Cluster(self.live))

    def test_refuses_mismatched_record_foreign_namespace_and_unresolved_work(self):
        tampered = Cluster(self.live);tampered.annotation = '0' * 64
        with self.assertRaisesRegex(ValueError, 'differs from the namespace fingerprint'):
            update_image(new_image(self.live), True, tampered)
        foreign = Cluster(self.live);foreign.label = 'someone-else'
        with self.assertRaisesRegex(ValueError, 'another deployment'):
            update_image(new_image(self.live), True, foreign)
        failed = Cluster(self.live, jobs=[('gdelt-driver', {'failed': 1})])
        with self.assertRaisesRegex(ValueError, 'Unresolved Jobs.*gdelt-driver'):
            update_image(new_image(self.live), True, failed)
        running = Cluster(self.live, jobs=[('gdelt-driver', {'completionTime': 'x'})], job_pods=[('gdelt-driver-x', 'Running')])
        with self.assertRaisesRegex(ValueError, 'Active Job pods'):
            update_image(new_image(self.live), True, running)
        for cluster in (tampered, foreign, failed, running):
            self.assertFalse([c for c in cluster.calls if c[0] in ('apply', 'delete')])

    def test_execute_applies_only_changed_items_then_replaces_workers_one_at_a_time(self):
        cluster = Cluster(self.live, jobs=[('gdelt-driver', {'completionTime': 'x'})])
        new = new_image(self.live)
        result = update_image(new, True, cluster, sleep=lambda s: None)
        self.assertEqual(result['action'], 'UPDATED')
        applied = [c[2] for c in cluster.calls if c[0] == 'apply']
        self.assertEqual(len(applied), 1)
        self.assertEqual(sorted((i['kind'], i['metadata']['name']) for i in applied[0]['items']),
                         sorted([('ConfigMap', 'gdelt-config'), ('Deployment', 'spark-master'),
                                 ('Namespace', self.live['namespace']), ('StatefulSet', 'spark-workers')]))
        deletes = [c for c in cluster.calls if c[0] == 'delete']
        self.assertEqual([c for c in cluster.calls if c[0] in ('apply', 'delete')][0][0], 'apply')
        self.assertEqual(len(deletes), 2)
        self.assertTrue(all(p['image'] == new['images']['application'] for p in result['spark_pods_after']))
        self.assertEqual(len({p['node'] for p in result['spark_pods_after'] if 'workers' in p['name']}), 2)

    def test_unfinished_roll_is_resumed_not_reported_as_no_change(self):
        new = new_image(self.live)
        cluster = Cluster(new)  # configuration already applied ...
        for p in cluster.pods:   # ... but one worker still runs the old image
            if p['metadata']['name'] == 'spark-workers-1':
                p['spec']['containers'][0]['image'] = self.live['images']['application']
        plan = update_image(new, False, cluster)
        self.assertEqual((plan['action'], plan['pending_pods']), ('RESUME_PLAN', ['spark-workers-1']))
        result = update_image(new, True, cluster, sleep=lambda s: None)
        self.assertEqual(result['action'], 'RESUMED')
        self.assertEqual([c[2] for c in cluster.calls if c[0] == 'apply'], [])
        self.assertEqual([c for c in cluster.calls if c[0] == 'delete'][0][1], 'pod')
        self.assertTrue(all(p['image'] == new['images']['application'] for p in result['spark_pods_after']))
        self.assertEqual(update_image(new, True, cluster)['action'], 'NO_CHANGE')
        busy = Cluster(new, jobs=[('gdelt-driver', {})])
        busy.pods[2]['spec']['containers'][0]['image'] = 'old'
        with self.assertRaisesRegex(ValueError, 'Unresolved Jobs'):
            update_image(new, True, busy)

    def test_kube_can_return_unparsed_text_for_delete(self):
        from unittest.mock import patch
        from deployment.__main__ import kube
        done = type('R', (), {'returncode': 0, 'stdout': b'pod "x" deleted\n'})()
        with patch('deployment.__main__.subprocess.run', return_value=done):
            self.assertIsNone(kube(self.live, ['delete', 'pod', 'x'], parse=False))
            with self.assertRaises(ValueError):
                kube(self.live, ['delete', 'pod', 'x'])


if __name__ == '__main__':
    unittest.main()
