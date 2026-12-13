"""C4 serialized completion/publication gate and domain epoch states (synthetic control state)."""
import copy
import json
from pathlib import Path
import tempfile
import unittest

from deployment.completion import advance, authorize, domain_of, gate, published, verified

K = 'aaaaaaaaaaaa'
CONTRACT = {'query_epoch': K, 'publications': {'v1': 'p1', 'v2': 'p2'}, 'ends': ['2026-12-09T11:00:00+00:00'],
            'silver_namespace': 'p5_s_' + K, 'gold_namespace': 'p5_g_cday'}


class Control:
    def __init__(self):
        self.heads = {'m06:query:' + K: {'complete_versions': ['v2', 'v1']},
                      'p5_s_' + K: {'source_versions': ['v1', 'v2'], 'complete_source_versions': ['v1', 'v2']},
                      'm06:scope:p5_g_cday': {'ends': ['2026-12-09T11:00:00+00:00'], 'generation_id': 'g1'},
                      'gold:p5_g_cday': {'id': 'gold:p5_g_cday', 'generation_id': 'g1', 'operation_id': 'g1'}}
        self.operations = {'g1': {'state': 'COMPLETE', 'generation_state': 'ACCEPTED',
                                  'plan': {'silver_head': 'p5_s_' + K, 'ends': ['2026-12-09T11:00:00+00:00'], 'source_versions': ['v1', 'v2']}}}
        self.owners = {'canonical': {'state': 'STOPPED'}};self.dirty = [];self.repairs = []

    def get(self, table, key):
        return copy.deepcopy(getattr(self, table).get(key))

    def rows(self, table):
        return copy.deepcopy(getattr(self, table))


class GateTests(unittest.TestCase):
    def test_complete_final_scope_passes(self):
        facts = gate(Control(), CONTRACT)
        self.assertEqual((facts['generation_id'], facts['source_versions']), ('g1', 2))

    def test_every_disagreement_blocks_authorization(self):
        cases = {
            'not every frozen source version': lambda c: c.heads['m06:query:' + K].update(complete_versions=['v1']),
            'Silver head does not hold': lambda c: c.heads['p5_s_' + K].update(source_versions=['v1']),
            'scope endpoints differ': lambda c: c.heads['m06:scope:p5_g_cday'].update(ends=['2026-12-09T10:45:00+00:00']),
            'not the final scope generation': lambda c: c.heads['gold:p5_g_cday'].update(generation_id='g0'),
            'not accepted': lambda c: c.operations['g1'].update(generation_state='VALIDATED'),
            "does not pin this epoch": lambda c: c.operations['g1']['plan'].update(silver_head='p5_s_other'),
            'owner is RUNNING': lambda c: c.owners['canonical'].update(state='RUNNING'),
            'pending dirty work': lambda c: c.dirty.append({'query_epoch': K, 'state': 'PENDING'}),
            'unfinished repair': lambda c: c.repairs.append({'gold_head': 'gold:p5_g_cday', 'state': 'RUNNING'}),
        }
        for message, mutate in cases.items():
            control = Control();mutate(control)
            with self.subTest(message=message), self.assertRaisesRegex(ValueError, message):
                gate(control, CONTRACT)


class DomainStateTests(unittest.TestCase):
    def setUp(self):
        self.t = tempfile.TemporaryDirectory();self.addCleanup(self.t.cleanup);base = Path(self.t.name)
        self.domain = base / 'domains' / 'cday.json';self.domain.parent.mkdir()
        self.root = base / 'epochs' / K;self.root.mkdir(parents=True)
        (self.root / 'epoch.json').write_text(json.dumps({'domain': 'cday', 'key': K}))
        (self.root / 'contract.json').write_text(json.dumps(CONTRACT))
        self.write([{'key': 'oldoldoldold', 'state': 'COMPLETE'}, {'key': K, 'state': 'PREPARED'}])

    def write(self, epochs):
        self.domain.write_text(json.dumps({'domain': 'cday', 'epochs': epochs}))

    def state(self):
        return json.loads(self.domain.read_text())['epochs'][-1]

    def test_lifecycle_records_evidence_and_never_skips(self):
        with self.assertRaisesRegex(ValueError, 'expected one of'):
            advance(self.root, 'COMPLETE', allowed_from=('ACTIVE',))
        authorize(self.root, Control());self.assertEqual(self.state()['state'], 'AUTHORIZING')
        serving = self.root / 'serving';serving.mkdir()
        (serving / 'failure-x.json').write_text(json.dumps({'exit_status': 1}))
        (serving / 'pub.json').write_text(json.dumps({'result': 'PASS', 'publication_id': 'pub', 'finished_at': 't',
                                                      'activation': {'sequence': 2}}))
        published(self.root);self.assertEqual((self.state()['state'], self.state()['evidence']['publication_id']), ('ACTIVE', 'pub'))
        authorize(self.root, Control());self.assertEqual(self.state()['state'], 'ACTIVE')  # retry re-checks, never regresses
        (self.root / 'verification').mkdir()
        (self.root / 'verification' / 'verification-result.json').write_text(json.dumps({'result': 'PASS'}))
        verified(self.root);self.assertEqual(self.state()['state'], 'COMPLETE')
        self.assertEqual([h['to'] for h in self.state()['history']], ['AUTHORIZING', 'ACTIVE', 'COMPLETE'])

    def test_incomplete_scope_never_reaches_authorizing(self):
        control = Control();control.heads['m06:query:' + K]['complete_versions'] = ['v1']
        with self.assertRaises(ValueError):
            authorize(self.root, control)
        self.assertEqual(self.state()['state'], 'PREPARED')

    def test_older_epoch_cannot_cut_scope_back(self):
        self.write([{'key': K, 'state': 'COMPLETE'}, {'key': 'bbbbbbbbbbbb', 'state': 'PREPARED'}])
        with self.assertRaisesRegex(ValueError, 'Implicit scope cutover refused'):
            authorize(self.root, Control())

    def complete_epoch(self, publication='pub', sequence=2):
        """Drive the epoch to COMPLETE exactly as the live lifecycle does (P11 epoch 2)."""
        authorize(self.root, Control())
        serving = self.root / 'serving';serving.mkdir(exist_ok=True)
        (serving / 'first.json').write_text(json.dumps({'result': 'PASS', 'publication_id': publication, 'finished_at': 't1',
                                                        'activation': {'sequence': sequence}}))
        published(self.root)
        (self.root / 'verification').mkdir()
        (self.root / 'verification' / 'verification-result.json').write_text(json.dumps({'result': 'PASS'}))
        verified(self.root)
        self.assertEqual(self.state()['state'], 'COMPLETE')

    def retry(self, publication, sequence):
        authorize(self.root, Control())  # the re-publish first re-checks the gate (unchanged behaviour)
        (self.root / 'serving' / 'retry.json').write_text(json.dumps({'result': 'PASS', 'publication_id': publication,
                                                                      'finished_at': 't2', 'activation': {'sequence': sequence}}))
        return published(self.root)

    def test_complete_epoch_identical_retry_is_a_no_op(self):
        """Regression (P11, 2026-12-10): an identical serving retry of a COMPLETE epoch raised ValueError."""
        self.complete_epoch()
        before = json.loads(self.domain.read_text())['epochs'][-1]
        before.pop('updated_at');before['evidence'].pop('gate_rechecked_at', None)
        result = self.retry('pub', 2)
        self.assertEqual(result['state'], 'COMPLETE')
        after = self.state();after.pop('updated_at');after['evidence'].pop('gate_rechecked_at', None)
        self.assertEqual(after, before)  # no regression to ACTIVE, history and evidence unchanged
        self.assertEqual([h['to'] for h in self.state()['history']], ['AUTHORIZING', 'ACTIVE', 'COMPLETE'])

    def test_complete_epoch_mismatched_retry_is_refused(self):
        for label, publication, sequence in (('other publication', 'pub-other', 2), ('other sequence', 'pub', 3)):
            with self.subTest(label):
                self.write([{'key': 'oldoldoldold', 'state': 'COMPLETE'}, {'key': K, 'state': 'PREPARED'}])
                import shutil
                for d in ('serving', 'verification'):shutil.rmtree(self.root / d, ignore_errors=True)
                self.complete_epoch()
                snapshot = self.domain.read_bytes()
                with self.assertRaisesRegex(ValueError, 'does not match its recorded publication'):
                    self.retry(publication, sequence)
                state = self.state();self.assertEqual(state['state'], 'COMPLETE')
                self.assertEqual(state['evidence']['publication_id'], 'pub')
                self.assertEqual(state['evidence']['activation_sequence'], 2)

    def test_inconsistent_complete_epoch_is_refused(self):
        # COMPLETE without a verification record is inconsistent: refuse rather than accept the retry.
        self.write([{'key': K, 'state': 'COMPLETE', 'evidence': {'publication_id': 'pub', 'activation_sequence': 2}}])
        serving = self.root / 'serving';serving.mkdir()
        (serving / 'r.json').write_text(json.dumps({'result': 'PASS', 'publication_id': 'pub', 'finished_at': 't',
                                                    'activation': {'sequence': 2}}))
        with self.assertRaisesRegex(ValueError, 'without a verification record'):
            published(self.root)
        self.assertEqual(self.state()['state'], 'COMPLETE')

    def test_complete_older_epoch_retry_is_refused(self):
        self.complete_epoch()
        domain = json.loads(self.domain.read_text());domain['epochs'].append({'key': 'bbbbbbbbbbbb', 'state': 'PREPARED'})
        self.domain.write_text(json.dumps(domain))
        (self.root / 'serving' / 'retry.json').write_text(json.dumps({'result': 'PASS', 'publication_id': 'pub',
                                                                      'finished_at': 't2', 'activation': {'sequence': 2}}))
        with self.assertRaisesRegex(ValueError, 'Implicit scope cutover refused'):
            published(self.root)

    def test_retry_without_passing_serving_record_is_refused(self):
        self.complete_epoch()
        import shutil;shutil.rmtree(self.root / 'serving');(self.root / 'serving').mkdir()
        with self.assertRaisesRegex(ValueError, 'No successful serving record'):
            published(self.root)

    def test_legacy_layout_is_not_a_domain_epoch(self):
        self.assertIsNone(domain_of(Path(self.t.name)))
        self.assertIsNone(advance(Path(self.t.name), 'ACTIVE', allowed_from=('AUTHORIZING',)))


if __name__ == '__main__':
    unittest.main()


class VerifyEpochTests(unittest.TestCase):
    def setUp(self):
        from serving.projection import digest
        self.t = tempfile.TemporaryDirectory();self.addCleanup(self.t.cleanup)
        base = Path(self.t.name);self.work = base / 'epochs' / K;self.work.mkdir(parents=True)
        versions = {f'v{i}': f'p{i}' for i in range(12)}
        self.contract = {**CONTRACT, 'publications': versions, 'destination': {'topics': {}},
                         'ends': ['2026-12-09T11:00:00+00:00', '2026-12-09T11:30:00+00:00']}
        (self.work / 'contract.json').write_text(json.dumps(self.contract))
        self.rows = {'windows': [{'a': 1}], 'baselines': [], 'bursts': []}
        inventory = {n: dict(zip(('count', 'sha256'), digest(v))) for n, v in self.rows.items()}
        self.control = Control();self.control.closed = False
        self.control.close = lambda: setattr(self.control, 'closed', True)
        self.control.heads['p5_s_' + K] = {'complete_source_versions': sorted(versions), 'canonical_counts': {'events': 3}}
        self.control.heads['receipt'] = {'plan': {'publication_id': 'pub', 'inventory': inventory}}
        self.control.rows = lambda table: list(self.control.heads.values()) if table == 'heads' else []
        self.release = {'source_generation': 'g1', 'publication_id': 'pub'};self.ranked = False

    def reader(self):
        test = self

        class Reader:
            def stream(self, sql, params=None):  # the streamed read returns the same rows
                yield from self.query(sql, params)

            def query(self, sql, params=None):
                if 'active_releases' in sql: return [test.release]
                if 'GROUP BY eligibility' in sql: return [{'eligibility': 'RANKED' if test.ranked else 'INSUFFICIENT_HISTORY', 'rows': 1, 'max_support': 0}]
                return test.rows[sql.split('active_')[1].split()[0]]
        return Reader()

    def verify(self):
        from deployment.completion import verify_epoch
        seen = {}
        dash = lambda scope, pub, endpoint, expect_ranked: seen.update(scope=scope, endpoint=endpoint) or {'result': 'PASS'}
        result = verify_epoch(self.work, {'driver': []}, self.work / 'verification', control=self.control, reader=self.reader(), dashboard=dash)
        return result, seen

    def test_cumulative_epoch_passes_with_latest_endpoint(self):
        result, seen = self.verify()
        self.assertEqual((result['result'], result['source_versions'], result['publication_id']), ('PASS', 12, 'pub'))
        self.assertEqual(seen, {'scope': 'p5_g_cday', 'endpoint': '2026-12-09 11:30:00.000000'})
        self.assertTrue({'publication_id', 'source_generation', 'counts', 'canonical_counts', 'scope'} <= set(result))
        self.assertTrue((self.work / 'verification' / 'verification-result.json').is_file());self.assertTrue(self.control.closed)

    def test_disagreements_refuse(self):
        cases = {'not the accepted Gold head': lambda: self.release.update(source_generation='g0'),
                 'does not complete exactly': lambda: self.control.heads['p5_s_' + K]['complete_source_versions'].pop(),
                 'differ from the publication inventory': lambda: self.rows['windows'].append({'a': 2}),
                 'must not qualify': lambda: setattr(self, 'ranked', True)}
        for message, mutate in cases.items():
            with self.subTest(message=message):
                self.setUp();mutate()
                with self.assertRaisesRegex(ValueError, message):
                    self.verify()
