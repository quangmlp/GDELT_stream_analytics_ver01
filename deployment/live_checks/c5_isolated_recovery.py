"""C5 isolated live refusal checks (run inside a one-off Job built from the deployed driver template).

Exercises the deployed `deployment.recovery.recover` with real inputs where possible:
- the real Kubernetes stop proof (computed on the control machine from live Pods/Nodes, passed in);
- the real Spark master/worker proof (live HTTP);
- real control-store reads (owner, claim head, dirty rows) through a read-only wrapper;
- real Kafka offset validation against a scratch copy of the epoch's checkpoint offsets.

Isolation: every work root is a scratch copy under an emptyDir. The epoch volume is mounted
read-only. `release_owner` is forbidden, so even an unexpected pass cannot release a real owner.
The only injected states are named per case (stale marker identity, PID-only proof, expired claim
overlay, offset beyond the log end). Exit status is 0 only if every case behaves as expected.
"""
import hashlib
import json
import os
import shutil
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.request import urlopen

from deployment.node import configure, unresolved_attempts
from deployment.recovery import recover
from deployment.settings import fingerprint, load


class ReadOnlyControl:
    """Real reads, optional named overlays; all writes refused."""
    def __init__(self, real, overlay=None, extra_dirty=()):
        self.real, self.overlay, self.extra_dirty = real, dict(overlay or {}), list(extra_dirty)

    def get(self, table, key):
        return self.overlay[(table, key)] if (table, key) in self.overlay else self.real.get(table, key)

    def rows(self, table):
        return self.real.rows(table) + (self.extra_dirty if table == 'dirty' else [])

    def release_owner(self, *args, **kwargs):
        raise RuntimeError('HARNESS: release_owner is forbidden in isolated checks')


def main(epoch, scratch=Path('/scratch')):
    from processing.streaming.checkpoints import offsets
    from processing.streaming.runtime import validate_source
    from storage.control import Control
    from storage.manifests import artifact
    c = load(os.environ['GDELT_CONFIG']);domain = configure(c)
    source = Path('/work/epochs') / epoch
    proof = json.loads(Path('/run/c5/proof.json').read_text())
    config_sha, art = fingerprint(c), artifact()[1]
    contract_raw = (source / 'contract.json').read_bytes();contract = json.loads(contract_raw)
    fetch = lambda url: json.load(urlopen(url, timeout=10))
    master = f'http://spark-master.{domain}:8080/json/'
    now = datetime.now(timezone.utc)
    real = Control(os.environ['M04_CANONICAL_DSN'])
    claim_key = 'm06:claim:' + contract['gold_namespace']

    def snapshot():
        return json.dumps({'owner': real.get('owners', 'canonical'), 'claim': real.get('heads', claim_key),
                           'dirty': len(real.rows('dirty'))}, sort_keys=True, default=str)

    def work_root(name, *, marker=None, bump=False):
        work = scratch / name;(work / 'execution' / 'attempts').mkdir(parents=True)
        (work / 'contract.json').write_bytes(contract_raw)
        checkpoint = source / 'execution' / 'checkpoint'
        for part in ('offsets', 'commits', 'metadata'):
            src = checkpoint / part
            if src.is_dir():shutil.copytree(src, work / 'execution' / 'checkpoint' / part)
            elif src.is_file():shutil.copy2(src, work / 'execution' / 'checkpoint' / part)
        detail = None
        if bump:
            commits = work / 'execution' / 'checkpoint' / 'commits'
            last = max(int(p.name) for p in commits.iterdir() if p.name.isdecimal())
            path = work / 'execution' / 'checkpoint' / 'offsets' / str(last)
            lines = path.read_text().splitlines();values = offsets(work / 'execution' / 'checkpoint', last)
            topic = sorted(values)[0];partition = sorted(values[topic])[0]
            detail = {'batch': last, 'topic': topic, 'partition': partition, 'recorded': values[topic][partition]}
            values[topic][partition] = int(values[topic][partition]) + 10_000_000
            detail['injected'] = values[topic][partition]
            path.write_text('\n'.join([lines[0], lines[1], json.dumps(values)]))
        pod = proof['driver_pods'][0]
        value = {'attempt_id': 'c5-' + name, 'state': 'STARTED', 'started_at': now.isoformat(), 'pod_uid': pod['uid'],
                 'config_sha256': config_sha, 'artifact': art, 'contract_sha256': hashlib.sha256(contract_raw).hexdigest(),
                 'query_epoch': contract['query_epoch'], 'harness': True}
        value.update(marker or {})
        (work / 'execution' / 'attempts' / (value['attempt_id'] + '.json')).write_text(json.dumps(value))
        return work, detail

    expired = {('heads', claim_key): {'lease_until': (now - timedelta(minutes=1)).isoformat(), 'harness_injected': True}}
    pending = [{'query_epoch': contract['query_epoch'], 'state': 'PENDING', 'claim': {'id': 'c5-harness'}, 'harness_injected': True}]
    cases = [
        ('baseline-real-inputs', {}, None, {}, 'PASS'),
        ('stale-identity', {'marker': {'config_sha256': '0' * 64}}, None, {}, 'Stale identity'),
        ('remote-pid-only', {}, {**proof, 'driver_pods': [], 'remote_pid': {'pid': 1, 'host': os.environ.get('POD_IP'), 'alive': False}},
         {}, 'Ambiguous driver loss'),
        ('expired-claim', {}, None, {'overlay': expired, 'extra_dirty': pending}, 'Expired claim bound to pending work'),
        ('missing-offsets', {'bump': True}, None, {}, 'Checkpoint offsets expired/truncated'),
    ]
    results, ok = [], True
    try:
        for name, build, case_proof, control_kw, expected in cases:
            before = snapshot()
            work, detail = work_root(name, **build)
            control = ReadOnlyControl(real, **control_kw)
            try:
                outcome = recover(work, case_proof or proof, control=control, config_sha256=config_sha, artifact=art,
                                  fetch=fetch, master_url=master, validate_offsets=validate_source, now=now)
                observed = 'PASS';message = json.dumps(outcome, sort_keys=True, default=str)
            except Exception as error:  # the refusal message is the observation
                observed = type(error).__name__;message = str(error)
            after = snapshot()
            resolved = sorted(p.name for p in (work / 'execution' / 'attempts').glob('*.resolved.json'))
            passed = (observed == 'PASS') if expected == 'PASS' else (observed == 'ValueError' and expected in message)
            passed = passed and before == after and (bool(resolved) == (expected == 'PASS'))
            passed = passed and (bool(unresolved_attempts(work)) == (expected != 'PASS'))
            ok = ok and passed
            row = {'case': name, 'expected': expected, 'observed': observed, 'message': message[:400], 'injected': detail,
                   'resolved_markers_in_scratch': resolved, 'real_control_unchanged': before == after, 'result': 'PASS' if passed else 'FAIL'}
            results.append(row);print(json.dumps(row, sort_keys=True, default=str), flush=True)
    finally:
        real.close()
    summary = {'c5_isolated': 'PASS' if ok else 'FAIL', 'epoch': epoch, 'cases': len(results),
               'proof_driver_pods': [p['pod'] for p in proof['driver_pods']], 'config_sha256': config_sha, 'artifact': art}
    print(json.dumps(summary, sort_keys=True), flush=True)
    return 0 if ok else 1


if __name__ == '__main__':
    sys.exit(main(sys.argv[1]))
