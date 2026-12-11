"""Opt-in native checks of the default/explicit Python worker launcher."""
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile
import unittest


def worker_identity(_):
    import importlib.metadata
    import sys
    return {'executable': sys.executable, 'prefix': sys.prefix,
            'boto3': importlib.metadata.version('boto3'),
            'pyspark': importlib.metadata.version('pyspark')}


def child(result):
    from processing.streaming.job import spark_session
    from storage.config import Settings
    spark = spark_session(Settings.environment('CANONICAL'), '.local-data/phase3/ivy')
    try:
        identity = worker_identity(None)
        workers = spark.sparkContext.parallelize([0], 1).map(worker_identity).collect()
        assert workers == [identity], (workers, identity)
        assert spark.sparkContext.pythonExec == os.environ['PYSPARK_PYTHON']
        Path(result).write_text(json.dumps({'driver': identity, 'workers': workers,
            'launcher': spark.sparkContext.pythonExec,
            'configured_worker': spark.conf.get('spark.pyspark.python')}, indent=2) + '\n')
    finally:
        spark.stop()


@unittest.skipUnless(os.environ.get('RUN_WORKER_RUNTIME_NATIVE') == '1',
                     'Opt-in exact native Spark runtime and existing service configuration')
class WorkerRuntimeTests(unittest.TestCase):
    def test_default_and_explicit_launcher_preserve_project_dependencies(self):
        parent = Path('.local-data/audits/worker-runtime')
        parent.mkdir(parents=True, exist_ok=True)
        root = Path(tempfile.mkdtemp(prefix='native-', dir=parent)).resolve()
        wrapper = root / 'explicit-python'
        wrapper.write_text('#!/bin/sh\nexec ' + shlex.quote(sys.executable) + ' "$@"\n')
        wrapper.chmod(0o700)
        for mode in ('default', 'explicit'):
            environment = dict(os.environ)
            environment.pop('PYSPARK_PYTHON', None)
            if mode == 'explicit':
                environment['PYSPARK_PYTHON'] = str(wrapper)
            output = root / (mode + '.json')
            with (root / (mode + '.log')).open('w') as log:
                completed = subprocess.run([sys.executable, '-B', __file__, '--child', str(output)],
                    env=environment, stdout=log, stderr=subprocess.STDOUT, timeout=180)
            self.assertEqual(completed.returncode, 0, str(root / (mode + '.log')))
            record = json.loads(output.read_text())
            self.assertEqual(record['launcher'], sys.executable if mode == 'default' else str(wrapper))
            self.assertEqual(record['configured_worker'], record['launcher'])
        print('Native worker runtime evidence:', root)


if __name__ == '__main__':
    if len(sys.argv) > 1 and sys.argv[1] == '--child':
        sys.path.insert(0, str(Path.cwd()))
        child(sys.argv[2])
    else:
        unittest.main()
