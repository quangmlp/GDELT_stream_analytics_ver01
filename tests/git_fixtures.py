"""Clean temporary Git repositories for source-integrity tests; never the developer tree."""
from pathlib import Path
import subprocess

from deployment.package import ROOT


def git(repository, *args):
    return subprocess.run(['git', '-C', str(repository), '-c', 'user.name=test', '-c',
                           'user.email=test@example.invalid', *args],
                          check=True, capture_output=True, text=True).stdout.strip()


def clean_clone(directory):
    """Committed HEAD only: uncommitted developer changes cannot leak into a test export."""
    target = Path(directory) / 'repository'
    subprocess.run(['git', 'clone', '--quiet', '--no-hardlinks', str(ROOT), str(target)],
                   check=True, capture_output=True)
    return target


def commit(repository, message='test change'):
    git(repository, 'add', '--all')
    git(repository, 'commit', '--quiet', '--allow-empty', '-m', message)
    return git(repository, 'rev-parse', 'HEAD')
