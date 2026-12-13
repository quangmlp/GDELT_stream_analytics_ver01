"""Measurement and check-recording helpers shared by the local qualification harnesses (M3/M4 incremental, M6
bootstrap, UNRESOLVED-operation reconciliation). Linux /proc only; no service or path dependency."""
import json
import os
from pathlib import Path


class Checks:
    def __init__(self, path):
        self.path, self.items = path, []

    def add(self, scenario, name, passed, **detail):
        self.items.append({'scenario': scenario, 'check': name, 'pass': bool(passed), **detail})
        print(('PASS ' if passed else 'FAIL ') + scenario + ' ' + name, json.dumps(detail, default=str)[:300], flush=True)

    def summary(self):
        return {'checks': len(self.items), 'failed': [i['check'] for i in self.items if not i['pass']]}


def cpu_seconds(pid):
    """utime+stime of a process and its children still alive, from /proc (Linux)."""
    total = 0
    ticks = os.sysconf('SC_CLK_TCK')
    for p in [pid] + _children(pid):
        try:
            fields = Path(f'/proc/{p}/stat').read_text().rsplit(')', 1)[1].split()
            total += int(fields[11]) + int(fields[12])
        except FileNotFoundError:
            pass
    return total / ticks


def _children(pid):
    out = []
    for task in Path('/proc').glob('[0-9]*'):
        try:
            if int((task / 'stat').read_text().rsplit(')', 1)[1].split()[1]) == pid:
                out.append(int(task.name))
                out += _children(int(task.name))
        except (FileNotFoundError, ValueError, IndexError):
            pass
    return out


def rss_mb(pid):
    total = 0
    for p in [pid] + _children(pid):
        try:
            for line in Path(f'/proc/{p}/status').read_text().splitlines():
                if line.startswith('VmRSS:'):
                    total += int(line.split()[1])
        except FileNotFoundError:
            pass
    return total / 1024


def dir_bytes(path):
    total = 0
    for root, _, files in os.walk(path):
        for f in files:
            try:
                total += os.path.getsize(os.path.join(root, f))
            except OSError:
                pass
    return total
