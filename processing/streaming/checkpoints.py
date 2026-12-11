"""Version-pinned, read-only interpretation of Spark 4.1 offset logs.

Spark writes offsets before invoking foreachBatch. We read them without editing
Spark metadata; unknown versions/layouts fail closed. Binding lives beside it.
"""
import json
from pathlib import Path

from storage.local import locked
from storage.manifests import serialize


def bind(checkpoint, contract):
    checkpoint = Path(checkpoint).resolve()
    binding = checkpoint.with_name(checkpoint.name + '.binding.json')
    with locked(binding.with_suffix('.lock')):
        if binding.exists():
            if json.loads(binding.read_text()) != contract:
                raise ValueError('Incompatible checkpoint reuse')
        else:
            if checkpoint.exists() and any(checkpoint.iterdir()):
                raise ValueError('Existing checkpoint has no processing binding')
            binding.write_bytes(serialize(contract))
    return checkpoint


def offsets(checkpoint, batch_id):
    lines = (Path(checkpoint) / 'offsets' / str(batch_id)).read_text().splitlines()
    if len(lines) != 3 or lines[0] != 'v1':
        raise ValueError('Unsupported Spark offset log; expected 4.1 single-source v1')
    json.loads(lines[1])  # validate metadata, never infer progress from row min/max
    result = json.loads(lines[2])
    if not isinstance(result, dict):
        raise ValueError('Missing Kafka source offsets')
    return result


def boundary(checkpoint, batch_id, initial):
    end = offsets(checkpoint, batch_id)
    start = offsets(checkpoint, batch_id - 1) if batch_id else initial
    if set(start) != set(end) or any(set(start[t]) != set(end[t]) for t in start):
        raise ValueError('Topic/partition inventory changed')
    if any(int(end[t][p]) < int(start[t][p]) for t in start for p in start[t]):
        raise ValueError('Kafka offset regression')
    return {'start': start, 'end': end}
