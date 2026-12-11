"""Atomic local metadata and deterministic serialization."""
from contextlib import contextmanager
from datetime import datetime, timezone
import base64
import fcntl
import json
import os
from pathlib import Path
import tempfile
def now() -> str:
    return datetime.now(timezone.utc).isoformat()

def encode(value):
    if isinstance(value, bytes):
        return base64.b64encode(value).decode("ascii")
    if hasattr(value, "isoformat"):
        return value.isoformat()
    raise TypeError(type(value).__name__)

def dumps(value) -> str:
    return json.dumps(value, default=encode, ensure_ascii=False, sort_keys=True, separators=(",", ":"))

def atomic_json(path: Path, value: dict) -> None:
    atomic_text(path, dumps(value) + "\n")

@contextmanager
def locked(root):
    root.mkdir(parents=True, exist_ok=True)
    with (root / ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            yield
        finally:
            fcntl.flock(lock, fcntl.LOCK_UN)


def atomic_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(dir=path.parent, prefix=".pending-")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as out:
            out.write(text)
            out.flush()
            os.fsync(out.fileno())
        os.replace(name, path)
    finally:
        if os.path.exists(name):
            os.unlink(name)
