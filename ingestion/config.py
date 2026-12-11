"""Explicit local runtime paths; relative CLI paths are repository-relative."""
from dataclasses import dataclass
from pathlib import Path

REPOSITORY_ROOT = Path(__file__).resolve().parent.parent


def absolute(path: str | Path) -> Path:
    path = Path(path).expanduser()
    return (path if path.is_absolute() else REPOSITORY_ROOT / path).resolve()


@dataclass(frozen=True)
class RuntimePaths:
    root: Path
    bronze: Path
    intermediate: Path
    manifests: Path
    logs: Path

    @classmethod
    def create(cls, root: str | Path = '.local-data', *, bronze=None,
               intermediate=None, manifests=None, logs=None):
        root = absolute(root)
        return cls(root, absolute(bronze) if bronze else root / 'bronze',
                   absolute(intermediate) if intermediate else root / 'intermediate',
                   absolute(manifests) if manifests else root / 'manifests',
                   absolute(logs) if logs else root / 'logs' / 'ingestion')

    def as_dict(self):
        return {key: str(value) for key, value in vars(self).items()}


def resolve_paths(root: str | Path | RuntimePaths) -> RuntimePaths:
    return root if isinstance(root, RuntimePaths) else RuntimePaths.create(root)
