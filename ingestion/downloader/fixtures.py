"""Local fixture transport for the same HTTP client/coordinator, with no network fallback."""
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from urllib.error import HTTPError
from urllib.parse import urlsplit
from .http import Client


def fixture_client(directory: str | Path, **kwargs) -> Client:
    directory = Path(directory).resolve()

    @contextmanager
    def opener(url, timeout):
        path = directory / Path(urlsplit(url).path).name
        if not path.is_file():
            raise HTTPError(url, 404, 'Fixture unavailable', {}, None)
        with path.open('rb') as stream:
            yield SimpleNamespace(read=stream.read, status=200,
                                  headers={'Content-Length': str(path.stat().st_size)})
    client = Client(opener, **kwargs)
    client.transport = "fixture"
    client.fixture_directory = directory
    return client
