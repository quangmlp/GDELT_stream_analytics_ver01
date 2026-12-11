"""Mockable streaming HTTP retrieval, retry and timeout handling."""
import logging
import http.client
from pathlib import Path
import os
import time
import urllib.error
import urllib.request

LOGGER = logging.getLogger("ingestion.downloader")

class RetrievalError(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status

class Client:
    def __init__(self, opener=urllib.request.urlopen, *, timeout=30, retries=2, sleep=time.sleep):
        self.opener, self.timeout, self.retries, self.sleep = opener, timeout, retries, sleep
        self.completed_downloads = 0
        self.completed_bytes = 0
        self.download_seconds = 0.0
        if timeout <= 0 or retries < 0:
            raise ValueError("timeout must be positive and retries nonnegative")

    def download(self, url: str, destination: str | Path) -> None:
        began = time.monotonic()
        for attempt in range(self.retries + 1):
            try:
                LOGGER.info("Download start url=%s attempt=%d", url, attempt + 1)
                with self.opener(url, timeout=self.timeout) as response, open(destination, "wb") as out:
                    status = getattr(response, "status", 200)
                    if status != 200:
                        raise urllib.error.HTTPError(url, status, "Non-200 response", {}, None)
                    total = 0
                    while chunk := response.read(1024 * 1024):
                        out.write(chunk)
                        total += len(chunk)
                    out.flush()
                    os.fsync(out.fileno())
                    length = response.headers.get("Content-Length")
                    if length is not None and total != int(length):
                        raise OSError("Incomplete HTTP response")
                self.completed_downloads += 1
                self.completed_bytes += total
                self.download_seconds += time.monotonic() - began
                LOGGER.info("Download complete url=%s bytes=%d path=%s", url, total, destination)
                return
            except (OSError, ValueError, urllib.error.URLError, http.client.HTTPException) as exc:
                code = getattr(exc, "code", None)
                if isinstance(exc, urllib.error.HTTPError):
                    exc.close()
                retryable = code is None or code in (404, 408, 429) or code >= 500
                if not retryable or attempt == self.retries:
                    LOGGER.error("Download failure url=%s attempt=%d error=%s", url, attempt + 1, exc)
                    raise RetrievalError("unavailable" if code in (404, 410) else "failed", str(exc)) from exc
                LOGGER.warning("Download retry url=%s attempt=%d error=%s", url, attempt + 1, exc)
                self.sleep(min(2**attempt, 30))

    def lines(self, url, snapshot):
        self.download(url, snapshot)
        with open(snapshot, encoding="utf-8") as stream:
            yield from stream
