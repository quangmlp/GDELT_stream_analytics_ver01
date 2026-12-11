"""Archive byte checksums and ZIP integrity validation."""
import logging
import hashlib
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
import zipfile
import zlib
from ingestion.downloader.sources import Source

LOGGER = logging.getLogger("ingestion.validator")


@dataclass(frozen=True)
class ValidationResult:
    valid: bool
    reason: str
    sha256: str
    md5: str
    compressed_size: int
    member: str | None = None
    expanded_size: int | None = None
    empty: bool = False


def inspect_archive(path: Path, source: Source) -> ValidationResult:
    """Return file-level diagnostics without deleting or modifying the source."""
    sha, md5, size = digest(path), digest(path, "md5"), path.stat().st_size
    try:
        if source.size is not None and size != source.size:
            raise ValueError("Manifest size mismatch")
        if source.md5 and md5 != source.md5:
            raise ValueError("Manifest MD5 mismatch")
        with zipfile.ZipFile(path) as archive:
            members = archive.infolist()
            if len(members) != 1 or members[0].is_dir() or members[0].flag_bits & 1:
                raise ValueError("Expected one unencrypted data member")
            if archive.testzip() is not None:
                raise ValueError("ZIP CRC mismatch")
            member = members[0]
            name = PurePosixPath(member.filename)
            if name.name != member.filename or name.suffix.lower() != ".csv":
                raise ValueError("Expected a single CSV data member at the ZIP root")
            return ValidationResult(True, "VALID_EMPTY" if member.file_size == 0 else "VALID",
                                    sha, md5, size, member.filename, member.file_size, member.file_size == 0)
    except (ValueError, zipfile.BadZipFile, OSError, RuntimeError, EOFError, zlib.error, NotImplementedError) as exc:
        return ValidationResult(False, str(exc), sha, md5, size)


def digest(path: str | Path, algorithm: str = "sha256") -> str:
    h = hashlib.new(algorithm)
    with open(path, "rb") as stream:
        while chunk := stream.read(1024 * 1024):
            h.update(chunk)
    return h.hexdigest()

def validate_zip(path: Path, source: Source) -> str:
    LOGGER.info("ZIP validation start source=%s path=%s", source.key, path)
    result = inspect_archive(path, source)
    if not result.valid:
        raise ValueError(result.reason)
    LOGGER.info("ZIP/checksum validation passed source=%s sha256=%s empty=%s", source.key, result.sha256, result.empty)
    return result.member
