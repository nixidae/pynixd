"""Read what a build's guest wrote on a share: the guest's kernel makes any kind of file there, with any content."""

from __future__ import annotations

import json
import os
import stat
from dataclasses import fields
from typing import TYPE_CHECKING, Any, Final

import structlog

from .usage import BuildUsage, UsageSample, UsageSource

if TYPE_CHECKING:
    from pathlib import Path

_log = structlog.get_logger(__name__)

MAX_BYTES: Final = 16 * 1024 * 1024
"""More than the usage samples of a day's build at one a second."""
_FLAGS: Final = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC


def read_guest_file(path: Path) -> bytes | None:
    """The first :data:`MAX_BYTES` of the regular file *path*; ``None`` when there is none, or something else is there."""
    try:
        fd = os.open(path, _FLAGS)
    except FileNotFoundError:
        return None
    except OSError as e:
        # ELOOP for a symlink, ENXIO for a socket.
        _log.warning("guest_file_refused", path=str(path), error=str(e))
        return None
    if not stat.S_ISREG(os.fstat(fd).st_mode):
        os.close(fd)
        _log.warning("guest_file_refused", path=str(path), error="not a regular file")
        return None
    with os.fdopen(fd, "rb") as file:
        return file.read(MAX_BYTES)


def read_guest_usage(path: Path) -> BuildUsage | None:
    """The usage the helper wrote in the guest at *path*; ``None`` when it wrote none, or none that can be read.

    Only the guest's own figures: the host's come from the host.
    """
    data = read_guest_file(path)
    if data is None:
        return None
    try:
        return _usage(json.loads(data))
    except (ValueError, TypeError, KeyError, AttributeError, RecursionError) as e:
        _log.warning("guest_usage_unreadable", path=str(path), error=str(e))
        return None


def _usage(record: dict[str, object]) -> BuildUsage:
    samples = record.get("samples", [])
    if not isinstance(samples, list):
        raise TypeError("samples is no list")
    # Any: the values are integers, for whichever fields the record has.
    numbers: dict[str, Any] = {}
    for field in fields(BuildUsage):
        value = record.get(field.name)
        if field.name in ("source", "samples") or field.name.startswith("host_") or value is None:
            continue
        numbers[field.name] = _count(value)
    return BuildUsage(
        source=UsageSource(record["source"]),
        samples=tuple(UsageSample(**{name: _count(value) for name, value in sample.items()}) for sample in samples),
        **numbers,
    )


def _count(value: object) -> int:
    # SQLite and PostgreSQL hold 64-bit integers.
    if type(value) is not int or not 0 <= value < 2**63:
        raise ValueError(f"{value!r:.40} is no count")
    return value
