"""A staging directory whose delete fails still lets go of its lock, so the collector may take what is left.

Held, the lock kept a failed delta's tree and its hard links to the hits for the life of the process.
"""

from __future__ import annotations

import fcntl
import os
from typing import TYPE_CHECKING

import pytest

from pynixd_store import add
from pynixd_store.add import TempDir

if TYPE_CHECKING:
    from pathlib import Path


def test_a_failed_delete_releases_the_lock(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    temp = TempDir.create(tmp_path)

    def refuse(path: Path) -> None:
        raise PermissionError(f"cannot delete {path}")

    monkeypatch.setattr(add, "delete_path", refuse)
    with pytest.raises(PermissionError):
        temp.remove()
    with pytest.raises(OSError, match="Bad file descriptor"):
        os.fstat(temp.fd)
    other = os.open(temp.path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
    finally:
        os.close(other)
