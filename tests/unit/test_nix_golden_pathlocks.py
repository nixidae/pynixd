"""The store's locks against `src/libstore-tests/pathlocks.cc` (nixidae/nixidae#1693).

Nix's `lockFile` is `flock`; pynixd calls `flock` in the helpers that take the store's locks, and shares the lock
files with Nix. The garbage collector's lock is the one helper with both kinds: `open_gc_lock` is `openLockFile`,
`try_gc_lock_exclusive` and `try_gc_lock_shared` are `lockFile(fd, ltWrite or ltRead, false)`, and
`release_gc_lock` unlocks and closes. `lock_tmp_dir` is the collector's lock of a `tmp-` directory. Each case
opens two descriptors of one file, because a lock belongs to an open file description.
"""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

from pynixd_store.collect import lock_tmp_dir, try_gc_lock_exclusive
from pynixd_store.verify import open_gc_lock, release_gc_lock, try_gc_lock_shared
from tests._conftest.nix_golden import unaccounted

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

SOURCE = "libstore-tests/pathlocks.cc"

NOT_PORTED: dict[str, str] = {}

DATA: dict[str, str | None] = {}

HAND_PORTED: set[str] = set()


def ports[F](*keys: str) -> Callable[[F], F]:
    def mark(test: F) -> F:
        HAND_PORTED.update(keys)
        return test

    return mark


def test_every_case_is_ported_or_has_a_reason() -> None:
    missing, stale = unaccounted(SOURCE, HAND_PORTED, NOT_PORTED)
    assert missing == []
    assert stale == [], "an entry names no case of the pinned Nix"


def two(tmp_path: Path) -> tuple[int, int]:
    return open_gc_lock(tmp_path), open_gc_lock(tmp_path)


@ports("LockFileTest.exclusiveConflictsWithExclusive")
def test_an_exclusive_lock_keeps_out_another(tmp_path: Path) -> None:
    a, b = two(tmp_path)
    assert try_gc_lock_exclusive(a)
    assert not try_gc_lock_exclusive(b)
    release_gc_lock(a)
    release_gc_lock(b)


@ports("LockFileTest.sharedLocksCoexist")
def test_shared_locks_coexist(tmp_path: Path) -> None:
    a, b = two(tmp_path)
    assert try_gc_lock_shared(a)
    assert try_gc_lock_shared(b)
    release_gc_lock(a)
    release_gc_lock(b)


@ports("LockFileTest.sharedConflictsWithExclusive")
def test_a_shared_lock_keeps_out_an_exclusive_one(tmp_path: Path) -> None:
    a, b = two(tmp_path)
    assert try_gc_lock_shared(a)
    assert not try_gc_lock_exclusive(b)
    release_gc_lock(a)
    release_gc_lock(b)


@ports("LockFileTest.exclusiveConflictsWithShared")
def test_an_exclusive_lock_keeps_out_a_shared_one(tmp_path: Path) -> None:
    a, b = two(tmp_path)
    assert try_gc_lock_exclusive(a)
    assert not try_gc_lock_shared(b)
    release_gc_lock(a)
    release_gc_lock(b)


@ports("LockFileTest.unlockReleases")
def test_an_unlock_lets_another_lock(tmp_path: Path) -> None:
    a, b = two(tmp_path)
    assert try_gc_lock_exclusive(a)
    assert not try_gc_lock_exclusive(b)
    release_gc_lock(a)
    assert try_gc_lock_exclusive(b)
    release_gc_lock(b)


@ports("LockFileTest.closingReleases")
def test_a_close_lets_another_lock(tmp_path: Path) -> None:
    a, b = two(tmp_path)
    assert try_gc_lock_exclusive(a)
    assert not try_gc_lock_exclusive(b)
    os.close(a)
    assert try_gc_lock_exclusive(b)
    release_gc_lock(b)


@ports("LockFileTest.downgradeAllowsShared")
def test_a_downgraded_lock_lets_another_share(tmp_path: Path) -> None:
    a, b = two(tmp_path)
    assert try_gc_lock_exclusive(a)
    assert try_gc_lock_shared(a)
    assert try_gc_lock_shared(b)
    assert not try_gc_lock_exclusive(b)
    release_gc_lock(a)
    release_gc_lock(b)


@ports("LockFileTest.directory")
def test_a_directory_lock_keeps_out_another(tmp_path: Path) -> None:
    """`LocalStore::createTempDirInStore` locks a `tmp-` directory so; the collector skips one it cannot lock."""
    directory = tmp_path / "dir"
    directory.mkdir()
    a = lock_tmp_dir(directory)
    assert a is not None
    assert lock_tmp_dir(directory) is None
    os.close(a)
    b = lock_tmp_dir(directory)
    assert b is not None
    os.close(b)
