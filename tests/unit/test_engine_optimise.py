"""The engine deduplicates store files as Nix does (`LocalStore::optimiseStore`).

`optimisePath_` (`optimise-store.cc`) hashes each file over its NAR, links the
first file of a hash under `.links`, and replaces a later file of the same hash
with a hard link to it. The `.links` entry's name is the NAR hash in Nix32, so
a link pynixd makes and a link the daemon makes for the same content share a
name and so share an inode.
"""

from __future__ import annotations

import hashlib
import os
from typing import TYPE_CHECKING, Any

import pytest

from pynixd_store import optimise
from pynixd_store.engine import StoreEngine
from pynixd_store.nar_fs import dump_path
from pynixd_store.store_layout import StoreLayout
from pynixd_store.utils import nix32_encode

if TYPE_CHECKING:
    from pathlib import Path

HELLO = b"hello\n"


def _links_name(content: bytes, tmp_path: Path) -> str:
    """The `.links` name Nix gives a regular file of *content*: Nix32 of its NAR hash."""
    probe = tmp_path / "probe"
    probe.write_bytes(content)
    probe.chmod(0o444)
    digest = hashlib.sha256()
    for piece in dump_path(probe):
        digest.update(piece)
    probe.unlink()
    return nix32_encode(digest.digest())


def _store(tmp_path: Path) -> tuple[Path, Path]:
    """A store directory and its `.links`, both empty."""
    store_dir = tmp_path / "store"
    links_dir = store_dir / ".links"
    links_dir.mkdir(parents=True)
    return store_dir, links_dir


def _write(store_dir: Path, name: str, content: bytes) -> Path:
    path = store_dir / name
    path.write_bytes(content)
    path.chmod(0o444)
    return path


def _optimise(store_dir: Path, links_dir: Path) -> optimise.OptimiseStats:
    stats = optimise.OptimiseStats()
    optimise.optimise_path(
        store_dir, optimise.load_inode_hash(links_dir), real_store_dir=store_dir, links_dir=links_dir, stats=stats
    )
    return stats


@pytest.mark.parametrize(
    ("value", "text"),
    [(0, "0.0 KiB"), (100, "0.1 KiB"), (2048, "2.0 KiB"), (1536 * 1024, "1.5 MiB")],
)
def test_render_size_matches_nix(value: int, text: str) -> None:
    """`renderSize`: the summary line reads at least kibibytes, `%.1f` of the unit."""
    assert optimise.render_size(value) == text


def test_two_files_of_one_content_share_an_inode(tmp_path: Path) -> None:
    store_dir, links_dir = _store(tmp_path)
    first = _write(store_dir, "aaa-one", HELLO)
    second = _write(store_dir, "bbb-two", HELLO)

    stats = _optimise(store_dir, links_dir)

    assert first.stat().st_ino == second.stat().st_ino
    # The two files plus the `.links` entry: three names for one inode.
    assert first.stat().st_nlink == 3
    assert stats.files_linked == 1
    assert stats.bytes_freed == len(HELLO)


def test_each_entry_made_is_listed_once_for_the_index(tmp_path: Path) -> None:
    """`created` holds the entry the first file made; the second file links to it and adds nothing."""
    store_dir, links_dir = _store(tmp_path)
    first = _write(store_dir, "aaa-one", HELLO)
    _write(store_dir, "bbb-two", HELLO)

    stats = _optimise(store_dir, links_dir)

    assert stats.created == [(first.stat().st_ino, _links_name(HELLO, tmp_path))]
    assert _optimise(store_dir, links_dir).created == []


def test_the_links_name_is_nix_s_nar_hash(tmp_path: Path) -> None:
    """The discriminating check: a link pynixd makes must match the daemon's name."""
    store_dir, links_dir = _store(tmp_path)
    _write(store_dir, "aaa-one", HELLO)

    _optimise(store_dir, links_dir)

    assert [entry.name for entry in os.scandir(links_dir)] == [_links_name(HELLO, tmp_path)]


def test_different_content_is_not_linked(tmp_path: Path) -> None:
    store_dir, links_dir = _store(tmp_path)
    one = _write(store_dir, "aaa-one", b"one\n")
    two = _write(store_dir, "bbb-two", b"two\n")

    _optimise(store_dir, links_dir)

    assert one.stat().st_ino != two.stat().st_ino
    assert len(list(os.scandir(links_dir))) == 2


def test_a_writable_regular_file_is_skipped(tmp_path: Path) -> None:
    """Nix skips a writable file: it may be mutated in place (`$fontconfig/var/cache`)."""
    store_dir, links_dir = _store(tmp_path)
    writable = store_dir / "aaa-one"
    writable.write_bytes(HELLO)
    writable.chmod(0o644)
    _write(store_dir, "bbb-two", HELLO)

    _optimise(store_dir, links_dir)

    # The writable file is never hashed, so it leaves no `.links` entry; the
    # read-only file still links itself.
    assert writable.stat().st_nlink == 1


def test_a_symlink_is_linked_on_linux(tmp_path: Path) -> None:
    """`CAN_LINK_SYMLINK`: two symlinks with the same target dedup, hashing the target."""
    store_dir, links_dir = _store(tmp_path)
    first = store_dir / "aaa-one"
    second = store_dir / "bbb-two"
    first.symlink_to("/nix/store/some-target")
    second.symlink_to("/nix/store/some-target")

    _optimise(store_dir, links_dir)

    assert os.lstat(first).st_ino == os.lstat(second).st_ino


def test_a_corrupted_link_is_replaced(tmp_path: Path) -> None:
    """A `.links` entry of the wrong size is dropped and re-created from the file."""
    store_dir, links_dir = _store(tmp_path)
    _write(store_dir, "aaa-one", HELLO)
    # A stale link of the right name but the wrong content (hence size).
    (links_dir / _links_name(HELLO, tmp_path)).write_bytes(b"corrupt and longer")

    _optimise(store_dir, links_dir)

    link = links_dir / _links_name(HELLO, tmp_path)
    assert link.read_bytes() == HELLO


def test_a_second_pass_changes_nothing(tmp_path: Path) -> None:
    """An already-linked file carries no work the next time."""
    store_dir, links_dir = _store(tmp_path)
    _write(store_dir, "aaa-one", HELLO)
    _write(store_dir, "bbb-two", HELLO)
    _optimise(store_dir, links_dir)

    again = _optimise(store_dir, links_dir)

    assert again.files_linked == 0


def test_a_nested_file_links_and_its_parent_is_restored_read_only(tmp_path: Path) -> None:
    """A file inside a store-path directory: Nix makes the directory writable, links, restores it."""
    store_dir, links_dir = _store(tmp_path)
    first_dir = store_dir / "aaa-one"
    second_dir = store_dir / "bbb-two"
    for directory in (first_dir, second_dir):
        directory.mkdir()
        (directory / "foo").write_bytes(HELLO)
        (directory / "foo").chmod(0o444)
        directory.chmod(0o555)
    before = {directory: (directory / "foo").stat().st_ino for directory in (first_dir, second_dir)}

    _optimise(store_dir, links_dir)

    assert (first_dir / "foo").stat().st_ino == (second_dir / "foo").stat().st_ino
    # The directory order decides which file is replaced (tmpfs and ext4 differ),
    # so find it by its new inode. Its directory is read-only again, with the store mtime.
    [replaced] = [directory for directory, ino in before.items() if (directory / "foo").stat().st_ino != ino]
    restored = replaced.stat()
    assert oct(restored.st_mode & 0o777) == oct(0o555)
    assert int(restored.st_mtime) == 1


async def _no_config() -> dict[str, Any]:
    raise AssertionError("optimiseStore reads no Nix setting")


async def test_the_engine_refuses_to_optimise_with_writes_off(tmp_path: Path) -> None:
    layout = StoreLayout.chroot(tmp_path)
    engine = StoreEngine(layout, writes=False, read_config=_no_config, on_change=lambda _: None, name="test")

    async def _hold(_path: str) -> None:
        raise AssertionError("the guard refuses before it walks a path")

    with pytest.raises(RuntimeError, match="this engine only reads the store"):
        await engine.optimise_store(hold=_hold)


def _record_fsyncs(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """The inode of each file that `os.fsync` gets."""
    synced: list[int] = []
    fsync = os.fsync

    def record(fd: int) -> None:
        synced.append(os.fstat(fd).st_ino)
        fsync(fd)

    monkeypatch.setattr(os, "fsync", record)
    return synced


def _share(store_dir: Path, links_dir: Path, path: Path, shared: optimise.SharedFiles | None) -> optimise.OptimiseStats:
    stats = optimise.OptimiseStats()
    optimise.optimise_path(path, set(), real_store_dir=store_dir, links_dir=links_dir, stats=stats, shared=shared)
    return stats


def test_a_shared_file_is_synced_once_before_an_older_path_links_to_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A stop of the machine checks the recent path that made the entry, and not the older one that shares it now."""
    store_dir, links_dir = _store(tmp_path)
    recent = _write(store_dir, "recent", HELLO)
    _share(store_dir, links_dir, recent, None)
    older = [_write(store_dir, name, HELLO) for name in ("older", "oldest")]
    synced = _record_fsyncs(monkeypatch)
    linked: list[bool] = []
    link = os.link

    def record_link(source: Path, target: Path, *, follow_symlinks: bool = True) -> None:
        linked.append(recent.stat().st_ino in synced)
        link(source, target, follow_symlinks=follow_symlinks)

    monkeypatch.setattr(os, "link", record_link)
    shared = optimise.SharedFiles()
    for path in older:
        assert _share(store_dir, links_dir, path, shared).files_linked == 1
        assert path.stat().st_ino == recent.stat().st_ino
    assert linked == [True, True]
    assert synced == [recent.stat().st_ino]


def test_a_pass_syncs_no_entry_that_it_made_or_that_a_syncfs_covered(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store_dir, links_dir = _store(tmp_path)
    _share(store_dir, links_dir, _write(store_dir, "covered", HELLO), None)
    synced = _record_fsyncs(monkeypatch)
    shared = optimise.SharedFiles(optimise.load_inode_hash(links_dir))
    for name, content in (("a", HELLO), ("b", b"new"), ("c", b"new")):
        _share(store_dir, links_dir, _write(store_dir, name, content), shared)
    assert (store_dir / "b").stat().st_ino == (store_dir / "c").stat().st_ino
    assert synced == []


def test_an_entry_that_changed_after_its_sync_is_not_shared(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A collector removes the entry and an add makes it again, between the sync and the link."""
    store_dir, links_dir = _store(tmp_path)
    recent = _write(store_dir, "recent", HELLO)
    _share(store_dir, links_dir, recent, None)
    older = _write(store_dir, "older", HELLO)
    before = older.stat().st_ino
    shared = optimise.SharedFiles()
    sync = shared.sync

    def replaced(link_path: Path) -> int | None:
        inode = sync(link_path)
        link_path.unlink()
        os.link(_write(store_dir, "newest", HELLO), link_path)
        return inode

    monkeypatch.setattr(shared, "sync", replaced)
    assert _share(store_dir, links_dir, older, shared).files_linked == 0
    assert older.stat().st_ino == before
    assert not list(store_dir.glob(".tmp-link*"))


def test_a_shared_symlink_needs_no_sync(tmp_path: Path) -> None:
    store_dir, links_dir = _store(tmp_path)
    for name in ("recent", "older"):
        (store_dir / name).symlink_to("target")
    _share(store_dir, links_dir, store_dir / "recent", None)
    assert _share(store_dir, links_dir, store_dir / "older", optimise.SharedFiles()).files_linked == 1
