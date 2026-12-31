"""A restore into a store with `auto-optimise-store` shares content with `.links` as it unpacks (nixidae/nixidae#1937).

`nar_fs.InlineLinks`: a small file or a symlink whose `.links` entry exists becomes a hard link to it, and
its bytes are never written. Every other file gets its link name from the bytes the restore wrote, so the
placement links it without reading it back. The names must be the ones `optimise.link_name` reads, or the
store would hold two entries for one content, one under a name Nix never finds.
"""

from __future__ import annotations

import errno
import io
import os
import stat
from typing import TYPE_CHECKING

import pytest

from pynixd_store import native, optimise
from pynixd_store.add import IGNORED_ACLS, Placement, _move_into_place, stage_nar, unpack_nar
from pynixd_store.nar_fs import INLINE_LINK_LIMIT, InlineLinks, dump_path
from tests._conftest.rust import BACKENDS

if TYPE_CHECKING:
    from pathlib import Path

LARGE = bytes(range(256)) * ((INLINE_LINK_LIMIT // 256) + 4)
"""Past the limit: hashed as written, never held."""


@pytest.fixture(autouse=True, params=BACKENDS)
def _backend(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> None:
    if request.param == "python":
        monkeypatch.setattr(native, "module", None)


def _tree(root: Path) -> None:
    """Every kind of node the names cover, as an unpacked store path holds them."""
    root.mkdir()
    (root / "bin").mkdir()
    (root / "bin" / "tool").write_bytes(b"#!/bin/sh\n")
    (root / "bin" / "tool").chmod(0o555)
    (root / "share").mkdir()
    (root / "share" / "same-bytes-not-executable").write_bytes(b"#!/bin/sh\n")
    (root / "share" / "empty").write_bytes(b"")
    (root / "share" / "large").write_bytes(LARGE)
    (root / "share" / "copy-a").write_bytes(b"twice\n")
    (root / "share" / "copy-b").write_bytes(b"twice\n")
    (root / "share" / "link").symlink_to("../bin/tool")
    for path in [root / "share" / name for name in ("same-bytes-not-executable", "empty", "large", "copy-a", "copy-b")]:
        path.chmod(0o444)


def _nar(root: Path) -> bytes:
    return b"".join(dump_path(root))


def _restore(dest: Path, nar: bytes, links_dir: Path) -> InlineLinks:
    links = InlineLinks(os.fsencode(links_dir))
    unpack_nar(dest, io.BytesIO(nar).read, links)
    return links


def _store(tmp_path: Path) -> tuple[Path, Path]:
    store = tmp_path / "store"
    links_dir = store / ".links"
    links_dir.mkdir(parents=True)
    return store, links_dir


def _place(store: Path, links_dir: Path, nar: bytes, name: str, *, inline: bool) -> InlineLinks | None:
    """An import's own steps (`stage_into_place`): the stage, then `_move_into_place`."""
    placement = Placement(IGNORED_ACLS, links_dir)
    staged = store / f".stage-{name}"
    done = stage_nar(staged, io.BytesIO(nar).read, placement.inline_links_dir if inline else None)
    _move_into_place(staged, store / name, placement, done.links)
    return done.links


def test_each_name_is_the_one_optimise_reads(tmp_path: Path) -> None:
    """A plain file, an executable, an empty file, a large file and a symlink: the executable mark is in the hash."""
    source = tmp_path / "source"
    _tree(source)
    _store_dir, links_dir = _store(tmp_path)
    dest = tmp_path / "dest"

    links = _restore(dest, _nar(source), links_dir)

    names = {os.fsdecode(below): name for below, name in links.missed.items()}
    expected = {
        f"/{path.relative_to(dest)}": optimise.link_name(path)
        for path in dest.rglob("*")
        if not path.is_dir() or path.is_symlink()
    }
    # The second copy is a hard link to the first, so only one of the two is named.
    del expected["/share/copy-b"]
    assert names == expected
    assert names["/bin/tool"] != names["/share/same-bytes-not-executable"]


def test_a_restore_makes_no_links_entry(tmp_path: Path) -> None:
    """The restore runs before the NAR hash is checked: an entry a failed import made would leak."""
    source = tmp_path / "source"
    _tree(source)
    _store_dir, links_dir = _store(tmp_path)

    _restore(tmp_path / "dest", _nar(source), links_dir)

    assert os.listdir(links_dir) == []


def test_a_copy_inside_one_nar_is_a_hard_link_to_the_first(tmp_path: Path) -> None:
    source = tmp_path / "source"
    _tree(source)
    _store_dir, links_dir = _store(tmp_path)
    dest = tmp_path / "dest"

    _restore(dest, _nar(source), links_dir)

    assert os.lstat(dest / "share" / "copy-a").st_ino == os.lstat(dest / "share" / "copy-b").st_ino


def test_a_known_small_file_is_linked_and_never_written(tmp_path: Path) -> None:
    source = tmp_path / "source"
    _tree(source)
    store, links_dir = _store(tmp_path)
    nar = _nar(source)
    _place(store, links_dir, nar, "aaa-first", inline=True)

    links = _place(store, links_dir, nar, "bbb-second", inline=True)

    assert links is not None
    second = store / "bbb-second"
    for below in ("bin/tool", "share/same-bytes-not-executable", "share/empty", "share/copy-a", "share/link"):
        path = second / below
        assert os.lstat(path).st_ino == os.lstat(links_dir / optimise.link_name(path)).st_ino, below
    # Every small file, both copies and the symlink: the first import made each entry.
    assert links.hits == 6
    assert {os.fsdecode(below) for below in links.missed} == {"/share/large"}
    large = second / "share" / "large"
    assert os.lstat(large).st_ino == os.lstat(links_dir / optimise.link_name(large)).st_ino


def test_an_import_leaves_the_tree_a_readback_import_leaves(tmp_path: Path) -> None:
    """Same files, modes, times and sharing; and `nix store optimise` after it finds nothing to link."""
    source = tmp_path / "source"
    _tree(source)
    nar = _nar(source)
    trees = {}
    for inline in (False, True):
        store, links_dir = _store(tmp_path / str(inline))
        _place(store, links_dir, nar, "aaa-first", inline=inline)
        _place(store, links_dir, nar, "bbb-second", inline=inline)
        trees[inline] = _shape(store)
        stats = optimise.OptimiseStats()
        optimise.optimise_path(
            store, optimise.load_inode_hash(links_dir), real_store_dir=store, links_dir=links_dir, stats=stats
        )
        assert stats.files_linked == 0
    assert trees[True] == trees[False]


def _shape(store: Path) -> dict[str, tuple[int, int, int, int]]:
    """Each node's mode, mtime, link count and which inode group it falls in, by path below *store*."""
    groups: dict[int, int] = {}
    shape = {}
    for path in sorted(store.rglob("*")):
        if path == store / ".links":
            # Its own mtime is the clock's; its entries are compared.
            continue
        st = os.lstat(path)
        group = groups.setdefault(st.st_ino, len(groups)) if not stat.S_ISDIR(st.st_mode) else -1
        shape[str(path.relative_to(store))] = (st.st_mode, int(st.st_mtime), st.st_nlink, group)
    return shape


def test_a_corrupt_entry_is_no_hit(tmp_path: Path) -> None:
    """An entry of the wrong size is not shared; the placement replaces it, as `optimise_path` does."""
    source = tmp_path / "source"
    source.mkdir()
    (source / "file").write_bytes(b"right\n")
    (source / "file").chmod(0o444)
    store, links_dir = _store(tmp_path)
    name = optimise.link_name(source / "file")
    (links_dir / name).write_bytes(b"wrong size\n")

    links = _place(store, links_dir, _nar(source), "aaa-path", inline=True)

    assert links is not None
    assert links.hits == 0
    placed = store / "aaa-path" / "file"
    assert placed.read_bytes() == b"right\n"
    assert os.lstat(placed).st_ino == os.lstat(links_dir / name).st_ino


def test_an_entry_at_its_link_limit_is_written_instead(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """`EMLINK`: the entry holds the most links the file system allows, so the restore writes the bytes.

    Python's: `test_native_unpack.py` reaches the real limit for Rust, which does not call `os.link`.
    """
    monkeypatch.setattr(native, "module", None)
    source = tmp_path / "source"
    source.mkdir()
    (source / "empty").write_bytes(b"")
    (source / "empty").chmod(0o444)
    store, links_dir = _store(tmp_path)
    nar = _nar(source)
    _place(store, links_dir, nar, "aaa-first", inline=True)
    real_link = os.link

    def full(src: bytes, dst: bytes, *, follow_symlinks: bool = True) -> None:
        if os.fsencode(src).startswith(os.fsencode(links_dir)):
            raise OSError(errno.EMLINK, os.strerror(errno.EMLINK))
        real_link(src, dst, follow_symlinks=follow_symlinks)

    monkeypatch.setattr(os, "link", full)
    dest = tmp_path / "dest"
    links = _restore(dest, nar, links_dir)

    assert links.hits == 0
    assert (dest / "empty").read_bytes() == b""
    assert os.lstat(dest / "empty").st_nlink == 1
