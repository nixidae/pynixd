"""File system sinks against `src/libutil-tests/fs-sink.cc` (nixidae/nixidae#1693).

`RestoreSink` is `nar_fs.restore_path`, fed the NAR of a tree, and `copyRecursive` into a sink is `nar_fs.copy_path`,
which makes what a restore of the source's NAR makes. Nix's tree is a `MemorySourceAccessor`; here it is a directory,
and two trees are compared by their NARs (`dump_path`), as Nix compares them.
"""

from __future__ import annotations

import io
from typing import TYPE_CHECKING

import pytest

from pynixd_store.nar_fs import copy_path, dump_path, restore_path
from tests._conftest.nix_golden import unaccounted

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

SOURCE = "libutil-tests/fs-sink.cc"

NO_SINK_OBJECTS = (
    "pynixd has no sink of file system objects: it reads a NAR with `nar_parse`, restores it with `restore_path`, "
    "and reads a flat file's bytes from the restored file (`add.content_hash`)"
)

NOT_PORTED: dict[str, str] = {
    "RegularFileSink.passesOnContents": NO_SINK_OBJECTS,
    "RegularFileSink.notesOtherObjects": NO_SINK_OBJECTS,
    "NullFileSystemObjectSink.acceptsEverything": NO_SINK_OBJECTS,
}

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
    assert sorted(HAND_PORTED & NOT_PORTED.keys()) == [], "a case is both ported and not"


def make_tree(at: Path) -> Path:
    """`makeTree` (`fs-sink.cc:17`): every kind of file system object a sink makes."""
    at.mkdir()
    (at / "file").write_bytes(b"contents")
    (at / "script").write_bytes(b"#!/bin/sh\n")
    (at / "script").chmod(0o755)
    (at / "dir").mkdir()
    (at / "dir" / "nested").write_bytes(b"nested contents")
    (at / "dir" / "empty").mkdir()
    (at / "link").symlink_to("dir/nested")
    return at


def nar(path: Path) -> bytes:
    return b"".join(dump_path(path))


def restore(dest: Path, data: bytes) -> None:
    restore_path(dest, io.BytesIO(data).read)


@ports("copyRecursive.copiesEverything")
def test_a_copy_holds_the_whole_tree(tmp_path: Path) -> None:
    tree = make_tree(tmp_path / "tree")
    copy_path(tree, tmp_path / "out")
    assert nar(tmp_path / "out") == nar(tree)


@ports("copyRecursive.copiesSubtree")
def test_a_copy_of_a_subtree_holds_it_alone(tmp_path: Path) -> None:
    tree = make_tree(tmp_path / "tree")
    copy_path(tree / "dir", tmp_path / "out")
    assert sorted(p.name for p in (tmp_path / "out").iterdir()) == ["empty", "nested"]
    assert nar(tmp_path / "out") == nar(tree / "dir")


@ports("RestoreSinkTest.restoresTree")
def test_a_restore_makes_the_tree(tmp_path: Path) -> None:
    tree = make_tree(tmp_path / "tree")
    restore(tmp_path / "out", nar(tree))
    assert nar(tmp_path / "out") == nar(tree)


@ports("RestoreSinkTest.restoresSingleFile")
def test_a_restore_of_a_file_makes_the_file(tmp_path: Path) -> None:
    tree = make_tree(tmp_path / "tree")
    restore(tmp_path / "out", nar(tree / "file"))
    assert (tmp_path / "out").read_bytes() == b"contents"


@ports("RestoreSinkTest.refusesExisting")
def test_a_restore_keeps_what_is_there(tmp_path: Path) -> None:
    """A sink only ever creates new entries."""
    tree = make_tree(tmp_path / "tree")
    dest = tmp_path / "out"
    dest.write_bytes(b"already here")
    with pytest.raises(FileExistsError):
        restore(dest, nar(tree / "file"))
    assert dest.read_bytes() == b"already here"
