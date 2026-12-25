"""Paths against `src/libutil-tests/file-system.cc` (nixidae/nixidae#1693).

`absPath` and `canonPath` are `roots.abs_path` and `canon_path`: a GC root's link name goes through both. The
darwin builder has `_in_dir` (`isDirOrInDir`) for the sandbox profile, and calls it
only on canonical paths, so its cases run through `canon_path` first. The other cases test C++ file helpers, where
pynixd uses `os`, `pathlib` and `tempfile`.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from nix_daemon_protocol.store_path import canon_path
from pynixd_store import roots
from pynixd_store.builder import darwin
from tests._conftest.nix_golden import unaccounted

SOURCE = "libutil-tests/file-system.cc"

PORTED = {
    "absPath.doesntChangeRoot",
    "absPath.turnsEmptyPathIntoCWD",
    "absPath.isIdempotent",
    "absPath.pathIsCanonicalised",
    "canonPath.removesTrailingSlashes",
    "canonPath.removesDots",
    "canonPath.removesDots2",
    "canonPath.requiresAbsolutePath",
    "isDirOrInDir.trueForSameDirectory",
    "isDirOrInDir.falseForDisjunctPaths",
    "isDirOrInDir.relativePaths",
    "isDirOrInDir.relativePathsTwice",
    "canonPath.resolvesSymlinks",
    "replaceSymlink.replacesSymlink",
}

HELPER = "a C++ file helper; pynixd uses `os`, `pathlib` and `tempfile`"
NO_IS_IN_DIR = "pynixd has only `isDirOrInDir` (`builder/darwin.py`); nothing asks whether a path is strictly below"

NOT_PORTED: dict[str, str] = {
    "absPath.usesOptionalBasePathWhenGiven": "`abs_path` takes no base: pynixd resolves a path only against the cwd",
    "isDirOrInDir.trueForEmptyPaths": "darwin canonicalises a path before `_in_dir`, and an empty path has no canonical form",
    **dict.fromkeys(
        (
            "isInDir.trivialCase",
            "isInDir.notInDir",
            "isInDir.emptyDir",
            "isInDir.hiddenSubdirectory",
            "isInDir.ellipsisEntry",
            "isInDir.sameDir",
            "isInDir.sameDirDot",
            "isInDir.dotDotPrefix",
        ),
        NO_IS_IN_DIR,
    ),
    **dict.fromkeys(
        (
            "baseNameOf.emptyPath",
            "baseNameOf.pathOnRoot",
            "baseNameOf.relativePath",
            "baseNameOf.pathWithTrailingSlashRoot",
            "baseNameOf.trailingSlash",
            "baseNameOf.trailingSlashes",
            "baseNameOf.absoluteNothingSlashNothing",
            "pathExists.rootExists",
            "pathExists.cwdExists",
            "pathExists.bogusPathDoesNotExist",
            "chmodIfNeeded.works",
            "chmodIfNeeded.nonexistent",
            "DirectoryIterator.works",
            "DirectoryIterator.nonexistent",
            "createAnonymousTempFile.works",
            "FdSource.restartWorks",
            "createTempDir.works",
            "MovePathTest.works",
            "MovePathTest.nonWritableDirectories",
            "MovePathTest.symlinkReplacesSymlink",
            "MovePathTest.symlinkReplacesRegular",
        ),
        HELPER,
    ),
}

DATA: dict[str, str | None] = {}


def test_every_case_is_ported_or_has_a_reason() -> None:
    missing, stale = unaccounted(SOURCE, PORTED, NOT_PORTED)
    assert missing == []
    assert stale == [], "an entry names no case of the pinned Nix"


def test_an_absolute_path() -> None:
    assert roots.abs_path("/") == "/"
    assert roots.abs_path("") == os.getcwd()
    assert roots.abs_path(roots.abs_path(os.getcwd())) == roots.abs_path(os.getcwd())
    assert roots.abs_path("/some/path/with/trailing/dot/.") == "/some/path/with/trailing/dot"


@pytest.mark.parametrize("path", ["/this/is/a/path//", "/this/./is/a/path/./", "/this/a/../is/a////path/foo/.."])
def test_a_canonical_path(path: str) -> None:
    assert canon_path(path) == "/this/is/a/path"


@pytest.mark.parametrize("path", [".", "..", "../", ""])
def test_a_relative_path_has_no_canonical_form(path: str) -> None:
    with pytest.raises(ValueError, match=r"absolute path|empty path"):
        canon_path(path)


@pytest.mark.parametrize(
    ("path", "directory", "expected"),
    [
        ("/nix", "/nix", True),
        ("/", "/", True),
        ("/foo", "/bar", False),
        ("/foo/..", "/foo", False),
        ("/foo/..", "/foo/.", False),
        ("/foo/bar", "/foo", True),
        ("/foobar", "/foo", False),
    ],
)
def test_a_path_is_the_directory_or_below_it(path: str, directory: str, expected: bool) -> None:
    assert darwin._in_dir(canon_path(path), canon_path(directory)) is expected


def test_a_link_replaced_twice_leaves_only_the_link(tmp_path: Path) -> None:
    """pynixd replaces a link with `roots.make_symlink` (`IndirectRootStore::makeSymlink`): a temporary link, then a
    rename over the old one, as `replaceSymlink` does."""
    link = str(tmp_path / "link")
    roots.make_symlink(link, "first")
    assert os.readlink(link) == "first"
    roots.make_symlink(link, "second")
    roots.make_symlink(link, "third")
    assert os.readlink(link) == "third"
    assert os.listdir(tmp_path) == ["link"]


def test_a_canonical_path_resolves_symlinks_only_when_asked(tmp_path: Path) -> None:
    """`canonPath.resolvesSymlinks`: pynixd's resolving `canonPath` is `os.path.realpath` (`builder/buildenv.py`), and
    `canon_path` resolves nothing."""
    target = tmp_path / "target"
    target.mkdir()
    (target / "file").write_bytes(b"contents")
    (tmp_path / "relative").symlink_to("target")
    (tmp_path / "absolute").symlink_to(target)
    expected = os.path.realpath(target / "file")
    assert os.path.realpath(tmp_path / "relative" / "file") == expected
    assert os.path.realpath(tmp_path / "absolute" / "file") == expected
    assert Path(expected).read_bytes() == b"contents"
    assert canon_path(f"{tmp_path}/relative/file") == f"{canon_path(str(tmp_path))}/relative/file"
