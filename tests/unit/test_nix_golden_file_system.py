"""Paths against `src/libutil-tests/file-system.cc` (nixidae/nixidae#1693).

`absPath` and `canonPath` are `roots.abs_path` and `roots.canon_path`: a GC root's link name goes through both. The
darwin builder has its own `canon_path` and `_in_dir` (`isDirOrInDir`) for the sandbox profile, and calls `_in_dir`
only on canonical paths, so its cases run through `canon_path` first. The other cases test C++ file helpers, where
pynixd uses `os`, `pathlib` and `tempfile`.
"""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

import pytest

from pynixd_store import roots
from pynixd_store.builder import darwin
from tests._conftest.nix_golden import unaccounted

if TYPE_CHECKING:
    from collections.abc import Callable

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

CANON_PATHS: list[tuple[Callable[[str], str], type[Exception]]] = [
    (roots.canon_path, roots.RootError),
    (darwin.canon_path, ValueError),
]


def test_every_case_is_ported_or_has_a_reason() -> None:
    missing, stale = unaccounted(SOURCE, PORTED, NOT_PORTED)
    assert missing == []
    assert stale == [], "an entry names no case of the pinned Nix"


def test_an_absolute_path() -> None:
    assert roots.abs_path("/") == "/"
    assert roots.abs_path("") == os.getcwd()
    assert roots.abs_path(roots.abs_path(os.getcwd())) == roots.abs_path(os.getcwd())
    assert roots.abs_path("/some/path/with/trailing/dot/.") == "/some/path/with/trailing/dot"


@pytest.mark.parametrize(("canon_path", "error"), CANON_PATHS, ids=["roots", "darwin"])
@pytest.mark.parametrize("path", ["/this/is/a/path//", "/this/./is/a/path/./", "/this/a/../is/a////path/foo/.."])
def test_a_canonical_path(canon_path: Callable[[str], str], error: type[Exception], path: str) -> None:
    assert canon_path(path) == "/this/is/a/path"


@pytest.mark.parametrize(("canon_path", "error"), CANON_PATHS, ids=["roots", "darwin"])
@pytest.mark.parametrize("path", [".", "..", "../", ""])
def test_a_relative_path_has_no_canonical_form(
    canon_path: Callable[[str], str], error: type[Exception], path: str
) -> None:
    with pytest.raises(error):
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
    assert darwin._in_dir(darwin.canon_path(path), darwin.canon_path(directory)) is expected
