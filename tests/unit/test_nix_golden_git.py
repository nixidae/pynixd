"""Git hashing against `src/libutil-tests/git.cc` (nixidae/nixidae#1693).

`git::dumpHash` is `git_hash`, `dumpBlobPrefix` is `git_blob_prefix` and `dumpTree` is `git_tree`. pynixd writes
Git objects only to hash them: it parses none, and it lists no Git remote.
"""

from __future__ import annotations

import hashlib
import os
from typing import TYPE_CHECKING

import pytest

from pynixd_store.add import GitMode, git_blob_prefix, git_hash, git_tree
from tests._conftest.nix_golden import unaccounted, unit_test_data

if TYPE_CHECKING:
    from pathlib import Path

SOURCE = "libutil-tests/git.cc"

PORTED = {
    "GitMode.gitMode_directory",
    "GitMode.gitMode_executable",
    "GitMode.gitMode_regular",
    "GitMode.gitMode_symlink",
    "GitTest.blob_write",
    "GitTest.tree_sha1_write",
    "GitTest.tree_sha256_write",
}

PARSES = "pynixd parses no Git object: it hashes what it writes, and a Git store path's import checks that hash"
LS_REMOTE = "`git ls-remote` serves the Git fetcher, which runs in the evaluator"

NOT_PORTED: dict[str, str] = {
    "GitTest.blob_read": PARSES,
    "GitTest.blob_read_large_size": PARSES,
    "GitTest.tree_sha1_read": PARSES,
    "GitTest.tree_sha256_read": PARSES,
    "GitTest.both_roundrip": PARSES,
    "GitLsRemote.parseSymrefLineWithReference": LS_REMOTE,
    "GitLsRemote.parseSymrefLineWithNoReference": LS_REMOTE,
    "GitLsRemote.parseObjectRefLine": LS_REMOTE,
}

DATA: dict[str, str | None] = {
    "git/hello-world.bin": None,
    "git/hello-world-blob.bin": None,
    "git/tree-sha1.bin": None,
    "git/tree-sha256.bin": None,
    "git/tree-sha1.txt": "the input of `check-data.sh`, which checks the golden files with `git` itself",
    "git/tree-sha256.txt": "the input of `check-data.sh`, which checks the golden files with `git` itself",
    "git/check-data.sh": "checks the golden files with `git` itself; no case runs it",
}


def test_every_case_is_ported_or_has_a_reason() -> None:
    missing, stale = unaccounted(SOURCE, PORTED, NOT_PORTED)
    assert missing == []
    assert stale == [], "an entry names no case of the pinned Nix"


def data(name: str) -> bytes:
    return (unit_test_data(SOURCE) / "git" / name).read_bytes()


@pytest.mark.parametrize(
    ("mode", "raw"),
    [
        (GitMode.DIRECTORY, 0o040000),
        (GitMode.EXECUTABLE, 0o100755),
        (GitMode.REGULAR, 0o100644),
        (GitMode.SYMLINK, 0o120000),
    ],
)
def test_a_mode_has_git_raw_mode(mode: GitMode, raw: int) -> None:
    assert int(mode) == raw
    assert GitMode(raw) is mode


def test_each_kind_of_file_gets_its_mode(tmp_path: Path) -> None:
    (tmp_path / "regular").write_bytes(b"x")
    (tmp_path / "executable").write_bytes(b"x")
    (tmp_path / "executable").chmod(0o755)
    (tmp_path / "directory").mkdir()
    os.symlink("regular", tmp_path / "symlink")

    assert {
        name: git_hash(tmp_path / name, "sha1")[0] for name in ("regular", "executable", "directory", "symlink")
    } == {
        "regular": GitMode.REGULAR,
        "executable": GitMode.EXECUTABLE,
        "directory": GitMode.DIRECTORY,
        "symlink": GitMode.SYMLINK,
    }


def test_a_blob_is_its_golden_encoding(tmp_path: Path) -> None:
    contents = data("hello-world.bin")
    assert git_blob_prefix(len(contents)) + contents == data("hello-world-blob.bin")
    (tmp_path / "blob").write_bytes(contents)
    assert git_hash(tmp_path / "blob", "sha1")[1] == hashlib.sha1(data("hello-world-blob.bin")).digest()


@pytest.mark.parametrize(
    ("algo", "blob", "empty_tree"),
    [
        ("sha1", "63ddb340119baf8492d2da53af47e8c7cfcd5eb2", "4b825dc642cb6eb9a060e54bf8d69288fbee4904"),
        (
            "sha256",
            "ce60f5ad78a08ac24872ef74d78b078f077be212e7a246893a1a5d957dfbc8b1",
            "6ef19b41225c5369f1c104d45d8d85efa9b057b53b14b4b9b939dd74decc5321",
        ),
    ],
)
def test_a_tree_is_its_golden_encoding(algo: str, blob: str, empty_tree: str) -> None:
    tree = git_tree(
        [
            (b"quuX", GitMode.SYMLINK, bytes.fromhex(blob)),
            (b"baZ", GitMode.DIRECTORY, bytes.fromhex(empty_tree)),
            (b"bAr", GitMode.EXECUTABLE, bytes.fromhex(blob)),
            (b"Foo", GitMode.REGULAR, bytes.fromhex(blob)),
        ]
    )
    assert tree == data(f"tree-{algo}.bin")


@pytest.mark.parametrize("algo", ["sha1", "sha256"])
def test_an_empty_directory_hashes_as_the_empty_tree(algo: str, tmp_path: Path) -> None:
    assert git_hash(tmp_path, algo)[1] == hashlib.new(algo, git_tree([])).digest()
