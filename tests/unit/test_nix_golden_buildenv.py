"""`builtin:buildenv` against `src/libstore-tests/buildenv.cc` (nixidae/nixidae#1693).

`buildProfile` is `build_profile`, which builds the profile in a directory where Nix builds it in memory. Each
package holds a chain of directories named `d`, and a file named after it at the bottom.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

import pytest

from pynixd_store.builder.buildenv import BuildenvError, build_profile
from pynixd_store.nar_fs import MAX_DEPTH, dump_path
from tests._conftest.nix_golden import unaccounted

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

SOURCE = "libstore-tests/buildenv.cc"

ANSI = re.compile(r"\x1b\[[0-9;]*m")
TOO_DEEP = "exceeds maximum NAR directory depth"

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


def package(root: Path, name: str, depth: int, *, with_file: bool = True) -> tuple[str, bool, int]:
    """`BuildProfileTest::makePackage` (`buildenv.cc:24`): active, priority 5."""
    path = root / name
    bottom = path.joinpath(*["d"] * depth)
    bottom.mkdir(parents=True)
    if with_file:
        (bottom / name).write_bytes(b"")
    return str(path), True, 5


def profile(root: Path) -> Path:
    out = root / "out"
    out.mkdir()
    return out


def refusal(out: Path, packages: list[tuple[str, bool, int]]) -> str:
    with pytest.raises(BuildenvError) as refused:
        build_profile(str(out), packages)
    return ANSI.sub("", str(refused.value))


@ports("BuildProfileTest.acceptsMaximumNarDepth")
def test_a_profile_as_deep_as_a_nar_allows_is_built(tmp_path: Path) -> None:
    out = profile(tmp_path)
    build_profile(str(out), [package(tmp_path, name, MAX_DEPTH - 2) for name in ("first", "second", "third")])
    bottom = out.joinpath(*["d"] * (MAX_DEPTH - 2))
    assert bottom.is_dir()
    assert not bottom.is_symlink()
    assert sorted(p.name for p in bottom.iterdir()) == ["first", "second", "third"]
    assert b"".join(dump_path(out))


@ports("BuildProfileTest.rejectsExcessiveNarDepthWhenExpandingSymlink")
def test_a_symlink_expanded_past_the_nar_depth_is_refused(tmp_path: Path) -> None:
    out = profile(tmp_path)
    packages = [package(tmp_path, name, MAX_DEPTH - 1) for name in ("first", "second")]
    deepest = "/" + "/".join(["d"] * (MAX_DEPTH - 1) + ["first"])
    assert refusal(out, packages) == f"path '{deepest}' {TOO_DEEP} of {MAX_DEPTH}"


@ports("BuildProfileTest.rejectsExcessiveNarDepthWhenMergingDirectory")
def test_a_directory_merged_past_the_nar_depth_is_refused(tmp_path: Path) -> None:
    out = profile(tmp_path)
    packages = [
        package(tmp_path, "first", MAX_DEPTH - 1, with_file=False),
        package(tmp_path, "second", MAX_DEPTH - 1, with_file=False),
        package(tmp_path, "third", MAX_DEPTH - 1),
    ]
    assert TOO_DEEP in refusal(out, packages)
