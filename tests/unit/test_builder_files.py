"""Root writes the builder's files in a directory that the build user owns (nixidae/security#89)."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

import pytest

from pynixd_store.builder import local, users as build_users

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path


@pytest.mark.parametrize("link", [os.symlink, os.link], ids=["symlink", "hard-link"])
def test_a_builder_file_never_writes_through_what_is_there(tmp_path: Path, link: Callable[[Path, Path], None]) -> None:
    """`writeBuilderFile` creates each file with `O_EXCL` and follows no link (`unix-derivation-builder.cc:832`)."""
    other = tmp_path / "other"
    other.write_text("kept")
    directory = tmp_path / "build"
    directory.mkdir()
    link(other, directory / ".attrs.json")

    with pytest.raises(FileExistsError):
        local._write_builder_files(directory, {".attrs.json": b"{}"}, None)
    assert other.read_text() == "kept"


def test_a_new_owner_is_the_links_own_and_not_its_targets(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[bool] = []

    def chown(_path: object, _uid: int, _gid: int, *, follow_symlinks: bool = True) -> None:
        calls.append(follow_symlinks)

    monkeypatch.setattr(os, "chown", chown)
    build_users.chown_to(build_users.BuildUser(1, 1, -1), tmp_path)
    assert calls == [False]
