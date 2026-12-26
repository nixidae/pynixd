"""``add.delete_path`` deletes a tree whose names go away while it works (nixidae/nixidae#2240)."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

import structlog.testing

from pynixd_store import add

if TYPE_CHECKING:
    from pathlib import Path

    import pytest


def test_a_name_that_is_gone_when_its_turn_comes_is_deleted(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    tree = tmp_path / "chroot"
    (tree / "store").mkdir(parents=True)
    for name in ("a.drv", "b.drv", "c.drv"):
        (tree / "store" / name).write_text("x")
    unlink = os.unlink
    taken: list[str] = []

    def another_hand_first(name: str, *, dir_fd: int | None = None) -> None:
        if not taken:
            taken.append(name)
            unlink(name, dir_fd=dir_fd)
        unlink(name, dir_fd=dir_fd)

    monkeypatch.setattr(os, "unlink", another_hand_first)
    with structlog.testing.capture_logs() as logs:
        add.delete_path(tree)

    assert not tree.exists()
    assert [(log["event"], log["count"], log["first"]) for log in logs] == [("delete_found_names_gone", 1, taken)]


def test_a_directory_that_is_gone_when_its_turn_comes_is_deleted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    tree = tmp_path / "chroot"
    (tree / "sub").mkdir(parents=True)
    open_to_delete = add._open_to_delete

    def another_hand_first(name: str | Path, dir_fd: int | None) -> int:
        if name == "sub":
            os.rmdir(name, dir_fd=dir_fd)
        return open_to_delete(name, dir_fd)

    monkeypatch.setattr(add, "_open_to_delete", another_hand_first)
    add.delete_path(tree)

    assert not tree.exists()
