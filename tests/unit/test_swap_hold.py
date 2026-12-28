"""The hold that has the kernel swap only as its last resort (`builder/swap_hold.py`, nixidae/nixidae#2208)."""

from __future__ import annotations

import fcntl
import threading
import time
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import IO, Any

import anyio
import pytest

from pynixd_store.builder import cgroup
from pynixd_store.builder.memory_floor import AFTER_SECONDS
from pynixd_store.builder.swap_hold import LEAST_DIRTY, SwapHold, keep, works

OWN = (60, 7)
HELD = (1, 0)


@dataclass(frozen=True, slots=True)
class Node:
    builds: Path
    swappiness: Path
    lru_gen: Path
    saved: Path

    def hold(self) -> SwapHold:
        """Of one pynixd."""
        busy = partial(works, self.builds, self.builds.parent)
        return SwapHold(busy, self.swappiness, self.lru_gen, self.saved)

    def builds_run(self, *, running: bool) -> None:
        (self.builds / "cgroup.events").write_text(f"populated {int(running)}\nfrozen 0\n")

    def dirty(self, size: int) -> None:
        (self.builds.parent / "memory.stat").write_text(f"anon 1\nfile_dirty {size}\n")

    def values(self) -> tuple[int, int] | None:
        """``None`` while ``keep`` writes: a plain file stands in for ``/proc``, and its write truncates first."""
        swappiness, lru_gen = self.swappiness.read_text(), self.lru_gen.read_text()
        if not swappiness or not lru_gen:
            return None
        return int(swappiness), int(lru_gen, 0)


@pytest.fixture
def node(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Node:
    node = Node(tmp_path / "unit" / "builds", tmp_path / "swappiness", tmp_path / "lru_gen", tmp_path / "saved")
    node.builds.mkdir(parents=True)
    node.swappiness.write_text("60\n")
    node.lru_gen.write_text("0x0007\n")
    node.saved.touch()
    node.builds_run(running=False)
    node.dirty(0)
    monkeypatch.setattr(cgroup, "builds", lambda: node.builds)
    return node


def _later(monkeypatch: pytest.MonkeyPatch) -> None:
    later = time.monotonic() + AFTER_SECONDS
    monkeypatch.setattr(time, "monotonic", lambda: later)


def test_the_machines_values_come_back_after_the_last_build(node: Node, monkeypatch: pytest.MonkeyPatch) -> None:
    hold = node.hold()
    hold.step()
    assert node.values() == OWN, "no build runs"
    node.builds_run(running=True)
    hold.step()
    assert node.values() == HELD
    assert node.saved.read_text()
    node.builds_run(running=False)
    hold.step()
    assert node.values() == HELD, "other work reads back what it lost"
    _later(monkeypatch)
    hold.step()
    assert node.values() == OWN
    assert not node.saved.read_text()


def test_a_copy_into_the_store_counts_as_a_build(node: Node) -> None:
    node.dirty(LEAST_DIRTY)
    node.hold().step()
    assert node.values() == HELD


def test_the_next_pynixd_restores_what_a_killed_one_left(node: Node) -> None:
    node.builds_run(running=True)
    node.hold().step()
    node.builds_run(running=False)
    node.hold().step()
    assert node.values() == OWN
    assert not node.saved.read_text()


def test_the_next_pynixd_that_builds_restores_them_too(node: Node) -> None:
    node.builds_run(running=True)
    node.hold().step()
    after = node.hold()
    after.step()
    after.lift()
    assert node.values() == OWN


@pytest.mark.parametrize(
    "left",
    [
        b"{",
        b"\xff\xfe",
        b"[60, 7]",
        b'"60"',
        b'{"swappiness": "60"}',
        b'{"swappiness": 201}',
        b'{"swappiness": -1, "lru_gen": 8}',
        b'{"lru_gen": true}',
        b'{"other": 1}',
        b"[" * 100_000,
        b"9" * 5000,
    ],
    ids=[
        "cut",
        "not-text",
        "list",
        "string",
        "text-value",
        "too-high",
        "both-out-of-range",
        "bool",
        "other-name",
        "deep",
        "long-number",
    ],
)
def test_the_next_pynixd_starts_whatever_the_file_holds(node: Node, left: bytes) -> None:
    """It takes no value from it that the kernel's setting cannot have, and holds as with an empty one.

    nixidae/security#87.
    """
    node.saved.write_bytes(left)
    hold = node.hold()
    hold.lift()
    assert node.values() == OWN
    node.builds_run(running=True)
    hold.step()
    assert node.values() == HELD
    hold.lift()
    assert node.values() == OWN
    assert not node.saved.read_text()


class _Killed(Exception):
    pass


def test_a_pynixd_that_is_killed_while_it_saves_leaves_the_machines_values(
    node: Node, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The settings are held then, so without them the next one takes 1 and 0 for the machine's own. nixidae/nixidae#2369."""
    node.builds_run(running=True)
    hold = node.hold()
    hold.step()
    node.swappiness.write_text("30\n")
    opens = Path.open

    def killed(path: Path, mode: str = "r", *args: Any, **kwargs: Any) -> IO[Any]:
        file = opens(path, mode, *args, **kwargs)
        if path == node.saved and ("w" in mode or "+" in mode):
            file.close()
            raise _Killed
        return file

    with monkeypatch.context() as patched:
        patched.setattr(Path, "open", killed)
        with pytest.raises(_Killed):
            hold.step()
    node.hold().lift()
    assert node.values() == (30, 7)


def test_a_good_value_beside_a_bad_one_comes_back(node: Node) -> None:
    node.saved.write_text('{"swappiness": 60, "lru_gen": 99}')
    node.swappiness.write_text("1\n")
    node.lru_gen.write_text("0x0000\n")
    node.hold().lift()
    assert node.values() == (60, 0)


def test_an_admins_zero_stays(node: Node) -> None:
    """Nothing is swapped then, so the other setting stays too."""
    node.swappiness.write_text("0\n")
    hold = node.hold()
    node.builds_run(running=True)
    hold.step()
    assert node.values() == (0, 7)
    hold.lift()
    assert node.values() == (0, 7)


def test_an_admins_new_value_comes_back_too(node: Node) -> None:
    hold = node.hold()
    node.builds_run(running=True)
    hold.step()
    node.swappiness.write_text("10\n")
    hold.step()
    assert node.values() == HELD
    hold.lift()
    assert node.values() == (10, 7)


def test_an_admins_zero_during_the_hold_stays(node: Node) -> None:
    hold = node.hold()
    node.builds_run(running=True)
    hold.step()
    node.swappiness.write_text("0\n")
    hold.step()
    hold.lift()
    assert node.values() == (0, 7)


def test_an_idle_pynixd_does_not_fight_one_that_builds(node: Node, tmp_path: Path) -> None:
    """An update starts the new builder beside the old one, whose builds go on."""
    node.builds_run(running=True)
    old = node.hold()
    old.step()
    idle = tmp_path / "new" / "builds"
    idle.mkdir(parents=True)
    (idle / "cgroup.events").write_text("populated 0\n")
    (idle.parent / "memory.stat").write_text("file_dirty 0\n")
    new = SwapHold(partial(works, idle, idle.parent), node.swappiness, node.lru_gen, node.saved)
    new.step()
    old.step()
    for _ in range(3):
        new.step()
        assert node.values() == HELD
    old.lift()
    assert node.values() == OWN


def test_it_reads_no_value_that_another_pynixd_is_writing(node: Node) -> None:
    """The kernel sets the bits of 7 one by one. A node kept 0x0001 after an update of its builder."""
    node.builds_run(running=True)
    hold = node.hold()
    thread = threading.Thread(target=hold.step)
    with node.saved.open("a") as other:
        fcntl.flock(other, fcntl.LOCK_EX)
        node.lru_gen.write_text("0x0001\n")
        thread.start()
        thread.join(0.2)
        assert thread.is_alive(), "it waits for the other"
        assert node.values() == (60, 1)
        node.lru_gen.write_text("0x0007\n")
    thread.join()
    hold.lift()
    assert node.values() == OWN


def test_a_kernel_without_the_second_setting(node: Node) -> None:
    node.lru_gen.unlink()
    hold = node.hold()
    node.builds_run(running=True)
    hold.step()
    assert node.swappiness.read_text() == "1"
    hold.lift()
    assert node.swappiness.read_text() == "60"
    assert not node.lru_gen.exists()


async def test_a_stopped_pynixd_leaves_the_machines_values(node: Node) -> None:
    node.builds_run(running=True)
    async with anyio.create_task_group() as tg:
        tg.start_soon(keep, node.swappiness, node.lru_gen, node.saved)
        with anyio.fail_after(5):
            # A file has no event to wait on.
            while node.values() != HELD:
                await anyio.sleep(0.01)
        tg.cancel_scope.cancel()
    assert node.values() == OWN


async def test_a_file_that_it_may_not_write_ends_it(node: Node, tmp_path: Path) -> None:
    node.builds_run(running=True)
    with anyio.fail_after(5):
        await keep(tmp_path / "absent", node.lru_gen, None)
    assert node.values() == OWN
