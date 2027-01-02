"""A session's holds as temporary roots, for the collectors of other processes (nixidae/nixidae#2317)."""

from __future__ import annotations

import fcntl
import os
import time
from collections import Counter
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Final

import anyio
import pytest
from anyio import wait_all_tasks_blocked
from structlog.testing import capture_logs

from pynixd_store import asked as asked_module, temp_roots
from pynixd_store.asked import AskedPaths
from pynixd_store.temp_roots import Outcome, RootWriter, TempRoots, flock_writers
from tests._conftest.temp_roots import Collector, read_roots, short_path as short_path

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

PATHS: Final = [f"/nix/store/{index:032d}-asked" for index in range(12)]


@pytest.fixture(autouse=True)
async def bounded() -> AsyncIterator[None]:
    with anyio.fail_after(20):
        yield


@asynccontextmanager
async def _asked(state: Path) -> AsyncIterator[tuple[AskedPaths, RootWriter]]:
    async with RootWriter(state) as writer:
        yield AskedPaths(new_file=writer.session), writer


def _file(state: Path, asked: AskedPaths, holder: str) -> Path:
    name = asked.file_of(holder)
    assert name is not None
    return state / "temproots" / name


async def _settled(writer: RootWriter) -> None:
    """Every job queued before this one is done."""
    await writer.session().close()


async def test_a_file_lives_as_long_as_its_session(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(asked_module, "ROOTS_PER_WRITE", 5)
    async with _asked(tmp_path) as (asked, writer):
        await asked.note(PATHS, "copy")
        await asked.note(PATHS[:2], "other")
        await asked.note(PATHS[2:3])
        first, second = _file(tmp_path, asked, "copy"), _file(tmp_path, asked, "other")
        assert sorted(read_roots(first)) == PATHS
        assert sorted(read_roots(second)) == PATHS[:2]
        assert asked.files() == {first.name, second.name}

        asked.release("copy")
        await _settled(writer)
        assert not first.exists()
        assert second.exists()
        assert asked.files() == {second.name}


async def test_an_invalid_path_asked_about_again_and_again_is_one_line(tmp_path: Path) -> None:
    """A client that waits for a path asks for hours, and its file must not grow with each question."""
    async with _asked(tmp_path) as (asked, _writer):
        for _ in range(5):
            noted = await asked.note(PATHS[:2], "client")
            asked.forget(PATHS[:1], noted)
        assert Counter(read_roots(_file(tmp_path, asked, "client"))) == dict.fromkeys(PATHS[:2], 1)
        assert asked.held_by("client") == {PATHS[1]}


async def test_a_running_collector_is_told_before_the_answer(short_path: Path) -> None:
    collector = Collector(short_path)
    try:
        async with _asked(short_path) as (asked, _writer):
            await asked.note(PATHS[:2], "client")
            assert sorted(collector.roots) == PATHS[:2]
            assert sorted(read_roots(_file(short_path, asked, "client"))) == PATHS[:2]
    finally:
        collector.stop()


async def test_a_lock_with_no_socket_is_waited_for_and_named(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(temp_roots, "RETRY_DELAY", 0.01)
    monkeypatch.setattr(temp_roots, "WAIT_REPORTED_AFTER", 0.05)
    lock = os.open(tmp_path / "gc.lock", os.O_RDWR | os.O_CREAT, 0o600)
    fcntl.flock(lock, fcntl.LOCK_EX)
    answered = anyio.Event()

    async with _asked(tmp_path) as (asked, writer):

        async def ask() -> None:
            await asked.note(PATHS[:1], "client")
            answered.set()

        with capture_logs() as logs:
            async with anyio.create_task_group() as tg:
                tg.start_soon(ask)
                with anyio.move_on_after(0.3) as gave_up:
                    await asked.note(PATHS[1:2], "gone")
                assert gave_up.cancelled_caught, "the question did not wait for the lock"
                gone = _file(tmp_path, asked, "gone")
                asked.release("gone")
                await _settled(writer)
                assert not gone.exists()
                assert not answered.is_set()
                os.close(lock)
        assert read_roots(_file(tmp_path, asked, "client")) == PATHS[:1]
    waits = [line for line in logs if line["event"] == "temp_root_waits_for_collector"]
    assert len(waits) == 2
    assert waits[0]["lock_held_by"][0].startswith(f"{os.getpid()} (")


async def test_flock_writers_leaves_out_readers(tmp_path: Path) -> None:
    path = tmp_path / "lock"
    assert flock_writers(path) == []
    with path.open("w") as file:
        fcntl.flock(file, fcntl.LOCK_SH)
        assert flock_writers(path) == []


async def test_a_second_question_waits_for_the_write_of_the_first(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The path is held in memory by then, but another process reads the file."""
    written = anyio.Event()
    original = TempRoots.add_many

    async def slow(self: TempRoots, paths: tuple[str, ...]) -> bool:
        await written.wait()
        return await original(self, paths)

    monkeypatch.setattr(TempRoots, "add_many", slow)
    answers: list[list[str]] = []

    async with _asked(tmp_path) as (asked, _writer):

        async def ask() -> None:
            await asked.note(PATHS[:1], "client")
            answers.append(read_roots(_file(tmp_path, asked, "client")))

        async with anyio.create_task_group() as tg:
            tg.start_soon(ask)
            await wait_all_tasks_blocked()
            tg.start_soon(ask)
            await wait_all_tasks_blocked()
            assert answers == []
            written.set()
    assert len(answers) == 2
    assert all(PATHS[0] in roots for roots in answers)


async def test_a_state_directory_that_refuses_leaves_the_hold_in_memory(tmp_path: Path) -> None:
    (tmp_path / "temproots").write_text("")
    async with _asked(tmp_path) as (asked, _writer):
        await asked.note(PATHS[:1], "client")
        assert asked.holds(PATHS[0])
        asked.release("client")


async def test_a_session_that_ends_after_the_writer_leaves_no_file(tmp_path: Path) -> None:
    async with _asked(tmp_path) as (asked, _writer):
        await asked.note(PATHS[:1], "client")
        file = _file(tmp_path, asked, "client")
    asked.release("client")
    assert not file.exists()


async def test_a_close_that_nobody_waits_for_logs_its_failure(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def fails(self: TempRoots) -> Outcome:
        raise OSError("no")

    async with _asked(tmp_path) as (asked, writer):
        await asked.note(PATHS[:1], "client")
        with capture_logs() as logs, monkeypatch.context() as patched:
            patched.setattr(TempRoots, "close_now", fails)
            asked.release("client")
            with pytest.raises(temp_roots.RootWriteError):
                await _settled(writer)
    assert "temp_roots_not_closed" in [line["event"] for line in logs]


async def test_many_old_answers_go_at_once_with_no_long_pause() -> None:
    """A client that copies a large closure names every path at one time, so they also get old at one time. Taken one by
    one from the front of a plain dict, these held up every client for 2.5 s."""
    asked = AskedPaths(hold_seconds=3600)
    paths = [f"/nix/store/{number:032}-x" for number in range(100_000)]
    await asked.note(paths)
    await asked.note(paths[:1])
    asked.hold_seconds = 0
    began = time.monotonic()
    assert asked.held() == set()
    assert time.monotonic() - began < 1


async def test_a_question_makes_an_answer_the_newest() -> None:
    asked = AskedPaths(hold_seconds=3600)
    await asked.note(["a", "b"])
    await asked.note(["a"])
    assert list(asked._at) == ["b", "a"]
    assert asked.held() == {"a", "b"}
    assert list(asked._at) == ["b", "a"]


async def test_a_hold_that_nobody_asked_for_ends_with_its_holder() -> None:
    asked = AskedPaths(hold_seconds=3600)
    await asked.hold(["a"], "source")
    assert asked.holds("a")
    asked.release("source")
    assert not asked.holds("a")
