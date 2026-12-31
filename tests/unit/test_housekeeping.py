"""What a rented machine does after its builds: no build waits for it, and it goes aside for a new one. ``pynixd/housekeeping.py``."""

from __future__ import annotations

import contextlib
from typing import TYPE_CHECKING, Any, cast

import anyio
import anyio.lowlevel
import pytest
from structlog.testing import capture_logs

from pynixd import housekeeping, large_results
from pynixd.housekeeping import Housekeeping
from pynixd.psi import HousekeepingState
from pynixd.serde import StorePath
from tests.unit.test_large_results import CLOSURE, INPUTS, LARGE, _info, _Machine, _path, _written

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterable

pytestmark = pytest.mark.anyio

WORKING, DONE = HousekeepingState.WORKING, HousekeepingState.DONE


class _Roots:
    def __init__(self) -> None:
        self.held: set[str] = set()
        self.closed = anyio.Event()

    async def add_many(self, paths: Iterable[StorePath]) -> bool:
        await anyio.lowlevel.checkpoint()
        self.held |= {str(path)[44:] for path in paths}
        return True

    async def close(self) -> None:
        await anyio.lowlevel.checkpoint()
        self.closed.set()


class _Rented:
    """A machine whose controller waits for its housekeeping."""

    def __init__(self, machine: _Machine) -> None:
        self.machine = machine
        self.roots: list[_Roots] = []
        self.work = Housekeeping(machine.results, self._temp_roots)
        self.work.allowed = True

    def _temp_roots(self) -> Any:
        self.roots.append(_Roots())
        return self.roots[-1]

    async def build(self, *outputs: str, inputs: tuple[str, ...] = ()) -> None:
        self.work.build_began()
        await self.work.note({StorePath(_path(n)) for n in outputs}, {StorePath(_path(n)) for n in inputs})
        self.work.build_ended()

    async def done(self) -> None:
        """Wait until every note is worked off: a note gives up its roots last."""
        with anyio.fail_after(20):
            for roots in self.roots:
                await roots.closed.wait()
            await anyio.wait_all_tasks_blocked()
        assert self.work.state is DONE


@contextlib.asynccontextmanager
async def _running(rented: _Rented) -> AsyncIterator[None]:
    async with anyio.create_task_group() as group:
        group.start_soon(rented.work.run)
        yield
        group.cancel_scope.cancel()


@pytest.fixture(autouse=True)
def _soon(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(housekeeping, "START_SECONDS", 0.05)


async def test_a_build_leaves_a_note_and_the_machine_says_so_before_the_answer(monkeypatch: pytest.MonkeyPatch) -> None:
    rented = _Rented(_Machine(monkeypatch, CLOSURE, there={"libc", "tool"}))
    assert rented.work.state is DONE
    async with _running(rented):
        await rented.build("big")
        assert rented.work.state is WORKING
        assert rented.machine.cache.events == [], "the build waited for its upload"
        assert rented.roots[0].held == {"big"}
        await rented.done()
    assert rented.machine.cache.events == _written("big")
    assert rented.work.said.startswith("putting 1 paths") and "-big into the bucket" in rented.work.said


async def test_inputs_go_after_the_results(monkeypatch: pytest.MonkeyPatch) -> None:
    rented = _Rented(_Machine(monkeypatch, [*INPUTS, _info("big", LARGE)]))
    async with _running(rented):
        await rented.build("big", inputs=("source",))
        assert rented.roots[0].held == {"big", "source"}
        await rented.done()
    assert rented.machine.cache.events == [*_written("big"), *_written("source")]


async def test_a_build_with_nothing_to_write_leaves_no_note(monkeypatch: pytest.MonkeyPatch) -> None:
    rented = _Rented(_Machine(monkeypatch, CLOSURE))
    await rented.build("dev")
    assert rented.work.state is DONE
    assert rented.roots == []


async def test_a_controller_that_does_not_wait_hears_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    assert Housekeeping(_Machine(monkeypatch, CLOSURE).results, cast("Any", None)).state is None


async def test_the_work_goes_aside_for_a_new_build(monkeypatch: pytest.MonkeyPatch) -> None:
    """The path that it is at ends, and the next one waits."""
    rented = _Rented(_Machine(monkeypatch, INPUTS))
    reached, go_on = anyio.Event(), anyio.Event()

    async def slow(name: str) -> None:
        if name == "libc":
            reached.set()
            await go_on.wait()

    rented.machine.cache.slow = slow
    async with _running(rented):
        await rented.build("libc", inputs=("rust",))
        with anyio.fail_after(5):
            await reached.wait()
        rented.work.build_began()
        go_on.set()
        await anyio.wait_all_tasks_blocked()
        assert rented.machine.cache.events == _written("libc"), "a path went up beside the build"
        assert rented.work.state is WORKING
        rented.work.build_ended()
        await rented.done()
    assert rented.machine.cache.events == [*_written("libc"), *_written("rust")]


async def test_a_machine_that_ends_waits_for_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(housekeeping, "START_SECONDS", 3600.0)
    rented = _Rented(_Machine(monkeypatch, CLOSURE, there={"libc", "tool"}))
    async with _running(rented):
        await rented.build("big")
        rented.work.build_began()
        await anyio.wait_all_tasks_blocked()
        assert rented.machine.cache.events == []
        rented.work.machine_ends()
        await rented.done()
    assert rented.machine.cache.events == _written("big"), "beside the build that runs"


@pytest.mark.parametrize("later", [False, True], ids=["the results wait", "the results come later"])
async def test_on_a_machine_that_ends_the_results_go_before_all_inputs(
    monkeypatch: pytest.MonkeyPatch, later: bool
) -> None:
    """The notice comes, or the build ends, while the inputs of another build are on their way. They start again."""
    rented = _Rented(_Machine(monkeypatch, [*INPUTS, _info("big", LARGE), _info("big2", LARGE)]))
    reached, first = anyio.Event(), True

    async def slow(name: str) -> None:
        nonlocal first
        if name == "source" and first:
            first = False
            reached.set()
            await anyio.sleep_forever()

    rented.machine.cache.slow = slow
    async with _running(rented):
        await rented.build("big", inputs=("source",))
        if later:
            rented.work.machine_ends()
        else:
            await rented.build("big2")
        with anyio.fail_after(10):
            await reached.wait()
        if later:
            await rented.build("big2")
        else:
            rented.work.machine_ends()
        await rented.done()
    assert rented.machine.cache.events == [*_written("big"), *_written("big2"), *_written("source")]


async def test_the_results_of_one_build_go_aside_too(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(large_results, "UPLOADS_AT_ONCE", 1)
    rented = _Rented(_Machine(monkeypatch, CLOSURE[:3]))
    reached, go_on = anyio.Event(), anyio.Event()

    async def slow(name: str) -> None:
        if not reached.is_set():
            reached.set()
            await go_on.wait()

    rented.machine.cache.slow = slow
    async with _running(rented):
        await rented.build("big")
        with anyio.fail_after(5):
            await reached.wait()
        rented.work.build_began()
        go_on.set()
        await anyio.wait_all_tasks_blocked()
        assert len(rented.machine.cache.events) == 1
        rented.work.build_ended()
        await rented.done()
    assert rented.machine.cache.events[3:] == ["narinfo libc", "narinfo tool", "narinfo big"]


async def test_the_time_of_a_build_is_no_stall(monkeypatch: pytest.MonkeyPatch) -> None:
    """The limit of a step starts with its turn: else each upload that a long build delays would fail."""
    began: list[float] = []

    async def turn() -> None:
        await anyio.sleep(0.05)
        began.append(anyio.current_time())

    async with large_results._aside(turn)() as stall:
        assert stall.deadline >= began[0] + large_results.STALL_SECONDS


async def test_the_work_waits_until_the_last_build_is_a_while_ago(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(housekeeping, "START_SECONDS", 0.3)
    rented = _Rented(_Machine(monkeypatch, CLOSURE[:3]))
    async with _running(rented):
        rented.work.build_began()
        await rented.build("big")
        # Longer than the wait after a build, so that only the other build holds the work back.
        await anyio.sleep(0.4)
        assert rented.machine.asked == 0, "another build still runs"
        ended = anyio.current_time()
        rented.work.build_ended()
        await rented.done()
        assert anyio.current_time() - ended >= 0.3


async def test_an_upload_that_fails_loses_its_note_and_its_root(monkeypatch: pytest.MonkeyPatch) -> None:
    rented = _Rented(_Machine(monkeypatch, CLOSURE[:3]))

    async def broken(name: str) -> None:
        raise OSError(f"no room for {name}")

    rented.machine.cache.slow = broken
    async with _running(rented):
        await rented.build("big")
        await rented.done()
    assert "did not go into the bucket of the pool: no room for" in rented.work.said


async def test_a_bucket_that_never_answers_ends_the_work(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(large_results, "STALL_SECONDS", 0.1)
    rented = _Rented(_Machine(monkeypatch, [*INPUTS, _info("big", LARGE)]))

    async def never(name: str) -> None:
        del name
        await anyio.sleep_forever()

    rented.machine.cache.slow = never
    async with _running(rented):
        await rented.build("big", inputs=("source",))
        await rented.done()
    assert rented.work.said.count("it took too long") == 2


async def test_a_note_that_fails_fails_no_build(monkeypatch: pytest.MonkeyPatch) -> None:
    rented = _Rented(_Machine(monkeypatch, CLOSURE[:3]))

    async def refused(self: _Roots, paths: Iterable[StorePath]) -> bool:
        del self, paths
        raise OSError("no temporary root")

    monkeypatch.setattr(_Roots, "add_many", refused)
    with capture_logs() as logs:
        await rented.build("big")
    assert rented.work.state is DONE
    assert rented.roots[0].closed.is_set()
    [entry] = [entry for entry in logs if entry["event"] == "housekeeping_note_failed"]
    assert entry["reason"] == "no temporary root"


async def test_a_note_holds_its_build_for_a_limited_time(monkeypatch: pytest.MonkeyPatch) -> None:
    """A temporary root waits for a collector that runs, with no limit of its own."""
    monkeypatch.setattr(housekeeping, "NOTE_SECONDS", 0.05)
    rented = _Rented(_Machine(monkeypatch, CLOSURE[:3]))

    async def never(self: _Roots, paths: Iterable[StorePath]) -> bool:
        del self, paths
        await anyio.sleep_forever()
        return True

    monkeypatch.setattr(_Roots, "add_many", never)
    with anyio.fail_after(20):
        await rented.build("big")
    assert rented.work.state is DONE


async def test_the_notes_behind_a_failed_upload_say_that_they_were_left_out(monkeypatch: pytest.MonkeyPatch) -> None:
    rented = _Rented(_Machine(monkeypatch, [*INPUTS, _info("big", LARGE), _info("next", LARGE)]))

    async def broken(name: str) -> None:
        raise OSError(f"no room for {name}")

    rented.machine.cache.slow = broken
    async with _running(rented):
        await rented.build("big", inputs=("source",))
        await rented.build("next", inputs=("source",))
        await rented.done()
    assert rented.work.said.count("an upload failed less than 10 minutes before") == 2


async def test_a_read_that_outlives_its_limit_is_no_upload(monkeypatch: pytest.MonkeyPatch) -> None:
    """A thread shields its read from the cancel. It then ends, and the step would look as if it had passed."""
    monkeypatch.setattr(large_results, "STALL_SECONDS", 0.05)

    class _Slow:
        async def read(self, n: int) -> bytes:
            with anyio.CancelScope(shield=True):
                await anyio.sleep(0.1)
            return b"x" * n

    async def turn() -> None:
        pass

    with pytest.raises(TimeoutError):
        async with large_results._aside(turn)() as stall:
            await large_results._Watched(cast("Any", _Slow()), stall).read(1)


async def test_a_stop_gives_up_the_roots_of_every_note(monkeypatch: pytest.MonkeyPatch) -> None:
    rented = _Rented(_Machine(monkeypatch, CLOSURE[:3]))
    reached = anyio.Event()

    async def never(name: str) -> None:
        del name
        reached.set()
        await anyio.sleep_forever()

    rented.machine.cache.slow = never
    async with _running(rented):
        await rented.build("big")
        await rented.build("big")
        with anyio.fail_after(5):
            await reached.wait()
    assert [roots.closed.is_set() for roots in rented.roots] == [True, True]


async def test_a_build_that_is_cancelled_at_its_note_leaves_none(monkeypatch: pytest.MonkeyPatch) -> None:
    rented = _Rented(_Machine(monkeypatch, CLOSURE[:3]))
    with anyio.CancelScope() as scope:

        async def cancelled(self: _Roots, paths: Iterable[StorePath]) -> bool:
            del self, paths
            scope.cancel()
            await anyio.lowlevel.checkpoint()
            return True

        monkeypatch.setattr(_Roots, "add_many", cancelled)
        await rented.build("big")
    assert rented.work.state is DONE
    assert rented.roots[0].closed.is_set()
