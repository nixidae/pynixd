"""A probe always ends, and a reconnect asks the store outside its pools.

nixidae/nixidae#2388, part F of ``docs/design/liveness.md``. A probe that failed left its state at ``PROBING``, and a
reconnect replaced the event its waiters had: they waited for ever, also after the store was back.
"""

from __future__ import annotations

import contextlib
from types import SimpleNamespace
from typing import TYPE_CHECKING, cast

import anyio
import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd.config import ExternalUnixStoreSpec
from pynixd.exceptions import StoreUnreachable
from pynixd.store import daemon
from pynixd.store.external_unix import ExternalUnixStore
from pynixd.store.scheduled import ProbeState

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable
    from pathlib import Path

    from pynixd.connection import Connection

SYSTEM = "aarch64-darwin"


class _Store(ExternalUnixStore):
    """Its daemon answers a handshake when the test says so; everything above the connection is the real store."""

    def __init__(self, socket_path: Path, *, probe: bool = False) -> None:
        super().__init__(
            ExternalUnixStoreSpec(
                store_id=StoreId("mac"),
                socket_path=socket_path,
                probe=probe,
                reconnect_min_delay=0.01,
                reconnect_max_delay=0.02,
            )
        )
        self.answers = anyio.Event()
        self.refuses = False
        self.names = {f"feature_matrix:{SYSTEM}"}
        self.asked = 0
        self.closed = 0

    async def create_conn(self) -> Connection:
        self.asked += 1
        answers = self.answers
        await answers.wait()
        if self.refuses:
            raise ConnectionRefusedError("refused")
        conn = SimpleNamespace(version=0, nix_version="2.34", features=self.names, on_close=None, r=None, w=None)

        async def close() -> None:
            self.closed += 1
            on_close = cast("Callable[[object], None] | None", conn.on_close)
            if on_close is not None:
                on_close(conn)

        conn.close = close
        return cast("Connection", conn)

    def answer(self, *, refuses: bool = False) -> None:
        """Answer every handshake that waits now; a later one waits for the next call."""
        self.refuses = refuses
        self.answers.set()
        self.answers = anyio.Event()


@pytest.fixture
async def store(tmp_path: Path) -> AsyncIterator[_Store]:
    store = _Store(tmp_path / "socket")
    async with store._background.running():
        yield store


async def _outcome(store: _Store, into: list[str]) -> None:
    try:
        await store.probe()
    except StoreUnreachable:
        into.append("unreachable")
    else:
        into.append("probed")


async def test_a_failed_probe_answers_its_waiters_and_the_next_caller_tries_again(store: _Store) -> None:
    outcomes: list[str] = []
    with anyio.fail_after(5):
        async with anyio.create_task_group() as tg:
            tg.start_soon(_outcome, store, outcomes)
            await anyio.wait_all_tasks_blocked()
            tg.start_soon(_outcome, store, outcomes)
            await anyio.wait_all_tasks_blocked()
            store.answer(refuses=True)
        assert outcomes == ["unreachable", "unreachable"]
        assert store.probe_attempt.state == ProbeState.FAILED

        async with anyio.create_task_group() as tg:
            tg.start_soon(_outcome, store, outcomes)
            await anyio.wait_all_tasks_blocked()
            store.answer()
    assert outcomes[2:] == ["probed"]
    assert store.asked == 2


async def test_a_waiter_tries_itself_when_the_asker_leaves(store: _Store) -> None:
    """The asker's client went away, which says nothing about the store."""
    outcomes: list[str] = []
    asker = anyio.CancelScope()

    async def ask() -> None:
        with asker:
            await store.probe()

    with anyio.fail_after(5):
        async with anyio.create_task_group() as tg:
            tg.start_soon(ask)
            await anyio.wait_all_tasks_blocked()
            for _ in range(2):
                tg.start_soon(_outcome, store, outcomes)
            await anyio.wait_all_tasks_blocked()
            asker.cancel()
            await anyio.wait_all_tasks_blocked()
            store.answer()
    assert outcomes == ["probed", "probed"]
    assert store.asked == 2, "each waiter dialled for itself"


async def test_a_reconnect_answers_who_waits_for_an_older_probe(store: _Store) -> None:
    """The asker's handshake hangs. A reconnect replaces its attempt, and both it and its waiter go on."""
    outcomes: list[str] = []
    with anyio.fail_after(5):
        async with anyio.create_task_group() as tg:
            for _ in range(2):
                tg.start_soon(_outcome, store, outcomes)
            await anyio.wait_all_tasks_blocked()
            store.answers = anyio.Event()  # nobody sets the old one: that handshake never ends
            tg.start_soon(store._do_reconnect)
            await anyio.wait_all_tasks_blocked()
            assert store.asked == 2
            store.answer()
    assert outcomes == ["probed", "probed"]
    assert store.probe_attempt.state == ProbeState.PROBED


async def test_a_reconnect_ends_while_hung_calls_hold_every_place_in_the_pool(store: _Store) -> None:
    async with anyio.create_task_group() as tg:
        for _ in range(int(store.transfer_pool._slots.value)):
            await store.transfer_pool._take_slot()
        tg.start_soon(store._do_reconnect)
        await anyio.wait_all_tasks_blocked()
        store.answer()
        with anyio.fail_after(5):
            await store.probe()
        assert store.probe_attempt.state == ProbeState.PROBED
        tg.cancel_scope.cancel()


async def test_the_handshake_of_the_probe_names_the_systems_and_is_closed(store: _Store) -> None:
    assert store.systems is None
    store.answers.set()
    with anyio.fail_after(5):
        await store.probe()
    assert store.systems == {SYSTEM}
    assert (store.closed, store.holds_open) == (1, 0)


async def test_a_reconnect_takes_what_the_handshake_names_and_needs_no_probe_builds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A peer pynixd whose queue is full answers no probe build in time, and it named its systems already."""
    store = _Store(tmp_path / "socket", probe=True)
    store.answers.set()

    async def never(*args: object) -> None:
        raise AssertionError(f"a probe build: {args}")

    monkeypatch.setattr(store, "_probe_systems", never)
    async with store._background.running():
        with anyio.fail_after(5):
            await store.probe()
            assert store.systems == {SYSTEM}
            store.names = {"feature_matrix:x86_64-linux"}
            await store._do_reconnect()
            assert store.probe_attempt.state == ProbeState.PROBED
            assert store.systems == {"x86_64-linux"}, "the peer lost its Mac"

            store.names = {f"feature_matrix:{SYSTEM}"}
            await store.answer_handshake()
            assert store.systems == {SYSTEM, "x86_64-linux"}, "a peer that starts names its systems one after another"


async def test_the_transport_stays_from_the_handshake_to_the_probe_builds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An on-demand builder stops when its last connection closes, and the probe builds then found it gone."""
    store = _Store(tmp_path / "socket", probe=True)
    store.feature_matrix = {SYSTEM: set()}
    store.answers.set()
    dropped: list[str] = []

    async def drop() -> None:
        dropped.append("transport")

    async def builds(*args: object) -> set[str]:
        del args
        await anyio.wait_all_tasks_blocked()
        assert not dropped
        return {SYSTEM}

    async def features(*args: object) -> dict[str, set[str]]:
        del args
        return {SYSTEM: set()}

    monkeypatch.setattr(store, "_on_pool_empty", drop)
    monkeypatch.setattr(store, "_probe_systems", builds)
    monkeypatch.setattr(store, "_probe_features", features)
    async with store._background.running():
        with anyio.fail_after(5):
            await store.probe()
            await anyio.wait_all_tasks_blocked()
        assert dropped, "nothing uses the transport after the probe"
        assert store.holds_open == 0


@pytest.mark.parametrize("cancelled", [False, True])
async def test_the_probe_builds_of_a_reconnect_have_a_limit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cancelled: bool
) -> None:
    """A builder that answers the handshake and then builds nothing held the reconnect loop for ever."""
    monkeypatch.setattr(daemon, "STORE_START_LIMIT", 60.0 if cancelled else 0.05)
    store = _Store(tmp_path / "socket", probe=True)
    store.feature_matrix = {SYSTEM: set()}  # named by the settings, so the handshake alone does not prove it
    building = anyio.Event()

    async def never(*args: object) -> None:
        del args
        building.set()
        await anyio.sleep_forever()

    monkeypatch.setattr(store, "_probe_systems", never)
    store.answers.set()
    async with store._background.running():
        with anyio.fail_after(5):
            if cancelled:
                async with anyio.create_task_group() as tg:
                    tg.start_soon(store._do_reconnect)
                    await building.wait()
                    tg.cancel_scope.cancel()
            else:
                with pytest.raises(StoreUnreachable, match="probe builds"):
                    await store._do_reconnect()
    assert store.probe_attempt.state == ProbeState.FAILED
    assert bool(store.probe_attempt.failure) is not cancelled


async def test_the_reconnect_loop_brings_back_a_store_whose_reconnect_failed(store: _Store) -> None:
    """The whole of nixidae/nixidae#2388: reconnect 1 fails, reconnect 2 succeeds, and a request from during
    reconnect 1 gets an answer."""
    outcomes: list[str] = []
    back = anyio.Event()

    async def came_back() -> None:
        back.set()

    store._on_reconnect = came_back
    store._start_reconnect_loop()
    try:
        with anyio.fail_after(5):
            async with anyio.create_task_group() as tg:
                store._schedule_reconnect()
                while not store.asked:  # noqa: ASYNC110 -- a dial tells nobody
                    await anyio.sleep(0.005)
                tg.start_soon(_outcome, store, outcomes)
                await anyio.sleep(0.01)
                store.answer(refuses=True)
                while store.asked < 2:  # noqa: ASYNC110 -- a dial tells nobody
                    await anyio.sleep(0.005)
                store.answer()
            await back.wait()
        assert outcomes == ["unreachable"]
        with anyio.fail_after(1):
            await store.probe()
    finally:
        with contextlib.suppress(Exception):
            store._stop_reconnect_loop()
