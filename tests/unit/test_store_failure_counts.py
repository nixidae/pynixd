"""What counts against a store's health, and how often: each failed connection once, each silent read once.

nixidae/nixidae#2379, part D of ``docs/design/liveness.md``. A failed SSH dial counted twice, a missed handshake of a
build connection not at all, and a read that ended at its limit not at all.
"""

from __future__ import annotations

import contextlib
import socket
import time
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import anyio
import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd import connection
from pynixd.build_queue import BuildQueue
from pynixd.builders import SILENT_BUILD_ANSWER, _OutputClock
from pynixd.config import ExternalUnixStoreSpec, SSHSubprocessStoreSpec, SuccessorStoreSpec
from pynixd.constants import HANDSHAKE_TIMEOUT
from pynixd.exceptions import BackendError, BuilderGone, StoreUnreachable
from pynixd.serde import IsValidPathRequest, QueryValidPathsRequest, StorePath
from pynixd.store import scheduled
from pynixd.store.external_unix import ExternalUnixStore
from pynixd.store.ssh import SSHSubprocessStore
from pynixd.store.successor import SuccessorStore
from tests._conftest.execution import FakeConn, FakeLocal, fake_executor, queued

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable
    from contextlib import AbstractAsyncContextManager
    from pathlib import Path

    from pynixd.connection import Connection
    from pynixd.store.daemon import DaemonStore
    from pynixd.wire import NixReader, NixWriter

READ_LIMIT = 0.05
PATH = StorePath("/nix/store/" + "a" * 32 + "-x")


class _Conn:
    """A connection whose handshake passed, and whose requests do what the store's *serves* does."""

    def __init__(self, store: _Store) -> None:
        self._store = store
        self.version = store.version
        self.nix_version = "2.34"
        self.features: set[str] = set()
        self.id = "fake"
        self.opened_at = time.monotonic()
        self.applied_options = None
        self.asked_at = float("-inf")
        self.op_log: list[str] = []
        self.current_op = None
        self.connected = True
        self.dirty = self.ended_by_error = self.holds_roots = False
        self.waits_for_peer = False
        self.on_close: Callable[[_Conn], None] | None = None
        self.r = SimpleNamespace(last_read_at=time.monotonic(), bytes_read=0, peer_closed=lambda: False)
        self.r.is_dirty = self._clean
        self.w = SimpleNamespace(bytes_written=0)

    @staticmethod
    async def _clean() -> bool:
        return False

    async def __aenter__(self) -> _Conn:
        return self

    async def __aexit__(self, *args: object) -> None:
        self.ended_by_error = args[0] is not None

    async def call(self, *args: object, **kwargs: object) -> str:
        del args, kwargs
        await self._store.serves(self)
        self.r.last_read_at = time.monotonic()
        return "answer"

    async def close(self) -> None:
        if self.on_close is not None:
            report, self.on_close = self.on_close, None
            report(self)


async def _answers(conn: _Conn) -> None:
    del conn


async def _says_nothing(conn: _Conn) -> None:
    del conn
    await anyio.sleep_forever()


async def _takes_options_and_says_nothing(conn: _Conn) -> None:
    await anyio.sleep(READ_LIMIT / 5)
    conn.r.last_read_at = conn.asked_at = time.monotonic()
    await anyio.sleep_forever()


async def _breaks_off(conn: _Conn) -> None:
    del conn
    raise ConnectionResetError("reset")


async def _starts_to_answer(conn: _Conn) -> None:
    await anyio.sleep(READ_LIMIT / 5)
    conn.r.last_read_at = time.monotonic()
    await anyio.sleep_forever()


class _Store(ExternalUnixStore):
    def __init__(self, socket_path: Path) -> None:
        super().__init__(
            ExternalUnixStoreSpec(
                store_id=StoreId("mac"),
                socket_path=socket_path,
                feature_matrix={"aarch64-darwin": set()},
                read_timeout=READ_LIMIT,
                reconnect_min_delay=0.01,
                reconnect_max_delay=0.02,
            )
        )
        self.serves: Callable[[_Conn], Awaitable[None]] = _answers

    async def create_conn(self) -> Connection:
        return cast("Connection", _Conn(self))

    async def ask(self, *, substitute: bool = False) -> object:
        paths = {PATH}
        request = QueryValidPathsRequest(paths=paths, substitute=True) if substitute else IsValidPathRequest(path=PATH)
        return await self.call(request)


@pytest.fixture
async def store(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[_Store]:
    # The window is the read limit, and a test's reads are a few milliseconds apart.
    monkeypatch.setattr(_Store, "record_silence", lambda self, window: scheduled.ScheduledStore.record_silence(self, 0))
    store = _Store(tmp_path / "socket")
    async with store._background.running():
        yield store


# ── Connections ─────────────────────────────────────────────────────────


@contextlib.asynccontextmanager
async def _refusing_ssh(tmp_path: Path) -> AsyncIterator[DaemonStore]:
    del tmp_path
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    spec = {"store_id": "mac", "host": "127.0.0.1", "port": port, "monitor": False, "known_hosts": "accept-any"}
    store = SSHSubprocessStore(SSHSubprocessStoreSpec.model_validate({**spec, "systems": ["aarch64-darwin"]}))
    async with store._background.running():
        yield store


@contextlib.asynccontextmanager
async def _refusing_socket(tmp_path: Path) -> AsyncIterator[DaemonStore]:
    store = ExternalUnixStore(ExternalUnixStoreSpec(store_id=StoreId("mac"), socket_path=tmp_path / "nobody"))
    async with store._background.running():
        yield store


@contextlib.asynccontextmanager
async def _silent_socket(tmp_path: Path) -> AsyncIterator[DaemonStore]:
    """It takes the connection and never answers the handshake."""

    async def hold(stream: anyio.abc.SocketStream) -> None:
        async with stream:
            await anyio.sleep_forever()

    listener = await anyio.create_unix_listener(tmp_path / "silent")

    async def serve() -> None:
        await listener.serve(hold)

    async with listener, anyio.create_task_group() as tg:
        tg.start_soon(serve)
        store = ExternalUnixStore(ExternalUnixStoreSpec(store_id=StoreId("mac"), socket_path=tmp_path / "silent"))
        store.handshake_limit = 0.1
        async with store._background.running():
            yield store
        tg.cancel_scope.cancel()


async def _by_a_build(store: DaemonStore) -> None:
    async with store.build_conn():
        pass


async def _by_a_transfer(store: DaemonStore) -> None:
    async with store.transfer_conn():
        pass


async def _by_a_request(store: DaemonStore) -> None:
    await store.call(IsValidPathRequest(path=PATH), skip_probe=True)


async def _by_a_hold(store: DaemonStore) -> None:
    await store.open_hold()


async def _by_the_silence_check(store: DaemonStore) -> None:
    await store.answer_handshake()


async def _by_a_reconnect(store: DaemonStore) -> None:
    await store._do_reconnect()


@pytest.mark.parametrize("opened", [_refusing_ssh, _refusing_socket, _silent_socket])
@pytest.mark.parametrize(
    "dial", [_by_a_build, _by_a_transfer, _by_a_request, _by_a_hold, _by_the_silence_check, _by_a_reconnect]
)
async def test_a_connection_that_fails_counts_once(
    tmp_path: Path,
    opened: Callable[[Path], AbstractAsyncContextManager[DaemonStore]],
    dial: Callable[[DaemonStore], Awaitable[None]],
) -> None:
    async with opened(tmp_path) as store:
        with anyio.fail_after(10), pytest.raises(StoreUnreachable):
            await dial(store)
        assert (store.consecutive_failures, store.silent_reads) == (1, 0)


async def test_a_daemon_of_another_protocol_counts_too(store: _Store, monkeypatch: pytest.MonkeyPatch) -> None:
    async def create_conn() -> Connection:
        raise ValueError("the Nix daemon version is too old")

    monkeypatch.setattr(store, "create_conn", create_conn)
    with pytest.raises(ValueError, match="too old"):
        await store.ask()
    assert store.consecutive_failures == 1


async def test_the_silence_check_of_a_build_counts_a_builder_that_does_not_answer(tmp_path: Path) -> None:
    """The check had the same limit as the handshake and ended first, so the store counted nothing."""
    async with _silent_socket(tmp_path) as store:
        queue = BuildQueue()
        build = await queued(queue)
        ratio = SILENT_BUILD_ANSWER / HANDSHAKE_TIMEOUT
        executor = fake_executor(
            queue, {}, local=FakeLocal(), silent_build_probe=0.05, handshake_timeout=store.handshake_limit * ratio
        )
        conn = FakeConn()
        with anyio.fail_after(10), pytest.raises(BuilderGone, match="handshake"):
            async with contextlib.AsyncExitStack() as held:
                await executor.remote._while_the_builder_answers(
                    build, cast("Any", store), conn, _OutputClock(build), held, cast("Any", anyio.sleep_forever)
                )
        assert store.consecutive_failures == 1


async def test_a_successor_has_no_cooldown(tmp_path: Path) -> None:
    """In one, a build that only the successor can do failed as "no store can build it"."""
    store = SuccessorStore(SuccessorStoreSpec(store_id=StoreId("successor"), socket_path=tmp_path / "nobody"))
    async with store._background.running():
        for _ in range(4):
            with pytest.raises(StoreUnreachable):
                await _by_a_build(store)
        assert store.is_healthy


async def test_a_connection_lost_during_a_request_counts_once(store: _Store) -> None:
    store.serves = _breaks_off
    with pytest.raises(ConnectionResetError):
        await store.ask()
    assert (store.consecutive_failures, store.silent_reads) == (1, 0)


async def test_a_handshake_ends_the_cooldown_of_failed_connections(store: _Store) -> None:
    for _ in range(3):
        store.record_failure()
    assert not store.is_healthy
    await store.answer_handshake()
    assert store.is_healthy
    assert store.consecutive_failures == 0


# ── Silent reads ────────────────────────────────────────────────────────


@pytest.mark.parametrize("substitute", [False, True])
async def test_silent_reads_cool_the_store_down_and_a_reconnect_does_not_cure_it(
    store: _Store, substitute: bool
) -> None:
    store.serves = _says_nothing
    for count in range(1, 4):
        assert store.is_healthy
        with anyio.fail_after(5), pytest.raises(BackendError, match="did not answer"):
            await store.ask(substitute=substitute)
        assert (store.consecutive_failures, store.silent_reads) == (0, count)
    assert not store.is_healthy

    await store._do_reconnect()
    assert not store.is_healthy, "the handshake passed, and it proves no read"

    store.serves = _answers
    await store.ask(substitute=substitute)
    assert store.is_healthy
    assert store.silent_reads == 0


async def test_a_read_that_waited_for_a_place_in_the_pool_is_no_silence(store: _Store) -> None:
    for _ in range(int(store.transfer_pool._slots.value)):
        await store.transfer_pool._take_slot()
    with anyio.fail_after(5), pytest.raises(BackendError, match="did not answer"):
        await store.ask()
    assert store.silent_reads == 0


async def test_a_read_that_began_to_answer_is_no_silence(store: _Store) -> None:
    store.serves = _starts_to_answer
    with anyio.fail_after(5), pytest.raises(BackendError, match="did not answer"):
        await store.ask()
    assert store.silent_reads == 0


async def test_the_answer_to_the_options_before_a_read_is_no_answer(store: _Store) -> None:
    """A client's options go first on a new connection, and a read that timed out leaves no old one."""
    store.serves = _takes_options_and_says_nothing
    with anyio.fail_after(5), pytest.raises(BackendError, match="did not answer"):
        await store.ask()
    assert store.silent_reads == 1


async def test_a_call_notes_when_it_asked_after_the_options(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = connection.Connection(
        cast("NixReader", SimpleNamespace()), cast("NixWriter", SimpleNamespace(drain=_Conn._clean)), "c", store_id=None
    )
    conn.connected = True
    optioned: list[float] = []

    async def options(sent: object) -> None:
        del sent
        assert conn.asked_at < 0
        optioned.append(time.monotonic())

    async def nothing(*args: object, **kwargs: object) -> None:
        del args, kwargs

    monkeypatch.setattr(conn, "apply_options", options)
    monkeypatch.setattr(conn, "send_request", nothing)
    monkeypatch.setattr(conn, "read_reply", nothing)
    await conn.call(IsValidPathRequest(path=PATH))
    assert conn.asked_at >= optioned[0]


async def test_an_answer_leaves_the_failures_of_connections(store: _Store) -> None:
    """A pooled connection still answers while no new one gets through."""
    await store.ask()
    store.record_failure()
    await store.ask()
    assert store.consecutive_failures == 1


async def test_reads_that_end_together_count_once(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """One stall of this process's own loop ends every read that waits."""
    store = _Store(tmp_path / "socket")
    store.serves = _says_nothing
    windows: list[float] = []

    def in_an_hour(window: float) -> None:
        # The real window is as short as the reads here, and a loaded machine ends them further apart than that.
        windows.append(window)
        scheduled.ScheduledStore.record_silence(store, 3600)

    monkeypatch.setattr(store, "record_silence", in_an_hour)
    async with store._background.running():
        with anyio.fail_after(5):
            async with anyio.create_task_group() as tg:
                for _ in range(4):

                    async def ask() -> None:
                        with pytest.raises(BackendError):
                            await store.ask()

                    tg.start_soon(ask)
        assert store.silent_reads == 1
        assert windows == [READ_LIMIT] * 4
        store._silence_counted_at -= 3600
        with anyio.fail_after(5), pytest.raises(BackendError):
            await store.ask()
        assert store.silent_reads == 2, "the next window counts again"


# ── The reconnect loop ──────────────────────────────────────────────────


async def _until(holds: Callable[[], bool]) -> None:
    with anyio.fail_after(5):
        while not holds():  # noqa: ASYNC110 -- the loop tells nobody of a step
            await anyio.sleep(0.005)


async def test_the_loop_reconnects_once_and_says_when_the_store_stays_silent(store: _Store) -> None:
    """A build whose wait for the store ended goes on only after a reconnect that failed (``reach_failed_at``)."""
    reconnects = 0

    async def reconnected() -> None:
        nonlocal reconnects
        reconnects += 1

    store._on_reconnect = reconnected
    store._start_reconnect_loop()
    try:
        store.record_failure()
        await _until(lambda: reconnects > 0)
        await anyio.sleep(0.05)
        assert reconnects == 1
        assert store.reach_failed_at == 0.0

        store.silent_reads = 2
        store.record_silence(0)
        await _until(lambda: reconnects > 1)
        assert reconnects == 2
        assert store.reach_failed_at > 0.0
    finally:
        store._stop_reconnect_loop()


async def test_a_reconnect_that_failed_twice_is_not_done_again_after_it_succeeds(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each failed try counts, and counting asks for a reconnect: the success then started another one."""
    tries = 0

    async def create_conn() -> Connection:
        nonlocal tries
        tries += 1
        if tries < 3:
            raise ConnectionRefusedError("refused")
        return cast("Connection", _Conn(store))

    monkeypatch.setattr(store, "create_conn", create_conn)
    store._start_reconnect_loop()
    try:
        store.record_failure()
        await _until(lambda: tries >= 3)
        await anyio.sleep(0.1)
        assert tries == 3
        assert store.is_healthy
        assert store._reconnect_scope is not None
        assert not store._reconnect_trigger.is_set()
    finally:
        store._stop_reconnect_loop()
