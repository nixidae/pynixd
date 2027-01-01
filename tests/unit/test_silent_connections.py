"""A store that falls silent gives back the places it holds, and a store that only waits keeps its work.

``docs/design/liveness.md``, part K. Each case runs over a Unix socket and over an SSH session.
"""

from __future__ import annotations

import asyncio  # noqa: TC003 -- a cast
import contextlib
import functools
import itertools
import select
import socket
import time
from typing import TYPE_CHECKING, cast

import anyio
import asyncssh
import pytest
from anyio.lowlevel import checkpoint

from nix_daemon_protocol.constants import STDERR_LAST
from nix_daemon_protocol.ids import StoreId
from pynixd import connection, handshake, wire
from pynixd.config import ExternalUnixStoreSpec, SSHSubprocessStoreSpec
from pynixd.exceptions import error_text
from pynixd.execution import add_temp_roots
from pynixd.serde import ContentAddress, NARHash, StorePath, Time, UnkeyedValidPathInfo, ValidPathInfo
from pynixd.store.daemon_writes import DaemonWrites
from pynixd.store.external_unix import ExternalUnixStore
from pynixd.store.nar_reader import NarReader
from pynixd.store.ssh import SSHSubprocessStore
from pynixd.unix_socket import as_link
from tests._conftest.invariants import Invariant
from tests._conftest.socket_pair import socket_pair

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable
    from pathlib import Path

    from anyio.abc import SocketStream

    from pynixd.store.daemon import DaemonStore
    from pynixd.wire import NixReader, NixWriter

LIMIT = 0.3
HANDSHAKE = 0.2
PATH = StorePath("/nix/store/" + "a" * 32 + "-x")
SMALL, LARGE = 1024, 24 * 1024 * 1024
"""A body that every buffer on the way takes whole, and one that none does: an SSH writer holds 16 MiB."""


CUT_SHORT_UPLOAD = pytest.mark.allows(Invariant.DIRTY_CONNECTION, reason="the client leaves in the middle of a body")


class _Daemon:
    """Answers handshakes while :attr:`takes_sessions`, then runs :attr:`serves` on each connection."""

    def __init__(self) -> None:
        self.takes_sessions = True
        self.ended = anyio.Event()
        """The end of the first session, as the daemon sees it."""
        self.sessions = 0
        self.serves: Callable[[NixReader, NixWriter], Awaitable[None]] = _silent
        self.finished: list[str] = []
        self.takes_at_least = 0
        """The bytes that :func:`_waits_for_a_lock` reads however slowly they come. On a busy machine they pause for longer than the
        silence that ends the rest, and a large body that nobody reads waits for ever."""

    async def session(self, r: NixReader, w: NixWriter) -> None:
        self.sessions += 1
        if not self.takes_sessions:
            await anyio.sleep_forever()
        with contextlib.suppress(EOFError, OSError):
            await handshake.server_handshake(r, w, wire.PROTOCOL_VERSION, set())
            await r.read_uint64()
            await r.read_uint64()
            w.write_string("2.34")
            w.write_uint64(1)
            w.write_uint64(STDERR_LAST)
            await w.drain()
            await self.serves(r, w)


async def _hangs(daemon: _Daemon, r: NixReader, w: NixWriter) -> None:
    """The whole daemon stops at the first request."""
    daemon.takes_sessions = False
    await _silent(r, w)


async def _silent(r: NixReader, w: NixWriter) -> None:
    del r, w
    await anyio.sleep_forever()


@pytest.fixture
def daemon() -> _Daemon:
    return _Daemon()


@contextlib.asynccontextmanager
async def _on_a_socket(daemon: _Daemon, tmp_path: Path) -> AsyncIterator[DaemonStore]:
    path = tmp_path / "socket"

    async def accept(stream: SocketStream) -> None:
        link = await as_link(stream)
        poll = select.poll()
        poll.register(link.sock, 0)

        async def hangs_up() -> None:
            while not poll.poll(0):  # noqa: ASYNC110 -- the loop tells a hang-up only to a reader
                await anyio.sleep(0.01)
            daemon.ended.set()

        try:
            async with anyio.create_task_group() as session:
                session.start_soon(hangs_up)
                await daemon.session(wire.UnixNixReader(link), wire.UnixNixWriter(link))
                session.cancel_scope.cancel()
        finally:
            await link.stream.aclose()

    async with await anyio.create_unix_listener(path) as listener, anyio.create_task_group() as tg:
        tg.start_soon(listener.serve, accept)
        yield ExternalUnixStore(
            ExternalUnixStoreSpec(
                store_id=StoreId("quiet"), socket_path=path, feature_matrix={"x": set()}, read_timeout=LIMIT
            )
        )
        tg.cancel_scope.cancel()


@contextlib.asynccontextmanager
async def _over_ssh(daemon: _Daemon) -> AsyncIterator[DaemonStore]:
    class Login(asyncssh.SSHServer):
        def begin_auth(self, username: str) -> bool:
            del username
            return False

    async def serve(process: asyncssh.SSHServerProcess[bytes]) -> None:
        async def hangs_up() -> None:
            # Not `wait_closed`: asyncssh holds the end back from a session that reads nothing. `sshd` does not.
            while not process.channel.is_closing():  # noqa: ASYNC110 -- no event for it
                await anyio.sleep(0.01)
            daemon.ended.set()

        async with anyio.create_task_group() as session:
            session.start_soon(hangs_up)
            await daemon.session(wire.SSHNixReader(process.stdin), wire.SSHNixWriter(process.stdout))
            session.cancel_scope.cancel()

    server = await asyncssh.create_server(
        Login,
        "127.0.0.1",
        0,
        server_host_keys=[asyncssh.generate_private_key("ssh-ed25519")],
        process_factory=serve,
        encoding=None,
    )
    store = SSHSubprocessStore(
        SSHSubprocessStoreSpec(
            store_id=StoreId("quiet"),
            host="127.0.0.1",
            port=server.sockets[0].getsockname()[1],
            monitor=False,
            known_hosts="accept-any",
            feature_matrix={"x": set()},
            read_timeout=LIMIT,
        )
    )
    try:
        yield store
    finally:
        await store.close_ssh()
        server.close()


@pytest.fixture(params=["unix", "ssh"])
async def store(request: pytest.FixtureRequest, daemon: _Daemon, tmp_path: Path) -> AsyncIterator[DaemonStore]:
    opened = _on_a_socket(daemon, tmp_path) if request.param == "unix" else _over_ssh(daemon)
    async with opened as store, store._background.running():
        yield store


class _Body:
    """*size* bytes, the first after *thinks* seconds."""

    def __init__(self, size: int, thinks: float = 0) -> None:
        self.left = size
        self.thinks = thinks

    async def read(self, n: int) -> bytes:
        await anyio.sleep(self.thinks)
        self.thinks = 0
        piece = bytes(min(n, self.left))
        self.left -= len(piece)
        return piece

    async def skip(self, n: int) -> None:
        self.left -= n


def _info(size: int) -> ValidPathInfo:
    return ValidPathInfo(
        path=PATH,
        info=UnkeyedValidPathInfo(
            nar_hash=NARHash(hash="0" * 64),
            references=set(),
            registration_time=Time(ts=1),
            nar_size=size,
            ultimate=False,
            sigs=set(),
            ca=ContentAddress(value=""),
        ),
    )


async def _upload(store: DaemonStore, size: int, thinks: float = 0) -> None:
    await DaemonWrites(store).add_to_store(_info(size), _Body(size, thinks))


async def _root(store: DaemonStore) -> None:
    async with store.transfer_conn() as conn:
        await add_temp_roots(conn, {PATH})


async def _discard(r: NixReader) -> None:
    """Take what the client sends until nothing more comes."""
    with contextlib.suppress(TimeoutError):
        while True:
            with anyio.fail_after(LIMIT / 3):
                await r.readexactly(64 * 1024)


async def _takes_all(r: NixReader, w: NixWriter) -> None:
    await _discard(r)
    w.write_uint64(STDERR_LAST)
    await w.drain()


async def _waits_for_a_lock(daemon: _Daemon, r: NixReader, w: NixWriter) -> None:
    await anyio.sleep(4 * LIMIT)
    for _ in range(daemon.takes_at_least // SMALL):
        await r.readexactly(SMALL)
    await _takes_all(r, w)
    daemon.finished.append("lock")


def _idle(store: DaemonStore) -> bool:
    return store.transfer_pool.active_connections == 0


@pytest.mark.parametrize(
    "exchange",
    [functools.partial(_upload, size=SMALL), functools.partial(_upload, size=LARGE), _root],
    ids=["small upload", "large upload", "root"],
)
async def test_an_upload_or_a_root_ends_when_its_store_takes_no_new_session(
    exchange: Callable[[DaemonStore], Awaitable[None]], store: DaemonStore, daemon: _Daemon
) -> None:
    async def hangs(r: NixReader, w: NixWriter) -> None:
        # Not for the first session, which must get through: over SSH on a busy machine that takes longer.
        store.handshake_limit = HANDSHAKE
        await _hangs(daemon, r, w)

    daemon.serves = hangs
    with anyio.fail_after(60), pytest.raises(OSError, match="store quiet sent nothing and took no new session"):
        await exchange(store)

    assert _idle(store), "the next request has the place"


@pytest.mark.parametrize("size", [SMALL, LARGE])
async def test_an_upload_that_waits_for_a_lock_of_the_store_goes_on(
    store: DaemonStore, daemon: _Daemon, size: int
) -> None:
    daemon.serves = functools.partial(_waits_for_a_lock, daemon)
    daemon.takes_at_least = size

    await _upload(store, size)

    assert daemon.finished == ["lock"]
    assert daemon.sessions >= 3, "it was asked again and again"


async def _sends(size: int, then: Callable[[], Awaitable[None]], r: NixReader, w: NixWriter) -> None:
    await r.read_uint64()
    await r.read_string()
    w.write_uint64(STDERR_LAST)
    w.write(bytes(size))
    await w.drain()
    await then()


async def test_a_download_that_stops_ends_though_the_store_takes_new_sessions(
    store: DaemonStore, daemon: _Daemon
) -> None:
    daemon.serves = functools.partial(_sends, SMALL, anyio.sleep_forever)

    async def read() -> None:
        async with NarReader(store) as nars:
            async for _ in nars.read(PATH, 2 * SMALL):
                pass

    with anyio.fail_after(60), pytest.raises(OSError, match="store quiet sent nothing for"):
        await read()

    assert _idle(store)
    assert daemon.sessions == 1, "a download asks nothing"


async def test_a_slow_link_is_not_silent(store: DaemonStore, daemon: _Daemon) -> None:
    """Each byte comes long before the limit, and the whole long after it, in one read of the client."""
    pieces = 8

    async def trickles(r: NixReader, w: NixWriter) -> None:
        await r.read_uint64()
        await r.read_string()
        w.write_uint64(STDERR_LAST)
        for _ in range(pieces):
            w.write(bytes(256 * 1024))
            await w.drain()
            await anyio.sleep(LIMIT / 3)
        await anyio.sleep_forever()

    daemon.serves = trickles
    got = 0

    async with NarReader(store) as nars:
        async for piece in nars.read(PATH, pieces * 256 * 1024):
            got += len(piece)

    assert got == pieces * 256 * 1024


async def test_a_reader_that_is_slow_does_not_count_against_the_store(store: DaemonStore, daemon: _Daemon) -> None:
    """The local add of a pull waits for a lock while the store has long sent all it has room for."""
    size = 4 * wire._CHUNK_SIZE
    daemon.serves = functools.partial(_sends, size, anyio.sleep_forever)
    got = 0

    async with NarReader(store) as nars:
        async for piece in nars.read(PATH, size):
            if not got:
                await anyio.sleep(3 * LIMIT)
            got += len(piece)

    assert got == size


async def test_a_source_that_is_slow_does_not_count_against_the_store(store: DaemonStore, daemon: _Daemon) -> None:
    daemon.serves = lambda r, w: _late_taker(r, w)

    await _upload(store, SMALL, thinks=3 * LIMIT)

    assert daemon.sessions == 1, "nobody waited for the store, so nobody asked it"


async def _late_taker(r: NixReader, w: NixWriter) -> None:
    await anyio.sleep(3 * LIMIT)
    await _takes_all(r, w)


async def test_a_build_of_the_queue_is_left_to_its_own_watch(store: DaemonStore, daemon: _Daemon) -> None:
    async with store.build_conn() as conn:
        conn.caller_watches = True
        daemon.takes_sessions = False
        with anyio.move_on_after(4 * LIMIT) as waited:
            await add_temp_roots(conn, {PATH})

    assert waited.cancelled_caught
    assert daemon.sessions == 1


async def test_the_other_sessions_of_an_ssh_connection_outlive_a_cut(daemon: _Daemon) -> None:
    downloads = functools.partial(_sends, SMALL, anyio.sleep_forever)
    daemon.serves = functools.partial(_waits_for_a_lock, daemon)
    async with _over_ssh(daemon) as store, store._background.running():

        async def read() -> None:
            async with NarReader(store) as nars:
                async for _ in nars.read(PATH, 2 * SMALL):
                    pass

        async with anyio.create_task_group() as tg:
            tg.start_soon(_upload, store, SMALL)
            while daemon.sessions == 0 or not store.transfer_pool.all_conns:  # noqa: ASYNC110 -- no event for it
                await anyio.sleep(0.01)
            await anyio.sleep(LIMIT / 2)
            daemon.serves = downloads
            transport = cast("SSHSubprocessStore", store).conn
            with pytest.raises(OSError, match="sent nothing"):
                await read()

        assert daemon.finished == ["lock"]
        assert cast("SSHSubprocessStore", store).conn is transport


@CUT_SHORT_UPLOAD
async def test_the_close_of_a_connection_waits_for_no_reader(
    store: DaemonStore, daemon: _Daemon, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A client that leaves in the middle of an upload: the pool closes a connection whose store reads nothing, and
    the store sees the end, so its session and its locks go."""
    monkeypatch.setattr(connection, "CLOSE_LIMIT", LIMIT)
    store.read_timeout = 3600
    started = time.monotonic()

    with anyio.move_on_after(LIMIT):
        await _upload(store, LARGE)

    assert time.monotonic() - started < 30 * LIMIT
    assert _idle(store)
    with anyio.fail_after(30):
        await daemon.ended.wait()


async def test_a_derivation_that_stops_in_its_download_is_cut(
    store: DaemonStore, daemon: _Daemon, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def found(path: StorePath) -> ValidPathInfo:
        del path
        return _info(2 * SMALL)

    monkeypatch.setattr(store, "query_path_info", found)
    daemon.serves = functools.partial(_sends, SMALL, anyio.sleep_forever)

    with anyio.fail_after(60), pytest.raises(OSError, match="store quiet sent nothing for"):
        await store.read_derivation(PATH)

    assert daemon.sessions == 1


async def test_a_source_that_goes_on_hides_no_silent_store(daemon: _Daemon) -> None:
    """An SSH writer takes 16 MiB for a store that reads nothing: what it holds is no progress."""
    mib = 1024 * 1024

    class Drip(_Body):
        async def read(self, n: int) -> bytes:
            await anyio.sleep(LIMIT / 3)
            return await super().read(min(n, mib))

    daemon.serves = functools.partial(_hangs, daemon)
    body = Drip(LARGE)
    async with _over_ssh(daemon) as store, store._background.running():
        store.handshake_limit = HANDSHAKE
        with pytest.raises(OSError, match="sent nothing"):
            await DaemonWrites(store).add_to_store(_info(LARGE), body)

    assert body.left > LARGE - 14 * mib


@CUT_SHORT_UPLOAD
async def test_a_busy_link_is_not_a_silent_store(daemon: _Daemon, monkeypatch: pytest.MonkeyPatch) -> None:
    """Every session of an SSH connection shares one uplink. While it still sends, the store may not have our bytes."""
    backlog = itertools.count(1)
    monkeypatch.setattr(wire.SSHNixWriter, "link_backlog", lambda _: next(backlog))

    daemon.serves = functools.partial(_hangs, daemon)
    async with _over_ssh(daemon) as store, store._background.running():
        store.handshake_limit = HANDSHAKE
        with anyio.move_on_after(4 * LIMIT) as waited:
            await _root(store)
        assert waited.cancelled_caught, "the link moved"
        monkeypatch.undo()
        daemon.takes_sessions = True

        async with store.transfer_conn() as conn:
            assert conn.w.link_backlog() == 0
            transport = cast("SSHSubprocessStore", store).conn
            assert transport is not None
            transport.get_extra_info("socket").setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4096)
            conn.w.write(bytes(LARGE))
            await checkpoint()
            channel = cast("wire.SSHNixWriter", conn.w).writer.channel
            # nixidae/nixidae#2496: a closed channel has no backlog either, so a failure must tell the two apart.
            assert conn.w.link_backlog() > 0, (
                f"what the network has not taken yet: closing={channel.is_closing()} cut={conn.w.cut_reason!r} "
                f"unsent={conn.w.unsent()} link={transport._transport!r}"
            )
            conn.cut("done")


async def test_a_cut_download_counts_against_the_store(store: DaemonStore, daemon: _Daemon) -> None:
    """It answers handshakes, so nothing else keeps the next build from it."""
    daemon.serves = functools.partial(_sends, SMALL, anyio.sleep_forever)

    for _ in range(3):
        with pytest.raises(OSError, match="sent nothing"):
            async with NarReader(store) as nars:
                async for _ in nars.read(PATH, 2 * SMALL):
                    pass

    assert not store.is_healthy


async def test_the_link_of_a_closed_channel_or_a_proxy_command_has_nothing(daemon: _Daemon) -> None:
    """A look that raises ends the store. asyncssh asserts on the first, and lacks the method on the second."""
    async with _over_ssh(daemon) as store, store._background.running():
        conn = await store.open_hold()
        link = cast("SSHSubprocessStore", store).conn
        assert link is not None
        transport, link._transport = link._transport, cast("asyncio.Transport", object())
        assert conn.progress[2] == 0
        link._transport = transport

        await conn.close()
        await cast("wire.SSHNixWriter", conn.w).writer.channel.wait_closed()
        assert conn.progress[2] == 0


async def test_a_cut_waits_for_no_answer_of_the_remote(daemon: _Daemon, monkeypatch: pytest.MonkeyPatch) -> None:
    """A read that waits ends though the remote never confirms the close of the channel."""
    async with _over_ssh(daemon) as store, store._background.running():
        conn = await store.open_hold()
        monkeypatch.setattr(cast("wire.SSHNixWriter", conn.w).writer.channel, "abort", lambda: None)

        async with anyio.create_task_group() as tg:

            async def read() -> None:
                with pytest.raises(ConnectionResetError, match="silent"):
                    await conn.r.read_uint64()

            tg.start_soon(read)
            await anyio.wait_all_tasks_blocked()
            conn.cut("silent")

        monkeypatch.undo()
        await conn.close()


async def test_a_cut_frees_the_store_before_its_user_lets_go(store: DaemonStore, daemon: _Daemon) -> None:
    """The user can be in the middle of a client's body, which must be read to its end."""
    async with store.transfer_conn() as conn:
        conn.cut("silent")
        with anyio.fail_after(30):
            await daemon.ended.wait()


async def test_a_close_with_bytes_left_waits_for_no_reader(monkeypatch: pytest.MonkeyPatch) -> None:
    """Nobody cancels here, as when a holder closes a connection whose request the peer never took."""
    monkeypatch.setattr(connection, "CLOSE_LIMIT", LIMIT)
    async with socket_pair() as (ours, _):
        conn = connection.Connection(wire.UnixNixReader(ours), wire.UnixNixWriter(ours), "quiet")
        conn.w.write(bytes(LARGE))

        with anyio.fail_after(30):
            await conn.close()


async def test_the_error_names_the_store_and_the_reason(store: DaemonStore, daemon: _Daemon) -> None:
    daemon.serves = functools.partial(_hangs, daemon)
    store.handshake_limit = HANDSHAKE

    with pytest.raises(OSError, match="quiet") as raised:
        await _root(store)

    assert "did not finish the Nix handshake" in error_text(raised.value)
