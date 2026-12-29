"""A draining pynixd gives an idle Unix client to its successor. docs/design/upgrade-handover.md.

Two contexts in one process stand for the two processes: the old one serves the client, the new one listens on
the control socket the old one left. Each answer says which context served it.
"""

from __future__ import annotations

import fcntl
import os
import pwd
import socket
from typing import TYPE_CHECKING

import anyio
import pytest

from nix_daemon_protocol.constants import STDERR_LAST
from nix_daemon_protocol.ids import StoreId
from pynixd import handover
from pynixd.command_options import PynixdOption
from pynixd.config import PynixdSettings, ScheduleMode
from pynixd.connection import Connection
from pynixd.context import PynixdContext
from pynixd.handlers._base import read_request
from pynixd.handover import HandoverControl, SessionState
from pynixd.proxy import DaemonProxy
from pynixd.serde import (
    IsValidPathRequest,
    IsValidPathResponse,
    SetOptionsRequest,
    StorePath as SerdeStorePath,
    TimeSpan,
)
from pynixd.serde.auth import Role
from pynixd.serde.protocol import Verbosity
from pynixd.unix_server import run_unix_session, serve_adopted
from pynixd.unix_socket import link_socket
from pynixd.wire import UnixNixReader, UnixNixWriter
from pynixd_store.temp_roots import RootWriter
from tests.functional.mock_store import MockStore

if TYPE_CHECKING:
    from collections.abc import Callable, Coroutine, Mapping, Sequence
    from pathlib import Path

    from anyio.abc import TaskGroup

    from pynixd.handover import ListenerName, Offer

_PATH = SerdeStorePath(path="/nix/store/00000000000000000000000000000001-moved")


def _context() -> PynixdContext:
    return PynixdContext(settings=PynixdSettings(), _stores={StoreId("local"): MockStore("local")})


class _Successor:
    """The new process's side of the control socket: it serves what it adopts in *ctx*."""

    def __init__(self, ctx: PynixdContext, tg: TaskGroup, refusal: str | None = None) -> None:
        self.ctx = ctx
        self.tg = tg
        self.refusal = refusal

    def adoption_refusal(self, state: SessionState) -> str | None:
        del state
        return self.refusal

    def serve_adopted(self, state: SessionState, client: socket.socket, roots: int | None) -> None:
        assert roots is None
        serve_adopted(self.ctx, self.spawn, state, client, None)

    def spawn(self, fn: Callable[..., Coroutine[object, object, object]], *args: object) -> None:
        self.tg.start_soon(fn, *args)

    async def handover_refusal(self, offer: Offer) -> str | None:
        raise AssertionError(offer)

    def handover_abandoned(self) -> None:
        raise AssertionError

    def listener_sockets(self) -> Mapping[ListenerName, Sequence[socket.socket]]:
        raise AssertionError

    def unix_owns_path(self) -> bool:
        raise AssertionError

    def shares_path_locks(self) -> bool:
        raise AssertionError

    async def drain(self) -> None:
        raise AssertionError


@pytest.fixture
def answered_by(monkeypatch: pytest.MonkeyPatch) -> list[PynixdContext]:
    """Every IsValidPath is answered, valid when the successor's context served it; the list says who served each."""
    served: list[PynixdContext] = []

    async def dispatch(proxy: DaemonProxy, op_num: int) -> IsValidPathResponse:
        assert op_num == IsValidPathRequest.op
        await read_request(IsValidPathRequest, proxy.read_context)
        served.append(proxy.ctx)
        return IsValidPathResponse(valid=len(served) > 0 and proxy.ctx is not served[0])

    monkeypatch.setattr(DaemonProxy, "dispatch", dispatch)
    return served


async def _until(what: str, check: object) -> None:
    with anyio.fail_after(5):
        while not check():  # type: ignore[operator]  # a callable
            await anyio.sleep(0.01)
    del what


class _Pair:
    """One client of the old context, on a socket pair, and the old session's proxy."""

    def __init__(self, old: PynixdContext) -> None:
        self.old = old
        self.server_sock, self.client_sock = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        self.ended = anyio.Event()

    async def start(self, tg: TaskGroup) -> tuple[Connection, DaemonProxy]:
        served = await link_socket(self.server_sock)

        async def session() -> None:
            try:
                await run_unix_session(served, self.old, Role.ADMIN, "tester", None, ScheduleMode.scheduler)
            finally:
                self.ended.set()

        tg.start_soon(session)
        client = await link_socket(self.client_sock)
        conn = Connection(UnixNixReader(client, identifier="test"), UnixNixWriter(client, identifier="test"), "test")
        await conn.connect()
        await _until("the session is tracked", lambda: len(self.old.sessions) == 1)
        (proxy,) = self.old.sessions.proxies()
        return conn, proxy


async def _control(tmp_path: Path, successor: _Successor) -> tuple[HandoverControl, Path]:
    path = tmp_path / "handover.sock"
    control = await HandoverControl.bind(path, [])
    control.serve(successor.spawn, successor)
    return control, path


async def _parked(proxy: DaemonProxy) -> None:
    await _until("the session waits for an op", lambda: proxy._parked_at is not None)


async def test_an_idle_session_moves_and_the_successor_answers(
    tmp_path: Path, answered_by: list[PynixdContext]
) -> None:
    old, new = _context(), _context()
    async with anyio.create_task_group() as tg:
        control, path = await _control(tmp_path, _Successor(new, tg))
        pair = _Pair(old)
        conn, proxy = await pair.start(tg)
        first = await conn.call(IsValidPathRequest(path=_PATH))
        await _parked(proxy)

        assert proxy.move_refusal() is None
        assert await proxy.move(path)
        with anyio.fail_after(5):
            await pair.ended.wait()
        second = await conn.call(IsValidPathRequest(path=_PATH))
        third = await conn.call(IsValidPathRequest(path=_PATH))

        assert answered_by == [old, new, new]
        assert (first.valid, second.valid, third.valid) == (False, True, True)
        assert len(old.sessions) == 0
        (moved,) = new.sessions.proxies()
        user = pwd.getpwuid(os.getuid()).pw_name
        assert (proxy.client.transport, proxy.client.user) == ("unix", "tester")
        assert (moved.client.transport, moved.client.user) == ("unix", user), "the successor asks the kernel again"
        await conn.close()
        await _until("the successor's session ends", lambda: len(new.sessions) == 0)
        await control.aclose(unlink=True)
        tg.cancel_scope.cancel()


async def test_an_op_in_the_socket_goes_with_it(tmp_path: Path, answered_by: list[PynixdContext]) -> None:
    """The client writes its next op after the old process stopped reading: the successor answers it, once."""
    old, new = _context(), _context()
    async with anyio.create_task_group() as tg:
        control, path = await _control(tmp_path, _Successor(new, tg))
        conn, proxy = await _Pair(old).start(tg)
        await conn.call(IsValidPathRequest(path=_PATH))
        await _parked(proxy)

        assert proxy.move_refusal() is None
        answer: list[IsValidPathResponse] = []

        async def call() -> None:
            answer.append(await conn.call(IsValidPathRequest(path=_PATH)))

        tg.start_soon(call)
        await _until("the op is in the socket", lambda: proxy.r.has_unread())
        assert proxy.r.bytes_read == proxy._parked_at
        assert await proxy.move(path)
        await _until("the successor answered", lambda: answer)

        assert answered_by == [old, new]
        assert answer[0].valid
        await conn.close()
        await control.aclose(unlink=True)
        tg.cancel_scope.cancel()


async def test_a_partly_read_op_keeps_the_session(answered_by: list[PynixdContext]) -> None:
    """Three bytes of the op number are in the old process's reader: they cannot travel, so the session stays."""
    old = _context()
    async with anyio.create_task_group() as tg:
        pair = _Pair(old)
        conn, proxy = await pair.start(tg)
        await conn.call(IsValidPathRequest(path=_PATH))
        await _parked(proxy)
        parked = proxy._parked_at

        op = IsValidPathRequest.op.to_bytes(8, "little")
        pair.client_sock.sendall(op[:3])
        await _until("the reader took the three bytes", lambda: proxy.r.bytes_read != parked)

        assert proxy.move_refusal() == "an operation runs"
        path = _PATH.path.encode()
        assert "open-telemetry" in proxy.standard_features  # So an empty traceparent follows the op number.
        traceparent = (0).to_bytes(8, "little")
        pair.client_sock.sendall(
            op[3:] + traceparent + len(path).to_bytes(8, "little") + path + b"\0" * (-len(path) % 8)
        )
        with anyio.fail_after(5):
            last, valid = await conn.r.read_uint64(), await conn.r.read_uint64()

        assert (last, valid) == (STDERR_LAST, 0)  # The old process's answer.
        assert answered_by == [old, old]
        await conn.close()
        tg.cancel_scope.cancel()


async def test_a_successor_that_does_not_answer_leaves_the_session(
    tmp_path: Path, answered_by: list[PynixdContext]
) -> None:
    """A successor that predates the move reads no adoption and closes: the old process serves on."""
    old = _context()
    path = tmp_path / "handover.sock"
    async with anyio.create_task_group() as tg, await anyio.create_unix_listener(path) as listener:

        async def close_each() -> None:
            async def handle(stream: anyio.abc.SocketStream) -> None:
                await stream.aclose()

            await listener.serve(handle)

        tg.start_soon(close_each)
        conn, proxy = await _Pair(old).start(tg)
        await conn.call(IsValidPathRequest(path=_PATH))
        await _parked(proxy)

        assert proxy.move_refusal() is None
        assert not await proxy.move(path)
        await conn.call(IsValidPathRequest(path=_PATH))

        assert answered_by == [old, old]
        assert not proxy.moved
        await conn.close()
        tg.cancel_scope.cancel()


async def test_a_refusing_successor_leaves_the_session(tmp_path: Path, answered_by: list[PynixdContext]) -> None:
    old, new = _context(), _context()
    async with anyio.create_task_group() as tg:
        control, path = await _control(tmp_path, _Successor(new, tg, refusal="it is draining"))
        conn, proxy = await _Pair(old).start(tg)
        await conn.call(IsValidPathRequest(path=_PATH))
        await _parked(proxy)

        assert proxy.move_refusal() is None
        assert not await proxy.move(path)
        await conn.call(IsValidPathRequest(path=_PATH))

        assert answered_by == [old, old]
        assert proxy.move_refusal() == "a successor refused it a moment ago"
        await conn.close()
        await control.aclose(unlink=True)
        tg.cancel_scope.cancel()


async def test_a_successor_that_never_answers_leaves_the_session(
    tmp_path: Path, answered_by: list[PynixdContext], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A successor busy with another hand-over holds its control lock: the client waits no longer than the bound."""
    monkeypatch.setattr(handover, "OFFER_TIMEOUT", 0.5)
    old = _context()
    path = tmp_path / "handover.sock"
    async with anyio.create_task_group() as tg, await anyio.create_unix_listener(path) as listener:

        async def hold_each() -> None:
            async def handle(stream: anyio.abc.SocketStream) -> None:
                async with stream:
                    await anyio.sleep_forever()

            await listener.serve(handle)

        tg.start_soon(hold_each)
        conn, proxy = await _Pair(old).start(tg)
        await conn.call(IsValidPathRequest(path=_PATH))
        await _parked(proxy)

        assert proxy.move_refusal() is None
        with anyio.fail_after(5):
            assert not await proxy.move(path)
        await conn.call(IsValidPathRequest(path=_PATH))

        assert answered_by == [old, old]
        await conn.close()
        tg.cancel_scope.cancel()


async def test_an_ssh_session_stays() -> None:
    proxy = DaemonProxy(None, None, ctx=_context(), transport="ssh")  # type: ignore[arg-type]  # never reads
    assert proxy.move_refusal() == "a ssh session"


async def test_the_state_the_successor_resumes_is_the_session_s() -> None:
    old = DaemonProxy(None, None, ctx=_context(), transport="unix", schedule_mode=ScheduleMode.proxy)  # type: ignore[arg-type]  # never reads
    old.version = (1 << 8) | 38
    old.standard_features = frozenset({"set-options-by-name"})
    old.client.delegated = True
    old.client.options = SetOptionsRequest(
        keep_failed=1,
        keep_going=0,
        try_fallback=1,
        verbosity=Verbosity.INFO,
        max_build_jobs=4,
        max_silent_time=TimeSpan(60),
        obsolete_use_build_hook=1,
        build_verbosity=0,
        obsolete_log_type=0,
        obsolete_print_build_trace=0,
        build_cores=2,
        use_substitutes=1,
        overrides={"post-build-hook": "/bin/true"},
    )
    old.client.pynixd_options = {PynixdOption.POOL: "fast"}
    state = SessionState.model_validate_json(old._state().model_dump_json())

    new = DaemonProxy(None, None, ctx=_context(), transport="unix")  # type: ignore[arg-type]  # never reads
    await new._resume(state.model_copy(update={"pynixd_options": {**state.pynixd_options, "pynixd-from-later": "1"}}))

    assert new.version == old.version
    assert new.standard_features == old.standard_features == new.client.standard_features
    assert new.client.delegated
    assert new.client.options == old.client.options
    assert new.client.pynixd_options == old.client.pynixd_options
    assert ScheduleMode(state.schedule_mode) is ScheduleMode.proxy


async def test_a_successor_adopts_a_roots_file_and_keeps_its_lock(tmp_path: Path) -> None:
    """The descriptor carries the write lock: the old process lets go, and no collector finds the file stale."""
    state = tmp_path / "state"
    async with RootWriter(state) as old_writer, RootWriter(state) as new_writer:
        old = old_writer.session()
        assert await old.add("/nix/store/00000000000000000000000000000001-held")
        handing = old.handing()
        assert handing is not None
        passed = os.dup(handing)  # What SCM_RIGHTS gives the successor.

        new = new_writer.adopt(old.path, passed)
        await old.detach()
        assert old.path.exists()
        assert _locked(old.path), "a collector would take the file for a dead process's"

        assert await new.add("/nix/store/00000000000000000000000000000002-later")
        assert old.path.read_bytes().split(b"\0")[:2] == [
            b"/nix/store/00000000000000000000000000000001-held",
            b"/nix/store/00000000000000000000000000000002-later",
        ]
        await new.close()
        assert not old.path.exists()


async def test_the_old_close_releases_what_detach_keeps(tmp_path: Path) -> None:
    """The control for the test above: a close in the old process unlinks the file the successor adopted."""
    state = tmp_path / "state"
    async with RootWriter(state) as old_writer:
        old = old_writer.session()
        assert await old.add("/nix/store/00000000000000000000000000000001-held")
        handing = old.handing()
        assert handing is not None
        passed = os.dup(handing)
        await old.close()
        assert not old.path.exists()
        os.close(passed)


async def test_a_new_roots_file_skips_a_name_an_adopted_file_holds(tmp_path: Path) -> None:
    """An adopted file keeps the name of a pid that is gone. A new process with that pid must not unlink it."""
    state = tmp_path / "state"
    async with RootWriter(state) as writer:
        roots = writer.session()
        roots.dir.mkdir(parents=True)
        taken = roots.path
        fd = os.open(taken, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            os.write(fd, b"/nix/store/00000000000000000000000000000001-adopted\0")

            assert await roots.add("/nix/store/00000000000000000000000000000002-new")

            assert roots.path != taken
            assert taken.read_bytes() == b"/nix/store/00000000000000000000000000000001-adopted\0"
            await roots.close()
        finally:
            os.close(fd)


def _locked(path: Path) -> bool:
    fd = os.open(path, os.O_RDWR)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return True
    finally:
        os.close(fd)
    return False
