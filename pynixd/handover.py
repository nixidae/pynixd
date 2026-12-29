"""Hand the listeners to a new pynixd on reload, and let the old one drain.

``pynixd handover``, the unit's ``ExecReload=``, runs from the new unit file: it knows the new store path and the new
settings, and the old main knows neither. It asks the old main for its listening sockets over the control socket
(``SCM_RIGHTS``), starts the successor with them, and waits for its ready byte. Then it tells the old main to drain.
On any failure before that, the old main keeps everything. docs/design/upgrade-handover.md, nixidae/nixidae#1519.

The control protocol runs between two versions of pynixd, so each message carries :attr:`protocol` and ignores
fields it does not know.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import socket
import subprocess
import sys
from enum import StrEnum
from typing import TYPE_CHECKING, Final, Literal, Protocol

import anyio
import anyio.to_thread
import structlog
from anyio.abc import SocketAttribute, SocketListener, UNIXSocketStream
from anyio.streams.buffered import BufferedByteReceiveStream
from pydantic import BaseModel, ConfigDict, ValidationError

from nix_daemon_protocol.ids import LOCAL_STORE_ID
from pynixd_store.db_migrations import REQUIRED_VERSION
from pynixd_store.limits import STACK_AT_START, set_soft_stack

from .config import LocalSocketStoreSpec

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping, MutableMapping, Sequence
    from pathlib import Path

    from .config import PynixdSettings
    from .unix_server import Spawn

log = structlog.get_logger(__name__)

PROTOCOL: Final = 1
LINE_END: Final = b"\n"
"""Each control message is one line of JSON."""
LISTEN_FDS_ENV: Final = "PYNIXD_LISTEN_FDS"
"""The listeners a successor inherits, as :class:`Inherited` JSON. Not ``LISTEN_FDS``: ``LISTEN_PID`` needs the child's pid
before exec, which a spawner in Python does not have."""
READY_FD_ENV: Final = "PYNIXD_READY_FD"
READY: Final = b"ready\n"
MESSAGE_LIMIT: Final = 65536
MAX_FDS: Final = 64
READY_TIMEOUT: Final = 300.0
"""A start opens the stores and binds every listener: 2 s in a guest. The limit is for a successor that hangs."""
STOP_TIMEOUT: Final = 30.0
ADOPT_TIMEOUT: Final = 30.0
"""Between :class:`Adopted` and :class:`Commit` the draining main only stops its session: milliseconds."""
OFFER_TIMEOUT: Final = 5.0
"""How long a held client waits for :class:`Adopted`. The client's next request waits in the socket meanwhile."""


class ListenerName(StrEnum):
    UNIX = "unix"
    SSH = "ssh"
    REVERSE = "reverse"
    HTTP = "http"
    HTTPS = "https"
    HANDOVER = "handover"


class _Message(BaseModel):
    model_config = ConfigDict(extra="ignore")
    protocol: int = PROTOCOL


class Offer(_Message):
    """From ``pynixd handover``: what the new binary and its settings are. ``None`` is a field an older one lacks."""

    schema_version: int
    """The version the database records after the successor's start: an additive step leaves it, and refuses nothing."""
    unix_path: str | None = None
    local_store: str | None = None

    @classmethod
    def of(cls, settings: PynixdSettings) -> Offer:
        return cls(
            schema_version=REQUIRED_VERSION,
            unix_path=str(settings.unix_path) if settings.unix_path else "",
            local_store=local_store_key(settings),
        )


#: The fields that say where the local store is and which units serve it. A change of one comes up with units the
#: switch starts after the reload, so the successor finds no store (tests.switch, beside to replace). Every other field
#: applies in the successor. Not the whole spec: a field a release adds, or a default it moves, refused the hand-over
#: of an unchanged configuration (3 of 13 refusals on dynhetz, 2026-12-14 to 2026-12-21; a fourth added a plugin).
LOCATION_FIELDS: Final = (
    "type",
    "socket_path",
    "store_path",
    "store_dir",
    "state_dir",
    "log_dir",
    "overlay",
    "lower_store",
    "bucket",
    "read_only",
    "immutable",
)

#: The fields of :attr:`LocalSocketStoreSpec.bucket` that say which objects the store is, in either cache type. Not the
#: whole spec, for the reason :data:`LOCATION_FIELDS` gives: a release that adds a tuning field, or moves its default,
#: changes the dump of an unchanged configuration (nixidae/nixidae#2155).
BUCKET_LOCATION_FIELDS: Final = (
    "type",
    "bucket",
    "key",
    "region",
    "endpoint",
    "endpoint_file",
    "path",
    "store_dir",
)


def local_store_key(settings: PynixdSettings) -> str:
    """Where the local store is, as text two processes compare: :data:`LOCATION_FIELDS`, ownership and the database.

    Canonical: a set dumps in hash order, and each process seeds its own, so :attr:`system_features` differed between the
    old process and ``pynixd handover``, and dynhetz refused its first hand-over (2026-11-18).
    """
    spec = settings.stores.get(str(LOCAL_STORE_ID))
    if spec is None:
        return ""
    fields: dict[str, bool | set[str]] = dict.fromkeys(LOCATION_FIELDS, True)
    fields["bucket"] = set(BUCKET_LOCATION_FIELDS)
    location: dict[str, object] = spec.model_dump(mode="python", include=fields)
    if isinstance(spec, LocalSocketStoreSpec):
        location["owned"] = spec.owned
        # The dump masks a secret, so a moved database would read as the same one.
        postgres = spec.postgres
        location["postgres"] = (
            None if postgres is None else hashlib.sha256(postgres.conninfo.get_secret_value().encode()).hexdigest()
        )
    return json.dumps(_canonical(location), sort_keys=True, default=str)


def _canonical(value: object) -> object:
    if isinstance(value, (set, frozenset)):
        return sorted((_canonical(item) for item in value), key=repr)
    if isinstance(value, dict):
        return {str(key): _canonical(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_canonical(item) for item in value]
    return value


class SessionState(BaseModel):
    """What a Unix client's session agreed with the old main, so the successor serves it with no handshake."""

    model_config = ConfigDict(extra="ignore")
    version: int
    standard_features: list[str]
    delegated: bool
    options: dict[str, object] | None
    """:class:`SetOptionsRequest`'s fields; the wire model has no JSON schema of its own."""
    pynixd_options: dict[str, str]
    schedule_mode: str
    temp_roots: str | None
    """The roots file whose descriptor comes after the client's, or ``None`` with no descriptor."""


class Adopt(_Message):
    """From a draining main: serve this idle client. The client's socket comes first, then its roots file.

    No ``schema_version``: a successor that predates this reads an :class:`Offer`, fails, and closes, and the
    session stays where it is.
    """

    kind: Literal["adopt"] = "adopt"
    session: SessionState


class Adopted(_Message):
    """From the successor: it holds the descriptors, or why it refuses. It reads nothing from the client yet."""

    pid: int
    refused: str | None = None


class Commit(_Message):
    """From the draining main, once its session stopped: it reads no more and writes nothing to the client.

    Its copy of the socket closes after this, with no ``shutdown``; the successor serves from here.
    """

    serve: bool = True


class Answer(_Message):
    """From the old main: its listeners, in the order of the fds that come with it, or why it refuses."""

    pid: int
    refused: str | None = None
    listeners: dict[str, int] = {}
    unix_owns_path: bool = False
    shared_locks: bool = False
    """Whether the old main's bucket store takes the path locks a second process sees (nixidae/nixidae#2154).

    A release before this field says nothing, and its locks are in its process only: a successor on a bucket store
    restarts it instead (docs/design/bucket-path-locks.md, "The first hand-over")."""


class Command(_Message):
    drain: bool


class Drained(_Message):
    pid: int


class Inherited(BaseModel):
    """The listeners a successor got from its predecessor, by name."""

    fds: dict[str, list[int]] = {}
    unix_owns_path: bool = False

    @classmethod
    def from_env(cls, environ: MutableMapping[str, str]) -> Inherited | None:
        """Take the variable out of *environ*, so no child of this process reads it."""
        raw = environ.pop(LISTEN_FDS_ENV, None)
        if raw is None:
            return None
        inherited = cls.model_validate_json(raw)
        for fds in inherited.fds.values():
            for fd in fds:
                os.set_inheritable(fd, False)
        return inherited

    def take(self, name: ListenerName) -> list[socket.socket]:
        return [socket.socket(fileno=fd) for fd in self.fds.pop(name, [])]

    def close_rest(self) -> None:
        """Close what no listener took: a listener the new settings dropped."""
        for name, fds in self.fds.items():
            log.info("handover_listener_dropped", listener=name)
            for fd in fds:
                os.close(fd)
        self.fds.clear()


def take_ready_fd(environ: MutableMapping[str, str]) -> int | None:
    raw = environ.pop(READY_FD_ENV, None)
    if raw is None:
        return None
    fd = int(raw)
    os.set_inheritable(fd, False)
    return fd


def say_ready(fd: int) -> None:
    try:
        os.write(fd, READY)
    finally:
        os.close(fd)


def raw_socket(listener: SocketListener) -> socket.socket:
    return listener.extra(SocketAttribute.raw_socket)


class Handing(Protocol):
    """What the old main answers on the control socket. :class:`instance.Server` implements it."""

    async def handover_refusal(self, offer: Offer) -> str | None: ...

    def handover_abandoned(self) -> None: ...

    def listener_sockets(self) -> Mapping[ListenerName, Sequence[socket.socket]]: ...

    def unix_owns_path(self) -> bool: ...

    def shares_path_locks(self) -> bool: ...

    async def drain(self) -> None: ...

    def adoption_refusal(self, state: SessionState) -> str | None: ...

    def serve_adopted(self, state: SessionState, client: socket.socket, roots: int | None) -> None: ...


async def _read_line(stream: BufferedByteReceiveStream) -> bytes:
    return await stream.receive_until(LINE_END, MESSAGE_LIMIT)


async def _send(stream: UNIXSocketStream, message: _Message, fds: Sequence[int] = ()) -> None:
    data = message.model_dump_json().encode() + LINE_END
    if fds:
        await stream.send_fds(data, fds)
    else:
        await stream.send(data)


class HandoverControl:
    """The old main's side: one hand-over at a time, on a socket only root reaches."""

    def __init__(self, listener: SocketListener, path: Path, *, owns_path: bool) -> None:
        self.listener = listener
        self.path = path
        self.owns_path = owns_path
        self._lock = anyio.Lock()
        self._accepting = anyio.CancelScope()
        self._accept_ended = anyio.Event()
        self._accept_started = False

    @classmethod
    async def bind(cls, path: Path, inherited: list[socket.socket]) -> HandoverControl:
        for sock in inherited:
            if sock.getsockname() == str(path):
                return cls(await SocketListener.from_socket(sock), path, owns_path=True)
            sock.close()
        # `create_unix_listener` removes a stale socket at the path first.
        listener = await anyio.create_unix_listener(path, mode=0o600)
        return cls(listener, path, owns_path=True)

    def serve(self, spawn: Spawn, server: Handing) -> None:
        self._accept_started = True
        spawn(self._accept_loop, spawn, server)

    async def _accept_loop(self, spawn: Spawn, server: Handing) -> None:
        try:
            with self._accepting:
                while True:
                    try:
                        stream = await self.listener.accept()
                    except anyio.BrokenResourceError as ex:
                        log.warning("handover_accept_failed", error=str(ex.__cause__ or ex))
                        await anyio.sleep(1)
                        continue
                    spawn(self._handle, stream, server)
        finally:
            self._accept_ended.set()

    async def _handle(self, stream: UNIXSocketStream, server: Handing) -> None:
        # An error here must not reach the owner's task group: the daemon serves on.
        async with stream:
            try:
                async with self._lock:
                    await self._hand_over(stream, server)
            except (anyio.EndOfStream, anyio.BrokenResourceError, anyio.IncompleteRead, ValidationError) as ex:
                log.warning("handover_aborted", error=repr(ex))
            except Exception:
                log.exception("handover_failed")

    async def _hand_over(self, stream: UNIXSocketStream, server: Handing) -> None:
        data, fds = await stream.receive_fds(MESSAGE_LIMIT, MAX_FDS)
        reader = BufferedByteReceiveStream(stream)
        if LINE_END not in data:
            data += await _read_line(reader)
        line, rest = data.split(LINE_END, 1)
        if rest:
            reader.feed_data(rest)
        if json.loads(line).get("kind") == Adopt.model_fields["kind"].default:
            await self._adopt(stream, reader, Adopt.model_validate_json(line), fds, server)
            return
        for fd in fds:
            os.close(fd)
        offer = Offer.model_validate_json(line)
        refused = await server.handover_refusal(offer)
        if refused is not None:
            log.warning("handover_refused", reason=refused)
            await _send(stream, Answer(pid=os.getpid(), refused=refused))
            return
        sockets = server.listener_sockets()
        listeners = {str(name): len(socks) for name, socks in sockets.items()}
        fds = [sock.fileno() for socks in sockets.values() for sock in socks]
        log.info("handover_offered", listeners=listeners)
        try:
            await _send(
                stream,
                Answer(
                    pid=os.getpid(),
                    listeners=listeners,
                    unix_owns_path=server.unix_owns_path(),
                    shared_locks=server.shares_path_locks(),
                ),
                fds,
            )
            command = Command.model_validate_json(await _read_line(reader))
        except BaseException:
            server.handover_abandoned()
            raise
        if not command.drain:
            log.warning("handover_abandoned")
            server.handover_abandoned()
            return
        await server.drain()
        await _send(stream, Drained(pid=os.getpid()))

    async def _adopt(
        self, stream: UNIXSocketStream, reader: BufferedByteReceiveStream, adopt: Adopt, fds: list[int], server: Handing
    ) -> None:
        """Take an idle client from a draining main. It serves the client only after :class:`Commit`.

        Before that, the draining main may still serve it, so nothing here reads the client's socket. Without a
        commit, this closes its copies with no ``shutdown``: the connection stays the other process's.
        """
        expected = 2 if adopt.session.temp_roots is not None else 1
        refused = server.adoption_refusal(adopt.session)
        if refused is None and len(fds) != expected:
            refused = f"{len(fds)} descriptors came, not {expected}"
        if refused is not None:
            for fd in fds:
                os.close(fd)
            log.info("session_adoption_refused", reason=refused)
            await _send(stream, Adopted(pid=os.getpid(), refused=refused))
            return
        client = socket.socket(fileno=fds[0])
        roots = fds[1] if expected == 2 else None
        committed = False
        try:
            await _send(stream, Adopted(pid=os.getpid()))
            with anyio.fail_after(ADOPT_TIMEOUT):
                committed = Commit.model_validate_json(await _read_line(reader)).serve
        finally:
            if committed:
                server.serve_adopted(adopt.session, client, roots)
            else:
                log.warning("session_adoption_abandoned")
                client.close()  # No `shutdown`: the draining main's copy keeps the connection.
                if roots is not None:
                    os.close(roots)

    async def aclose(self, *, unlink: bool) -> None:
        self._accepting.cancel()
        if self._accept_started:
            await self._accept_ended.wait()
        await self.listener.aclose()
        if unlink and self.owns_path:
            with contextlib.suppress(FileNotFoundError):
                await anyio.Path(self.path).unlink()


async def offer_session(
    path: Path, state: SessionState, client: int, roots: int | None, let_go: Callable[[], Awaitable[None]]
) -> str | None:
    """Give an idle client to the successor on *path*: ``None`` once it serves the client, else why it stays here.

    *let_go* runs once the successor holds the descriptors and before the commit; after it, this process must not
    touch the client. No answer in :data:`OFFER_TIMEOUT` leaves the session here: the successor serves only after
    the commit, so it never has two readers.
    """
    try:
        stream = await anyio.connect_unix(path)
    except OSError as ex:
        return f"no successor answers on {path}: {ex.strerror}"
    async with stream:
        reader = BufferedByteReceiveStream(stream)
        # Bounded: the successor serves nothing before `Commit`, so closing the control stream is a safe abort.
        # Its control lock may be busy with a hand-over to the next successor, which takes up to READY_TIMEOUT.
        with anyio.move_on_after(OFFER_TIMEOUT) as offered:
            try:
                await _send(stream, Adopt(session=state), [client] if roots is None else [client, roots])
                answer = Adopted.model_validate_json(await _read_line(reader))
            except (anyio.EndOfStream, anyio.BrokenResourceError, anyio.IncompleteRead, ValidationError, OSError) as ex:
                return f"the successor did not take the client: {ex!r}"
        if offered.cancelled_caught:
            return f"the successor did not answer in {OFFER_TIMEOUT} s"
        if answer.refused is not None:
            return f"pynixd {answer.pid} refuses the client: {answer.refused}"
        await let_go()
        await _send(stream, Commit())
    return None


class HandoverError(Exception):
    """The hand-over failed, and the old main keeps serving."""


class Refused(Exception):
    """The old main cannot overlap with a successor."""


async def restart_instead(unit: str | None, reason: str) -> int:
    """Fall back to today's restart, so the new configuration still applies."""
    if unit is None:
        print(f"pynixd handover: {reason}; no --unit to restart", file=sys.stderr)
        return 1
    print(f"pynixd handover: {reason}; restarting {unit} instead", file=sys.stderr)
    # This process is the reload job's control process. A restart queued now replaces that job and kills this
    # process with SIGTERM, which fails the unit's reload in the journal (#1525). A timer starts it once the job
    # has ended; a blocking restart would wait on itself.
    result = await anyio.run_process(
        [
            "systemd-run",
            "--no-block",
            "--on-active=1",
            "--timer-property=AccuracySec=100ms",
            "systemctl",
            "restart",
            unit,
        ],
        check=False,
        stdout=None,
        stderr=None,
    )
    return result.returncode


async def _offer(path: Path, offer: Offer) -> tuple[UNIXSocketStream, BufferedByteReceiveStream, Answer, list[int]]:
    try:
        stream = await anyio.connect_unix(path)
    except (FileNotFoundError, ConnectionRefusedError) as ex:
        raise Refused(f"no pynixd answers on {path}: {ex.strerror}") from ex
    await _send(stream, offer)
    data, fds = await stream.receive_fds(MESSAGE_LIMIT, MAX_FDS)
    buffered = BufferedByteReceiveStream(stream)
    if LINE_END not in data:
        data += await _read_line(buffered)
    answer = Answer.model_validate_json(data.split(LINE_END, 1)[0])
    if answer.refused is not None:
        for fd in fds:
            os.close(fd)
        await stream.aclose()
        raise Refused(f"pynixd {answer.pid} refuses: {answer.refused}")
    if sum(answer.listeners.values()) != len(fds):
        for fd in fds:
            os.close(fd)
        await stream.aclose()
        raise HandoverError(f"pynixd {answer.pid} named {sum(answer.listeners.values())} listeners and sent {len(fds)}")
    return stream, buffered, answer, fds


def _inherited(answer: Answer, fds: list[int]) -> Inherited:
    by_name: dict[str, list[int]] = {}
    rest = iter(fds)
    for name, count in answer.listeners.items():
        by_name[name] = [next(rest) for _ in range(count)]
    return Inherited(fds=by_name, unix_owns_path=answer.unix_owns_path)


async def _wait_ready(ready: socket.socket, timeout: float) -> None:
    stream = await UNIXSocketStream.from_socket(ready)
    async with stream:
        with anyio.fail_after(timeout):
            try:
                data = await stream.receive(len(READY))
            except anyio.EndOfStream:
                raise HandoverError("the successor exited before it was ready") from None
    if data != READY:
        raise HandoverError(f"the successor said {data!r}, not ready")


async def _stop(process: subprocess.Popen[bytes]) -> None:
    if process.poll() is None:
        process.terminate()
        try:
            await anyio.to_thread.run_sync(lambda: process.wait(STOP_TIMEOUT))
        except subprocess.TimeoutExpired:
            process.kill()
            await anyio.to_thread.run_sync(lambda: process.wait())


def keeps_bucket(settings: PynixdSettings) -> bool:
    """Whether the local store keeps its NARs in a bucket, which two processes write during a hand-over."""
    spec = settings.stores.get(str(LOCAL_STORE_ID))
    return isinstance(spec, LocalSocketStoreSpec) and spec.bucket is not None


async def hand_over(
    path: Path,
    command: Sequence[str],
    offer: Offer,
    *,
    unit: str | None,
    bucket: bool = False,
    timeout: float = READY_TIMEOUT,
) -> int:
    """Start *command* with the old main's listeners, then drain the old main. The exit status for ``ExecReload=``.

    With *bucket* the old main must take shared path locks (:attr:`Answer.shared_locks`), or the unit restarts.
    """
    try:
        stream, reader, answer, fds = await _offer(path, offer)
    except Refused as ex:
        return await restart_instead(unit, str(ex))
    if bucket and not answer.shared_locks:
        for fd in fds:
            os.close(fd)
        async with stream:
            await _send(stream, Command(drain=False))
        return await restart_instead(unit, f"pynixd {answer.pid} locks bucket paths in its own process only")
    async with stream:
        ours, theirs = socket.socketpair()
        env = dict(os.environ)
        env[LISTEN_FDS_ENV] = _inherited(answer, fds).model_dump_json()
        env[READY_FD_ENV] = str(theirs.fileno())
        # The check of the rules in `cli/handover.py` ran an evaluator, which raised it.
        set_soft_stack(STACK_AT_START)
        try:
            # Not `anyio.open_process`: asyncio's transport kills a child still running when its loop closes,
            # and the successor must outlive this process. Measured: SIGKILL as `handover` exited.
            # stdout and stderr inherited: the successor's logs go where the unit's go.
            process = subprocess.Popen(  # noqa: ASYNC220 -- returns at once; the successor is not waited on
                list(command), stdin=subprocess.DEVNULL, env=env, pass_fds=[*fds, theirs.fileno()]
            )
        finally:
            theirs.close()
            for fd in fds:
                os.close(fd)
        try:
            await _wait_ready(ours, timeout)
        except (HandoverError, TimeoutError) as ex:
            await _stop(process)
            await _send(stream, Command(drain=False))
            print(
                f"pynixd handover: {ex or 'the successor was not ready in time'}; {answer.pid} keeps serving",
                file=sys.stderr,
            )
            return 1
        await _send(stream, Command(drain=True))
        drained = Drained.model_validate_json(await _read_line(reader))
    print(f'{{"old": {drained.pid}, "new": {process.pid}}}')
    return 0
