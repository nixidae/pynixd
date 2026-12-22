"""The gRPC services of the Remote Execution API, on a Unix socket.

What an action needs and this server does not give, it refuses (:exc:`UnsupportedActionError`).
"""

from __future__ import annotations

import contextlib
import functools
import re
import socket
import time
import uuid
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Final

import anyio
import anyio.to_thread
import structlog
from google.longrunning import operations_pb2
from google.rpc import error_details_pb2, status_pb2
from grpclib.const import Status
from grpclib.exceptions import GRPCError
from grpclib.protocol import H2Protocol
from grpclib.server import Server as GrpcServer
from h2.settings import SettingCodes
from reapi_proto import bytestream_grpc, bytestream_pb2, remote_execution_grpc, remote_execution_pb2 as re_pb2

from ..answer import Answer
from ..exceptions import PynixdError
from .action import UnsupportedActionError
from .blobs import EMPTY, BlobError, Blobs, Digest, MissingBlobError
from .executor import ActionError, ActionTimeoutError, Executor
from .hold import Hold, HoldError

if TYPE_CHECKING:
    from asyncio import BaseTransport
    from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Sequence
    from pathlib import Path

    from anyio.abc import TaskGroup
    from grpclib._typing import IServable
    from grpclib.config import Configuration
    from grpclib.const import Handler
    from grpclib.protocol import AbstractHandler
    from grpclib.server import Stream
    from h2.config import H2Configuration

    from nix_daemon_protocol.store_path import StorePath
    from pynixd_store.add import FlatFile
    from pynixd_store.builder.restriction import ActionServer

    from ..config import ReapiSettings
    from ..scheduler import Scheduler
    from ..store.engine_store import EngineStore

log = structlog.get_logger(__name__)

MAX_BATCH_BYTES: Final = 4 * 1024 * 1024 - 64 * 1024
"""Below gRPC's default message limit of 4 MiB, with room for the digests."""
CHUNK: Final = 1024 * 1024
HEARTBEAT_SECONDS: Final = 20.0
SLOW_READ_SECONDS: Final = 5.0
"""A ``ByteStream.Read`` that takes longer is logged with the time of each step. Siso gives up on one after 30 s."""
STREAMS: Final = 100_000
"""The calls one connection may have open at once. Siso sends every call on one connection, and an ``Execute`` holds
its stream until its action is built. At h2's default of 100, 100 queued actions took every stream, and Siso's reads
of finished outputs failed after 30 s with no stream: "no ops in 30s".
"""
DONE_KEPT_SECONDS: Final = 300.0
"""How long a finished operation answers ``WaitExecution``: Siso asks by name after a stream it gave up on."""
_READ_NAME: Final = re.compile(r"(?:.*/)?blobs/([0-9a-f]{64})/(\d+)")
_WRITE_NAME: Final = re.compile(r"(?:.*/)?uploads/[^/]+/blobs/([0-9a-f]{64})/(\d+)(?:/.*)?")


@contextlib.contextmanager
def _statuses() -> Iterator[None]:
    """The gRPC status of each error this server raises."""
    try:
        yield
    except MissingBlobError as error:
        raise _missing([error]) from error
    except ExceptionGroup as group:
        # The inputs of an action are read in a task group.
        missing, rest = group.split(MissingBlobError)
        if missing is None or rest is not None:
            raise
        raise _missing(_leaves(missing)) from group
    except UnsupportedActionError as error:
        raise GRPCError(Status.INVALID_ARGUMENT, str(error)) from error
    except BlobError as error:
        raise GRPCError(Status.INVALID_ARGUMENT, str(error)) from error
    except ActionTimeoutError:
        raise
    except (ActionError, HoldError) as error:
        # ABORTED and INTERNAL make Siso run the step again.
        raise GRPCError(Status.FAILED_PRECONDITION, str(error)) from error


def _missing(errors: Sequence[MissingBlobError]) -> GRPCError:
    """What makes Bazel and Siso send the blobs again. INTERNAL makes Siso run the step again without them."""
    violations = [
        error_details_pb2.PreconditionFailure.Violation(
            type="MISSING", subject=f"blobs/{error.digest}", description=str(error)
        )
        for error in errors
    ]
    message = "; ".join(str(error) for error in errors)
    return GRPCError(
        Status.FAILED_PRECONDITION, message, [error_details_pb2.PreconditionFailure(violations=violations)]
    )


def _leaves[E: BaseException](group: BaseExceptionGroup[E]) -> list[E]:
    return [
        leaf
        for error in group.exceptions
        for leaf in (_leaves(error) if isinstance(error, BaseExceptionGroup) else [error])
    ]


async def _message[T, U](stream: Stream[T, U]) -> T:
    message = await stream.recv_message()
    if message is None:
        raise GRPCError(Status.INVALID_ARGUMENT, "no request")
    return message


def _digest(message: re_pb2.Digest) -> Digest:
    with _statuses():
        return Digest.parse(message)


class Capabilities(remote_execution_grpc.CapabilitiesBase):
    async def GetCapabilities(self, stream: Stream[re_pb2.GetCapabilitiesRequest, re_pb2.ServerCapabilities]) -> None:
        await _message(stream)
        sha256 = re_pb2.DigestFunction.SHA256
        answer = re_pb2.ServerCapabilities(
            cache_capabilities=re_pb2.CacheCapabilities(
                digest_functions=[sha256],
                max_batch_total_size_bytes=MAX_BATCH_BYTES,
                symlink_absolute_path_strategy=re_pb2.SymlinkAbsolutePathStrategy.ALLOWED,
            ),
            execution_capabilities=re_pb2.ExecutionCapabilities(
                digest_function=sha256, digest_functions=[sha256], exec_enabled=True
            ),
        )
        answer.low_api_version.major = 2
        answer.high_api_version.major = 2
        answer.high_api_version.minor = 3
        await stream.send_message(answer)


@dataclass
class ContentAddressableStorage(remote_execution_grpc.ContentAddressableStorageBase):
    blobs: Blobs

    async def FindMissingBlobs(
        self, stream: Stream[re_pb2.FindMissingBlobsRequest, re_pb2.FindMissingBlobsResponse]
    ) -> None:
        request = await _message(stream)
        digests = [_digest(digest) for digest in request.blob_digests]
        missing = await self.blobs.missing(digests)
        await stream.send_message(
            re_pb2.FindMissingBlobsResponse(
                missing_blob_digests=[re_pb2.Digest(hash=digest.sha256, size_bytes=digest.size) for digest in missing]
            )
        )

    async def BatchUpdateBlobs(
        self, stream: Stream[re_pb2.BatchUpdateBlobsRequest, re_pb2.BatchUpdateBlobsResponse]
    ) -> None:
        request = await _message(stream)

        def stage() -> tuple[re_pb2.BatchUpdateBlobsResponse, list[FlatFile]]:
            files = []
            answer = re_pb2.BatchUpdateBlobsResponse()
            for blob in request.requests:
                status = status_pb2.Status()
                try:
                    if blob.compressor != re_pb2.Compressor.IDENTITY:
                        raise BlobError("compressed blobs are not supported")
                    if (digest := Digest.parse(blob.digest)) != EMPTY:
                        files.append(self.blobs.stage(digest, blob.data))
                except BlobError as error:
                    status = status_pb2.Status(code=Status.INVALID_ARGUMENT.value, message=str(error))
                answer.responses.add(digest=blob.digest, status=status)
            return answer, files

        answer, files = await anyio.to_thread.run_sync(stage)
        await self.blobs.add(files)
        await stream.send_message(answer)

    async def BatchReadBlobs(self, stream: Stream[re_pb2.BatchReadBlobsRequest, re_pb2.BatchReadBlobsResponse]) -> None:
        request = await _message(stream)
        digests = [_digest(digest) for digest in request.digests]
        if sum(digest.size for digest in digests) > MAX_BATCH_BYTES:
            raise GRPCError(Status.INVALID_ARGUMENT, f"more than {MAX_BATCH_BYTES} bytes in one batch")

        def read() -> re_pb2.BatchReadBlobsResponse:
            answer = re_pb2.BatchReadBlobsResponse()
            for digest in digests:
                response = answer.responses.add(digest=re_pb2.Digest(hash=digest.sha256, size_bytes=digest.size))
                try:
                    response.data = self.blobs.read(digest)
                except MissingBlobError as error:
                    response.status.code = Status.NOT_FOUND.value
                    response.status.message = str(error)
            return answer

        await stream.send_message(await anyio.to_thread.run_sync(read))

    async def GetTree(self, stream: Stream[re_pb2.GetTreeRequest, re_pb2.GetTreeResponse]) -> None:
        """Parents before children, each once, all in one page per message and no page token."""
        request = await _message(stream)
        pending, seen = [_digest(request.root_digest)], set[Digest]()
        page, size = re_pb2.GetTreeResponse(), 0
        while pending:
            digest = pending.pop(0)
            if digest in seen:
                continue
            seen.add(digest)
            try:
                data = await anyio.to_thread.run_sync(self.blobs.read, digest, 0, -1)
            except MissingBlobError as error:
                if len(seen) == 1:
                    raise GRPCError(Status.NOT_FOUND, str(error)) from error
                continue  # the part that is here, as the protocol says
            directory = re_pb2.Directory.FromString(data)
            if size and size + len(data) > MAX_BATCH_BYTES:
                await stream.send_message(page)
                page, size = re_pb2.GetTreeResponse(), 0
            page.directories.append(directory)
            size += len(data)
            pending += (_digest(node.digest) for node in directory.directories)
        await stream.send_message(page)

    async def SplitBlob(self, stream: Stream[re_pb2.SplitBlobRequest, re_pb2.SplitBlobResponse]) -> None:
        raise GRPCError(Status.UNIMPLEMENTED, "SplitBlob")

    async def SpliceBlob(self, stream: Stream[re_pb2.SpliceBlobRequest, re_pb2.SpliceBlobResponse]) -> None:
        raise GRPCError(Status.UNIMPLEMENTED, "SpliceBlob")


def _resource(pattern: re.Pattern[str], name: str) -> Digest:
    found = pattern.fullmatch(name)
    if found is None:
        raise GRPCError(Status.UNIMPLEMENTED, f"resource name {name!r}")
    return Digest(found[1], int(found[2]))


@dataclass
class ByteStream(bytestream_grpc.ByteStreamBase):
    blobs: Blobs

    async def Read(self, stream: Stream[bytestream_pb2.ReadRequest, bytestream_pb2.ReadResponse]) -> None:
        request = await _message(stream)
        digest = _resource(_READ_NAME, request.resource_name)
        offset = request.read_offset
        end = min(digest.size, offset + request.read_limit) if request.read_limit else digest.size
        # Siso gave up on 336 reads that sent nothing for 30 s while sg1 lost a node; these say which step waited.
        steps = {"missing": 0.0, "read": 0.0, "send": 0.0}
        at = time.monotonic()
        try:
            if await self.blobs.missing([digest]):
                raise GRPCError(Status.NOT_FOUND, f"missing blob {digest}")
            steps["missing"], at = time.monotonic() - at, time.monotonic()
            while offset < end:
                data = await anyio.to_thread.run_sync(self.blobs.read, digest, offset, min(CHUNK, end - offset))
                steps["read"], at = steps["read"] + time.monotonic() - at, time.monotonic()
                offset += len(data)
                await stream.send_message(bytestream_pb2.ReadResponse(data=data))
                steps["send"], at = steps["send"] + time.monotonic() - at, time.monotonic()
        finally:
            if sum(steps.values()) + time.monotonic() - at > SLOW_READ_SECONDS:
                log.warning(
                    "reapi_read_slow",
                    digest=str(digest),
                    unfinished_s=round(time.monotonic() - at, 2),
                    **{f"{name}_s": round(seconds, 2) for name, seconds in steps.items()},
                )

    async def Write(self, stream: Stream[bytestream_pb2.WriteRequest, bytestream_pb2.WriteResponse]) -> None:
        request = await _message(stream)
        digest = _resource(_WRITE_NAME, request.resource_name)
        upload = await anyio.to_thread.run_sync(self.blobs.begin, digest)
        try:
            pending = bytearray()
            offset = 0
            while True:
                if request.write_offset != offset:
                    raise GRPCError(Status.INVALID_ARGUMENT, f"write at {request.write_offset}, expected {offset}")
                pending += request.data
                offset += len(request.data)
                if len(pending) >= CHUNK or request.finish_write:
                    await anyio.to_thread.run_sync(upload.write, bytes(pending))
                    pending.clear()
                if request.finish_write:
                    break
                request = await _message(stream)
            with _statuses():
                file = await anyio.to_thread.run_sync(upload.finish)
            if digest != EMPTY:
                await self.blobs.add([file])
        finally:
            with anyio.CancelScope(shield=True):
                await anyio.to_thread.run_sync(upload.abandon)
        await stream.send_message(bytestream_pb2.WriteResponse(committed_size=offset))

    async def QueryWriteStatus(
        self, stream: Stream[bytestream_pb2.QueryWriteStatusRequest, bytestream_pb2.QueryWriteStatusResponse]
    ) -> None:
        """A write ends or it is gone: nothing here resumes one."""
        request = await _message(stream)
        digest = _resource(_WRITE_NAME, request.resource_name)
        if await self.blobs.missing([digest]):
            await stream.send_message(bytestream_pb2.QueryWriteStatusResponse())
            return
        done = bytestream_pb2.QueryWriteStatusResponse(committed_size=digest.size, complete=True)
        await stream.send_message(done)


@dataclass
class ActionCache(remote_execution_grpc.ActionCacheBase):
    executor: Executor

    async def GetActionResult(self, stream: Stream[re_pb2.GetActionResultRequest, re_pb2.ActionResult]) -> None:
        request = await _message(stream)
        digest = _digest(request.action_digest)
        result = await self.executor.cached(digest)
        if result is None:
            raise GRPCError(Status.NOT_FOUND, f"no result of action {digest}")
        await stream.send_message(result)

    async def UpdateActionResult(self, stream: Stream[re_pb2.UpdateActionResultRequest, re_pb2.ActionResult]) -> None:
        raise GRPCError(Status.UNIMPLEMENTED, "only an execution here writes the action cache")


@dataclass
class _Operation:
    """One execution that any number of streams wait for."""

    action: Digest
    again: bool = False
    name: str = field(default_factory=lambda: f"operations/{uuid.uuid4()}")
    answer: Answer[re_pb2.ActionResult] = field(default_factory=Answer)


type Spawn = Callable[..., object]


@dataclass
class Execution(remote_execution_grpc.ExecutionBase):
    executor: Executor
    spawn: Spawn
    _by_action: dict[Digest, _Operation] = field(default_factory=dict)
    _by_name: dict[str, _Operation] = field(default_factory=dict)

    async def Execute(self, stream: Stream[re_pb2.ExecuteRequest, operations_pb2.Operation]) -> None:
        request = await _message(stream)
        digest = _digest(request.action_digest)
        with _statuses():
            action = await self.executor.action(digest)
        result = None if action.do_not_cache else await self.executor.cached(digest)
        if result is not None and not request.skip_cache_lookup:
            response = re_pb2.ExecuteResponse(result=result, cached_result=True)
            await self._send(stream, f"operations/{uuid.uuid4()}", digest, response)
            return
        # Such an action joins no other execution, and no other joins it.
        alone = action.do_not_cache or result is not None
        operation = None if alone else self._by_action.get(digest)
        if operation is None:
            operation = _Operation(digest, again=alone)
            self._by_name[operation.name] = operation
            if not alone:
                self._by_action[digest] = operation
            # The server's task, not this stream's: Siso gives up a stream after a minute and waits again by name.
            self.spawn(self._run, operation)
        await self._follow(stream, operation)

    async def WaitExecution(self, stream: Stream[re_pb2.WaitExecutionRequest, operations_pb2.Operation]) -> None:
        request = await _message(stream)
        operation = self._by_name.get(request.name)
        if operation is None:
            raise GRPCError(Status.NOT_FOUND, f"no operation {request.name}")
        await self._follow(stream, operation)

    async def _run(self, operation: _Operation) -> None:
        try:
            operation.answer.set(await self.executor.run(operation.action, again=operation.again))
        except PynixdError as error:
            log.warning("reapi_action_refused", action=str(operation.action), error=str(error))
            operation.answer.set_exception(error)
        except Exception as error:
            # One action must not end the daemon. The client reads the error.
            log.exception("reapi_action_error", action=str(operation.action))
            operation.answer.set_exception(error)
        finally:
            if not operation.again:
                del self._by_action[operation.action]
        # Kept, each would hold its result for as long as the server: 16,844 after an hour of Chromium.
        await anyio.sleep(DONE_KEPT_SECONDS)
        del self._by_name[operation.name]

    async def _follow[T](self, stream: Stream[T, operations_pb2.Operation], operation: _Operation) -> None:
        while True:
            await stream.send_message(_unfinished(operation.name, operation.action, re_pb2.ExecutionStage.EXECUTING))
            with anyio.move_on_after(HEARTBEAT_SECONDS):
                try:
                    with _statuses():
                        result = await operation.answer.wait()
                except ActionTimeoutError as error:
                    status = status_pb2.Status(code=Status.DEADLINE_EXCEEDED.value, message=str(error))
                    response = re_pb2.ExecuteResponse(result=error.result, status=status)
                else:
                    response = re_pb2.ExecuteResponse(result=result)
                break
        await self._send(stream, operation.name, operation.action, response)

    @staticmethod
    async def _send[T](
        stream: Stream[T, operations_pb2.Operation], name: str, action: Digest, response: re_pb2.ExecuteResponse
    ) -> None:
        done = _unfinished(name, action, re_pb2.ExecutionStage.COMPLETED)
        done.done = True
        done.response.Pack(response)
        await stream.send_message(done)


def _unfinished(name: str, action: Digest, stage: re_pb2.ExecutionStage.Value) -> operations_pb2.Operation:
    operation = operations_pb2.Operation(name=name)
    operation.metadata.Pack(
        re_pb2.ExecuteOperationMetadata(
            stage=stage, action_digest=re_pb2.Digest(hash=action.sha256, size_bytes=action.size)
        )
    )
    return operation


@dataclass
class _Bridged:
    """A servicer whose handlers run in a task of *tasks*. grpclib's own task only waits for that one.

    grpclib ends a handler with :meth:`task.cancel` on a stream reset or a deadline (grpclib ``server.py:536``,
    ``utils.py:75``), and a native cancel passes every anyio shield. Here it becomes an anyio cancel of the handler's
    task, which the shields hold: :meth:`Blobs.add` deleted the staged files of an upload still in a registration.
    """

    servicer: IServable
    tasks: TaskGroup

    def __mapping__(self) -> dict[str, Handler]:
        return {
            name: handler._replace(func=functools.partial(self._run, handler.func))
            for name, handler in self.servicer.__mapping__().items()
        }

    async def _run(self, func: Callable[[Stream[Any, Any]], Awaitable[None]], stream: Stream[Any, Any]) -> None:
        finished = anyio.Event()
        failed: list[Exception] = []
        scope = anyio.CancelScope()

        async def run() -> None:
            with scope:
                try:
                    await func(stream)
                except Exception as error:  # noqa: BLE001 -- grpclib sends its status from its own task
                    failed.append(error)
            finished.set()

        self.tasks.start_soon(run)
        try:
            await finished.wait()
        except anyio.get_cancelled_exc_class():
            # The task finishes its shielded work in the session's task group.
            scope.cancel()
            raise
        if failed:
            raise failed[0]


class _Protocol(H2Protocol):
    """One connection, counted."""

    def __init__(self, hold: Hold, handler: AbstractHandler, config: Configuration, h2_config: H2Configuration) -> None:
        super().__init__(handler, config, h2_config)
        self._hold = hold

    def connection_made(self, transport: BaseTransport) -> None:
        self._hold.connected()
        super().connection_made(transport)
        # grpclib sends h2's settings as they are, and offers no way to set this one.
        self.connection._connection.update_settings({SettingCodes.MAX_CONCURRENT_STREAMS: STREAMS})
        self.connection.flush()

    def connection_lost(self, exc: BaseException | None) -> None:
        super().connection_lost(exc)
        self._hold.disconnected()


class _Server(GrpcServer):
    def __init__(self, handlers: Sequence[IServable], hold: Hold) -> None:
        super().__init__(handlers)
        self._hold = hold

    def _protocol_factory(self) -> H2Protocol:
        # grpclib tells no one of a connection, and `start` takes its factory from here.
        made = super()._protocol_factory()
        return _Protocol(self._hold, made.handler, made.config, made.h2_config)


@dataclass
class _Session:
    """The services of one hold, on any number of listeners."""

    handlers: Sequence[IServable]
    hold: Hold
    tasks: TaskGroup
    _servers: list[_Server] = field(default_factory=list)

    def server(self) -> _Server:
        server = _Server(self.handlers, self.hold)
        self._servers.append(server)
        return server

    async def listen(self, listener: socket.socket) -> None:
        listener.setblocking(False)
        await self.server().start(sock=listener)

    async def take(self, handoff: socket.socket) -> None:
        """Serve the listener that the helper sends to *handoff*."""
        handoff.setblocking(False)
        with handoff:
            await anyio.wait_readable(handoff)
            helper, _ = handoff.accept()
        with helper:
            await anyio.wait_readable(helper)
            _, fds, _, _ = socket.recv_fds(helper, 1, 1)
        for fd in fds:
            await self.listen(socket.socket(fileno=fd))

    async def close(self) -> None:
        for server in self._servers:
            server.close()
        for server in self._servers:
            await server.wait_closed()


@contextlib.asynccontextmanager
async def _session(
    settings: ReapiSettings,
    store: EngineStore,
    scheduler: Scheduler,
    allowed: frozenset[StorePath] | None = None,
    slot_of: StorePath | None = None,
) -> AsyncIterator[_Session]:
    """A session with its own hold, and no listener. On exit its clients and its actions end, and the hold with them."""
    if not store.engine.writable:
        raise RuntimeError("reapi needs a local store that pynixd writes: a writable store pynixd manages")
    hold = Hold(store.engine.temp_roots)
    blobs = Blobs(store, hold)
    await anyio.to_thread.run_sync(blobs.open)
    executor = Executor(
        blobs=blobs,
        hold=hold,
        store=store,
        scheduler=scheduler,
        runner=str(settings.runner),
        platform=settings.platform,
        allowed=allowed,
        slot_of=slot_of,
    )
    try:
        async with anyio.create_task_group() as tg:
            services: list[IServable] = [
                Capabilities(),
                ContentAddressableStorage(blobs),
                ByteStream(blobs),
                ActionCache(executor),
                Execution(executor, tg.start_soon),
            ]
            handlers: list[IServable] = [_Bridged(service, tg) for service in services]
            session = _Session(handlers, hold, tg)
            tg.start_soon(hold.run)
            try:
                yield session
            finally:
                with anyio.CancelScope(shield=True), anyio.move_on_after(10):
                    await session.close()
                tg.cancel_scope.cancel()
    finally:
        with anyio.CancelScope(shield=True), anyio.move_on_after(10):
            await hold.close()
            await anyio.to_thread.run_sync(blobs.close)


async def serve(settings: ReapiSettings, path: Path, store: EngineStore, scheduler: Scheduler) -> None:
    """Serve any client on the socket *path* until cancelled. The local store is open and pynixd writes it."""
    async with _session(settings, store, scheduler) as session:
        at = anyio.Path(path)
        await at.parent.mkdir(parents=True, exist_ok=True)
        await at.unlink(missing_ok=True)
        await session.server().start(path=str(path))
        log.info("reapi_listening", path=str(path))
        try:
            await anyio.sleep_forever()
        finally:
            with anyio.CancelScope(shield=True):
                await at.unlink(missing_ok=True)


def action_server(settings: ReapiSettings, store: EngineStore, scheduler: Scheduler) -> ActionServer:
    """Serves each build that requires ``reapi`` on a socket of its own, bounded by its inputs."""

    @contextlib.asynccontextmanager
    async def serve_build(
        listener: socket.socket,
        inputs: frozenset[StorePath],
        drv_path: StorePath,
        handoff: socket.socket | None,
    ) -> AsyncIterator[None]:
        with listener, handoff or contextlib.nullcontext():
            async with _session(settings, store, scheduler, inputs, drv_path) as session:
                await session.listen(listener)
                if handoff is not None:
                    session.tasks.start_soon(session.take, handoff)
                log.info("reapi_session", drv=str(drv_path), inputs=len(inputs))
                yield

    return serve_build
