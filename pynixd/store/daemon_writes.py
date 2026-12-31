"""The writes of a Nix daemon, with the engine's names and plain types: Nix's ``RemoteStore``.

Each method opens a transfer connection, sends one op, and its body from a
:class:`Source`. The bytes to the daemon carry the same content as the client's, in
frames of their own: a frame boundary carries no meaning (:func:`forward_framed`).

**The connection that adds a path carries the options of the client.**
``LocalStore::addToStore`` checks each signature against ``trusted-public-keys``,
and that setting reaches the daemon through ``SetOptions`` alone. With no
options, the daemon read its own keys, and ``nix copy --from`` with
``--trusted-public-keys`` was refused for a path the cache had signed
correctly. ``secret-key-files`` travels the same way; ``require-sigs`` does not
(``daemon.cc:489``). nixidae/nixidae#236 and nixidae/nixidae#231.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import anyio
from anyio.lowlevel import checkpoint

from nix_daemon_protocol.add_build_log import AddBuildLogRequest, AddBuildLogResponse
from nix_daemon_protocol.add_indirect_root import AddIndirectRootRequest, AddIndirectRootResponse
from nix_daemon_protocol.add_multiple_to_store import (
    AddMultipleToStoreRequest,
    AddMultipleToStoreResponse,
    path_info_version,
)
from nix_daemon_protocol.add_perm_root import AddPermRootRequest, AddPermRootResponse
from nix_daemon_protocol.add_signatures import AddSignaturesRequest, AddSignaturesResponse
from nix_daemon_protocol.add_to_store import AddToStoreResponse
from nix_daemon_protocol.add_to_store_nar import AddToStoreNarRequest, AddToStoreNarResponse
from nix_daemon_protocol.optimise_store import OptimiseStoreRequest, OptimiseStoreResponse
from nix_daemon_protocol.store_path import StoreBaseName
from nix_daemon_protocol.verify_store import VerifyStoreRequest, VerifyStoreResponse
from pynixd_store.manifest import ManifestError, encode, files_at, read_files
from pynixd_store.source import Pieces, on_a_thread

from ..delta import DeltaSent, failing_as_delta, read_positions
from ..delta_codec import pieces_for
from ..exceptions import BackendError
from ..serde import (
    AddDeltaFilesRequest,
    AddDeltaFilesResponse,
    AddToStoreRequest,
    QueryDeltaMissingRequest,
    QueryDeltaMissingResponse,
    StorePath,
)
from ..serde.context import ReadContext
from ..session import current
from ..wire import FramedReader, FramedWriter, send_framed, send_raw

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Iterable

    from nix_daemon_protocol.collect_garbage import CollectGarbageRequest, CollectGarbageResponse
    from nix_daemon_protocol.signature import Signature
    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from pynixd_store.manifest import Outgoing
    from pynixd_store.source import Source

    from ..connection import ClientConn, Connection
    from ..serde import SetOptionsRequest
    from .scheduled import ScheduledStore


async def _answer_beside_send[T](
    send: Callable[[Callable[[], Awaitable[bool]]], Awaitable[None]], read: Callable[[], Awaitable[T]], conn: Connection
) -> T:
    """*read*'s answer, read while *send* uploads the body on *conn*.

    Nix's ``FramedSink`` reads the daemon's answer before each frame it sends
    (``remote-store.cc:849``). A daemon that refuses before it reads the body
    writes its error and closes (``daemon.cc:1113``). A write after that close
    fails, and uvloop then closes the transport with the error still unread in
    the kernel. So *send* calls the function it is given before each frame:
    that lets the reader take what the daemon sent, and answers false once the
    answer is in.

    The answer never cancels the send. The body is often the client's own
    frames, and a read cut off inside a frame leaves the client's stream where
    no drain can find the end: the client then blocks on a full socket. A
    daemon that refuses drains the rest itself (``daemon.cc:946``), and one that
    closed breaks the send. A send that fails on its own while *upstream* is
    open cancels the read, which would wait for a body that never comes.
    """
    answers: list[T] = []
    failures: list[Exception] = []
    answered = anyio.Event()

    async def reading() -> None:
        try:
            answers.append(await read())
        except Exception as e:  # noqa: BLE001 -- held for after the send, which it must not cancel
            failures.append(e)
        finally:
            answered.set()

    async def go_on() -> bool:
        # One loop turn first: `has_unread` sees only what the transport took from the kernel. Without it the first
        # frame goes out right after the header, and the daemon's error is still in the kernel when the write breaks.
        # 2 runs of 3 of the git-dump refusal read the reset. nixidae/nixidae#1270.
        await checkpoint()
        while conn.r.has_unread() and not answered.is_set():
            await checkpoint()
        return not answered.is_set()

    broken: Exception | None = None
    async with anyio.create_task_group() as tg:
        tg.start_soon(reading)
        try:
            with conn.upload():
                await send(go_on)
        except Exception as e:  # noqa: BLE001 -- the answer decides which error the caller sees
            broken = e
            if not conn.w.is_closing() and not isinstance(e, ConnectionError):
                tg.cancel_scope.cancel()
    if failures:
        raise failures[0] from broken
    if broken is not None:
        raise broken
    return answers[0]


def _options_of(client: ClientConn | None) -> SetOptionsRequest | None:
    return None if client is None else client.options


class DaemonWrites:
    """The write operations of *store*'s daemon."""

    def __init__(self, store: ScheduledStore) -> None:
        self.store = store

    async def add_indirect_root(self, path: str) -> AddIndirectRootResponse:
        """AddIndirectRoot (op 12). The answer carries the daemon's log lines."""
        response: AddIndirectRootResponse = await self.store.call(AddIndirectRootRequest(path=path))
        return response

    async def add_perm_root(self, store_path: str, gc_root: str) -> AddPermRootResponse:
        """AddPermRoot (op 47). The answer carries the daemon's log lines."""
        response: AddPermRootResponse = await self.store.call(
            AddPermRootRequest(store_path=StorePath(path=store_path), gc_root=gc_root)
        )
        return response

    async def optimise_store(self) -> OptimiseStoreResponse:
        """OptimiseStore (op 34). No body, no option; the answer carries the daemon's log lines."""
        response: OptimiseStoreResponse = await self.store.call(OptimiseStoreRequest())
        return response

    async def collect_garbage(self, request: CollectGarbageRequest) -> CollectGarbageResponse:
        """CollectGarbage (op 20). The session's client gives its options and takes the daemon's lines as they come.

        :meth:`execute`, not :meth:`call`: :meth:`DaemonStore.op_collect_garbage` forgets the
        cached info of each deleted path, as ``invalidatePath`` does
        (``local-store.cc:1016``). nixidae/nixidae#1007.
        """
        response: CollectGarbageResponse = await self.store.execute(request)
        return response

    async def verify_store(self, *, check_contents: bool, repair: bool) -> VerifyStoreResponse:
        """VerifyStore (op 35). The session's client gives its options and takes the daemon's lines as they come.

        A repair substitutes (``Store::repairPath``, ``build/entry-points.cc:118``), so the daemon needs the client's
        ``substituters``: without them it answered "cannot repair path" for a path the client's substituter held.
        """
        request = VerifyStoreRequest(check_contents=bool(check_contents), repair=bool(repair))
        response: VerifyStoreResponse = await self.store.call(request)
        return response

    async def add_signatures(self, path: str, sigs: Iterable[Signature]) -> AddSignaturesResponse:
        """AddSignatures (op 37). Forget the path's cached info: the daemon changed its signatures."""
        response: AddSignaturesResponse = await self.store.call(
            AddSignaturesRequest(path=StorePath(path=path), sigs=set(sigs))
        )
        self.store.forget_path_info(path)
        return response

    async def add_build_log(self, path: str, log: bytes) -> AddBuildLogResponse:
        """AddBuildLog (op 45). The log follows the header framed; ``addBuildLog`` reads no option.

        No client options travel: ``LocalStore::addBuildLog`` reads no setting,
        as ``addSignatures`` does not (:data:`OPTIONLESS_ROUTER_METHODS`).
        """
        view = memoryview(log)
        offset = 0

        async def read(n: int) -> bytes:
            nonlocal offset
            chunk = bytes(view[offset : offset + n])
            offset += len(chunk)
            return chunk

        async with self.store.transfer_conn(None) as conn:
            await conn.send_request(AddBuildLogRequest(path=StoreBaseName(path)))
            await conn.w.drain()
            await send_framed(read, conn.w)
            response: AddBuildLogResponse = await AddBuildLogResponse.from_reader(ReadContext.from_conn(conn))
        return response

    async def add_to_store(
        self,
        info: ValidPathInfo,
        source: Source,
        *,
        repair: bool = False,
        dont_check_sigs: bool = False,
        on_bytes: Callable[[int], None] | None = None,
    ) -> None:
        """AddToStoreNar (op 39) with the session's options. The session's client gets the daemon's log lines as
        they come."""
        request = AddToStoreNarRequest(info=info, repair=bool(repair), dont_check_sigs=bool(dont_check_sigs))
        logs = current().client
        options = _options_of(logs)
        async with self.store.transfer_conn(options) as conn:
            await conn.apply_options(options)
            await conn.send_request(request)
            await conn.w.drain()
            await _answer_beside_send(
                lambda go_on: send_framed(source.read, conn.w, on_bytes=on_bytes, go_on=go_on),
                lambda: AddToStoreNarResponse.from_reader(ReadContext.from_conn(conn, sink=logs)),
                conn,
            )

    async def push_delta(self, info: ValidPathInfo, outgoing: Outgoing, *, dont_check_sigs: bool = False) -> DeltaSent:
        """QueryDeltaMissing, then AddDeltaFiles, to a pynixd that takes deltas: the manifest, then the files it lacks,
        in the codec the peer names. Answers what crossed.

        Each body is sent beside the read of its answer, as AddToStoreNar's is, so a refusal stops the send. The
        receiver holds the path and its stage for the session, so the pool closes the connection after. Every failure
        of the exchange is a :class:`~pynixd.delta.DeltaError`.
        """
        with failing_as_delta(f"the delta of '{info.path}' to {self.store.store_id}"):
            return await self._push_delta(info, outgoing, dont_check_sigs=dont_check_sigs)

    async def _push_delta(self, info: ValidPathInfo, outgoing: Outgoing, *, dont_check_sigs: bool) -> DeltaSent:
        logs = current().client
        options = _options_of(logs)
        codec = self.store.delta_codec
        wire = 0

        def sent(n: int) -> None:
            nonlocal wire
            wire += n

        async with self.store.transfer_conn(options) as conn:
            conn.holds_roots = True
            await conn.apply_options(options)
            await conn.send_request(QueryDeltaMissingRequest(info=info, codec=codec))
            await conn.w.drain()
            async with Pieces(on_a_thread(pieces_for(codec, encode(outgoing.manifest)))) as manifest:
                missing = await _answer_beside_send(
                    lambda go_on: send_framed(manifest.read, conn.w, on_bytes=sent, go_on=go_on),
                    lambda: conn.read_reply(QueryDeltaMissingResponse, ReadContext.from_conn(conn, sink=logs)),
                    conn,
                )
            if missing.valid:
                return DeltaSent(files=0, wire=wire)
            with conn.download():
                positions = await read_positions(FramedReader(conn.r))

            def files_and_size() -> tuple[list[tuple[bytes, int]], int]:
                files = files_at(outgoing.scanned, positions)
                return files, sum(size for _, size in files)

            try:
                files, size = await anyio.to_thread.run_sync(files_and_size)
            except ManifestError as error:
                raise BackendError(f"{self.store.store_id} asked for files of '{info.path}': {error}") from error
            await conn.send_request(
                AddDeltaFilesRequest(path=info.path, dont_check_sigs=bool(dont_check_sigs), codec=codec)
            )
            await conn.w.drain()
            async with Pieces(on_a_thread(pieces_for(codec, read_files(files)))) as contents:
                await _answer_beside_send(
                    lambda go_on: send_framed(contents.read, conn.w, on_bytes=sent, go_on=go_on),
                    lambda: conn.read_reply(AddDeltaFilesResponse, ReadContext.from_conn(conn, sink=logs)),
                    conn,
                )
        return DeltaSent(files=size, wire=wire)

    async def add_to_store_from_dump(
        self,
        name: str,
        method_algo: str,
        references: frozenset[str],
        source: Source,
        *,
        repair: bool = False,
        provenance: str = "",
        root: Callable[[str], Awaitable[None]],
        sign: Callable[[ValidPathInfo, Connection], Awaitable[ValidPathInfo]] | None = None,
        on_bytes: Callable[[int], None] | None = None,
    ) -> ValidPathInfo:
        """AddToStore (op 7) with the session's options. *root* temp-roots the path as soon as the daemon names it; the
        session's client gets its log lines as they come.

        *sign* runs over the same connection, idle once the response is read.
        A second pooled connection without the client's options makes the
        pool discard the idle one that carries them (``pool.py:196``), so every
        AddToStore would pay a fresh handshake.
        """
        request = AddToStoreRequest(
            path_name=name,
            cam=method_algo,
            references={StorePath(path=ref) for ref in references},
            repair=bool(repair),
            provenance=provenance,
        )
        logs = current().client
        options = _options_of(logs)
        async with self.store.transfer_conn(options) as conn:
            await conn.apply_options(options)
            await conn.send_request(request)
            await conn.w.drain()
            response = await _answer_beside_send(
                lambda go_on: send_framed(source.read, conn.w, on_bytes=on_bytes, go_on=go_on),
                lambda: AddToStoreResponse.from_reader(ReadContext.from_conn(conn, sink=logs)),
                conn,
            )
            info = response.info
            await root(str(info.path))
            if sign is not None:
                info = await sign(info, conn)
        self.store.add_path_info(info)
        return info

    async def add_multiple_to_store(
        self,
        count: int,
        paths: AsyncIterator[tuple[ValidPathInfo, Source]],
        *,
        repair: bool = False,
        dont_check_sigs: bool = False,
    ) -> list[ValidPathInfo]:
        """AddMultipleToStore (op 44) with the session's options: *count* paths in one stream, each NAR read to its end
        before the next path.

        The daemon may answer before the stream ends, so its response is read beside the send.
        """
        request = AddMultipleToStoreRequest(repair=bool(repair), dont_check_sigs=bool(dont_check_sigs))
        options = _options_of(current().client)
        async with self.store.transfer_conn(options) as conn:
            await conn.apply_options(options)
            await conn.send_request(request)
            await conn.w.drain()
            infos: list[ValidPathInfo] = []

            async def send(go_on: Callable[[], Awaitable[bool]]) -> None:
                framed = FramedWriter(conn.w)
                framed.write_uint64(count)
                info_version = path_info_version(conn.version, conn.standard_features)
                async for info, nar in paths:
                    if not await go_on():
                        return
                    # Per path as well as per chunk: a transfer of many small
                    # paths spends its time here rather than in the byte loop
                    # (tests/benchmark/test_bench_nar_profile.py).
                    await checkpoint()
                    infos.append(info)
                    framed.write(await info.bytes_wire(*info_version))
                    await send_raw(nar.read, framed, info.info.nar_size)
                await framed.finalize()

            await _answer_beside_send(
                send, lambda: AddMultipleToStoreResponse.from_reader(ReadContext.from_conn(conn)), conn
            )
        # The daemon skips a path it holds (`local-store.cc:1054`): the client's info is not the path's.
        for info in infos:
            self.store.forget_path_info(info.path)
        return infos
