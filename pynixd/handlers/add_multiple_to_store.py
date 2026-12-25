"""Handler for AddMultipleToStore (op 44)."""

from __future__ import annotations

import contextlib
import dataclasses
import functools
import time
from typing import TYPE_CHECKING, ClassVar, Final

import anyio
import structlog

from nix_daemon_protocol.add_multiple_to_store import (
    AddMultipleToStoreRequest,
    AddMultipleToStoreResponse,
    path_info_version,
)
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from pynixd_store.source import Bounded

from .. import metrics
from ..exceptions import ClosingError
from ..serde.auth import Role
from ..serde.context import ReadContext
from ..store.engine_store import write_router
from ..wire import FramedReader
from ..write_router import Write
from ._base import Handler, read_request
from ._import import pull_backend_references, sign_admins_paths, write_client

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Callable, Container, Iterable

    from nix_daemon_protocol.path_info import UnkeyedValidPathInfo
    from pynixd_store.source import Source
    from pynixd_store.store_path import StorePath

    from ..serde.context import RequestContext

logger = structlog.get_logger(__name__)


@dataclasses.dataclass(slots=True)
class Tally:
    """What one AddMultipleToStore stream carried, for its span."""

    paths: int = 0
    nar_bytes: int = 0
    pull_seconds: float = 0.0


class AddMultipleToStoreHandler(Handler):
    """Server handler for AddMultipleToStore: pynixd imports each path on its route, else the daemon does."""

    op: ClassVar[int] = 44

    async def handle(self, ctx: RequestContext) -> AddMultipleToStoreResponse | None:
        """Decode the header, apply the untrusted-client rules, and import or forward the framed paths."""
        structlog.contextvars.bind_contextvars(operation=type(self).__name__)
        req = await read_request(AddMultipleToStoreRequest, ctx.proxy.read_context)
        # `daemon.cc:500`, before `startWork`: repair is not atomic.
        if req.repair and ctx.role < Role.ADMIN:
            raise ClosingError("you are not privileged to repair store paths")
        # `daemon.cc:502`. The connection is root's, so this is pynixd's to do.
        grant = ctx.proxy.grant
        if grant is not None:
            # `_paths` refuses each path outside the grant before it reaches the store.
            req = req.model_copy(update={"dont_check_sigs": 1})
        elif ctx.role < Role.ADMIN:
            req = req.model_copy(update={"dont_check_sigs": 0})

        frames = FramedReader(ctx.proxy.r)
        added: dict[str, UnkeyedValidPathInfo] = {}
        tally = Tally()
        try:
            count = await frames.read_uint64()
            version, features = path_info_version(ctx.proxy.version, ctx.proxy.standard_features)
            pull = functools.partial(pull_backend_references, ctx)
            permit = None if grant is None else grant.check_add
            # Only an admin's paths are signed after the add, so only they are held to the end.
            seen = added if ctx.role >= Role.ADMIN else None
            stream = _paths(frames, count, version, features, seen, pull, permit, tally)
            async with contextlib.aclosing(stream) as paths:
                await write_router(ctx.proxy.local_store).add_multiple_to_store(
                    Write(op=req.name, repair=bool(req.repair) or ctx.proxy.repairs_adds),
                    count,
                    paths,
                    dont_check_sigs=bool(req.dont_check_sigs),
                    client=write_client(ctx),
                )
        except Exception:
            # The `FramedSource` destructor (`daemon.cc:507`): the rest of the
            # stream, however long, so the session goes on after the error.
            await frames.ensure_eof()
            raise
        finally:
            op_trace = ctx.proxy.op_trace
            op_trace.annotate("pynixd.paths", tally.paths)
            op_trace.annotate("pynixd.nar_bytes", tally.nar_bytes)
            op_trace.annotate("pynixd.pull_seconds", round(tally.pull_seconds, 3))
        # Every path is read, and only the end frame is left.
        try:
            with anyio.fail_after(10):
                await frames.ensure_eof()
        except TimeoutError:
            if ctx.proxy.metrics_enabled:
                metrics.NAR_FORWARD_EOF_TIMEOUTS.inc()
            logger.warning("add_multiple_forward_source_eof_timeout", count=count)
        await sign_admins_paths(ctx, added)
        return AddMultipleToStoreResponse()


DONE_COST: Final = 256
"""The bytes that one store path takes in the set of paths already seen."""


async def _paths(
    frames: FramedReader,
    count: int,
    version: int,
    features: frozenset[str],
    seen: dict[str, UnkeyedValidPathInfo] | None = None,
    pull: Callable[[Iterable[StorePath], Container[str]], Awaitable[None]] | None = None,
    permit: Callable[[ValidPathInfo], None] | None = None,
    tally: Tally | None = None,
) -> AsyncGenerator[tuple[ValidPathInfo, Source]]:
    """The paths of a client's AddMultipleToStore stream, each NAR :class:`Bounded`.

    A frame holds the end of one NAR and the start of the next path's info, so
    each NAR is read to its end before the next info: ``EnsureRead::finish``
    (``daemon.cc:564``) skips a valid path's NAR unread. *pull* runs on each
    path's references before the path goes on, skipping the paths sent so far
    and the references it already saw: one check per reference and op.
    """
    done: set[str] = set()
    # Each path's info is let go before the next, so each has the whole budget. *done* stays, and only saves a
    # second look at a path: past the budget it starts again.
    budget = frames.budget
    for _ in range(count):
        frames.budget = budget
        if budget is not None and len(done) * DONE_COST > budget:
            done.clear()
        info = await ValidPathInfo.from_reader(ReadContext(reader=frames, version=version, features=features))
        if permit is not None:
            permit(info)
        done.add(str(info.path))
        if pull is not None:
            pulling = time.monotonic()
            await pull(info.info.references, done)
            done.update(map(str, info.info.references))
            if tally is not None:
                tally.pull_seconds += time.monotonic() - pulling
        if tally is not None:
            tally.paths += 1
            tally.nar_bytes += info.info.nar_size
        nar = Bounded(frames, info.info.nar_size)
        if seen is not None:
            seen[str(info.path)] = info.info
        yield info, nar
        await nar.finish()
