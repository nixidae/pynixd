"""Handler for PynixdRootsReport (op 110)."""

from __future__ import annotations

import time
from dataclasses import asdict
from functools import partial
from typing import TYPE_CHECKING, ClassVar

from anyio.to_thread import run_sync

from nix_daemon_protocol.logs import LogNext
from pynixd_store.root_labels import Holder, label_roots, matches

from ..daemon_extensions.pynixd_roots_report import (
    PynixdRootsReportRequest,
    PynixdRootsReportResponse,
    RootsReportGroup,
    RootsReportRow,
)
from ..serde.auth import Role
from ..session import current
from ._base import Handler, read_request

if TYPE_CHECKING:
    from ..serde.context import RequestContext
    from ..sessions import ClientSessions


PROGRESS_SECONDS = 5.0


class PynixdRootsReportHandler(Handler):
    """Server handler for PynixdRootsReport — admin-only."""

    op: ClassVar[int] = 110

    async def handle(self, ctx: RequestContext) -> object | None:
        """Decode PynixdRootsReport request, verify admin auth, attribute storage."""
        req = await read_request(PynixdRootsReportRequest, ctx.proxy.read_context)

        if ctx.role < Role.ADMIN:
            await ctx.proxy.send_error(
                "Operation 'PynixdRootsReport' requires administrative privileges.",
            )
            return None

        store = ctx.proxy.ctx.local_store
        layout = store.layout
        db = store.db
        if layout is None or db is None:
            return PynixdRootsReportResponse(rows=[])
        await _say("reading the roots")
        walk = partial(
            label_roots,
            layout.state_dir,
            str(layout.store_dir),
            host_root=layout.host_root,
            holders=temp_root_holders(ctx.proxy.ctx.sessions),
        )
        roots = await run_sync(walk)
        now = time.time()
        older_than = req.older_than if req.has_older_than else None
        gone = {root for root in roots if matches(root, req.without, older_than, now)}
        report = await db.query_roots_report(roots, selected=gone, progress=_Progress().step)
        if report is None:
            await ctx.proxy.send_error(
                "The store's database cannot answer the roots report; the journal has the reason."
            )
            return None
        return PynixdRootsReportResponse(
            rows=[
                RootsReportRow(
                    label=row.root.label,
                    group=row.root.group,
                    since=row.root.since or 0,
                    detail=row.root.detail,
                    matched=row.root in gone,
                    **asdict(row.storage),
                )
                for row in report.roots
            ],
            groups=[
                RootsReportGroup(name=group.name, roots=group.roots, since=group.since or 0, **asdict(group.storage))
                for group in report.groups
            ],
            freed_paths=report.selected.exclusive_paths,
            freed_bytes=report.selected.exclusive_bytes,
        )


def temp_root_holders(sessions: ClientSessions) -> dict[str, Holder]:
    """The client behind each temporary roots file of this process, by the file's name.

    A file of this process that no session names holds pynixd's own roots, and gets pynixd's command.
    """
    now, monotonic = time.time(), time.monotonic()
    holders: dict[str, Holder] = {}
    for proxy in sessions.proxies():
        if proxy.temp_roots_name is None:
            continue
        pid = "" if proxy.pid is None else f" pid {proxy.pid}"
        op = "idle" if proxy.current_op is None else proxy.current_op[0]
        since = int(now - (monotonic - proxy.connected_at))
        holders[proxy.temp_roots_name] = Holder(f"{proxy.transport} client {proxy.username}{pid}, {op}", since)
    return holders


async def _say(text: str) -> None:
    """A progress line to the session's client: the report takes minutes on a big store."""
    client = current().client
    if client is not None:
        await client.send(LogNext(text=text))


class _Progress:
    """Says how many closures are done, every :data:`PROGRESS_SECONDS`."""

    def __init__(self) -> None:
        self._said = time.monotonic()

    async def step(self, done: int, steps: int) -> None:
        now = time.monotonic()
        if now - self._said >= PROGRESS_SECONDS:
            self._said = now
            await _say(f"measured {done} of {steps} roots and groups")
