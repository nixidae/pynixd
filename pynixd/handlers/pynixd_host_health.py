"""Handlers for PynixdHostHealth (op 112) and PynixdHostHealthStream (op 113): this host, for a pynixd peer."""

from __future__ import annotations

import contextlib
import dataclasses
import json
import time
from typing import TYPE_CHECKING, ClassVar

import anyio

from pynixd_store.background import Background

from ..daemon_extensions.pynixd_host_health import (
    HEALTH_JSON,
    PynixdHostHealthRequest,
    PynixdHostHealthResponse,
    PynixdHostHealthStreamRequest,
)
from ..monitor import SAMPLED_FILES, DummyResourceMonitor, cores_from, create_monitor, local_read
from ..psi import SystemHealth
from ..serde import LogNext
from ..serde.auth import Role
from ._base import Handler, read_request

if TYPE_CHECKING:
    from ..serde.context import RequestContext


class PynixdHostHealthHandler(Handler):
    """Answers the files a resource monitor reads, the cores, and the store's disk. Admin-only."""

    op: ClassVar[int] = 112

    async def handle(self, ctx: RequestContext) -> object | None:
        """Read one sample of this host and answer it as JSON."""
        await read_request(PynixdHostHealthRequest, ctx.proxy.read_context)
        if ctx.role < Role.ADMIN:
            await ctx.proxy.send_error("Operation 'PynixdHostHealth' requires administrative privileges.")
            return None
        files = {path: await local_read(path) for path in SAMPLED_FILES}
        disk = await ctx.proxy.local_store.daemon_client.disk_sampler()()
        payload = {
            "files": files,
            "cores": await cores_from(local_read),
            "disk": dataclasses.asdict(disk) if disk is not None else None,
        }
        return PynixdHostHealthResponse(version=1, payload=json.dumps(payload))


class PynixdHostHealthStreamHandler(Handler):
    """Sends each sample of this host's monitor while the session lasts. Admin-only.

    The samples are the local store's, so a PSI trigger that wakes its agent
    reaches the controller at once. With monitoring off here, or sampling
    slower than the controller asks, the session runs a poller of its own.
    nixidae/nixidae#1016.
    """

    op: ClassVar[int] = 113

    async def handle(self, ctx: RequestContext) -> object | None:
        """Forward samples until the controller closes the session."""
        request = await read_request(PynixdHostHealthStreamRequest, ctx.proxy.read_context)
        if ctx.role < Role.ADMIN:
            await ctx.proxy.send_error("Operation 'PynixdHostHealthStream' requires administrative privileges.")
            return None
        local = ctx.proxy.local_store.daemon_client
        send, receive = anyio.create_memory_object_stream[SystemHealth](8)

        def listen(health: SystemHealth) -> None:
            # A controller that stops reading loses samples, not memory.
            with contextlib.suppress(anyio.WouldBlock):
                send.send_nowait(health)

        interval = request.interval_ms / 1000
        monitor = local.monitor
        background = Background("PynixdHostHealthStream")
        async with background.running():
            if monitor is None or isinstance(monitor, DummyResourceMonitor) or monitor.interval > interval:
                own = create_monitor(local.pressure_settings.model_copy(update={"interval": interval}), listen)
                own.disk_fn = local.disk_sampler()
                own.build_memory_fn = local.build_memory_sampler()
                own.builds_fn = local.sample_builds
                own.start(background)
            else:
                local.sample_listeners.add(listen)
                # An older one is no sign of life: the monitor hangs, and each new stream would say that it does not.
                if time.monotonic() - monitor.health.timestamp < interval:
                    listen(monitor.health)
            try:
                async with receive:
                    async for health in receive:
                        work, notice = ctx.proxy.ctx.housekeeping, ctx.proxy.ctx.end_notice
                        said = dataclasses.replace(
                            health,
                            leaving=ctx.proxy.ctx.leaving.is_set(),
                            housekeeping=None if work is None else work.state,
                            housekeeping_said="" if work is None else work.said,
                            ends_in=None if notice is None else notice.ends_in,
                        )
                        await ctx.proxy.client.send(LogNext(text=HEALTH_JSON.dump_json(said).decode()))
            finally:
                local.sample_listeners.discard(listen)
        return None
