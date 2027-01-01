"""
Host sampling for pynixd stores: PSI, memory, CPU and load. Issue #98.

Each sample goes to the store's build limit. Local stores read ``/proc``
directly, SSH stores read the same files over SFTP. Every file is
machine-wide: a build competes with everything else on its host.

The poller arms no PSI trigger. A trigger fd always polls readable, and an
asyncio reader waits for readability, so a reader on one runs on every loop
iteration; ``pynixd/agent.py`` waits for POLLPRI instead.
"""

from __future__ import annotations

import contextlib
import json
import os
import time
from abc import ABC, abstractmethod
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final

import anyio
import anyio.to_thread
import structlog

from .constants import HANDSHAKE_TIMEOUT
from .daemon_extensions.pynixd_host_health import (
    HEALTH_JSON,
    PynixdHostHealthRequest,
    PynixdHostHealthStreamRequest,
)
from .exceptions import BackendError
from .psi import (
    CgroupCpuStat,
    CgroupMemory,
    DiskSpace,
    SystemHealth,
    compute_cpu_util,
    count_cpus_from_proc_stat,
    parse_cpu_max,
    parse_cpu_stat,
    parse_loadavg,
    parse_meminfo,
    parse_memory_limit,
    parse_memory_stat,
    parse_psi_output,
    parse_psi_resource,
    reclaimable_bytes,
)
from .serde import LogError, LogNext

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Coroutine, Mapping

    from pynixd_store.background import Background

    from .config import PressureSettings
    from .psi import BuildsSample

log = structlog.get_logger(__name__)

CGROUP_ROOT: Final = Path("/sys/fs/cgroup")
BUILD_VOLUME_SHARE: Final = 512 * 1024 * 1024
"""What a running build may still write to its build directory. A guess between two measurements on a production-like
cluster: 78 MB is the mean of all that a build wrote, 4.2 GiB the most that one directory held."""
BUILD_VOLUME_LEAST: Final = 8 * 1024**3
"""A smaller file system says nothing about room for builds: placement wants some GiB free, and a ``build-dir`` on a small
tmpfs never has them."""


class ResourceMonitor(ABC):
    """Samples a host and hands each sample to *on_sample*."""

    def __init__(self, settings: PressureSettings, on_sample: Callable[[SystemHealth], None]) -> None:
        self.settings = settings
        self.on_sample = on_sample
        self.running = False
        self._scope: anyio.CancelScope | None = None
        self.health = SystemHealth()
        self.most_room_bytes = 0
        """The most memory that the builds here together could have had, over every sample."""
        self.silent = False
        """The host stopped answering: a sample failed, or a stream sent none in time.

        Not the same as no figures. A peer with no health operation is
        unmonitored and still gets builds, ranked last; a silent one gets none
        until its next sample. On 2026-11-06 a vllm build went to gx10-1759
        while its stream was silent and sat there 6.5 min (nixidae/nixidae#1063)."""
        self.disk_fn: Callable[[], Awaitable[DiskSpace | None]] | None = None
        """Samples the store's filesystem, whatever reads the other files.

        The store sets it: :func:`os.statvfs` locally, SFTP's :meth:`statvfs` on an SSH
        builder. A pynixd peer answers its own disk in ``PynixdHostHealth``.
        nixidae/nixidae#1013."""
        self.build_memory_fn: Callable[[], Awaitable[CgroupMemory | None]] | None = None
        """Samples the cgroup the store's builds run in; the store sets it when it knows one."""
        self.builds_fn: Callable[[int], Awaitable[BuildsSample]] | None = None
        """What the builds of the store hold, and which get nowhere, given the bytes that builds may still use; the store
        sets it."""

    @property
    def interval(self) -> float:
        return self.settings.interval

    @abstractmethod
    async def run(self) -> None:
        """Monitor loop."""
        ...

    def start(self, background: Background) -> None:
        """Run the monitor loop in its store's *background*."""
        if not self.running:
            self.running = True
            self._scope = background.spawn(self.run)

    def stop(self) -> None:
        """Cancel the monitor loop. Its store's close waits for it to end."""
        self.running = False
        if self._scope is not None:
            self._scope.cancel()

    async def _publish_sample(self, health: SystemHealth) -> None:
        """Add the store's disk and build cgroup to *health*, then publish it."""
        if self.disk_fn is not None and health.disk is None:
            try:
                health.disk = await self.disk_fn()
            except Exception:
                log.warning("disk_sample_failed", exc_info=True)
        if self.build_memory_fn is not None and health.build_memory is None:
            try:
                health.build_memory = await self.build_memory_fn()
            except Exception:
                log.warning("build_memory_sample_failed", exc_info=True)
        if self.builds_fn is not None and (room := health.room) is not None:
            try:
                builds = await self.builds_fn(room.mem_available * 1024)
                health.held, health.stuck = builds.held, builds.stuck
            except Exception:
                log.warning("builds_sample_failed", exc_info=True)
        self._publish(health)

    def _publish(self, health: SystemHealth, *, silent: bool = False) -> None:
        self.health = health
        if (room := health.room) is not None:
            self.most_room_bytes = max(self.most_room_bytes, room.mem_total * 1024)
        self.silent = silent
        try:
            self.on_sample(health)
        except Exception:
            log.exception("resource_sample_handler_failed")


class DummyResourceMonitor(ResourceMonitor):
    """A store with monitoring off: one empty sample, so the limit is the ceiling."""

    async def run(self) -> None:
        self._publish(SystemHealth())


class GenericResourcePoller(ResourceMonitor):
    """Polls PSI, memory, CPU and load through *read_fn*.

    *read_fn* answers a file's text, or ``None`` when the host has no such file
    or refuses it. *fallback* runs when the first sample raises or does not come
    within :attr:`first_sample_limit`: a host that refuses the channel (SFTP off)
    is not asked again every interval.
    """

    first_sample_limit: float = HANDSHAKE_TIMEOUT

    def __init__(
        self,
        settings: PressureSettings,
        on_sample: Callable[[SystemHealth], None],
        read_fn: Callable[[str], Coroutine[None, None, str | None]],
        fallback: Callable[[], None] | None = None,
    ) -> None:
        super().__init__(settings, on_sample)
        self.read_fn = read_fn
        self.fallback = fallback
        self.cpu_stat_prev: CgroupCpuStat | None = None
        self.cpu_cores: float | None = None

    async def _cores(self) -> float | None:
        return await cores_from(self.read_fn)

    async def sample(self) -> SystemHealth:
        """Read one sample."""
        if self.cpu_cores is None:
            self.cpu_cores = await self._cores()
        files = {path: await self.read_fn(path) for path in SAMPLED_FILES}
        health, self.cpu_stat_prev = health_from_files(files, self.cpu_stat_prev, self.cpu_cores)
        return health

    async def run(self) -> None:
        """Sample every :attr:`interval` until stopped."""
        log.info("resource_poller_started", interval=self.interval)
        answered = False
        while self.running:
            try:
                with anyio.fail_after(None if answered else self.first_sample_limit):
                    health = await self.sample()
                await self._publish_sample(health)
                answered = True
            except anyio.get_cancelled_exc_class():
                raise
            except Exception as e:
                if not answered and self.fallback is not None:
                    log.warning("resource_poller_unavailable", error=str(e) or type(e).__name__)
                    self.fallback()
                    return
                log.exception("resource_poller_tick_failed")
            await anyio.sleep(self.interval)


async def cores_from(read_fn: Callable[[str], Coroutine[None, None, str | None]]) -> float | None:
    """The cores a host's cgroup grants, else the CPUs ``/proc/stat`` lists."""
    text = await read_fn("/sys/fs/cgroup/cpu.max")
    cores = parse_cpu_max(text) if text else None
    if cores is None:
        text = await read_fn("/proc/stat")
        cores = float(count_cpus_from_proc_stat(text)) if text else None
    return cores


class PeerHealthMonitor(ResourceMonitor):
    """Samples a pynixd peer over the daemon protocol, by what the peer announces.

    A reverse builder runs pynixd and accepts nothing but daemon sessions, so
    SFTP and ``pynixd-agent`` cannot reach it; its own pynixd samples its host
    and its store's disk. ``PynixdHostHealthStream`` holds one session outside
    the pools and gets each sample as the peer takes it, PSI triggers
    included (nixidae/nixidae#1016). An older peer is polled with
    ``PynixdHostHealth`` every interval (nixidae/nixidae#1013). A peer with
    neither gives empty samples, as monitoring off does, and ranks last.
    """

    def __init__(self, settings: PressureSettings, on_sample: Callable[[SystemHealth], None], store: Any) -> None:
        super().__init__(settings, on_sample)
        self.store = store
        self.stat: CgroupCpuStat | None = None

    async def run(self) -> None:
        backoff = self.interval
        while self.running:
            features = self.store.features
            try:
                if PynixdHostHealthStreamRequest.name in features:
                    await self._stream()
                elif PynixdHostHealthRequest.name in features:
                    await self._poll()
                else:
                    self._publish(SystemHealth())
                backoff = self.interval
            except anyio.get_cancelled_exc_class():
                raise
            except Exception as e:
                self._publish(SystemHealth(), silent=True)
                backoff = min(backoff * 2, 60.0)
                log.warning(
                    "peer_health_sample_failed",
                    store_id=getattr(self.store, "store_id", None),
                    error=str(e) or type(e).__name__,
                    retry_in=backoff,
                )
            await anyio.sleep(backoff)

    async def _poll(self) -> None:
        response = await self.store.execute(PynixdHostHealthRequest())
        data = json.loads(response.payload)
        health, self.stat = health_from_files(data.get("files", {}), self.stat, data.get("cores"))
        if data.get("disk"):
            health.disk = DiskSpace(**data["disk"])
        self._publish(health)

    async def _stream(self) -> None:
        """Publish the peer's samples until its session ends or falls silent."""
        # The peer sends its last sample at once when it is fresh, else the next one: the first needs no grace.
        silence = self.interval * 3
        conn = await self.store.create_conn()
        try:
            with anyio.CancelScope(deadline=anyio.current_time() + silence) as scope:
                # Read here, not through `Connection.call`: the stream never
                # ends, and `call` waits for a response after it.
                request = PynixdHostHealthStreamRequest(interval_ms=int(self.interval * 1000))
                await conn.send_request(request)
                await conn.w.drain()
                async with contextlib.aclosing(conn.r.read_stderr()) as messages:
                    async for msg in messages:
                        if isinstance(msg, LogError):
                            raise BackendError(msg.msg)
                        if not isinstance(msg, LogNext):
                            continue
                        health = HEALTH_JSON.validate_json(msg.text)
                        # The peer's monotonic clock means nothing here; staleness is measured on arrival.
                        health.timestamp = time.monotonic()
                        scope.deadline = anyio.current_time() + silence
                        self._publish(health)
            if scope.cancelled_caught:
                log.warning("peer_health_stream_silent", store_id=getattr(self.store, "store_id", None))
                self._publish(SystemHealth(), silent=True)
        finally:
            with anyio.CancelScope(shield=True):
                await conn.close()


SAMPLED_FILES: tuple[str, ...] = (
    "/proc/pressure/cpu",
    "/proc/pressure/memory",
    "/proc/pressure/io",
    "/proc/meminfo",
    "/proc/loadavg",
    "/sys/fs/cgroup/cpu.stat",
)
"""What one sample reads. ``FILES`` in ``agent/src/main.rs`` is the same list."""


def health_from_files(
    files: Mapping[str, str | None],
    cpu_stat_prev: CgroupCpuStat | None,
    cores: float | None,
) -> tuple[SystemHealth, CgroupCpuStat | None]:
    """One sample from the text of :data:`SAMPLED_FILES`, and the CPU counter for the next."""
    parts = [files.get(f"/proc/pressure/{name}") for name in ("cpu", "memory", "io")]
    psi = parse_psi_output("\n".join(p for p in parts if p)) if all(parts) else None
    text = files.get("/proc/meminfo")
    meminfo = parse_meminfo(text) if text else None
    text = files.get("/proc/loadavg")
    load1 = parse_loadavg(text) if text else None
    cpu_util = None
    text = files.get("/sys/fs/cgroup/cpu.stat")
    stat = parse_cpu_stat(text) if text else cpu_stat_prev
    if text and cpu_stat_prev and stat:
        cpu_util = compute_cpu_util(cpu_stat_prev, stat, cores)
    health = SystemHealth(
        psi=psi,
        meminfo=meminfo,
        cpu_util=cpu_util,
        cores=cores,
        load1=load1,
        timestamp=time.monotonic(),
    )
    return health, stat


async def local_read(path: str) -> str | None:
    try:
        return Path(path).read_text()  # noqa: ASYNC240 — /proc and /sys reads do not block
    except OSError:
        return None


def local_disk(path: Path, floor: Callable[[], int] = lambda: 0) -> Callable[[], Awaitable[DiskSpace | None]]:
    """A disk sampler of *path* on this machine; *floor* answers the host's ``min-free`` at each sample."""

    async def sample() -> DiskSpace | None:
        try:
            return DiskSpace.from_statvfs(await anyio.to_thread.run_sync(os.statvfs, path), floor())
        except OSError:
            return None

    return sample


def on_one_device(one: Path, other: Path) -> bool:
    return one.stat().st_dev == other.stat().st_dev


async def build_volume(build_dir: Path, store_dir: Path, running: int) -> DiskSpace | None:
    """The file system of Nix's ``build-dir``, its free space less :data:`BUILD_VOLUME_SHARE` for each *running* build.

    ``None`` when *store_dir* is on the same one, before the first build makes the directory, and for a file system
    below :data:`BUILD_VOLUME_LEAST`. The directories there say nothing of the builds that run: a build that
    ``keep-failed`` kept, or that a killed pynixd left, stays for ever.
    """

    def look() -> DiskSpace | None:
        try:
            if on_one_device(build_dir, store_dir):
                return None
            disk = DiskSpace.from_statvfs(os.statvfs(build_dir))
        except OSError:
            return None
        if disk.total_bytes < BUILD_VOLUME_LEAST:
            return None
        return DiskSpace(max(0, disk.free_bytes - running * BUILD_VOLUME_SHARE), disk.total_bytes)

    return await anyio.to_thread.run_sync(look)


async def cgroup_memory(
    cgroup: Path, read_fn: Callable[[str], Coroutine[None, None, str | None]]
) -> CgroupMemory | None:
    """The room under the tightest memory limit over *cgroup* and its ancestors, and *cgroup*'s memory and IO pressure.

    A limit can sit on an ancestor (a slice) as well as on the unit, so each level with one counts, and the level
    with the least room decides. The pressure is *cgroup*'s own, which covers every build beneath it; it counts
    with no limit too. ``None`` when there is neither a limit nor a pressure file.
    """
    tightest: tuple[int, int] | None = None
    for level in (cgroup, *cgroup.parents):
        # `CGROUP_ROOT` counts: in a pod's cgroup namespace it is the container's cgroup, with the pod's limit. The
        # host's real root has no `memory.max`, so it adds no limit.
        if not level.is_relative_to(CGROUP_ROOT):
            break
        limits = [await read_fn(str(level / name)) for name in ("memory.high", "memory.max")]
        limit = min((b for text in limits if text and (b := parse_memory_limit(text)) is not None), default=None)
        if limit is None:
            continue
        current, stat = await read_fn(str(level / "memory.current")), await read_fn(str(level / "memory.stat"))
        if current is None or stat is None:
            continue
        held = max(0, int(current) - reclaimable_bytes(parse_memory_stat(stat)))
        if tightest is None or limit - held < tightest[1]:
            tightest = (limit, limit - held)
    text = await read_fn(str(cgroup / "memory.pressure"))
    pressure = parse_psi_resource(text) if text else None
    text = await read_fn(str(cgroup / "io.pressure"))
    io_pressure = parse_psi_resource(text) if text else None
    if tightest is None:
        if pressure is None and io_pressure is None:
            return None
        return CgroupMemory(limit_bytes=None, available_bytes=None, pressure=pressure, io_pressure=io_pressure)
    return CgroupMemory(
        limit_bytes=tightest[0], available_bytes=tightest[1], pressure=pressure, io_pressure=io_pressure
    )


def local_build_memory(cgroup: Path) -> Callable[[], Awaitable[CgroupMemory | None]]:
    """A sampler of the build cgroup *cgroup* on this machine."""

    async def sample() -> CgroupMemory | None:
        return await cgroup_memory(cgroup, local_read)

    return sample


def create_monitor(settings: PressureSettings, on_sample: Callable[[SystemHealth], None]) -> ResourceMonitor:
    """A poller of this machine's own files."""
    return GenericResourcePoller(settings, on_sample, local_read)
