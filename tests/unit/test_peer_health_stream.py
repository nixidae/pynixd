"""A pynixd peer streams its host's samples to the controller. nixidae/nixidae#1016.

The peer forwards each sample of its own monitor, so a PSI trigger there
reaches the controller at once, with nothing but pynixd on the peer.
"""

from __future__ import annotations

import sys
import time
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

import anyio
import pytest

from nix_daemon_protocol.constants import PROTOCOL_VERSION
from pynixd.config import PressureSettings
from pynixd.daemon_extensions.pynixd_host_health import HEALTH_JSON, PynixdHostHealthStreamRequest
from pynixd.handlers.pynixd_host_health import PynixdHostHealthStreamHandler
from pynixd.monitor import PeerHealthMonitor, local_disk
from pynixd.psi import (
    BuildsSample,
    CgroupMemory,
    DiskSpace,
    HousekeepingState,
    PsiMetric,
    StuckBuild,
    SystemHealth,
)
from pynixd.serde import LogNext
from pynixd.serde.auth import Role
from pynixd.serde.context import ReadContext, WriteContext
from pynixd.wire import BytesReader, BytesWriter

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path


class Client:
    """The controller's end of the session: records each sample."""

    def __init__(self, wanted: int) -> None:
        self.samples: list[SystemHealth] = []
        self.wanted = wanted
        self.first = anyio.Event()
        self.done = anyio.Event()

    async def send(self, msg: LogNext) -> None:
        self.samples.append(HEALTH_JSON.validate_json(msg.text))
        self.first.set()
        if len(self.samples) >= self.wanted:
            self.done.set()


async def _ctx(local: Any, client: Client, interval_ms: int) -> Any:
    writer = BytesWriter("test")
    request = PynixdHostHealthStreamRequest(interval_ms=interval_ms)
    await request.to_writer(WriteContext(writer=writer, version=PROTOCOL_VERSION))
    proxy = SimpleNamespace(
        ctx=SimpleNamespace(leaving=anyio.Event(), housekeeping=None, end_notice=None),
        r=BytesReader(writer.get_bytes()[8:], "test"),
        version=PROTOCOL_VERSION,
        standard_features=frozenset(),
        local_store=local,
        client=client,
    )
    proxy.read_context = ReadContext(reader=proxy.r, version=proxy.version, features=proxy.standard_features)
    return SimpleNamespace(proxy=proxy, role=Role.ADMIN)


FRESH_MS = 60_000
"""For a test that waits for the first sample: an older one is never sent, and a busy host can stop a test for 2 s."""
FLOOR = 16 * 1024**3
"""The peer's `min-free`, as sg1's nodes set it."""
CAPPED = CgroupMemory(limit_bytes=20 * 1024**3, available_bytes=0, pressure=PsiMetric(full_avg10=59.85))
"""sg1's `nix-daemon.service` under its 20 GiB cap (nixidae/nixidae#1568)."""


STUCK = {"webkitgtk.drv": StuckBuild(400 * 1024**3, 4 * 1024**3)}

HELD = {"webkitgtk.drv": 3 * 1024**3}


async def _capped() -> CgroupMemory:
    return CAPPED


async def _builds(available_bytes: int) -> BuildsSample:
    assert available_bytes == CAPPED.available_bytes
    return BuildsSample(HELD, STUCK)


def _local(monitor: Any, tmp_path: Path) -> Any:
    client = SimpleNamespace(
        monitor=monitor,
        sample_listeners=set(),
        pressure_settings=PressureSettings(),
        disk_sampler=lambda: local_disk(tmp_path, lambda: FLOOR),
        build_memory_sampler=lambda: _capped,
        sample_builds=_builds,
    )
    return SimpleNamespace(daemon_client=client)


@pytest.mark.anyio
async def test_the_peer_forwards_each_sample_of_its_monitor(tmp_path: Path) -> None:
    local = _local(SimpleNamespace(interval=1.0, health=SystemHealth(load1=0.1)), tmp_path)
    client = Client(wanted=2)
    ctx = await _ctx(local, client, interval_ms=FRESH_MS)

    async with anyio.create_task_group() as tg:
        tg.start_soon(PynixdHostHealthStreamHandler().handle, ctx)
        with anyio.fail_after(5):
            await client.first.wait()
            for listener in tuple(local.daemon_client.sample_listeners):
                listener(SystemHealth(load1=0.7, disk=DiskSpace(free_bytes=5, total_bytes=9)))
            await client.done.wait()
        tg.cancel_scope.cancel()

    assert not any(sample.leaving for sample in client.samples)
    assert [sample.load1 for sample in client.samples] == [0.1, 0.7]
    assert client.samples[1].disk == DiskSpace(free_bytes=5, total_bytes=9)
    assert local.daemon_client.sample_listeners == set(), "a closed session must stop listening"


@pytest.mark.anyio
async def test_an_old_sample_is_not_sent_again(tmp_path: Path) -> None:
    """A builder whose sampler hangs: each new stream got its last sample, so central counted it as alive after each
    reconnect (docs/design/liveness.md, part G)."""
    old = SystemHealth(load1=0.1, timestamp=time.monotonic() - 2.5)
    local = _local(SimpleNamespace(interval=1.0, health=old), tmp_path)
    client = Client(wanted=1)
    ctx = await _ctx(local, client, interval_ms=2000)

    async with anyio.create_task_group() as tg:
        tg.start_soon(PynixdHostHealthStreamHandler().handle, ctx)
        with anyio.fail_after(5):
            while not local.daemon_client.sample_listeners:
                await anyio.lowlevel.checkpoint()
            for listener in tuple(local.daemon_client.sample_listeners):
                listener(SystemHealth(load1=0.7))
            await client.done.wait()
        tg.cancel_scope.cancel()

    assert [sample.load1 for sample in client.samples] == [0.7]


@pytest.mark.anyio
async def test_a_builder_that_leaves_says_so(tmp_path: Path) -> None:
    """Its controller then gives it no new build (`reverse_server.py`), so a pod that is replaced ends its builds."""
    local = _local(SimpleNamespace(interval=1.0, health=SystemHealth(load1=0.1)), tmp_path)
    client = Client(wanted=1)
    ctx = await _ctx(local, client, interval_ms=FRESH_MS)
    ctx.proxy.ctx.leaving.set()
    async with anyio.create_task_group() as tg:
        tg.start_soon(PynixdHostHealthStreamHandler().handle, ctx)
        with anyio.fail_after(5):
            await client.done.wait()
        tg.cancel_scope.cancel()
    assert client.samples[0].leaving
    assert client.samples[0].housekeeping is None, "a machine with no such work says nothing"


@pytest.mark.anyio
async def test_a_machine_says_what_it_does_after_its_builds(tmp_path: Path) -> None:
    """When the sample goes, not when it was taken: the machine has to say it before it answers a build."""
    local = _local(SimpleNamespace(interval=1.0, health=SystemHealth(load1=0.1)), tmp_path)
    client = Client(wanted=2)
    ctx = await _ctx(local, client, interval_ms=FRESH_MS)
    work = ctx.proxy.ctx.housekeeping = SimpleNamespace(state=HousekeepingState.WORKING, said="")
    async with anyio.create_task_group() as tg:
        tg.start_soon(PynixdHostHealthStreamHandler().handle, ctx)
        with anyio.fail_after(5):
            await client.first.wait()
            work.state, work.said = HousekeepingState.DONE, "put big into the bucket"
            for listener in tuple(local.daemon_client.sample_listeners):
                listener(SystemHealth(load1=0.7))
            await client.done.wait()
        tg.cancel_scope.cancel()
    assert [(sample.housekeeping, sample.housekeeping_said) for sample in client.samples] == [
        (HousekeepingState.WORKING, ""),
        (HousekeepingState.DONE, "put big into the bucket"),
    ]


@pytest.mark.anyio
@pytest.mark.parametrize("ends_in", [None, 97.5])
async def test_a_machine_says_when_its_provider_ends_it(tmp_path: Path, ends_in: float | None) -> None:
    local = _local(SimpleNamespace(interval=1.0, health=SystemHealth(load1=0.1)), tmp_path)
    client = Client(wanted=1)
    ctx = await _ctx(local, client, interval_ms=FRESH_MS)
    ctx.proxy.ctx.end_notice = SimpleNamespace(ends_in=ends_in)
    async with anyio.create_task_group() as tg:
        tg.start_soon(PynixdHostHealthStreamHandler().handle, ctx)
        with anyio.fail_after(5):
            await client.done.wait()
        tg.cancel_scope.cancel()
    assert client.samples[0].ends_in == ends_in


def test_an_older_controller_reads_the_sample_of_a_newer_machine() -> None:
    older = HEALTH_JSON.validate_json('{"load1": 0.5, "a_later_field": "x"}')
    assert (older.housekeeping, older.ends_in) == (None, None)


@pytest.mark.anyio
@pytest.mark.xfail(
    sys.platform == "darwin", reason="a darwin host samples no meminfo (nixidae/nixidae#1391)", strict=True
)
@pytest.mark.parametrize("monitor", ["off", "slower"])
async def test_the_peer_samples_itself_when_its_monitor_cannot_serve(tmp_path: Path, monitor: str) -> None:
    own = None if monitor == "off" else SimpleNamespace(interval=60.0, health=SystemHealth())
    local = _local(own, tmp_path)
    client = Client(wanted=2)
    ctx = await _ctx(local, client, interval_ms=50)

    async with anyio.create_task_group() as tg:
        tg.start_soon(PynixdHostHealthStreamHandler().handle, ctx)
        with anyio.fail_after(5):
            await client.done.wait()
        tg.cancel_scope.cancel()

    assert client.samples[0].meminfo is not None
    assert client.samples[0].disk is not None
    assert client.samples[0].disk.floor_bytes == FLOOR, "the controller must learn the peer's min-free"
    assert client.samples[0].build_memory == CAPPED, "the controller must learn the room under the peer's cap"
    assert client.samples[0].stuck == STUCK, "the controller must learn which builds get nowhere (nixidae/nixidae#2502)"
    assert client.samples[0].held == HELD, "and what each holds (nixidae/nixidae#2516)"
    assert local.daemon_client.sample_listeners == set()


class PeerReader:
    """The peer's end: one sample, then nothing."""

    async def read_stderr(self) -> AsyncIterator[LogNext]:
        sample = SystemHealth(load1=0.5, disk=DiskSpace(free_bytes=5, total_bytes=9), timestamp=1.0)
        yield LogNext(text=HEALTH_JSON.dump_json(sample).decode())
        await anyio.sleep_forever()


class Conn:
    """A session outside the pools, as `create_conn` opens one."""

    def __init__(self) -> None:
        self.closed = False
        self.r = PeerReader()
        self.w = BytesWriter("controller")
        self.version = PROTOCOL_VERSION
        self.standard_features: frozenset[str] = frozenset()

    async def send_request(self, request: Any) -> None:
        await request.to_writer(WriteContext(writer=self.w, version=self.version, features=self.standard_features))

    async def close(self) -> None:
        self.closed = True


@pytest.mark.anyio
async def test_the_controller_publishes_samples_and_drops_a_silent_stream() -> None:
    conn = Conn()

    class Peer:
        store_id = "reverse-1"
        features = frozenset({PynixdHostHealthStreamRequest.name})

        async def create_conn(self) -> Conn:
            return conn

    samples: list[SystemHealth] = []
    monitor = PeerHealthMonitor(PressureSettings(interval=0.05), samples.append, Peer())

    with anyio.fail_after(5):
        await monitor._stream()  # noqa: SLF001 -- one session is the unit

    assert [sample.load1 for sample in samples] == [0.5, None]
    assert samples[0].disk == DiskSpace(free_bytes=5, total_bytes=9)
    assert samples[1].psi is None and samples[1].cpu_util is None, "a silent peer reads as unmonitored"
    assert samples[0].timestamp > 1.0, "staleness is measured on arrival, not on the peer's clock"
    assert conn.closed
    sent = await PynixdHostHealthStreamRequest.from_reader(
        ReadContext(reader=BytesReader(conn.w.get_bytes()[8:], "peer"), version=PROTOCOL_VERSION)
    )
    assert sent.interval_ms == 50


@pytest.mark.anyio
async def test_a_peer_without_either_operation_reads_as_unmonitored() -> None:
    class Peer:
        store_id = "old-peer"
        features: frozenset[str] = frozenset()

    samples: list[SystemHealth] = []
    monitor = PeerHealthMonitor(PressureSettings(interval=0.01), samples.append, Peer())
    monitor.running = True
    with anyio.move_on_after(0.1):
        await monitor.run()

    assert samples
    assert all(sample.psi is None and sample.cpu_util is None for sample in samples)
