"""A store watches what its own builds read (``docs/design/builds-that-get-nowhere.md``, nixidae/nixidae#2502)."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import anyio
import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.monitor import DummyResourceMonitor
from pynixd.store import local_store_for
from pynixd_store.builder.site import HostSite
from tests._conftest.nix_config import for_test_store
from tests.conftest import NIX_BIN, make_test_spec, run_subproc

if TYPE_CHECKING:
    from pathlib import Path

FOR_EVER = (
    'derivation { name = "for-ever"; system = builtins.currentSystem; builder = "/bin/sh"; '
    'args = [ "-c" "while :; do :; done" ]; }'
)


@pytest.mark.parametrize("in_vm", [False, True])
async def test_its_monitor_asks_for_the_builds_that_run_on_the_host(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, in_vm: bool
) -> None:
    """A VM's guest drops and reads files below its own limit, so the host's figures say nothing about it."""
    start = HostSite.start

    async def start_as(site: HostSite, *args: Any) -> None:
        # As the site of a VM says of itself; a VM needs `/dev/kvm`.
        site.samples_on_host = not in_vm
        await start(site, *args)

    monkeypatch.setattr(HostSite, "start", start_as)
    root, socket = tmp_path / "store", tmp_path / "pynixd.sock"
    spec = make_test_spec(store_id="local", store_path=root, no_probe=True, nix_config=for_test_store(substituters=()))
    store = local_store_for(spec)
    client = store.daemon_client
    command = [NIX_BIN, "build", "--store", f"unix://{socket}?root={root}", "--no-link", "--impure", "--expr", FOR_EVER]
    async with (
        Server(stores={StoreId("local"): store}, unix_path=socket, ssh_port=None, http_port=None) as server,
        anyio.create_task_group() as tg,
    ):
        tg.start_soon(run_subproc, command)
        with anyio.fail_after(60):
            # Nothing says that a build began.
            while client.active_builds is None or not client.active_builds.busy:
                await anyio.sleep(0.05)
        assert client.monitor is not None
        assert client.monitor.builds_fn is not None
        with anyio.fail_after(60):
            # The kernel counts memory in batches: a cgroup whose process has just begun can say 0.
            while not any((sample := await client.monitor.builds_fn(2**30)).held.values()):
                await anyio.sleep(0.05)
        assert sample.stuck == {}
        assert len(client.read_watch._watches) == (0 if in_vm else 1)
        [running] = client.active_builds.snapshot()
        assert server.ctx.scheduler is not None
        [build] = server.ctx.scheduler.queue.building
        assert running.derivation == build.sample_name, "else the scheduler finds no build of a sample"
        assert sample.held[build.sample_name] > 0
        tg.cancel_scope.cancel()


async def test_a_monitor_that_takes_over_asks_too(tmp_path: Path) -> None:
    store = local_store_for(make_test_spec(store_id="local", store_path=tmp_path / "store", no_probe=True))
    async with store:
        client = store.daemon_client
        other = DummyResourceMonitor(client.pressure_settings, client.on_pressure_sample)
        client._replace_monitor(other)
        assert other.builds_fn == client.sample_builds
