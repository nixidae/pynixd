"""A build in pynixd's sandbox reports its CPU times, where Nix's needs `use-cgroups` (NIX-DEVIATION, nixidae/nixidae#416).

`linux-derivation-builder.cc:950` fills `cpuUser` and `cpuSystem` from the build's cgroup alone. pynixd sends
the helper's `wait4` usage too (`SandboxBuilder.build_here`), and wirelog exempts the two fields
(`EXEMPTIONS` in `wirelog/diff.py`). This test pins the half that the exemption hides from the parity run.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.serde import BuildResultStatus
from pynixd.store import local_store_for
from pynixd.store.base import get_current_system
from pynixd.store.probe import probe_request
from tests._conftest.nix_config import for_test_store
from tests.conftest import make_test_spec

if TYPE_CHECKING:
    from pathlib import Path

    from pynixd.store.base import Store


@pytest.mark.parametrize("sandbox", ["true", "false"])
async def test_a_build_reports_its_cpu_times(tmp_path: Path, sandbox: str) -> None:
    nix_config = for_test_store(substituters=())
    nix_config.sandbox = sandbox
    spec = make_test_spec(store_id="local", store_path=tmp_path / "local", nix_config=nix_config, managed=True)
    spec.extra_env = {**(spec.extra_env or {}), "NIX_CONFIG": nix_config.to_nix_conf()}
    store = local_store_for(spec)
    served: dict[StoreId, Store] = {StoreId("local"): store}
    async with Server(stores=served, unix_path=tmp_path / "pynixd.sock", ssh_port=None, http_port=None) as server:
        if server.ctx.scheduler is not None and server.ctx.scheduler.stores_opened is not None:
            await server.ctx.scheduler.stores_opened.wait()
        request = probe_request("cpu-times", get_current_system(), "", ["-c", "echo > $out"])
        response = await store.own_build_derivation(request)
    assert response is not None
    result = response.result
    assert result.status == BuildResultStatus.BUILT, result.error_msg
    assert result.cpu_user.tag == 1, result
    assert result.cpu_system.tag == 1, result
