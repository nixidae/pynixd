"""nixidae/nixidae#2147: pynixd's own builder sends its output handling's step times in the build result.

The builder stands in for `local.build`, as in `test_fewer_cores_after_oom_here.py`.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from nix_daemon_protocol.build_resources import OutputTimes
from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.serde import BuildResultStatus
from pynixd.store import Store, local_store_for
from pynixd_store.builder import local as local_builder
from pynixd_store.builder.local import LocalBuildResult
from tests._conftest.execution import request, sandbox_settings
from tests.conftest import make_test_spec

if TYPE_CHECKING:
    from pathlib import Path

    import pytest

    from nix_daemon_protocol.logs import LogMessage


async def test_the_build_result_carries_the_output_times(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    times = OutputTimes(canonicalise_ms=8_300, refscan_ms=52_400, nar_hash_ms=31_000, register_ms=12)

    async def build(*args: Any, **kwargs: Any) -> LocalBuildResult:
        return LocalBuildResult(BuildResultStatus.PERMANENT_FAILURE, "error: after the outputs", output_times=times)

    monkeypatch.setattr(local_builder, "build", build)
    store_path = tmp_path / "store"
    store_path.mkdir()
    store = local_store_for(make_test_spec(store_id="local", store_path=store_path, no_probe=True, managed=True))
    sandbox = store.sandbox_builder
    assert sandbox is not None
    stores: dict[StoreId, Store] = {StoreId("local"): store}

    async def on_log(message: LogMessage) -> None:
        pass

    async with Server(stores=stores, ssh_port=None, http_port=None):
        resp = await sandbox.build_here(request("timed"), sandbox_settings(), on_log, 3, None)

    assert resp.result.resources.output_times == times
