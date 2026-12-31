"""pynixd's own builder builds again with half the cores after the OOM killer ended a build (nixidae/nixidae#1558).

The builder stands in for `local.build`: a real OOM kill would take the test's own processes with it. It reports an
OOM kill in its cgroup until the build runs on 2 cores, and then a failure of another kind, so the loop stops.
"""

from __future__ import annotations

import contextlib
import dataclasses
from dataclasses import replace
from typing import TYPE_CHECKING, Any

import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.daemon_extensions import BuildWithTermsRequest
from pynixd.serde import BuildResultStatus, LogNext
from pynixd.store import Store, local_store_for
from pynixd.system_features import with_terms
from pynixd.terms import Terms
from pynixd_store.builder import local as local_builder
from pynixd_store.builder.local import LocalBuildResult
from pynixd_store.builder.plugin import SavedTree
from pynixd_store.builder.usage import BuildUsage, UsageSource
from tests._conftest.execution import request, sandbox_settings
from tests.conftest import make_test_spec

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

    from nix_daemon_protocol.logs import LogMessage
    from pynixd_store.builder.plugin import Lasting
    from pynixd_store.builder.settings import BuildSettings


TERMS = Terms(memory=100 << 20)
CLEAN = SavedTree("clean", empty=True)


async def test_the_oom_killer_halves_the_cores_until_another_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ran_with: list[int] = []
    trees: list[SavedTree] = []
    ends: list[tuple[bool, bool]] = []

    @contextlib.asynccontextmanager
    async def until_the_end(lasting: Lasting) -> AsyncIterator[None]:
        yield
        ends.append((lasting.passed, lasting.failed))

    async def build(*args: Any, **kwargs: Any) -> LocalBuildResult:
        settings: BuildSettings = args[3]
        ran_with.append(settings.build_cores)
        trees.append(kwargs["tree"])
        assert len(ends) == len(ran_with) - 1, (
            "a lock of a plugin is free before the next start waits for those of the outputs"
        )
        await kwargs["lasting"].enter_async_context(until_the_end(kwargs["lasting"]))
        oom = settings.build_cores > 2
        kwargs["on_usage"](
            BuildUsage(
                source=UsageSource.CGROUP,
                cpu_user_us=0,
                cpu_system_us=0,
                peak_memory_bytes=0,
                io_read_bytes=0,
                io_write_bytes=0,
                cores=settings.build_cores,
                oom_kills=1 if oom else 0,
            )
        )
        return LocalBuildResult(BuildResultStatus.PERMANENT_FAILURE, "killed" if oom else "error: expected ';'")

    monkeypatch.setattr(local_builder, "build", build)
    store_path = tmp_path / "store"
    store_path.mkdir()
    spec = make_test_spec(
        store_id="local",
        store_path=store_path,
        no_probe=True,
        managed=True,
    )
    store = local_store_for(spec)
    sandbox = store.sandbox_builder
    assert sandbox is not None
    stores: dict[StoreId, Store] = {StoreId("local"): store}
    said: list[str] = []

    async def on_log(message: LogMessage) -> None:
        if isinstance(message, LogNext):
            said.append(message.text)

    async with Server(stores=stores, ssh_port=None, http_port=None):
        settings = dataclasses.replace(sandbox_settings(), build_cores=8)
        asked = with_terms(request("oom"), Terms(tree=CLEAN))
        resp = await sandbox.build_here(asked, settings, on_log, 3, None)

    assert ran_with == [8, 4, 2]
    assert ends == [(False, True)] * 3
    assert trees == [CLEAN, replace(CLEAN, empty=False), replace(CLEAN, empty=False)], "it starts from nothing once"
    assert resp.result.status == BuildResultStatus.PERMANENT_FAILURE
    assert resp.result.resources.cores == 2
    assert resp.result.resources.killed_cores == 4
    assert sum("OOM killer" in text for text in said) == 2


@pytest.mark.parametrize("own", [True, False])
async def test_a_build_at_its_own_limit_builds_again_beside_others(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, own: bool
) -> None:
    """Under a memory floor, a kill for the limit that all builds share waits for room, and one for the build's own
    limit does not: the limit is the same later, and on each other machine."""
    ran_with: list[tuple[int, int | None]] = []

    async def build(*args: Any, **kwargs: Any) -> LocalBuildResult:
        settings: BuildSettings = args[3]
        ran_with.append((settings.build_cores, kwargs["most_memory"]))
        kwargs["on_usage"](
            BuildUsage(
                UsageSource.CGROUP, 0, 0, 0, 0, 0, cores=settings.build_cores, oom_kills=1, own_limit_hits=int(own)
            )
        )
        return LocalBuildResult(BuildResultStatus.PERMANENT_FAILURE, "ended")

    monkeypatch.setattr(local_builder, "build", build)
    (tmp_path / "store").mkdir()
    spec = make_test_spec(store_id="local", store_path=tmp_path / "store", no_probe=True, managed=True)
    store = local_store_for(spec)
    sandbox = store.sandbox_builder
    assert sandbox is not None
    plain = request("own")
    asked = BuildWithTermsRequest(
        drv_path=plain.drv_path, derivation=plain.derivation, build_mode=plain.build_mode, terms=TERMS.to_text()
    )
    said: list[str] = []

    async def on_log(message: LogMessage) -> None:
        if isinstance(message, LogNext):
            said.append(message.text)

    async with Server(stores={StoreId("local"): store}, ssh_port=None, http_port=None):
        monkeypatch.setattr(type(store.daemon_client), "memory_floor", 1 << 30)
        sandbox.running = 1
        settings = dataclasses.replace(sandbox_settings(), build_cores=4)
        resp = await sandbox.build_here(asked, settings, on_log, 3, None)
        sandbox.running = 0

    assert ran_with == [(cores, TERMS.memory) for cores in ((4, 2, 1) if own else (4,))]
    assert resp.result.status == (BuildResultStatus.PERMANENT_FAILURE if own else BuildResultStatus.TRANSIENT_FAILURE)
    assert sum("its memory limit of 100 MiB" in text for text in said) == (2 if own else 0)
