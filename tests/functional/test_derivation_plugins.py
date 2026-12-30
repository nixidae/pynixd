"""A derivation plugin changes pynixd's sandbox for a derivation that requires its feature (nixidae/nixidae#1918).

The plugin is `tests/_conftest/derivation_plugin.py`, loaded through the store's configuration. Each test builds a
probe-shaped derivation through the store's own op 36, so the sandbox builds it and nothing else.
"""

from __future__ import annotations

import contextlib
import json
from typing import TYPE_CHECKING, Any

import anyio
import pytest

from nix_daemon_protocol import LogNext
from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.connection import Connection
from pynixd.daemon_extensions import PynixdCollectGarbageResponse, PynixdGCAction
from pynixd.gc import Collector
from pynixd.serde import BuildResultStatus
from pynixd.store import local_store_for
from pynixd.store.base import get_current_system
from pynixd.store.probe import probe_request
from pynixd.unix_socket import open_unix_connection
from pynixd.wire import UnixNixReader, UnixNixWriter
from tests._conftest.derivation_plugin import FAIL, MOUNT, REFUSE, VARIABLE
from tests._conftest.nix_config import for_test_store
from tests.conftest import NIX_BIN, make_test_spec, run_subproc

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

    from pynixd.serde import BuildDerivationRequest, BuildDerivationResponse
    from pynixd.store.base import Store
    from pynixd.store.served import ServedLocalStore

FACTORY = "tests._conftest.derivation_plugin:make"
# The sandbox's shell is all a probe has: no `readlink`, so the network is told apart by the lines of
# `/proc/net/dev`, which a private namespace holds two headers and `lo` in.
REPORT = (
    f'{{ echo "env=${{{VARIABLE}:-unset}}"; test -f {MOUNT}/prepared && echo prepared; '
    f"test -f {MOUNT}/finished && echo finished; "
    "n=0; while read -r line; do n=$((n+1)); done < /proc/net/dev; echo devices=$n; } > $out; "
    f"echo from-builder > {MOUNT}/written"
)
PRIVATE_NETWORK = "devices=3"


async def _host_devices() -> str:
    lines = len((await anyio.Path("/proc/net/dev").read_text()).splitlines())
    if lines <= 3:
        pytest.skip("this host has loopback alone, as a private network namespace has")
    return f"devices={lines}"


@contextlib.asynccontextmanager
async def _serving(
    tmp_path: Path, plugins: list[dict[str, Any]], **spec: Any
) -> AsyncIterator[tuple[ServedLocalStore, Server]]:
    nix_config = for_test_store(substituters=())
    local = make_test_spec(
        store_id="local",
        store_path=tmp_path / "local",
        nix_config=nix_config,
        managed=True,
        derivation_plugins=plugins,
        **spec,
    )
    store = local_store_for(local)
    served: dict[StoreId, Store] = {StoreId("local"): store}
    async with Server(stores=served, unix_path=tmp_path / "pynixd.sock", ssh_port=None, http_port=None) as server:
        if server.ctx.scheduler is not None and server.ctx.scheduler.stores_opened is not None:
            await server.ctx.scheduler.stores_opened.wait()
        yield store, server


async def _build(
    tmp_path: Path, request: BuildDerivationRequest, plugins: list[dict[str, Any]]
) -> tuple[BuildDerivationResponse, Path]:
    async with _serving(tmp_path, plugins) as (store, _server):
        response = await store.own_build_derivation(request)
    assert response is not None
    return response, tmp_path / "local"


async def _output(root: Path, request: BuildDerivationRequest) -> list[str]:
    out = request.derivation.outputs["out"].path
    return (await anyio.Path(root, out.lstrip("/")).read_text()).split()


async def test_the_plugin_prepares_the_sandbox_and_outlives_the_builder(tmp_path: Path) -> None:
    request = probe_request("marked", get_current_system(), "marking", ["-c", REPORT])
    response, root = await _build(tmp_path, request, [{"kind": "python", "factory": FACTORY}])

    assert response.result.status == BuildResultStatus.BUILT, response.result.error_msg
    assert await _output(root, request) == ["env=set", "prepared", PRIVATE_NETWORK], "prepare and the build overlapped"
    mark = anyio.Path(root, "nix/var/nix/marking", request.drv_path.name)
    assert await (mark / "written").read_text() == "from-builder\n"
    assert await (mark / "finished").exists(), "the context did not end"


@pytest.mark.parametrize(
    ("script", "ended"),
    [("echo > $out", "finished=True passed=True there=1"), ("exit 1", "finished=True passed=False there=0")],
    ids=["passes", "fails"],
)
async def test_a_plugin_holds_something_until_the_outputs_are_registered(
    tmp_path: Path, script: str, ended: str
) -> None:
    request = probe_request("lasting", get_current_system(), "marking", ["-c", script])
    _response, root = await _build(tmp_path, request, [{"kind": "python", "factory": FACTORY}])

    mark = anyio.Path(root, "nix/var/nix/marking", request.drv_path.name)
    assert await (mark / "ended").read_text() == ended


async def test_the_collector_reclaims_the_state_a_plugin_kept(tmp_path: Path) -> None:
    """A real store's pass reaches the plugins its sandbox builder loaded (nixidae/nixidae#1946)."""
    request = probe_request("kept", get_current_system(), "marking", ["-c", "echo > $out"])
    plugins: list[dict[str, Any]] = [{"kind": "python", "factory": FACTORY}]
    async with _serving(tmp_path, plugins, gc_max_age=0, gc_allow_execute=True) as (store, server):
        response = await store.own_build_derivation(request)
        assert response is not None
        assert response.result.status == BuildResultStatus.BUILT, response.result.error_msg
        mark = anyio.Path(tmp_path, "local/nix/var/nix/marking", request.drv_path.name)
        assert await mark.is_dir()

        planned = await Collector(server.ctx).run(PynixdGCAction.DRY_RUN)
        assert await mark.is_dir(), "a dry run deleted"
        collected = await Collector(server.ctx).run(PynixdGCAction.EXECUTE)

    assert not await mark.exists()
    named = f"marking state '{request.drv_path.name}'"
    assert any(f"would delete {named}" in text for text in _texts(planned))
    assert any(f"deleted {named}" in text for text in _texts(collected))


def _texts(response: PynixdCollectGarbageResponse) -> list[str]:
    return [line.text for line in response.logs.messages if isinstance(line, LogNext)]


async def test_a_plugin_with_network_shares_the_hosts(tmp_path: Path) -> None:
    host = await _host_devices()
    request = probe_request("networked", get_current_system(), "marking", ["-c", REPORT])
    plugins: list[dict[str, Any]] = [{"kind": "python", "factory": FACTORY, "options": {"network": True}}]
    response, root = await _build(tmp_path, request, plugins)

    assert response.result.status == BuildResultStatus.BUILT, response.result.error_msg
    assert (await _output(root, request))[-1] == host


async def test_a_derivation_without_the_feature_does_not_meet_the_plugin(tmp_path: Path) -> None:
    request = probe_request(
        "unmarked", get_current_system(), "", ["-c", REPORT.replace(f"; echo from-builder > {MOUNT}/written", "")]
    )
    response, root = await _build(tmp_path, request, [{"kind": "python", "factory": FACTORY}])

    assert response.result.status == BuildResultStatus.BUILT, response.result.error_msg
    assert await _output(root, request) == ["env=unset", PRIVATE_NETWORK]


async def test_the_plugin_refuses_in_its_own_words(tmp_path: Path) -> None:
    request = probe_request("refused", get_current_system(), "marking", ["-c", "echo > $out"], {REFUSE: "1"})
    response, _root = await _build(tmp_path, request, [{"kind": "python", "factory": FACTORY}])

    assert response.result.status == BuildResultStatus.MISC_FAILURE
    assert "the derivation asks to be refused" in response.result.error_msg


async def test_a_plugin_that_raises_fails_the_build(tmp_path: Path) -> None:
    request = probe_request("failing", get_current_system(), "marking", ["-c", "echo > $out"], {FAIL: "1"})
    response, _root = await _build(tmp_path, request, [{"kind": "python", "factory": FACTORY}])

    assert response.result.status == BuildResultStatus.MISC_FAILURE
    assert "the plugin marking failed: the derivation asks prepare to fail" in response.result.error_msg


async def test_a_store_without_the_plugin_misses_its_feature(tmp_path: Path) -> None:
    request = probe_request("unserved", get_current_system(), "marking", ["-c", "echo > $out"])
    response, _root = await _build(tmp_path, request, [])

    assert response.result.status == BuildResultStatus.INPUT_REJECTED
    assert "missing system features" in response.result.error_msg


MARKED = (
    'derivation { name = "marked"; system = builtins.currentSystem; builder = "/bin/sh"; '
    'requiredSystemFeatures = [ "marking" ]; args = [ "-c" "echo marked > $out" ]; }'
)
DEPENDENT = (
    f'derivation {{ name = "dependent"; system = builtins.currentSystem; builder = "/bin/sh"; '
    f'args = [ "-c" "cat ${{{MARKED}}} > $out" ]; }}'
)
REFUSED = "only trusted users may build with the features"


@contextlib.asynccontextmanager
async def _over_the_socket(tmp_path: Path, trusted_users: list[str]) -> AsyncIterator[tuple[str, Path]]:
    """A store with the marking plugin, served on a socket whose clients the trusted users name: its URL and socket."""
    root = tmp_path / "local"
    nix_config = for_test_store(substituters=()).model_copy(update={"trusted_users": trusted_users})
    spec = make_test_spec(
        store_id="local",
        store_path=root,
        nix_config=nix_config,
        managed=True,
        derivation_plugins=[{"kind": "python", "factory": FACTORY}],
    )
    socket = tmp_path / "pynixd.sock"
    async with Server(
        stores={StoreId("local"): local_store_for(spec)}, unix_path=socket, ssh_port=None, http_port=None
    ) as server:
        if server.ctx.scheduler is not None and server.ctx.scheduler.stores_opened is not None:
            await server.ctx.scheduler.stores_opened.wait()
        url = f"unix://{socket}?root={root}"
        _rc, info, _err, _both = await run_subproc([NIX_BIN, "store", "info", "--json", "--store", url])
        expected = 1 if trusted_users == ["*"] else 0
        assert json.loads(info).get("trusted") == expected, f"this test's client is not what it means to test: {info}"
        yield url, socket


async def _realise(url: str, expression: str) -> tuple[int, str]:
    _rc, drv, _err, _both = await run_subproc(
        [NIX_BIN, "eval", "--store", url, "--impure", "--raw", "--expr", f"({expression}).drvPath"]
    )
    rc, _out, err, _both = await run_subproc(
        [NIX_BIN.with_name("nix-store"), "--store", url, "--realise", drv.strip()], expected_retcode=None
    )
    return rc, err


@pytest.mark.parametrize("expression", [MARKED, DEPENDENT], ids=["plugin", "dependent"])
async def test_an_untrusted_client_does_not_build_with_a_plugin(tmp_path: Path, expression: str) -> None:
    """nixidae/nixidae#1945: a plugin opens the sandbox, so only a trusted client may build through it, directly or
    as the input of a derivation that needs no plugin."""
    async with _over_the_socket(tmp_path, ["root"]) as (url, _socket):
        rc, err = await _realise(url, expression)

    assert rc != 0
    assert REFUSED in err, err
    assert not await anyio.Path(tmp_path, "local/nix/var/nix/marking").exists(), "the plugin prepared a sandbox"


async def test_an_untrusted_build_derivation_does_not_reach_the_plugin(tmp_path: Path) -> None:
    """BuildDerivation (op 36) refuses before Nix's own checks for an untrusted client, so nothing is written."""
    request = probe_request("marked", get_current_system(), "marking", ["-c", "echo > $out"])
    async with _over_the_socket(tmp_path, ["root"]) as (_url, socket):
        link = await open_unix_connection(socket)
        conn = Connection(UnixNixReader(link, identifier="test"), UnixNixWriter(link, identifier="test"), "test")
        await conn.connect()
        try:
            response = await conn.call(request, raise_on_error=True)
        finally:
            await conn.close()

    assert response.result.status == BuildResultStatus.INPUT_REJECTED
    assert REFUSED in response.result.error_msg
    assert not await anyio.Path(tmp_path, "local/nix/var/nix/marking").exists(), "the plugin prepared a sandbox"


async def test_a_trusted_client_builds_with_a_plugin(tmp_path: Path) -> None:
    async with _over_the_socket(tmp_path, ["*"]) as (url, _socket):
        rc, err = await _realise(url, MARKED)

    assert rc == 0, err
    assert await anyio.Path(tmp_path, "local/nix/var/nix/marking").is_dir(), "the plugin did not prepare the sandbox"


async def test_a_plugin_writes_to_the_log_of_the_build(tmp_path: Path) -> None:
    async with _over_the_socket(tmp_path, ["*"]) as (url, _socket):
        rc, err = await _realise(url, MARKED)

    assert rc == 0, err
    assert [line for line in err.splitlines() if line.startswith("said ")] == [
        "said before the builder",
        "said after the builder",
    ]


async def test_a_derivation_that_needs_two_plugins_is_rejected(tmp_path: Path) -> None:
    request = probe_request("two", get_current_system(), "marking other", ["-c", "echo > $out"])
    plugins: list[dict[str, Any]] = [
        {"kind": "python", "factory": FACTORY},
        {"kind": "python", "factory": FACTORY, "options": {"name": "other", "feature": "other"}},
    ]
    response, _root = await _build(tmp_path, request, plugins)

    assert response.result.status == BuildResultStatus.INPUT_REJECTED
    assert "of more than one plugin" in response.result.error_msg
