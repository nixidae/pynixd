"""pynixd's sandbox serves a recursive-nix build over the service of the build's job (`docs/design/store-architecture.md`,
step 7): the builder holds no service of its own.

The builder stands in for `local.build` and records the server it got; `RecursiveNix` stands in for the server.
"""

from __future__ import annotations

import contextlib
from typing import TYPE_CHECKING, Any, cast

import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.serde import BasicDerivation, BuildDerivationRequest, BuildMode, BuildResultStatus, DerivationOutput
from pynixd.session import Session, entered
from pynixd.store import Store, local_store_for
from pynixd.store.base import get_current_system
from pynixd.store.served import ServedLocalStore
from pynixd_store.builder import local as local_builder
from pynixd_store.builder.local import LocalBuildResult
from pynixd_store.store_path import StorePath
from tests._conftest.execution import sandbox_settings
from tests.conftest import make_test_spec

if TYPE_CHECKING:
    from pathlib import Path

    from nix_daemon_protocol.logs import LogMessage
    from pynixd.recursive import RecursiveNix
    from pynixd.service import StoreService
    from pynixd_store.engine import StoreEngine
    from pynixd_store.temp_roots import TempRoots

NAME = "recursive-service"
OUT = f"/nix/store/{'1' * 32}-{NAME}"
JOB = cast("StoreService", object())
INSTANCE = cast("StoreService", object())


class _Servers:
    """`RecursiveNix`: a server per build, a marker of the service it serves and the engine it reads."""

    def __init__(self) -> None:
        self.instance_service = INSTANCE
        self.roots: list[TempRoots] = []

    def server(
        self, service: StoreService, engine: StoreEngine, serves: str, roots: TempRoots
    ) -> tuple[str, StoreService, StoreEngine]:
        assert serves == str(_request().drv_path)
        self.roots.append(roots)
        return ("server", service, engine)


def _request() -> BuildDerivationRequest:
    system = get_current_system()
    return BuildDerivationRequest(
        drv_path=StorePath(path=f"/nix/store/{'0' * 32}-{NAME}.drv"),
        derivation=BasicDerivation(
            outputs={"out": DerivationOutput(path=OUT, method="", hash_digest="")},
            input_srcs=set(),
            platform=system,
            builder="/bin/sh",
            args=["-c", "echo > $out"],
            env={"builder": "/bin/sh", "name": NAME, "out": OUT, "system": system},
        ),
        build_mode=BuildMode.NORMAL,
    )


def _store(tmp_path: Path) -> ServedLocalStore:
    store_path = tmp_path / "store"
    store_path.mkdir()
    return local_store_for(
        make_test_spec(
            store_id="local",
            store_path=store_path,
            no_probe=True,
            managed=True,
        )
    )


def _recording(monkeypatch: pytest.MonkeyPatch) -> list[object]:
    servers: list[object] = []

    async def build(*args: Any, **kwargs: Any) -> LocalBuildResult:
        del args
        servers.append(kwargs["recursive"])
        return LocalBuildResult(BuildResultStatus.PERMANENT_FAILURE, "the test builds nothing")

    monkeypatch.setattr(local_builder, "build", build)
    return servers


async def _quiet(message: LogMessage) -> None:
    del message


async def test_a_recursive_server_serves_the_job_s_service_else_the_instance_s(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    servers = _recording(monkeypatch)
    store = _store(tmp_path)
    stores: dict[StoreId, Store] = {StoreId("local"): store}
    async with Server(stores=stores, ssh_port=None, http_port=None):
        sandbox = store.sandbox_builder
        assert sandbox is not None
        sandbox.recursive = cast("RecursiveNix", _Servers())
        await sandbox.build_here(_request(), sandbox_settings(), _quiet, 3, JOB)
        await sandbox.build_here(_request(), sandbox_settings(), _quiet, 3, None)
    assert servers == [("server", JOB, store.engine), ("server", INSTANCE, store.engine)]


@pytest.mark.parametrize("fails", [False, True])
async def test_the_roots_of_a_recursive_build_outlive_the_registration_and_not_the_build(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fails: bool
) -> None:
    """`local.build` registers the outputs, which may refer to what the builder added (nixidae/nixidae#2209)."""
    servers = _Servers()
    held: list[bool] = []

    async def build(*_args: Any, **_kwargs: Any) -> LocalBuildResult:
        (roots,) = servers.roots
        assert await roots.add(OUT)
        held.append(roots.path.exists())  # noqa: ASYNC240 -- one stat
        if fails:
            raise RuntimeError("the build raises")
        return LocalBuildResult(BuildResultStatus.PERMANENT_FAILURE, "the test builds nothing")

    monkeypatch.setattr(local_builder, "build", build)
    store = _store(tmp_path)
    stores: dict[StoreId, Store] = {StoreId("local"): store}
    async with Server(stores=stores, ssh_port=None, http_port=None):
        sandbox = store.sandbox_builder
        assert sandbox is not None
        sandbox.recursive = cast("RecursiveNix", servers)
        with pytest.raises(RuntimeError, match="the build raises") if fails else contextlib.nullcontext():
            await sandbox.build_here(_request(), sandbox_settings(), _quiet, 3, JOB)
        (roots,) = servers.roots
        assert held == [True]
        assert not roots.path.exists()  # noqa: ASYNC240 -- one stat


async def test_a_build_derivation_with_no_queue_serves_its_session_s_service(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Op 36 with no scheduler, as a build pod gets it from central: the front's session names the service."""
    servers = _recording(monkeypatch)
    store = _store(tmp_path)
    stores: dict[StoreId, Store] = {StoreId("local"): store}
    async with Server(stores=stores, ssh_port=None, http_port=None):
        sandbox = store.sandbox_builder
        assert sandbox is not None
        sandbox.recursive = cast("RecursiveNix", _Servers())
        with entered(Session(serves=lambda: JOB)):
            await sandbox.build_derivation(_request())
    assert servers == [("server", JOB, store.engine)]
