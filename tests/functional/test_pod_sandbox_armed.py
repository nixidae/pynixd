"""A build pod's store builds with what central planned: `pod_build.arm` reaches the store's sandbox builder.

A nested pod's service forwards to central. The provisioning-kubernetes phases that would show both fail on main as
well (nixidae/nixidae#1860).
"""

from __future__ import annotations

from typing import TYPE_CHECKING, cast

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.build_job import Job
from pynixd.config import ScheduleMode
from pynixd.pod_build import arm, nest
from pynixd.provisioning.ticket import JoinTicket
from pynixd.serde import BasicDerivation, BuildDerivationRequest, BuildMode, DerivationOutput
from pynixd.service import Forward, served
from pynixd.store import local_store_for
from pynixd.store.base import get_current_system
from pynixd_store.builder.settings import BuildSettings
from pynixd_store.store_path import StorePath
from tests._conftest.config import TEST_OP_ROUTES
from tests.conftest import make_test_spec

if TYPE_CHECKING:
    from pathlib import Path

    from pynixd.store.abilities import BuildingStore

NAME = "pod-sandbox-armed"
OUT = f"/nix/store/{'1' * 32}-{NAME}"
_TICKET = JoinTicket(token="t", acceptor_host="central", acceptor_port=2235, controller_key="ssh-ed25519 AAAA")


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


async def test_the_pod_s_sandbox_builds_with_central_s_plan(tmp_path: Path) -> None:
    store = local_store_for(
        make_test_spec(
            store_id="local",
            store_path=tmp_path / "pod",
            no_probe=True,
            daemon=False,
            op_routes={op: "pynixd" for op in TEST_OP_ROUTES},
        )
    )
    async with Server(
        stores={StoreId("local"): store},
        unix_path=tmp_path / "s.sock",
        ssh_port=None,
        http_port=None,
        schedule_mode=ScheduleMode.proxy,
    ):
        sandbox = store.sandbox_builder
        assert sandbox is not None
        arm(sandbox, Job(ticket=_TICKET, build_cores=7), None)
        settings = await sandbox.local_build_settings(_request(), None)
        assert isinstance(settings, BuildSettings), settings
        assert settings.build_cores == 7
        assert not sandbox.sandbox.builder_server


async def test_a_nested_pod_s_service_forwards_to_central_and_its_sandbox_serves_recursive_builds(
    tmp_path: Path,
) -> None:
    """`pod_build.nest`: the fronts' service, and so each recursive-nix build's, forwards its builds to central."""
    store = local_store_for(
        make_test_spec(
            store_id="local",
            store_path=tmp_path / "pod",
            no_probe=True,
            daemon=False,
            op_routes={op: "pynixd" for op in TEST_OP_ROUTES},
        )
    )
    central = cast("BuildingStore", object())
    async with Server(
        stores={StoreId("local"): store},
        unix_path=tmp_path / "s.sock",
        ssh_port=None,
        http_port=None,
        schedule_mode=ScheduleMode.proxy,
    ) as server:
        sandbox = store.sandbox_builder
        assert sandbox is not None
        recursive = nest(server.ctx, sandbox, central)
        arm(sandbox, Job(ticket=_TICKET), recursive)
        service = served(server.ctx)
        assert sandbox.recursive is recursive
        assert sandbox.sandbox.builder_server
        assert recursive.instance_service.builds is service.builds
    assert isinstance(service.builds, Forward)
    assert service.builds.daemon is central
    assert service.builds.served is store
    assert service.store is store
