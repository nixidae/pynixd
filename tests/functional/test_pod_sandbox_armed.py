"""A build pod's store builds with what central planned: `pod_build.arm` reaches the store's sandbox builder.

The provisioning-kubernetes phases that would show it fail on main as well (nixidae/nixidae#1860).
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.build_job import Job
from pynixd.config import ScheduleMode
from pynixd.pod_build import arm
from pynixd.provisioning.ticket import JoinTicket
from pynixd.serde import BasicDerivation, BuildDerivationRequest, BuildMode, DerivationOutput
from pynixd.store import LocalDBStore
from pynixd.store.base import get_current_system
from pynixd_store.builder.settings import BuildSettings
from pynixd_store.store_path import StorePath
from tests._conftest.config import TEST_OP_ROUTES
from tests.conftest import make_test_spec

if TYPE_CHECKING:
    from pathlib import Path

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
    store = LocalDBStore(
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
        arm(store, Job(ticket=_TICKET, build_cores=7), None)
        sandbox = store.sandbox_builder
        assert sandbox is not None
        settings = await sandbox.local_build_settings(_request(), None)
        assert isinstance(settings, BuildSettings), settings
        assert settings.build_cores == 7
        assert not sandbox.sandbox.builder_server
