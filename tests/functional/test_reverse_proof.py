"""Central takes a reverse builder's capabilities from what the builder proved (nixidae/nixidae#1726).

The builder's pynixd probes its own sandbox before it dials, and its handshake
carries the proof. Central adopts the systems, built and software features
from it. Labels come from the registration as well, so a pool's ticket label
survives the adoption.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import anyio
import pytest
from structlog.testing import capture_logs

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.config import PynixdSettings, ReverseAcceptorSettings, ReverseInitiatorSettings
from pynixd.store import DaemonStore, local_store_for
from tests._conftest.nix_config import for_test_store
from tests.conftest import make_test_spec
from tests.functional.test_reverse_store import _controller_without_local_builds, _keypair

if TYPE_CHECKING:
    from pathlib import Path

    from pynixd.config import LocalSocketStoreSpec
    from pynixd.store.base import Store

POOL_LABEL = "proof-pool-label"
"""A label only the registration names, as a provisioner's ticket does."""


def _builder_spec(tmp_path: Path, **settings: object) -> LocalSocketStoreSpec:
    """A builder's store with no daemon, which proves its sandbox. *settings* are its own nix.conf's."""
    nix_config = for_test_store(substituters=(), experimental_features=("nix-command",))
    nix_config.sandbox = "true"
    nix_config.system_features = ["big-parallel", "uid-range"]
    for name, value in settings.items():
        setattr(nix_config, name, value)
    spec = make_test_spec(store_id="local", store_path=tmp_path / "builder-store", nix_config=nix_config, daemon=False)
    spec.extra_env = {**(spec.extra_env or {}), "NIX_CONFIG": nix_config.to_nix_conf()}
    return spec


def _builder_settings(
    tmp_path: Path,
    port: int,
    key: Path,
    store_id: str,
    declared: tuple[str, ...] = ("big-parallel", "uid-range", POOL_LABEL),
) -> PynixdSettings:
    return PynixdSettings(
        ssh_port=None,
        unix_path=tmp_path / "builder.sock",
        reverse_acceptor=ReverseAcceptorSettings(enabled=False, authorized_builder_keys=None),
        reverse_initiator=ReverseInitiatorSettings(
            enabled=True,
            acceptor_host="127.0.0.1",
            acceptor_port=port,
            store_id=store_id,
            system_features=list(declared),
            server_host_key_paths=[key],
            reconnect_min_delay=0.1,
            reconnect_max_delay=1.0,
        ),
    )


async def test_central_adopts_what_the_builder_proved(tmp_path: Path) -> None:
    builder_id = StoreId("proving-builder")
    key, pub = _keypair(tmp_path, "builder")
    ctrl_settings, ctrl_local = _controller_without_local_builds(tmp_path, pub)
    async with Server(stores={StoreId("local"): ctrl_local}, settings=ctrl_settings) as controller:
        assert controller.reverse_acceptor is not None
        port = controller.reverse_acceptor.get_port()
        builder_local = local_store_for(_builder_spec(tmp_path))
        stores: dict[StoreId, Store] = {StoreId("local"): builder_local}
        async with Server(stores=stores, settings=_builder_settings(tmp_path, port, key, builder_id)):
            proof = builder_local.feature_matrix
            assert proof, "the builder's sandbox builds its own system"
            with anyio.fail_after(10):
                while builder_id not in controller.stores:
                    await anyio.sleep(0.1)
            store = controller.stores[builder_id]
            assert isinstance(store, DaemonStore)
            assert store.feature_matrix == {system: features | {POOL_LABEL} for system, features in proof.items()}, (
                "the proof, and the registration's label"
            )
            for system, features in proof.items():
                if "uid-range" not in features:
                    assert not store.supports_derivation(system, {"uid-range"}), "declared, and not proven"


@pytest.mark.parametrize("declared", [(), (POOL_LABEL,)], ids=["no-labels", "labels"])
async def test_a_builder_that_proved_nothing_is_not_admitted(tmp_path: Path, declared: tuple[str, ...]) -> None:
    """The sandbox fails as it sets up, as sg1's pynixd-0 did (#1541): the builder registers no system."""
    builder_id = StoreId("unproven-builder")
    key, pub = _keypair(tmp_path, "builder")
    ctrl_settings, ctrl_local = _controller_without_local_builds(tmp_path, pub)
    with capture_logs() as logs:
        async with Server(stores={StoreId("local"): ctrl_local}, settings=ctrl_settings) as controller:
            assert controller.reverse_acceptor is not None
            port = controller.reverse_acceptor.get_port()
            spec = _builder_spec(tmp_path, sandbox_paths=["/probe-missing=/nonexistent-probe-path"])
            stores: dict[StoreId, Store] = {StoreId("local"): local_store_for(spec)}
            async with Server(stores=stores, settings=_builder_settings(tmp_path, port, key, builder_id, declared)):
                with anyio.move_on_after(10) as waited:
                    while builder_id not in controller.stores and not any(
                        entry["event"] == "reverse_builder_refused" for entry in logs
                    ):
                        await anyio.sleep(0.1)
                if waited.cancelled_caught:
                    failed = [entry for entry in logs if entry["event"].endswith("_failed")]
                    pytest.fail(f"neither admitted nor refused: {failed}")
                if builder_id in controller.stores:
                    pytest.fail("a builder that proved no system was admitted, and takes every build")
