"""A store advertises a feature exactly when its sandbox takes a build that needs it (nixidae/nixidae#1726).

The advertisement is what the store's probe proved (`SandboxBuilder.probe`). The
refusal is the build path itself (`own_build_derivation`). Both read one
function, so the two cannot disagree: a store advertised `recursive-nix` while
its sandbox had no server for the builder, and failed each such build.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.serde import BuildDerivationRequest, DerivationOutput
from pynixd.store import local_store_for
from pynixd.store.base import get_current_system
from pynixd.store.probe import ACCEPTED, probe_request
from pynixd_store.builder.env import hash_placeholder
from pynixd_store.drv_parser import BUILDER_RPC
from tests._conftest.nix_config import for_test_store
from tests.conftest import make_test_spec

if TYPE_CHECKING:
    from pathlib import Path

    from pynixd.config import LocalSocketStoreSpec
    from pynixd.serde import BuildDerivationResponse
    from pynixd.store.base import Store

SWITCHES = [
    (),
    ("ca-derivations",),
    ("recursive-nix",),
    ("ca-derivations", "dynamic-derivations"),
    ("ca-derivations", "recursive-nix", "dynamic-derivations"),
]
"""Experimental features of the store's own nix.conf: each switches on one software feature."""


def _needs(feature: str, system: str) -> BuildDerivationRequest:
    """A derivation that needs *feature*. A `builder-rpc-v0` builder must have floating outputs."""
    request = probe_request(f"needs-{feature}", system, feature, ["-c", "echo > $out"])
    return _floating(request) if feature == BUILDER_RPC else request


def _floating(request: BuildDerivationRequest) -> BuildDerivationRequest:
    """*request* with a floating output: it needs `ca-derivations` without naming it."""
    drv = request.derivation
    env = drv.env | {"out": hash_placeholder("out"), "__contentAddressed": "1"}
    env |= {"outputHashMode": "recursive", "outputHashAlgo": "sha256"}
    outputs = {"out": DerivationOutput(path="", method="r:sha256")}
    return request.model_copy(update={"derivation": drv.model_copy(update={"env": env, "outputs": outputs})})


def _took(response: BuildDerivationResponse | None) -> bool:
    """Whether the sandbox built it, and did not refuse it.

    The builder here has no `nix` to submit an output with, so a `builder-rpc-v0` build that ran ends with that.
    """
    if response is None:
        return False
    result = response.result
    return result.status in ACCEPTED or "failed to submit output path" in result.error_msg


@pytest.mark.parametrize("switches", SWITCHES, ids=lambda s: "+".join(s) or "none")
async def test_a_store_advertises_what_its_sandbox_takes(tmp_path: Path, switches: tuple[str, ...]) -> None:
    """`local` is the server's own store, which serves recursive builds. `other` has no server for a builder."""
    stores = {StoreId(name): local_store_for(_spec(tmp_path, name, switches)) for name in ("local", "other")}
    served: dict[StoreId, Store] = dict(stores)
    async with Server(stores=served, unix_path=tmp_path / "pynixd.sock", ssh_port=None, http_port=None) as server:
        if server.ctx.scheduler is not None and server.ctx.scheduler.stores_opened is not None:
            await server.ctx.scheduler.stores_opened.wait()
        system = get_current_system()
        for store_id, store in stores.items():
            advertised = store.daemon_client.feature_matrix[system]
            for feature in ("ca-derivations", "recursive-nix", BUILDER_RPC):
                response = await store.own_build_derivation(_needs(feature, system))
                assert _took(response) == (feature in advertised), (store_id, feature, sorted(advertised), response)
            floating = _floating(probe_request("floating", system, "", ["-c", "echo > $out"]))
            response = await store.own_build_derivation(floating)
            assert _took(response) == ("ca-derivations" in advertised), (store_id, sorted(advertised), response)


def _spec(tmp_path: Path, name: str, switches: tuple[str, ...]) -> LocalSocketStoreSpec:
    """A store with no daemon whose nix.conf sets exactly *switches*, and declares `recursive-nix` regardless.

    The spec's `NIX_CONFIG` adds `extra-experimental-features` to the host's, so it never turns one off.
    """
    nix_config = for_test_store(substituters=(), experimental_features=("nix-command", *switches))
    nix_config.sandbox = "true"
    nix_config.system_features = ["benchmark", "big-parallel", "nixos-test", "recursive-nix", "uid-range"]
    spec = make_test_spec(store_id=name, store_path=tmp_path / name, nix_config=nix_config, managed=True)
    spec.extra_env = {**(spec.extra_env or {}), "NIX_CONFIG": nix_config.to_nix_conf()}
    return spec
