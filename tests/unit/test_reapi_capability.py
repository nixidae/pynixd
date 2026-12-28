"""Which sandbox takes a `reapi` build (nixidae/nixidae#1599).

pynixd's own server is one source of the Remote Execution API. A machine can be another: `nix/buildbarn/module.nix`
declares `reapi` in nix.conf and gives the sandbox Buildbarn's socket. `tests.buildbarn` builds through that socket.
"""

from __future__ import annotations

from pynixd.store.sandbox_builder import build_settings
from pynixd_store.builder.capabilities import RUNNER, Sandbox, offered, refusal, shape_refusal
from pynixd_store.builder.settings import BuildSettings
from pynixd_store.drv_parser import REAPI

SANDBOX = Sandbox("pynixd's sandbox", builder_server=False)


def _settings(features: list[str]) -> BuildSettings:
    config = {"system": {"value": "x86_64-linux"}, "system-features": {"value": features}}
    return build_settings(config, None, enforce_sandbox=False)


def test_the_store_offers_the_reapi_that_nix_conf_declares() -> None:
    assert REAPI in offered(_settings(["benchmark", REAPI]), SANDBOX)


def test_the_store_refuses_reapi_that_nix_conf_does_not_declare() -> None:
    settings = _settings(["benchmark"])
    assert REAPI not in offered(settings, SANDBOX)
    assert refusal(REAPI, settings, SANDBOX) == "nix.conf grants no 'reapi'"


def test_the_runner_container_refuses_reapi() -> None:
    assert shape_refusal(REAPI, RUNNER) == "the runner container has no socket for the Remote Execution API"
