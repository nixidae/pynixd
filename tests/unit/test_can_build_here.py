"""Whether the local store could ever build a derivation: the policy that lets its inputs wait.

``docs/design/deferred-inputs.md``: an input goal answers a served output without importing it only when its
parent cannot build on the local store. That is a capability of the store, the same platform and feature test
placement makes, and nothing about the queue or the store's health. nixidae/nixidae#2022.
"""

from __future__ import annotations

import pytest

from nix_daemon_protocol.ids import LOCAL_STORE_ID
from pynixd.allocator import can_build_here, can_build_locally
from pynixd.serde import BasicDerivation
from pynixd.system_features import effective_required_features
from tests._conftest.placement import FakeStore

X86 = "x86_64-linux"
ARM = "aarch64-linux"


def _drv(platform: str, features: str = "") -> tuple[str, set[str]]:
    """The platform and the effective features of such a derivation, as the goal hands them on."""
    env = {"requiredSystemFeatures": features} if features else {}
    drv = BasicDerivation(platform=platform, builder="/bin/sh", env=env)
    return drv.platform, effective_required_features(drv)


@pytest.mark.parametrize(
    ("platform", "features", "external", "expected"),
    [
        (X86, "", frozenset(), True),
        (ARM, "", frozenset(), False),
        (ARM, "", frozenset({ARM}), True),
    ],
)
def test_the_local_store_builds_what_its_platform_allows(
    platform: str, features: str, external: frozenset[str], expected: bool
) -> None:
    local = FakeStore(LOCAL_STORE_ID, systems={X86})

    assert can_build_here(*_drv(platform, features), local, external) is expected


@pytest.mark.parametrize(("features", "expected"), [("kvm", True), ("", False)])
def test_the_derivation_s_features_reach_the_store(features: str, expected: bool) -> None:
    local = FakeStore(LOCAL_STORE_ID, mandatory_features=frozenset({"kvm"}))

    assert can_build_here(*_drv(X86, features), local, frozenset()) is expected


def test_without_a_local_builder_nothing_builds_here() -> None:
    assert not can_build_here(*_drv(X86), None, frozenset())


class _External:
    """The external builders' systems, counting the reads: each one reads the Nix configuration."""

    def __init__(self, systems: frozenset[str]) -> None:
        self.systems = systems
        self.asked = 0

    async def __call__(self) -> frozenset[str]:
        self.asked += 1
        return self.systems


@pytest.mark.anyio
async def test_a_derivation_the_local_store_builds_costs_no_configuration_read() -> None:
    """Every derivation with inputs asks; the usual one must not pay for the external builders' lookup."""
    external = _External(frozenset())

    assert await can_build_locally(*_drv(X86), FakeStore(LOCAL_STORE_ID, systems={X86}), external)
    assert external.asked == 0


@pytest.mark.anyio
async def test_an_external_builder_takes_what_the_local_store_cannot() -> None:
    external = _External(frozenset({ARM}))

    assert await can_build_locally(*_drv(ARM), FakeStore(LOCAL_STORE_ID, systems={X86}), external)
    assert external.asked == 1
