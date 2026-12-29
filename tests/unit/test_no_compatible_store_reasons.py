"""The scheduler refuses a build no store can run with each reason that applies.

`reject` (`derivation-building-goal.cc:289`) adds a block for a platform mismatch and another for missing
system features, so a derivation with both prints both. Measured with Nix 2.35.3 on a `riscv64-none`
derivation that requires `parity-missing`. nixidae/nixidae#1216.
"""

from __future__ import annotations

import re
from typing import Any, cast

import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd.build_queue import BuildQueue
from pynixd.builders import Builder
from pynixd.placement import StartFailure
from pynixd.serde import BasicDerivation, BuildDerivationRequest, BuildMode, BuildResultStatus
from pynixd.system_features import with_terms
from pynixd.terms import NO_TERMS, Terms
from pynixd_store.store_path import StorePath
from tests._conftest.placement import FakeStore, FixedRanking, Spawned, fake_placer

ANSI = re.compile(r"\x1b\[[0-9;]*m")
DRV = StorePath("/nix/store/00000000000000000000000000000001-probe.drv")


def _store(name: str, feature_matrix: dict[str, set[str]]) -> FakeStore:
    store = FakeStore(StoreId(name))
    store.feature_matrix = feature_matrix
    return store


async def _refusal(
    platform: str,
    features: set[str],
    *,
    asked: frozenset[str] = frozenset(),
    terms: Terms = NO_TERMS,
    offers: set[str] | None = None,
) -> list[str]:
    queue = BuildQueue()
    plain = BuildDerivationRequest(
        drv_path=DRV, derivation=BasicDerivation(platform=platform, builder="/bin/sh"), build_mode=BuildMode.NORMAL
    )
    build_id, answer = await queue.enqueue(with_terms(plain, terms))
    a = _store("a", {"x86_64-linux": offers or {"kvm"}})
    b = _store("b", {"aarch64-linux": {"big-parallel"}})
    b.asked_systems = asked
    # As the scheduler gives them: a store's builder answers for it.
    stores: dict[StoreId, Any] = {s.store_id: Builder(cast("Any", s), cast("Any", s)) for s in (a, b)}
    placer = fake_placer(queue, FixedRanking.of(), Spawned(), stores=stores)

    await placer._fail_no_compatible_store(queue.by_id[build_id], features)  # noqa: SLF001 -- the refusal is the unit

    result = answer.result().result
    assert result.status == BuildResultStatus.INPUT_REJECTED
    return ANSI.sub("", str(result.error_msg)).splitlines()


@pytest.mark.anyio
async def test_a_foreign_build_that_lacks_features_names_both_reasons() -> None:
    lines = await _refusal("riscv64-none", {"parity-missing"})

    assert lines == [
        f"Cannot build '{DRV}'.",
        "Reason: platform mismatch",
        "Required system: 'riscv64-none'",
        "Current system: 'aarch64-linux, x86_64-linux'",
        "Reason: missing system features",
        "Required features: {parity-missing}",
        "Available features: {big-parallel, kvm}",
    ]


@pytest.mark.anyio
async def test_a_foreign_build_with_features_a_store_has_names_the_platform_alone() -> None:
    lines = await _refusal("riscv64-none", {"kvm"})

    assert [line for line in lines if line.startswith("Reason:")] == ["Reason: platform mismatch"]


HINT = (
    "Hint: pynixd did not ask b about i686-linux. If such a store builds it, name the system in its 'systems' setting"
)


@pytest.mark.anyio
async def test_a_system_that_a_probe_left_out_gets_a_hint() -> None:
    """Store b names no systems, so a probe asked it about the common ones alone. nixidae/nixidae#2293."""
    asked = frozenset({"x86_64-linux", "aarch64-linux"})
    lines = await _refusal("i686-linux", set(), asked=asked)

    assert lines[1:] == [
        "Reason: platform mismatch",
        "Required system: 'i686-linux'",
        "Current system: 'aarch64-linux, x86_64-linux'",
        HINT,
    ]
    assert HINT not in await _refusal("i686-linux", set(), asked=asked | {"i686-linux"})


@pytest.mark.anyio
async def test_a_check_names_the_local_store_alone() -> None:
    """A check builds only on the local store, so a remote's system is no answer. nixidae/nixidae#1617."""
    queue = BuildQueue()
    build_id, answer = await queue.enqueue(
        BuildDerivationRequest(
            drv_path=DRV,
            derivation=BasicDerivation(platform="x86_64-linux", builder="/bin/sh"),
            build_mode=BuildMode.CHECK,
        )
    )
    local = _store("local", {"aarch64-linux": {"kvm"}})
    local.systems = {"aarch64-linux"}
    remote = _store("remote", {"x86_64-linux": {"kvm", "uid-range"}})
    stores = {local.store_id: local, remote.store_id: remote}
    spawned = Spawned()
    placer = fake_placer(queue, FixedRanking.of(remote), spawned, local=local, stores=stores)

    await placer.assign([queue.by_id[build_id]], {})

    assert spawned.stores == []
    lines = ANSI.sub("", str(answer.result().result.error_msg)).splitlines()
    assert lines[1:] == [
        "Reason: platform mismatch",
        "Required system: 'x86_64-linux'",
        "Current system: 'aarch64-linux'",
    ]


@pytest.mark.anyio
async def test_a_build_only_a_failed_store_could_take_names_its_start_error() -> None:
    """A store whose start failed takes no build; the refusal says why that store is gone. nixidae/nixidae#1572."""
    queue = BuildQueue()
    build_id, answer = await queue.enqueue(
        BuildDerivationRequest(
            drv_path=DRV,
            derivation=BasicDerivation(platform="x86_64-linux", builder="/bin/sh"),
            build_mode=BuildMode.NORMAL,
        )
    )
    local = _store("local", {"aarch64-linux": set()})
    local.systems = {"aarch64-linux"}
    pods = FakeStore(StoreId("pods"), mandatory_features=frozenset({"pod"}))
    other = FakeStore(StoreId("other"), mandatory_features=frozenset({"kvm"}))
    failures = {
        pods.store_id: StartFailure(pods, "managed nix daemon exited"),
        other.store_id: StartFailure(other, "not this one"),
    }
    placer = fake_placer(queue, FixedRanking.of(), Spawned(), local=local, start_failures=failures)

    await placer._fail_no_compatible_store(queue.by_id[build_id], {"pod"})  # noqa: SLF001 -- the refusal is the unit

    lines = ANSI.sub("", str(answer.result().result.error_msg)).splitlines()
    assert lines[-1] == "Store 'pods' can build it, but failed to start: managed nix daemon exited"
    assert not [line for line in lines if "not this one" in line]


@pytest.mark.anyio
async def test_a_native_build_that_lacks_features_names_the_features_of_its_system() -> None:
    lines = await _refusal("x86_64-linux", {"big-parallel"})

    assert lines[1:] == [
        "Reason: missing system features",
        "Required features: {big-parallel}",
        "Available features: {kvm}",
    ]


@pytest.mark.anyio
async def test_a_memory_limit_that_no_store_can_hold_is_named_as_the_rules() -> None:
    """The feature is pynixd's own name: nobody finds it in the derivation."""
    lines = await _refusal("x86_64-linux", {"pynixd-memory-limit"}, terms=Terms(memory=16 << 30))

    assert "A rule gives the build a memory limit of 16 GiB, and no such store can do that" in lines


@pytest.mark.anyio
async def test_a_plugin_that_no_store_has_names_the_setting() -> None:
    asked = {"marking", "pynixd-rule-plugins"}
    said = "\n".join(await _refusal("x86_64-linux", asked, terms=Terms(plugins=("marking",)), offers={"marking"}))

    assert "A rule gives the build the plugin 'marking', and no such store can do that" in said
    assert "'derivation_plugins'" in said


@pytest.mark.anyio
async def test_a_feature_that_no_derivation_can_ask_for_is_not_offered_in_the_error() -> None:
    lines = await _refusal("x86_64-linux", {"missing"}, offers={"kvm", "pynixd-memory-limit"})

    assert lines[-1] == "Available features: {kvm}"
