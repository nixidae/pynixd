"""How many builds prove a sandbox, and what a probe that does not end leaves (nixidae/nixidae#2351).

A start waits for the probes before it opens a port. One build per system and per feature on each system was 12, and
on a busy machine every one ran into its time limit: the store then offered nothing until its next start.
"""

from __future__ import annotations

import sys
from dataclasses import replace
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import anyio
import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd.config import LocalSocketStoreSpec
from pynixd.store import engine_store, local_store_for, sandbox_builder
from pynixd.store.sandbox_builder import build_settings
from pynixd.store.sandbox_proof import Answer, Proof, SandboxProbes
from pynixd_store.builder.capabilities import MEMORY_LIMIT_FEATURE

if TYPE_CHECKING:
    from pynixd.store.engine_store import EngineStore
    from pynixd_store.builder.settings import BuildSettings

NATIVE = "x86_64-linux"
LEVELS = [f"x86_64-v{level}-linux" for level in (1, 2, 3, 4)]
SYSTEMS = {NATIVE, "i686-linux", *LEVELS}

pytestmark = pytest.mark.skipif(not sys.platform.startswith("linux"), reason="a Mac probes each system")


@pytest.fixture(autouse=True)
def _x86_64(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("platform.machine", lambda: "x86_64")


def _settings(platforms: list[str], external: tuple[str, ...] = ()) -> BuildSettings:
    config: dict[str, object] = {"system": {"value": NATIVE}, "extra-platforms": {"value": platforms}}
    if external:
        config["external-builders"] = {"value": [{"systems": list(external), "program": "/bin/emulator", "args": []}]}
    return build_settings(config, None, enforce_sandbox=False)


class Sandbox:
    """Answers each probe by its system and feature: ``None`` for one in *hangs*, a refusal for one in *refuses*."""

    def __init__(self) -> None:
        self.asked: list[tuple[str, str]] = []
        self.hangs: set[tuple[str, str]] = set()
        self.refuses: set[tuple[str, str]] = set()

    async def build(
        self, name: str, system: str, required: str, _args: list[str], _env: dict[str, str] | None = None
    ) -> Answer | None:
        self.asked.append((system, required))
        if (system, required) in self.hangs:
            return None
        return name, (system, required) not in self.refuses, ""


async def test_three_builds_prove_six_systems_with_kvm() -> None:
    sandbox = Sandbox()
    proof = await SandboxProbes("local", sandbox.build).run(_settings(["i686-linux", *LEVELS]), {"kvm"})
    assert sorted(sandbox.asked) == [("i686-linux", ""), (NATIVE, ""), (NATIVE, "kvm")]
    assert proof == Proof({system: {"kvm"} for system in SYSTEMS}, complete=True)


async def test_a_refusal_is_the_answer_of_every_system_that_builds_the_same_way() -> None:
    sandbox = Sandbox()
    sandbox.refuses = {(NATIVE, "")}
    proof = await SandboxProbes("local", sandbox.build).run(_settings(["i686-linux", *LEVELS]), {"kvm"})
    assert proof == Proof({"i686-linux": {"kvm"}}, complete=True)


async def test_an_external_builder_proves_its_own_system() -> None:
    sandbox = Sandbox()
    sandbox.refuses = {("aarch64-linux", "kvm")}
    settings = _settings(["aarch64-linux", *LEVELS], external=("aarch64-linux",))
    proof = await SandboxProbes("local", sandbox.build).run(settings, {"kvm"})
    assert ("aarch64-linux", "") in sandbox.asked
    assert proof.matrix["aarch64-linux"] == set(), "its program has no /dev/kvm"
    assert proof.matrix[LEVELS[0]] == {"kvm"}


async def test_a_second_run_builds_only_what_had_no_answer() -> None:
    sandbox = Sandbox()
    sandbox.hangs = {(NATIVE, ""), (NATIVE, "kvm")}
    sandbox.refuses = {("i686-linux", "")}
    probes = SandboxProbes("local", sandbox.build)
    settings = _settings(["i686-linux"])
    assert await probes.run(settings, {"kvm"}) == Proof({}, complete=False)
    sandbox.asked.clear()
    sandbox.hangs.clear()
    assert await probes.run(settings, {"kvm"}) == Proof({NATIVE: {"kvm"}}, complete=True)
    assert sorted(sandbox.asked) == [(NATIVE, ""), (NATIVE, "kvm")]


def _store() -> EngineStore:
    return local_store_for(LocalSocketStoreSpec(store_id=StoreId("local"), store_path=Path("/s")))


async def test_a_probe_that_does_not_end_is_no_refusal(monkeypatch: pytest.MonkeyPatch) -> None:
    sandbox = _store().sandbox_builder
    assert sandbox is not None

    async def hang(*_args: object) -> None:
        await anyio.sleep_forever()

    monkeypatch.setattr(sandbox_builder, "_PROBE_SECONDS", 0.01)
    monkeypatch.setattr(sandbox, "session_build_settings", hang)
    assert await sandbox._send_probe("probe-system", NATIVE, "", ["-c", "true"]) is None


async def test_a_store_offers_what_a_later_probe_proves(monkeypatch: pytest.MonkeyPatch) -> None:
    """The first probes time out, as two starts at once on one busy CPU did: no peer may take that as a proof."""
    store = _store()
    monkeypatch.setattr(store.host, "_probe", True)
    monkeypatch.setattr(engine_store, "_PROVE_AGAIN_SECONDS", 0)
    sandbox = store.sandbox_builder
    assert sandbox is not None
    proofs = [Proof({}, complete=False), Proof({}, complete=False), Proof({NATIVE: {"kvm"}}, complete=True)]

    async def probe() -> Proof:
        return proofs.pop(0)

    monkeypatch.setattr(sandbox, "probe", probe)
    passes: list[dict[str, set[str]]] = []
    store.host.on_capacity = lambda: passes.append(store.feature_matrix)

    await store._prove(sandbox)
    assert store.feature_matrix == {}
    assert store.proven_feature_matrix is None

    await store._prove_later(sandbox)
    assert store.proven_feature_matrix == {NATIVE: {"kvm"}}
    assert passes == [{NATIVE: {"kvm"}}], "one scheduling pass, when the matrix changed"
    assert not proofs


@pytest.mark.parametrize(
    ("cgroups", "in_a_vm", "offered"), [(True, False, True), (False, False, False), (True, True, False)]
)
async def test_only_a_sandbox_with_cgroups_offers_a_memory_limit(
    monkeypatch: pytest.MonkeyPatch, cgroups: bool, in_a_vm: bool, offered: bool
) -> None:
    """Whatever ``system-features`` in nix.conf says."""
    monkeypatch.setattr(sandbox_builder, "limits_memory", lambda: cgroups)
    sandbox = _store().sandbox_builder
    assert sandbox is not None
    if in_a_vm:
        cast("Any", sandbox).build_vm = object()
    settings = replace(_settings([]), system_features=frozenset({"big", MEMORY_LIMIT_FEATURE}))

    said = sandbox._with_own_settings(settings).system_features  # noqa: SLF001 -- what the matrix is made of

    assert (MEMORY_LIMIT_FEATURE in said) is offered
    assert "big" in said


@pytest.mark.parametrize("cgroups", [True, False])
async def test_a_store_whose_settings_name_its_features_still_offers_a_memory_limit(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, cgroups: bool
) -> None:
    """Such a store proves nothing at its start, and settings cannot say whether it holds a term."""
    monkeypatch.setattr(sandbox_builder, "limits_memory", lambda: cgroups)
    store = local_store_for(
        LocalSocketStoreSpec(
            store_id=StoreId("local"),
            store_path=tmp_path / "s",
            systems={NATIVE},
            system_features={"big"} if cgroups else {"big", MEMORY_LIMIT_FEATURE},
        )
    )
    async with store:
        assert store.feature_matrix == {NATIVE: {"big", MEMORY_LIMIT_FEATURE} if cgroups else {"big"}}
