"""pynixd signs the build-trace entry of what it had built on another machine, as Nix signs those of its own builds."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, cast

import pytest

from nix_daemon_protocol.constants import FEATURE_REALISATION_WITH_PATH
from nix_daemon_protocol.ids import StoreId
from nix_daemon_protocol.signature import Signature
from pynixd.build_queue import BuildQueue
from pynixd.serde import BuildDerivationResponse, BuildResultStatus, DerivationOutput, DrvOutput, Realisation
from pynixd.signer import Signer
from pynixd_store.signing import (
    PublicKey,
    SecretKey,
    hash_keyed_realisation_fingerprint,
    realisation_fingerprint,
    verified,
)
from pynixd_store.store_path import StorePath
from tests._conftest.execution import (
    SIGNATURE,
    FakeLocal,
    FakeRoots,
    FakeSandbox,
    Streamed,
    answering,
    fake_executor,
    request,
    sandbox_settings,
)
from tests._conftest.placement import FakeStore
from tests._conftest.probe import info

if TYPE_CHECKING:
    from pathlib import Path

    from pynixd.build_queue import QueuedBuild

BUILDER = StoreId("builder")
OUT = f"/nix/store/{'a' * 32}-made"
OTHER = f"/nix/store/{'b' * 32}-made"
DRV = StorePath(f"/nix/store/{'c' * 32}-made.drv")
FLOATING = DerivationOutput(path="", method="r:sha256", hash_digest="")
ENTRY = Realisation(id=DrvOutput(f"sha256:{'1' * 64}!out"), out_path=StorePath(OUT))
STRANGER = Signature("stranger:AAAA")


@dataclass
class _Shape:
    """A store that keeps its build trace in the shape of its Nix."""

    features: frozenset[str] = frozenset()


@pytest.mark.anyio
@pytest.mark.parametrize("by_path", [True, False])
async def test_the_signature_is_in_the_shape_that_the_store_keeps(tmp_path: Path, by_path: bool) -> None:
    key, file = SecretKey.generate("k"), tmp_path / "key"
    file.write_text(key.to_string())

    async def key_files() -> list[str]:
        return [str(file)]

    store = _Shape(frozenset({FEATURE_REALISATION_WITH_PATH}) if by_path else frozenset())
    signer = Signer(cast("Any", store), key_files, sign_added_paths=False)

    [signed] = await signer.sign_built([ENTRY], DRV)

    public = {key.name: PublicKey.parse(key.public_key_string())}
    name = StorePath(OUT).name
    fingerprints = {
        True: realisation_fingerprint(DRV.name, "out", name),
        False: hash_keyed_realisation_fingerprint(f"sha256:{'1' * 64}", "out", name),
    }
    assert verified(fingerprints[by_path].encode(), signed.signatures, public)
    assert not verified(fingerprints[not by_path].encode(), signed.signatures, public)


@dataclass
class _World:
    local: FakeLocal = field(default_factory=FakeLocal)
    here: FakeSandbox = field(default_factory=FakeSandbox)
    store: FakeStore = field(default_factory=lambda: FakeStore(BUILDER))
    queue: BuildQueue = field(default_factory=BuildQueue)

    async def build(
        self,
        *,
        status: BuildResultStatus = BuildResultStatus.BUILT,
        output: DerivationOutput | None = None,
        sandboxed: bool = False,
        left_unvouched: bool = False,
        env: dict[str, str] | None = None,
    ) -> QueuedBuild:
        """Build `OUT` on the builder, or *sandboxed* in another store of this machine, and pull it here."""
        answer = self.store.conn.answer = answering(status, realised=OUT if output is FLOATING else None)
        stream = Streamed()
        stream.before = lambda: self.local.infos.append(info(OUT))
        asked = request("x")
        asked.derivation.outputs["out"] = output or DerivationOutput(path=OUT)
        asked.derivation.env.update(env or {})
        build_id, _ = await self.queue.enqueue(asked)
        build = self.queue.by_id[build_id]
        executor = fake_executor(self.queue, {BUILDER: self.store}, local=self.local, here=self.here, stream=stream)
        executor.ca_derivations = lambda: True
        if left_unvouched:
            resp = await answer(cast("Any", None))
            self.local.infos.append(info(OUT))
            build.left_unvouched = frozenset({StorePath(OUT)})
            await executor.record_the_build_trace(build, resp, ours=True)
        elif sandboxed:

            async def built() -> BuildDerivationResponse:
                made: BuildDerivationResponse = await answer(cast("Any", None))
                return made

            sandbox = FakeSandbox(store_id=BUILDER, build=built)
            await executor.build_in_sandbox(build, self.store, sandbox, sandbox_settings(), FakeRoots())
        else:
            await executor.run(build, self.store)
        return build

    def entry(self) -> Realisation:
        [entry] = self.local.realisations.values()
        assert str(entry.out_path) == OUT
        return entry


@pytest.mark.anyio
async def test_a_build_on_a_builder_leaves_a_signed_entry() -> None:
    world = _World()
    await world.build()
    assert world.entry().signatures == [SIGNATURE]


@pytest.mark.anyio
async def test_a_client_s_own_builder_gets_no_signature() -> None:
    world = _World()
    world.store.session_only = True
    await world.build()
    assert world.entry().signatures == []


@pytest.mark.anyio
async def test_an_output_that_pynixd_does_not_answer_for_gets_no_signature() -> None:
    world = _World()
    await world.build(left_unvouched=True)
    assert world.entry().signatures == []


@pytest.mark.anyio
async def test_a_build_outside_the_sandbox_gets_no_signature() -> None:
    world = _World()
    await world.build(env={"__noChroot": "1", "requiredSystemFeatures": "unsandboxed"})
    assert world.entry().signatures == []


@pytest.mark.anyio
async def test_keys_that_cannot_sign_cost_the_signature_and_not_the_entry() -> None:
    """Without the entry a client cannot read what it built (nixidae/nixidae#1719). The keys signed the path just before."""
    world = _World()
    await world.build()
    first = world.entry()
    world.local.realisations.clear()
    world.local.infos.clear()
    world.here.cannot_sign = True
    world.queue = BuildQueue()
    await world.build()
    assert world.entry().id == first.id
    assert world.entry().signatures == []


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("known", "signatures", "after"),
    [(OUT, [], [SIGNATURE]), (OUT, [STRANGER], [STRANGER, SIGNATURE]), (OTHER, [], [])],
    ids=["unsigned", "signed by another", "other path"],
)
async def test_a_build_signs_the_entry_that_the_store_has(
    known: str, signatures: list[Signature], after: list[Signature]
) -> None:
    world = _World()
    await world.build()
    [key] = world.local.realisations
    world.local.realisations[key] = Realisation(id=key, out_path=StorePath(known), signatures=signatures)
    world.local.infos.clear()
    world.queue = BuildQueue()

    await world.build()

    entry = world.local.realisations[key]
    assert (str(entry.out_path), entry.signatures) == (known, after)


@pytest.mark.anyio
@pytest.mark.parametrize("named", [True, False], ids=["input-addressed", "floating"])
@pytest.mark.parametrize(
    "status", [BuildResultStatus.BUILT, BuildResultStatus.ALREADY_VALID, BuildResultStatus.SUBSTITUTED]
)
async def test_what_a_builder_did_not_build_is_signed_only_when_the_derivation_names_it(
    status: BuildResultStatus, named: bool
) -> None:
    """A substituter of the builder can name a floating output, and pynixd does not answer for that one."""
    world = _World()
    await world.build(status=status, output=DerivationOutput(path=OUT) if named else FLOATING)
    assert world.entry().signatures == ([SIGNATURE] if named or status is BuildResultStatus.BUILT else [])


@pytest.mark.anyio
@pytest.mark.parametrize("session_only", [False, True])
@pytest.mark.parametrize("status", [BuildResultStatus.BUILT, BuildResultStatus.ALREADY_VALID])
async def test_a_build_in_another_local_store_is_signed_unless_a_client_brought_it(
    status: BuildResultStatus, session_only: bool
) -> None:
    world = _World()
    world.store.session_only = session_only
    await world.build(status=status, output=FLOATING, sandboxed=True)
    signed = status is BuildResultStatus.BUILT and not session_only
    assert world.entry().signatures == ([SIGNATURE] if signed else [])
