"""A pool with `allow_no_chroot`: what it takes, what pynixd does not answer for, and what it excludes.
nixidae/nixidae#2360.

`tests/functional/test_only_no_chroot.py` runs the machine's own builds, and `tests/provisioning/ec2_no_chroot.py` the
whole chain.
"""

from __future__ import annotations

import dataclasses
import os
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

import pytest
from pydantic import ValidationError

from nix_daemon_protocol.ids import LOCAL_STORE_ID, BuildId, RequestId, StoreId
from pynixd.allocator import steered_features
from pynixd.answer import Answer
from pynixd.build_queue import BuildQueue, QueuedBuild
from pynixd.config import LocalSocketStoreSpec, ProvisioningPoolSettings, ProvisioningSettings, PynixdSettings
from pynixd.context import PynixdContext
from pynixd.goals.engine import GoalEngine
from pynixd.provisioning.decide import Pool, pool_of
from pynixd.provisioning.demand import launchable
from pynixd.scheduler import Scheduler
from pynixd.serde import (
    BasicDerivation,
    BuildResultStatus,
    DerivationOutput,
    QueryValidPathsRequest,
    QueryValidPathsResponse,
)
from pynixd.serde.auth import Role
from pynixd.system_features import effective_required_features
from pynixd.unvouched import UnvouchedPaths
from pynixd_store.builder.local import _enforcement_refusal, uses_sandbox
from pynixd_store.create_store import open_local_store
from pynixd_store.local_store_db import LocalStoreDB
from pynixd_store.store_layout import StoreLayout
from pynixd_store.store_path import StorePath
from tests._conftest.execution import FakeSandbox, Streamed, answering, fake_executor, request, sandbox_settings
from tests._conftest.placement import FakeStore
from tests._conftest.probe import info
from tests.functional.mock_store import MockStore
from tests.unit.test_build_grant import _text_addressed
from tests.unit.test_provisioner import _Provider, _World
from tests.unit.test_provisioning_demand import _enqueue

if TYPE_CHECKING:
    from pathlib import Path

    from nix_daemon_protocol.wire_ops import WireRequest

SYSTEM = "x86_64-linux"
OUT = "/nix/store/00000000000000000000000000000001-out"
OTHER = "/nix/store/00000000000000000000000000000002-other"
MACHINE = StoreId("provisioned-open-1")
OPEN = {"__noChroot": "1", "requiredSystemFeatures": "unsandboxed kvm"}


def _pool(**more: Any) -> ProvisioningPoolSettings:
    return ProvisioningPoolSettings.model_validate(
        {
            "name": "open",
            "template": "t",
            "systems": [SYSTEM],
            "features": ["kvm"],
            "allow_no_chroot": True,
            "single_use": True,
        }
        | more
    )


def _scheduler() -> Scheduler:
    local = MockStore("local", feature_matrix={"aarch64-linux": set()})
    ctx = PynixdContext(settings=PynixdSettings(), _stores={LOCAL_STORE_ID: local})
    ctx.scheduler = scheduler = Scheduler(ctx)
    return scheduler


def test_the_pool_adds_its_feature_to_both_lists() -> None:
    pool = pool_of(_pool(features=["kvm", "aws"], mandatory_features=["aws"]))
    assert pool.features == {"kvm", "aws", "unsandboxed", "pynixd-memory-limit"}
    assert pool.mandatory_features == {"aws", "unsandboxed"}
    off = pool_of(_pool(allow_no_chroot=False))
    assert (off.features, off.mandatory_features) == ({"kvm", "pynixd-memory-limit"}, frozenset())


@pytest.mark.parametrize(
    ("settings", "reason"),
    [
        ({"single_use": False}, "single_use"),
        ({"derivation_plugins": [{"kind": "impure-cache"}]}, "derivation_plugins"),
        ({"fetch_fixed_inputs_from": 0}, "fetch_fixed_inputs_from"),
        ({"features": ["uid-range"]}, "uid-range"),
        ({"allow_no_chroot": False, "features": ["unsandboxed"]}, "needs allow_no_chroot"),
    ],
)
def test_a_pool_that_contradicts_the_setting_does_not_start(settings: dict[str, Any], reason: str) -> None:
    with pytest.raises(ValidationError, match=reason):
        _pool(**settings)


async def test_a_controller_with_enforce_sandbox_does_not_start_with_the_pool(tmp_path: Path) -> None:
    layout = StoreLayout.chroot(tmp_path)
    os.close(open_local_store(layout, {}, "2.35.0"))
    async with await LocalStoreDB.open(layout) as db:
        scheduler = _scheduler()
        more: dict[str, Any] = {"allow_no_chroot": True, "single_use": True}
        _World(db, scheduler, _Provider(), **more)
        with pytest.raises(ValueError, match="allow_no_chroot, and this pynixd's store has enforce_sandbox"):
            _World(db, scheduler, _Provider(), enforce_sandbox=True, **more)


def test_a_store_volume_excludes_the_pool() -> None:
    """It would outlive the one build that the machine is for."""
    template = {"instance_types": ["i7i.2xlarge"], "store_volume": {"size_gib": 300}}
    settings = {"provider": "ec2", "ec2": {"region": "eu-north-1", "templates": {"t": template}}}
    with pytest.raises(ValidationError, match="allow_no_chroot and a template with a store volume"):
        ProvisioningSettings.model_validate(settings | {"pools": [_pool().model_dump()]})


def test_a_store_in_a_bucket_excludes_the_pool() -> None:
    """A bucket signs what it writes, whoever built it."""
    bucket = {"type": "local-binary-cache", "path": "/c", "secret_key": "/k"}
    stores = {"local": {"type": "local-socket", "managed": True, "bucket": bucket}}
    PynixdSettings.model_validate({"stores": stores})
    with pytest.raises(ValidationError, match="is in a bucket"):
        PynixdSettings.model_validate({"stores": stores, "provisioning": {"pools": [_pool().model_dump()]}})


@pytest.mark.parametrize("other", [{"enforce_sandbox": True}, {"derivation_plugins": [{"kind": "impure-cache"}]}])
def test_a_store_that_builds_outside_the_sandbox_takes_no_setting_of_one(other: dict[str, Any]) -> None:
    base = {"store_path": "/", "managed": True, "only_no_chroot": True}
    assert LocalSocketStoreSpec.model_validate(base).only_no_chroot
    with pytest.raises(ValidationError, match=f"only_no_chroot takes no {next(iter(other))}"):
        LocalSocketStoreSpec.model_validate(base | other)
    with pytest.raises(ValidationError, match="only_no_chroot needs a store pynixd serves"):
        LocalSocketStoreSpec.model_validate({"store_path": "/", "managed": False, "only_no_chroot": True})


@pytest.mark.parametrize("named", [True, False], ids=["named", "unnamed"])
@pytest.mark.parametrize(
    ("features", "taken"), [("unsandboxed", True), ("unsandboxed kvm", True), ("kvm", False), ("", False)]
)
async def test_naming_the_pool_does_not_bring_it_a_build_that_does_not_ask_to_leave_the_sandbox(
    features: str, *, taken: bool, named: bool
) -> None:
    """A client that names a pool steers every build of its request there, each dependency too."""
    pool = pool_of(_pool())
    machine = MockStore("machine", feature_matrix={SYSTEM: {"kvm", "unsandboxed"}})
    machine.pool, machine.mandatory_features = pool.name, pool.mandatory_features
    build = await _enqueue(_scheduler(), "1", SYSTEM, requiredSystemFeatures=features)
    if named:
        build.builders, build.pools = frozenset(), (pool.name,)

    assert launchable([pool], build) is taken
    asked = effective_required_features(build.request)
    assert machine.supports_derivation(SYSTEM, steered_features(machine, build, asked)) is taken


def test_naming_a_pool_still_waives_its_other_mandatory_features() -> None:
    """The control for the rule above, in one place: `Pool.builds`."""
    plain = Pool("arm", frozenset({SYSTEM}), frozenset({"aws"}), frozenset({"aws"}))
    build = QueuedBuild(BuildId(1), request("x"), Answer())
    build.builders, build.pools = frozenset(), ("arm",)
    assert launchable([plain], build)


def _refused(role: Role, env: dict[str, str], output: DerivationOutput | None = None, *, pool: bool = True) -> str:
    settings = PynixdSettings(provisioning=ProvisioningSettings(pools=[_pool()] if pool else []))
    ctx: Any = SimpleNamespace(
        local_store=SimpleNamespace(enforce_sandbox=False, sandbox_builder=None), settings=settings
    )
    drv = BasicDerivation(
        outputs={"out": output or DerivationOutput(path=OUT)},
        input_srcs=set(),
        platform=SYSTEM,
        builder="/bin/sh",
        args=[],
        env=env,
    )
    return GoalEngine(ctx, role).refusal("/nix/store/x-a.drv", drv) or ""


FLOATING = DerivationOutput(path="", method="r:sha256", hash_digest="")
IMPURE = DerivationOutput(path="", method="r:sha256", hash_digest="impure")
FIXED = DerivationOutput(path=OUT, method="sha256", hash_digest="0" * 64)


def test_only_a_trusted_client_and_only_a_derivation_that_names_its_outputs() -> None:
    assert _refused(Role.ADMIN, OPEN) == ""
    assert _refused(Role.ADMIN, OPEN, FIXED) == ""
    assert "only trusted users" in _refused(Role.USER, OPEN)
    assert "needs '__noChroot'" in _refused(Role.ADMIN, {"requiredSystemFeatures": "unsandboxed"})
    assert "paths known before" in _refused(Role.ADMIN, OPEN, FLOATING)
    assert "paths known before" in _refused(Role.ADMIN, OPEN, IMPURE)
    # Without such a pool the feature is a label, and `__noChroot` alone goes where it goes today.
    assert _refused(Role.USER, OPEN, pool=False) == ""
    assert _refused(Role.USER, {"__noChroot": "1"}) == ""


@pytest.mark.parametrize("sandbox", ["true", "relaxed", "false"])
@pytest.mark.parametrize(
    ("env", "output", "reason"),
    [
        ({"__noChroot": "1"}, DerivationOutput(path=OUT), None),
        ({"__noChroot": "1"}, FIXED, None),
        ({}, DerivationOutput(path=OUT), "no '__noChroot'"),
        # `sandbox = relaxed` lets these two out in Nix, with no `__noChroot`.
        ({}, FIXED, "no '__noChroot'"),
        ({}, IMPURE, "no '__noChroot'"),
        ({"__noChroot": "1"}, FLOATING, "does not name its output paths"),
        ({"__noChroot": "1"}, IMPURE, "does not name its output paths"),
    ],
)
def test_the_machine_refuses_what_its_controller_should_not_send(
    sandbox: str, env: dict[str, str], output: DerivationOutput, reason: str | None
) -> None:
    settings = dataclasses.replace(sandbox_settings(), sandbox=sandbox, only_no_chroot=True)
    drv = BasicDerivation(
        outputs={"out": output}, input_srcs=set(), platform=SYSTEM, builder="/bin/sh", args=[], env=env
    )
    path: Any = "/nix/store/x-a.drv"

    def refused(*, relocated: bool = False, external: bool = False) -> str | None:
        inside = uses_sandbox(drv, settings, relocated=relocated)
        return _enforcement_refusal(path, drv, settings, use_sandbox=inside, external=external)

    found = refused()
    assert found is None if reason is None else found is not None and reason in found
    if reason is None:
        assert "in the sandbox" in (refused(relocated=True) or ""), "a relocated store always sandboxes"
        assert "external builder" in (refused(external=True) or "")


async def _built(env: dict[str, str], output: DerivationOutput | None = None) -> tuple[FakeSandbox, Streamed, Any]:
    """One build on a pool's machine that no goal needs here, so it may leave its outputs there."""
    queue = BuildQueue()
    asked = request("x")
    asked.derivation.env.update(env)
    asked.derivation.outputs["out"] = output or DerivationOutput(path=OUT)
    build_id, _ = await queue.enqueue(asked, from_goal_path=True, goal_request_id=RequestId(1), outputs_here=False)
    build: QueuedBuild = queue.by_id[build_id]
    store = FakeStore(MACHINE, pool="open")
    store.conn.answer = answering(BuildResultStatus.BUILT)

    async def has_nothing(request: WireRequest) -> QueryValidPathsResponse:
        """pynixd asks a pool's machine for the result before it sends an input."""
        assert isinstance(request, QueryValidPathsRequest)
        return QueryValidPathsResponse(paths=set())

    store.answer = has_nothing
    here, stream = FakeSandbox(), Streamed()

    async def closure(paths: Any) -> list[Any]:
        del paths
        return [info(OUT)]

    store.query_closure_with_info = closure  # type: ignore[method-assign]
    executor = fake_executor(queue, {MACHINE: store}, here=here, stream=stream)
    noted: list[str] = []

    class Rows(UnvouchedPaths):
        async def add(self, paths: Any) -> None:
            assert stream.calls == [], "the cold tier uploads a path as soon as it is valid"
            noted.extend(map(str, paths))

        async def among(self, paths: Any) -> set[StorePath]:
            del paths
            return set()

    executor._unvouched_paths = Rows(here)  # type: ignore[arg-type]  # it reads no row
    await executor.run(build, store)
    assert noted == ([str(OUT if output is None else output.path)] if "unsandboxed" in str(env) else [])
    assert build.answer.result().result.status == BuildResultStatus.BUILT
    return here, stream, build


async def test_pynixd_neither_signs_nor_hooks_nor_leaves_what_a_build_outside_the_sandbox_made() -> None:
    """A held output is pulled later by its builder alone, with no build to say that it must stay unsigned."""
    here, stream, build = await _built(OPEN)
    assert (here.signed, here.hooks, build.held_outputs) == ([], [], {})
    assert [call.paths for call in stream.calls] == [frozenset({StorePath(OUT)})]

    here, stream, build = await _built({"requiredSystemFeatures": "kvm"})
    assert build.held_outputs, "the control: the same build in the sandbox leaves its outputs"
    assert stream.calls == []


async def test_the_pull_takes_the_outputs_and_what_vouches_for_itself() -> None:
    """What the output refers to and only the machine has fails the pull: nobody answers for it."""
    _here, stream, _build = await _built(OPEN)
    admit = stream.calls[0].admit
    assert admit is not None
    assert admit(info(OUT))
    assert admit(_text_addressed("added"))
    assert not admit(info(OTHER))


async def test_a_fixed_output_is_taken_by_its_content_address_alone() -> None:
    """Signed builds take a source by the path its hash gives, whoever fetched it."""
    named = _text_addressed("fixed")
    fixed = DerivationOutput(path=str(named.path), method="sha256", hash_digest="0" * 64)
    _here, stream, _build = await _built(OPEN, fixed)
    admit = stream.calls[0].admit
    assert admit is not None
    assert admit(named)
    assert not admit(info(str(named.path))), "the path with no address"
