"""What a build costs on a machine that started a moment ago: ``docs/design/link-speed.md``. nixidae/nixidae#2492."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, cast

import anyio
import pytest

from nix_daemon_protocol.ids import LOCAL_STORE_ID, StoreId
from nix_daemon_protocol.query_substitutable_paths import (
    QuerySubstitutablePathsRequest,
    QuerySubstitutablePathsResponse,
)
from nix_daemon_protocol.signature import Signature
from pynixd.build_queue import BuildQueue, QueuedBuild
from pynixd.config import PlacementTraceSettings, StoreRankingSettings
from pynixd.deferred import DeferredPath
from pynixd.exceptions import BackendError
from pynixd.placement import TransferEstimator
from pynixd.placement_trace import PlacementTrace
from pynixd.serde import StorePath
from pynixd.substitutes import PUBLIC_CACHE_KEY
from pynixd_store.build_stats import BuildEstimate, ExpectedBytes, StoreLink
from tests._conftest.execution import queued
from tests._conftest.placement import FakeStore
from tests.unit import test_builder_holds_inputs as holds_inputs

if TYPE_CHECKING:
    from collections.abc import Collection, Iterable, Mapping

    from nix_daemon_protocol.wire_ops import WireRequest
    from pynixd.connection import ClientConn

MB = 1_000_000
SG1 = StoreId("sg1")
FIRST = StoreId("provisioned-arm-1")
SECOND = StoreId("provisioned-arm-2")
ARM = "aarch64-linux"
PUBLIC = StorePath("/nix/store/00000000000000000000000000000001-llvm")
DEFERRED = StorePath("/nix/store/00000000000000000000000000000002-glib-dev")
ENGINE = StorePath("/nix/store/00000000000000000000000000000003-engine")
COLD_TIER = StorePath("/nix/store/00000000000000000000000000000004-torch")
SIZES = {PUBLIC: 1108 * MB, DEFERRED: 851 * MB, ENGINE: 295 * MB}
"""The inputs of dynhetz's build 648."""


class Machine(FakeStore):
    """It holds *held*. Its caches hold *caches*; ``None``: it refuses to answer. An answer waits for *answers*."""

    def __init__(
        self,
        store_id: StoreId,
        *,
        pool: str | None = None,
        held: Collection[StorePath] = (),
        caches: Collection[StorePath] | None = (),
        answers: anyio.Event | None = None,
    ) -> None:
        super().__init__(store_id, pool=pool)
        self.held, self.caches, self.answers = set(held), caches, answers
        self.setup_seconds = None
        self.asks: list[set[StorePath]] = []

    @property
    def builds_into(self) -> Machine:
        return self

    async def query_valid_paths(self, paths: Iterable[StorePath], *, substitute: bool = False) -> set[StorePath]:
        del substitute
        return set(paths) & self.held

    async def execute(self, request: WireRequest, client: ClientConn | None = None) -> QuerySubstitutablePathsResponse:
        del client
        assert isinstance(request, QuerySubstitutablePathsRequest)
        self.asks.append(set(request.paths))
        if self.answers is not None:
            await self.answers.wait()
        if self.caches is None:
            raise BackendError("not supported")
        return QuerySubstitutablePathsResponse(paths=set(request.paths) & set(self.caches))


class Local(FakeStore):
    """The local store: the inputs of a build are its closure."""

    def __init__(self, signed: Mapping[StorePath, str], sizes: Mapping[StorePath, int]) -> None:
        super().__init__(LOCAL_STORE_ID)
        self.signed, self.sizes = signed, sizes
        self.signatures_read: list[set[StorePath]] = []

    async def query_closure_sizes(self, paths: Iterable[StorePath]) -> dict[StorePath, int]:
        return {path: self.sizes[path] for path in paths}

    async def signed_by(self, key: str, paths: Collection[StorePath]) -> set[StorePath]:
        self.signatures_read.append(set(paths))
        return {path for path in paths if self.signed.get(path) == key}


class Records:
    """Each store builds in 60 s, over a link of 20 MB/s. It notes whose link was read."""

    reads_at_once = 6

    def __init__(self) -> None:
        self.links: list[tuple[str, str | None]] = []

    async def expected_build_ms_on(self, identity: object, store_id: str) -> BuildEstimate:
        del identity, store_id
        return BuildEstimate(build_ms=60_000)

    async def expected_bytes(self, identity: object, store_id: str, *, local_id: str) -> ExpectedBytes:
        del identity, store_id, local_id
        return ExpectedBytes()

    async def store_link(self, store_id: str, *, pool: str | None = None) -> StoreLink:
        self.links.append((store_id, pool))
        return StoreLink(send_bytes_per_s=20 * MB)


SIGNED = {PUBLIC: PUBLIC_CACHE_KEY, ENGINE: "dynhetz-1", COLD_TIER: "dynhetz-cold-1"}


def _estimator(*machines: Machine, local: Local | None = None, records: Records | None = None) -> TransferEstimator:
    history = records or Records()
    return TransferEstimator(
        cast("Any", local or Local(SIGNED, {**SIZES, COLD_TIER: 2132 * MB})),
        lambda: cast("Any", history),
        lambda: cast("Any", {machine.store_id: machine for machine in machines}),
        StoreRankingSettings(time_penalty_per_second=50.0),
        PlacementTrace(PlacementTraceSettings()),
    )


async def _build(*inputs: StorePath, name: str = "x") -> QueuedBuild:
    return await queued(BuildQueue(), name, platform=ARM, input_srcs=[str(path) for path in inputs])


def _deferred(path: StorePath, key: str) -> DeferredPath:
    info = holds_inputs._info(str(path))  # noqa: SLF001 -- the module's own builder of an info
    info.info.sigs = {Signature(name=key, signature="c2ln")}
    return DeferredPath(info=info, substituter_ids=("cache",))


def _to_send(build: QueuedBuild, machine: Machine) -> int | None:
    return build.estimates[machine.store_id].inputs_bytes


async def test_the_package_goes_where_its_engine_was_built() -> None:
    """dynhetz's build 648, with no answer yet from the machine's caches: 5,298 s against 154 s on sg1."""
    machine = Machine(FIRST, pool="arm", held={ENGINE})
    sg1 = Machine(SG1, held={PUBLIC, DEFERRED})
    build = await _build(*(path for path in SIZES if path != DEFERRED))
    estimator = _estimator(machine, sg1)
    await estimator.price([build])

    assert (_to_send(build, machine), _to_send(build, sg1)) == (0, 295 * MB)
    there, on_sg1 = (build.estimates[one.store_id].total_seconds() for one in (machine, sg1))
    assert there is not None
    assert on_sg1 is not None
    assert there < on_sg1


@pytest.mark.parametrize(
    ("path", "sent"), [(PUBLIC, 0), (ENGINE, 295 * MB), (COLD_TIER, 2132 * MB)], ids=["public", "ours", "cold-tier"]
)
async def test_only_a_path_of_the_public_cache_is_guessed_to_be_there(path: StorePath, sent: int) -> None:
    """A rented machine cannot download what our own cold tier signed: 25.6 GB on dynhetz have that key alone."""
    machine = Machine(FIRST, pool="arm")
    build = await _build(path)
    await _estimator(machine).price([build])

    assert _to_send(build, machine) == sent


@pytest.mark.parametrize(("key", "sent"), [(PUBLIC_CACHE_KEY, 0), ("dynhetz-cold-1", 96)])
async def test_a_deferred_input_has_the_signatures_of_its_narinfo(
    key: str, sent: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    machine, local = Machine(FIRST, pool="arm"), Local({}, {})
    build = await _build(DEFERRED)
    build.absent_inputs = {DEFERRED: _deferred(DEFERRED, key)}

    async def closure(_build: object, _local: object) -> dict[StorePath, int]:
        return {DEFERRED: 96}

    estimator = _estimator(machine, local=local)
    monkeypatch.setattr(estimator, "_input_closure", closure)
    await estimator.price([build])

    assert _to_send(build, machine) == sent
    assert local.signatures_read == [set()]


async def test_a_price_with_every_answer_reads_no_signature() -> None:
    machine, local = Machine(FIRST, pool="arm", caches=[PUBLIC]), Local(SIGNED, SIZES)
    estimator = _estimator(machine, local=local)
    async with anyio.create_task_group() as tg:
        estimator.substitutes.task_group = tg
        await estimator.price([await _build(PUBLIC, ENGINE, name="a")])
    local.signatures_read.clear()

    again = await _build(PUBLIC, ENGINE, name="b")
    await estimator.price([again])

    assert _to_send(again, machine) == 295 * MB
    assert local.signatures_read == []


async def test_a_store_that_refuses_to_answer_loses_the_guess() -> None:
    """The build waits with a price that counts on the guess: it is priced again."""
    machine = Machine(FIRST, pool="arm", caches=None)
    estimator = _estimator(machine)
    learned: list[None] = []
    estimator.substitutes.on_learned = lambda: learned.append(None)
    build = await _build(PUBLIC)
    async with anyio.create_task_group() as tg:
        estimator.substitutes.task_group = tg
        await estimator.price([build])
        assert _to_send(build, machine) == 0

    assert len(learned) == 1
    await estimator.price([build])
    assert _to_send(build, machine) == 1108 * MB


async def test_the_next_machine_of_a_pool_knows_what_the_first_one_learned() -> None:
    first, second, other = (
        Machine(FIRST, pool="arm", caches=[ENGINE]),
        Machine(SECOND, pool="arm"),
        Machine(SG1, pool="arm-s3"),
    )
    machines = {first.store_id: first}
    records = Records()
    estimator = _estimator(records=records)
    estimator.stores = lambda: cast("Any", machines)
    async with anyio.create_task_group() as tg:
        estimator.substitutes.task_group = tg
        await estimator.price([await _build(ENGINE, name="a")])
    estimator.substitutes.task_group = None
    machines.clear()
    machines |= {second.store_id: second, other.store_id: other}

    build = await _build(ENGINE, name="b")
    await estimator.price([build])

    assert (_to_send(build, second), _to_send(build, other)) == (0, 295 * MB)
    assert second.asks == []
    assert records.links == [(FIRST, "arm"), (SG1, "arm-s3")], "the pool's link is read once"


async def test_a_machine_that_ends_during_its_ask_does_not_hold_back_the_next() -> None:
    gone, answers = anyio.Event(), anyio.Event()
    first = Machine(FIRST, pool="arm", caches=None, answers=gone)
    second = Machine(SECOND, pool="arm", caches=[ENGINE], answers=answers)
    estimator = _estimator(first, second)
    build = await _build(ENGINE)
    async with anyio.create_task_group() as tg:
        estimator.substitutes.task_group = tg
        await estimator.price([build])
        assert _to_send(build, second) == 295 * MB
        await anyio.wait_all_tasks_blocked()
        gone.set()
        await anyio.wait_all_tasks_blocked()
        assert estimator.substitutes.refuses(FIRST)
        assert not estimator.substitutes.refuses(SECOND)
        answers.set()

    await estimator.price([build])
    assert _to_send(build, second) == 0
