"""A pass prices its new builds in groups, and remembers a store that does not answer. nixidae/nixidae#2337.

``docs/design/prices-in-groups.md``.
"""

from __future__ import annotations

import time
from typing import TYPE_CHECKING, Any, cast

import anyio
import pytest

from nix_daemon_protocol.ids import LOCAL_STORE_ID, StoreId
from pynixd import placement
from pynixd.build_queue import BuildQueue
from pynixd.config import PlacementTraceSettings, StoreRankingSettings
from pynixd.exceptions import InfrastructureError
from pynixd.placement import TransferEstimator, in_questions
from pynixd.placement_trace import PlacementTrace
from pynixd.serde import BasicDerivation, BuildDerivationRequest, BuildMode, StorePath
from pynixd_store.build_stats import BuildEstimate, ExpectedBytes, StoreLink
from pynixd_store.instance_state import InstanceState
from pynixd_store.local_store_db import LocalStoreDB
from pynixd_store.store_layout import StoreLayout
from tests._conftest.placement import FakeStore, FixedRanking, FixedRng, Spawned, fake_placer

if TYPE_CHECKING:
    from collections.abc import Collection, Iterable
    from pathlib import Path

    from pynixd.build_queue import QueuedBuild
    from pynixd_store.build_stats import DerivationIdentity

REMOTE = StoreId("sg1")
OTHER = StoreId("macbook")
SHARED = StorePath("/nix/store/00000000000000000000000000000000-shared")


def _input(n: int) -> StorePath:
    return StorePath(f"/nix/store/{n:032d}-input")


def _request(n: int) -> BuildDerivationRequest:
    return BuildDerivationRequest(
        drv_path=StorePath(f"/nix/store/{n:032d}-b{n:03d}.drv"),
        derivation=BasicDerivation(
            outputs={},
            input_srcs={SHARED, _input(n)},
            platform="x86_64-linux",
            builder="/bin/sh",
            args=[],
            env={"pname": f"b{n:03d}"},
        ),
        build_mode=BuildMode.NORMAL,
    )


class Remote(FakeStore):
    """A builder that lacks every input. It never answers while *silent*, and fails each question with *error*."""

    def __init__(self, store_id: StoreId, *, silent: bool = False, error: Exception | None = None) -> None:
        super().__init__(store_id)
        self.silent = silent
        self.error = error
        self.questions: list[set[StorePath]] = []
        self.setup_seconds = None
        self.asking = self.most_asking = 0

    @property
    def store(self) -> None:
        """The daemon client, which has no answer of its own when no daemon runs."""

    @property
    def builds_into(self) -> Remote:
        return self

    async def query_valid_paths(self, paths: Iterable[StorePath], *, substitute: bool = False) -> set[StorePath]:
        del substitute
        self.questions.append(set(paths))
        self.asking += 1
        self.most_asking = max(self.asking, self.most_asking)
        try:
            await (anyio.sleep_forever() if self.silent else anyio.lowlevel.checkpoint())
        finally:
            self.asking -= 1
        if self.error is not None:
            raise self.error
        return set()


class Local(FakeStore):
    """The local store: each input has 1000 bytes and no reference."""

    async def query_closure_sizes(self, paths: Iterable[StorePath]) -> dict[StorePath, int]:
        await anyio.lowlevel.checkpoint()
        return dict.fromkeys(paths, 1000)

    async def signed_by(self, key: str, paths: Collection[StorePath]) -> set[StorePath]:
        del key, paths
        return set()


class Records:
    """No history. Reading it for the derivation named *broken* raises."""

    def __init__(self, broken: str | None = None, reads_at_once: int = 6) -> None:
        self.broken = broken
        self.reads_at_once = reads_at_once
        self.reading = 0
        self.most_reading = 0
        self.reads = 0

    async def expected_build_ms_on(self, identity: DerivationIdentity, store_id: str) -> BuildEstimate:
        del identity, store_id
        return BuildEstimate()

    async def expected_bytes(self, identity: DerivationIdentity, store_id: str, *, local_id: str) -> ExpectedBytes:
        del store_id, local_id
        self.reads += 1
        self.reading += 1
        self.most_reading = max(self.reading, self.most_reading)
        await anyio.sleep(0.005)
        self.reading -= 1
        if self.broken is not None and self.broken in str(identity):
            raise RuntimeError("a read that raises")
        return ExpectedBytes()

    async def store_link(self, store_id: str, *, pool: str | None = None) -> StoreLink:
        del store_id, pool
        return StoreLink(send_bytes_per_s=1000)


def _estimator(*remotes: Remote, records: Records | None = None) -> TransferEstimator:
    history = records or Records()
    return TransferEstimator(
        cast("Any", Local(LOCAL_STORE_ID)),
        lambda: cast("Any", history),
        lambda: cast("Any", {remote.store_id: remote for remote in remotes}),
        StoreRankingSettings(),
        PlacementTrace(PlacementTraceSettings()),
    )


async def _builds(queue: BuildQueue, count: int, first: int = 1) -> list[QueuedBuild]:
    return [queue.by_id[(await queue.enqueue(_request(n)))[0]] for n in range(first, first + count)]


async def _pass(
    queue: BuildQueue, builds: list[QueuedBuild], estimator: TransferEstimator, *remotes: Remote
) -> list[StoreId]:
    """Where one pass sends *builds*: the ranking puts the *remotes* first, in their order, then the local store."""
    local = FakeStore(LOCAL_STORE_ID)
    spawned = Spawned()
    placer = fake_placer(queue, FixedRanking.of(*remotes, local), spawned, local=local, estimator=estimator)
    await placer.assign(builds, {})
    return spawned.stores


@pytest.fixture
def short_silence(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(placement, "_MISSING_BYTES_TIMEOUT", 0.2)


@pytest.mark.anyio
async def test_a_pass_asks_a_store_once_for_a_group_of_builds() -> None:
    remote = Remote(REMOTE)
    queue = BuildQueue()
    builds = await _builds(queue, 100)

    await _pass(queue, builds, _estimator(remote), remote)

    assert [len(question) for question in remote.questions] == [65, 37]
    assert remote.most_asking == 1, "a builder over SSH has two connections for reads"
    assert all(build.transfer_seconds[REMOTE] == pytest.approx(3.0) for build in builds)


@pytest.mark.anyio
@pytest.mark.parametrize("at_once", [1, 6])
async def test_builds_are_read_at_the_same_time_within_a_bound(at_once: int) -> None:
    records = Records(reads_at_once=at_once)
    queue = BuildQueue()

    await _estimator(Remote(REMOTE), records=records).price(await _builds(queue, 20))

    assert records.most_reading == at_once, "the clients read from the same database"


@pytest.mark.anyio
async def test_a_store_without_a_database_still_places(tmp_path: Path) -> None:
    """Its history answers nothing. An error here would end the pass, and place no build."""
    history = InstanceState(LocalStoreDB.inactive(StoreLayout.chroot(tmp_path)))
    remote = Remote(REMOTE)
    queue = BuildQueue()

    stores = await _pass(queue, await _builds(queue, 2), _estimator(remote, records=cast("Any", history)), remote)

    assert stores == [REMOTE, REMOTE]


@pytest.mark.anyio
async def test_a_priced_build_is_not_asked_about_again() -> None:
    remote = Remote(REMOTE)
    queue = BuildQueue()
    builds = await _builds(queue, 3)
    estimator = _estimator(remote)

    await estimator.price(builds)
    await estimator.price(builds)

    assert len(remote.questions) == 1


@pytest.mark.anyio
async def test_builds_start_in_the_order_of_the_pass_across_groups() -> None:
    remote = Remote(REMOTE)
    queue = BuildQueue()
    builds = await _builds(queue, 150)
    started: list[int] = []
    local = FakeStore(LOCAL_STORE_ID)
    placer = fake_placer(queue, FixedRanking.of(remote, local), Spawned(), local=local, estimator=_estimator(remote))
    placer.spawn = lambda build, _store: started.append(int(build.build_id))

    await placer.assign(builds, {})

    assert started == [int(build.build_id) for build in builds]


@pytest.mark.anyio
async def test_a_store_that_joins_prices_the_waiting_builds() -> None:
    first, second = Remote(REMOTE), Remote(OTHER)
    joined = [first]
    queue = BuildQueue()
    builds = await _builds(queue, 2)
    estimator = _estimator(first)
    estimator.stores = lambda: cast("Any", {remote.store_id: remote for remote in joined})

    await estimator.price(builds)
    joined.append(second)
    await estimator.price(builds)

    assert (len(first.questions), len(second.questions)) == (1, 1)
    assert set(builds[0].transfer_seconds) == {REMOTE, OTHER}


@pytest.mark.anyio
async def test_one_build_whose_reads_raise_fails_alone() -> None:
    remote = Remote(REMOTE)
    queue = BuildQueue()
    builds = await _builds(queue, 3)

    await _pass(queue, builds, _estimator(remote, records=Records(broken="b002")), remote)

    assert [build.is_building for build in builds] == [True, False, True]
    assert "a read that raises" in str(builds[1].answer.result().result.error_msg)


@pytest.mark.anyio
@pytest.mark.usefixtures("short_silence")
class TestAStoreThatDoesNotAnswer:
    """Asked for each build, it held a pass for 5 s a build: 79 s for 22 builds on dynhetz."""

    async def test_costs_one_limit_for_all_builds(self) -> None:
        remote = Remote(REMOTE, silent=True)
        queue = BuildQueue()
        estimator = _estimator(remote)
        began = time.monotonic()

        await _pass(queue, await _builds(queue, 100), estimator, remote)
        await _pass(queue, await _builds(queue, 100, first=101), estimator, remote)

        assert len(remote.questions) == 1
        assert time.monotonic() - began < 100 * 0.2, "one limit for each build is 20 s for a pass"

    async def test_takes_no_build_that_a_store_which_answered_can_take(self) -> None:
        """Without the inputs, its price is the lowest, and the ranking puts it first."""
        remote = Remote(REMOTE, silent=True)
        queue = BuildQueue()

        assert set(await _pass(queue, await _builds(queue, 3), _estimator(remote), remote)) == {LOCAL_STORE_ID}

    async def test_takes_a_build_that_no_other_store_can_take(self) -> None:
        remote = Remote(REMOTE, silent=True)
        queue = BuildQueue()
        builds = await _builds(queue, 2)
        spawned = Spawned()
        placer = fake_placer(queue, FixedRanking.of(remote), spawned, local_builder=False, estimator=_estimator(remote))

        await placer.assign(builds, {})

        assert spawned.stores == [REMOTE, REMOTE]

    async def test_is_not_explored(self) -> None:
        remote = Remote(REMOTE, silent=True)
        queue = BuildQueue()
        spawned = Spawned()
        placer = fake_placer(
            queue,
            FixedRanking.of(FakeStore(LOCAL_STORE_ID), remote),
            spawned,
            estimator=_estimator(remote),
            settings=StoreRankingSettings(explore_share=1.0),
            rng=FixedRng(0.0),
        )

        await placer.assign(await _builds(queue, 1), {})

        assert spawned.stores == [LOCAL_STORE_ID]

    async def test_is_asked_again_after_a_while_and_then_priced(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(placement, "_SILENT_SECONDS", 0.0)
        remote = Remote(REMOTE, silent=True)
        queue = BuildQueue()
        builds = await _builds(queue, 2)
        estimator = _estimator(remote)

        await estimator.price(builds)
        unknown = builds[0].estimates.get(REMOTE)
        remote.silent = False
        await estimator.price(builds)

        assert unknown is not None and unknown.inputs_bytes is None
        assert builds[0].estimates[REMOTE].inputs_bytes == 2000
        assert not builds[0].unanswered
        assert not estimator._silent, "the next silence is a first one again"  # noqa: SLF001
        assert len(remote.questions) == 2

    async def test_costs_no_read_while_it_is_silent(self) -> None:
        records = Records()
        queue = BuildQueue()
        builds = await _builds(queue, 3)
        estimator = _estimator(Remote(REMOTE, silent=True), records=records)

        await estimator.price(builds)
        await estimator.price(builds)

        assert records.reads == len(builds)

    async def test_is_asked_less_often_while_it_stays_silent(self) -> None:
        remote = Remote(REMOTE, silent=True)
        estimator = _estimator(remote)

        for _ in range(4):
            estimator._silence(cast("Any", remote))  # noqa: SLF001 -- the step under test

        assert estimator._silent[REMOTE].seconds == placement._MOST_SILENT_SECONDS  # noqa: SLF001

    async def test_is_asked_at_once_when_it_joined_again(self) -> None:
        old, new = Remote(REMOTE, silent=True), Remote(REMOTE)
        queue = BuildQueue()
        estimator = _estimator(old)
        await estimator.price(await _builds(queue, 1))
        estimator.stores = lambda: cast("Any", {REMOTE: new})

        await estimator.price(await _builds(queue, 1, first=2))

        assert len(new.questions) == 1

    async def test_does_not_hold_back_the_price_of_another(self) -> None:
        silent, other = Remote(REMOTE, silent=True), Remote(OTHER)
        queue = BuildQueue()
        [build] = await _builds(queue, 1)

        await _estimator(silent, other).price([build])

        assert build.unanswered == {REMOTE}
        assert build.estimates[OTHER].inputs_bytes == 2000


@pytest.mark.anyio
async def test_a_store_whose_link_breaks_is_asked_again_by_the_next_pass() -> None:
    """One error leaves a whole group without the inputs in its price, which must not last."""
    remote = Remote(REMOTE, error=ConnectionResetError("builder went away"))
    queue = BuildQueue()
    builds = await _builds(queue, 2)
    estimator = _estimator(remote)

    await estimator.price(builds)
    broken = [(set(build.unanswered), build.estimates[REMOTE].inputs_bytes) for build in builds]
    remote.error = None
    await estimator.price(builds)

    assert broken == [({REMOTE}, None)] * 2
    assert [(build.unanswered, build.estimates[REMOTE].inputs_bytes) for build in builds] == [(set(), 2000)] * 2


@pytest.mark.anyio
async def test_a_store_that_cannot_tell_what_it_holds_is_asked_once() -> None:
    """A farm pod's store refuses each question. Its price leaves the inputs out for good, and its rank stays."""
    remote = Remote(REMOTE, error=InfrastructureError("holds no paths"))
    queue = BuildQueue()
    builds = await _builds(queue, 2)
    estimator = _estimator(remote)

    await estimator.price(builds)
    await estimator.price(builds)

    assert len(remote.questions) == 1
    assert not builds[0].unanswered
    assert await _pass(queue, builds, estimator, remote) == [REMOTE, REMOTE]


@pytest.mark.anyio
@pytest.mark.usefixtures("short_silence")
async def test_a_store_that_did_not_answer_goes_before_one_that_failed_the_build() -> None:
    silent, failed = Remote(REMOTE, silent=True), Remote(OTHER)
    queue = BuildQueue()
    [build] = await _builds(queue, 1)
    build.reset_for_retry(OTHER, "getting status of ...: No such file or directory")
    spawned = Spawned()
    placer = fake_placer(
        queue, FixedRanking.of(failed, silent), spawned, local_builder=False, estimator=_estimator(silent, failed)
    )

    await placer.assign([build], {})

    assert spawned.stores == [REMOTE]


@pytest.mark.anyio
async def test_a_build_that_cannot_be_looked_at_fails_alone(monkeypatch: pytest.MonkeyPatch) -> None:
    remote = Remote(REMOTE)
    queue = BuildQueue()
    builds = await _builds(queue, 3)
    looked_at = TransferEstimator._unpriced  # noqa: SLF001 -- the step that raises

    def raises(estimator: TransferEstimator, build: QueuedBuild) -> object:
        if build is builds[1]:
            raise RuntimeError("a derivation that raises")
        return looked_at(estimator, build)

    monkeypatch.setattr(TransferEstimator, "_unpriced", raises)

    await _pass(queue, builds, _estimator(remote), remote)

    assert [build.is_building for build in builds] == [True, False, True]


def test_a_question_holds_the_paths_of_several_items_up_to_a_bound() -> None:
    paths = {
        1: {_input(1), SHARED},
        2: {_input(2), SHARED},
        3: {_input(n) for n in range(3, 9)},
        4: {_input(9)},
        5: {_input(10)},
    }

    assert list(in_questions(paths, paths.__getitem__, 3)) == [[1, 2], [3], [4, 5]]
    assert list(in_questions([], paths.__getitem__, 3)) == []
