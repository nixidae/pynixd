"""An output that a build left on its builder goes straight to the store that builds next, not through the local store.

``docs/design/deferred-outputs.md`` section 3, nixidae/nixidae#2493.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest

from nix_daemon_protocol.ids import StoreId
from nix_daemon_protocol.store_path import StorePath
from pynixd import metrics
from pynixd.build_queue import BuildQueue
from pynixd.builders import InputTimes
from pynixd.deferred import DeferredPath
from pynixd.serde import (
    BuildDerivationResponse,
    BuildResult,
    BuildResultStatus,
    QueryValidPathsRequest,
    QueryValidPathsResponse,
)
from pynixd.staging import Staged
from pynixd.store.transfer import stream_paths_store_to_store
from tests._conftest.execution import FakeConn, FakeLocal, FakeSandbox, Streamed, fake_executor, queued
from tests._conftest.placement import FakeStore
from tests._conftest.probe import info

if TYPE_CHECKING:
    from collections.abc import Collection, Iterable

    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from nix_daemon_protocol.wire_ops import WireRequest
    from pynixd.build_queue import QueuedBuild
    from pynixd.output_holds import OutputHolds
    from pynixd_store.signing import KeyOverrides

pytestmark = pytest.mark.anyio

HOLDER, TARGET = StoreId("sg1"), StoreId("rented")
SCRIPT = StorePath("/nix/store/11111111111111111111111111111111-layer.sh")
TREE = StorePath("/nix/store/22222222222222222222222222222222-source")
SHELL = StorePath("/nix/store/33333333333333333333333333333333-bash")
CACHED = StorePath("/nix/store/44444444444444444444444444444444-clang")
HELD = {
    SCRIPT: DeferredPath(info(str(SCRIPT), str(TREE), str(SHELL)), (), held_by=HOLDER),
    TREE: DeferredPath(info(str(TREE)), (), held_by=HOLDER),
}


class _Copies(Streamed):
    """Copies that arrive: the target of :class:`_World` then holds each path, but for what the holder lost."""

    def __init__(self, world: _World) -> None:
        super().__init__()
        self.world = world
        self.breaks: object = None
        """A copy from this store fails."""

    async def __call__(self, src: Any, dst: Any, paths: Iterable[StorePath], *args: Any, **kwargs: Any) -> int:
        paths = set(paths)
        await super().__call__(src, dst, paths, *args, **kwargs)
        if src is self.breaks:
            raise EOFError("the builder went away")
        if src is self.world.holder:
            paths -= self.world.lost
        self.world.there |= paths
        if paths and (times := kwargs.get("times")) is not None:
            times.send = 1.0
        return 1000 * len(paths)


class _World:
    """One build on :data:`TARGET` that lacks every input of it, and what each step moved."""

    def __init__(self, absent: dict[StorePath, DeferredPath], local: Collection[StorePath] = (SHELL,)) -> None:
        self.absent = absent
        self.stream = _Copies(self)
        self.local = FakeLocal([info(str(path)) for path in local])
        self.pulled: list[tuple[StoreId, set[StorePath]]] = []
        self.imported: list[set[StorePath]] = []
        self.holder, self.target = FakeStore(HOLDER), FakeStore(TARGET)
        self.stores = {HOLDER: self.holder, TARGET: self.target}
        self.there: set[StorePath] = set()
        self.lost: set[StorePath] = set()
        self.into_served = False
        self.by_delta = False

        async def what_came(request: WireRequest) -> QueryValidPathsResponse:
            asked = request.paths if isinstance(request, QueryValidPathsRequest) else set()
            return QueryValidPathsResponse(paths=self.there & set(asked))

        self.target.answer = what_came

    async def _pull(self, store_id: StoreId, paths: Collection[StorePath]) -> set[StorePath]:
        self.pulled.append((store_id, set(paths)))
        return set(paths)

    async def _import(self, paths: Collection[StorePath], _ids: tuple[str, ...], _keys: KeyOverrides) -> set[StorePath]:
        self.imported.append(set(paths))
        return set(paths)

    async def prepare(self, *inputs: StorePath) -> tuple[int, InputTimes, QueuedBuild]:
        queue = BuildQueue()
        build = await queued(queue, input_srcs=[str(path) for path in inputs])
        remote = fake_executor(queue, self.stores, local=self.local, stream=self.stream).remote
        remote.holds = cast("OutputHolds", SimpleNamespace(outputs=lambda _store_id: frozenset({SCRIPT})))
        remote._by_delta = lambda _store, _info: self.by_delta  # noqa: SLF001 -- what the scheduler wires
        staged = Staged("x.drv", self.local, self.absent, self._import, self._pull)
        times = InputTimes()
        sent = await remote.prepare_build(build, self.target, FakeConn(), staged, times, into_served=self.into_served)
        return sent, times, build

    def copies(self) -> list[tuple[object, object, set[StorePath]]]:
        return [(call.src, call.dst, set(call.paths)) for call in self.stream.calls]


def _the_old_way(world: _World) -> None:
    """The holder's closure that the target lacks comes here, and goes on from here."""
    [(holder, pulled)] = world.pulled
    assert holder == HOLDER
    assert SCRIPT in pulled
    assert world.copies()[-1] == (world.local, world.target, {SCRIPT})


async def test_a_held_output_goes_from_its_builder_to_the_target_and_not_into_the_local_store() -> None:
    world = _World(HELD)

    _sent, _times, build = await world.prepare(SCRIPT)

    assert world.pulled == [], "the way through the local store brings the whole closure"
    assert world.copies() == [
        (world.local, world.target, {SHELL}),  # what is here goes from here, before the path that refers to it
        (world.holder, world.target, {SCRIPT}),
    ]
    assert build.sent_on == {SCRIPT: HELD[SCRIPT].info}


async def test_what_no_builder_holds_still_comes_through_the_local_store() -> None:
    world = _World(HELD | {CACHED: DeferredPath(info(str(CACHED)), ("r2",))})

    await world.prepare(SCRIPT, CACHED, SHELL)

    assert world.imported == [{CACHED}]
    assert world.copies()[0] == (world.local, world.target, {CACHED, SHELL})


async def test_a_direct_send_that_fails_leaves_the_path_to_the_local_store() -> None:
    world = _World(HELD)
    world.stream.breaks = world.holder

    _sent, _times, build = await world.prepare(SCRIPT)

    _the_old_way(world)
    assert build.sent_on == {}


async def test_a_path_that_its_builder_lost_is_not_taken_for_sent() -> None:
    """A builder that came back under its name with an empty store names no closure, and the copy succeeds."""
    world = _World(HELD)
    world.lost = {SCRIPT}

    _sent, _times, build = await world.prepare(SCRIPT)

    _the_old_way(world)
    assert build.sent_on == {}


async def test_a_holder_that_is_gone_is_not_asked() -> None:
    world = _World(HELD)
    del world.stores[HOLDER]

    await world.prepare(SCRIPT)

    _the_old_way(world)
    assert all(src is world.local for src, _dst, _paths in world.copies())


@pytest.mark.parametrize("why", ["into the served store", "by delta", "the target is the holder again"])
async def test_what_keeps_the_way_through_the_local_store(why: str) -> None:
    world = _World(HELD)
    world.into_served = why == "into the served store"
    world.by_delta = why == "by delta"
    if why == "the target is the holder again":
        # A builder that reconnected is a new object under its old id.
        world.target.store_id = HOLDER

    await world.prepare(SCRIPT)

    _the_old_way(world)
    assert all(src is world.local for src, _dst, _paths in world.copies())


async def test_a_path_that_came_here_meanwhile_goes_from_here() -> None:
    world = _World(HELD, local=(SHELL, SCRIPT, TREE))

    await world.prepare(SCRIPT)

    assert world.pulled == []
    assert world.copies() == [(world.local, world.target, {SCRIPT})]


async def test_the_target_takes_only_what_the_builder_named_after_its_build() -> None:
    world = _World(HELD)
    await world.prepare(SCRIPT)

    admit = world.stream.calls[1].admit
    assert admit is not None
    assert admit(info(str(SCRIPT), str(SHELL), str(TREE)))
    assert not admit(info(str(SHELL))), "a path that the local store holds"
    assert not admit(info(str(SCRIPT), str(TREE), str(SHELL), str(CACHED))), "another reference"
    other = info(str(SCRIPT), str(TREE), str(SHELL))
    other = other.model_copy(update={"info": other.info.model_copy(update={"nar_hash": "sha256:" + "1" * 64})})
    assert not admit(other), "other content"


async def test_the_direct_send_is_no_figure_of_the_link_to_the_target() -> None:
    """``measured_speed`` divides the bytes of the push by its seconds: the other builder's link has no part in it."""
    world = _World(HELD)

    sent, times, _build = await world.prepare(SCRIPT)

    assert (sent, times.copy.send) == (1000, 1.0), "the part from here counts, and nothing else"
    assert times.imported > 0


async def test_a_second_push_after_a_failed_direct_send_is_no_figure() -> None:
    world = _World(HELD)
    world.stream.breaks = world.holder

    sent, times, _build = await world.prepare(SCRIPT)

    assert len(world.copies()) == 3
    assert (sent, times.copy.send) == (1000, 1.0), "the bytes of two sends and the time of the last give no speed"


async def test_an_input_that_comes_here_with_the_outputs_is_signed_then() -> None:
    queue = BuildQueue()
    build = await queued(queue)
    build.sent_on = {path: HELD[path].info for path in HELD}
    signer, target = FakeSandbox(), FakeStore(TARGET)
    executor = fake_executor(queue, {TARGET: target}, local=FakeLocal([HELD[SCRIPT].info]), here=signer)
    built = BuildDerivationResponse(result=BuildResult(status=int(BuildResultStatus.BUILT)))

    await executor.keep_outputs(build, built, charged=target, source=TARGET)

    assert signer.signed[1:] == [{SCRIPT}], "the tree is not here"
    assert signer.expected[1:] == [{str(SCRIPT): HELD[SCRIPT].info.info}]


class _End(FakeStore):
    """A store that holds *infos*, and takes what it is sent."""

    def __init__(self, store_id: StoreId, infos: Iterable[ValidPathInfo] = ()) -> None:
        super().__init__(store_id)
        self.infos = {i.path: i for i in infos}

    async def query_closure_with_info(self, paths: Iterable[StorePath]) -> list[ValidPathInfo]:
        del paths
        return list(self.infos.values())

    async def query_valid_paths(self, paths: Iterable[StorePath], *, substitute: bool = False) -> set[StorePath]:
        del substitute
        return set(paths) & self.infos.keys()

    def remember_copied(self, infos: Iterable[ValidPathInfo]) -> None:
        self.infos |= {i.path: i for i in infos}


async def test_a_copy_between_two_builders_counts_at_both(monkeypatch: pytest.MonkeyPatch) -> None:
    counted: list[tuple[str, str, int, int]] = []

    async def sent(*_args: Any) -> None:
        pass

    monkeypatch.setattr("pynixd.store.transfer._send_nars", sent)
    monkeypatch.setattr(metrics, "record_store_transfer", lambda *args: counted.append(args))
    # The tree is at the target: only the script crosses.
    source = _End(HOLDER, [info(str(TREE), nar_size=719_000_000), info(str(SCRIPT), str(TREE), nar_size=139_000)])
    target = _End(TARGET, [info(str(TREE), nar_size=719_000_000)])

    moved = await stream_paths_store_to_store(
        source,  # type: ignore[arg-type]  # a fake with the questions of a copy
        target,  # type: ignore[arg-type]  # as above
        [SCRIPT],
        peer_store_id=HOLDER,
        direction="through",
    )

    assert moved == 139_000
    assert counted == [(HOLDER, "in", 139_000, 1), (TARGET, "out", 139_000, 1)]
