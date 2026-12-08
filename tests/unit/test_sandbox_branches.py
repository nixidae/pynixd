"""Where `Executor.run` sends a build that pynixd's own sandbox may take.

The local store builds in place: it holds the derivation and its outputs, and pulls nothing. Another local store
with no daemon gets the inputs, holds them and the outputs, and gives the outputs back. What a sandbox refuses
fails, whether or not its store runs a daemon. A pod builder comes before any sandbox; the local builder is never a pod builder
(`Scheduler.builder_for`). Which builders get a sandbox at all: `tests/functional/test_sandbox_of.py`.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, cast

from nix_daemon_protocol.ids import LOCAL_STORE_ID, StoreId
from pynixd.build_queue import BuildQueue, QueuedBuild
from pynixd.serde import BuildDerivationRequest, BuildDerivationResponse, BuildResult, BuildResultStatus
from pynixd_store.store_path import StorePath
from tests._conftest.execution import (
    FakeLocal,
    FakePods,
    FakeSandbox,
    Streamed,
    answering,
    fake_executor,
    queued,
    sandbox_settings,
)
from tests._conftest.placement import FakeStore

if TYPE_CHECKING:
    from pynixd.service import StoreService

OTHER = StoreId("other")
INPUT = "/nix/store/" + "1" * 32 + "-input"
OUTPUT = "/nix/store/" + "2" * 32 + "-x"


async def _built() -> BuildDerivationResponse:
    return BuildDerivationResponse(result=BuildResult(status=int(BuildResultStatus.BUILT)))


def _building(store_id: StoreId = LOCAL_STORE_ID) -> FakeSandbox:
    return FakeSandbox(store_id=store_id, build=_built, settings=sandbox_settings())


async def _build(queue: BuildQueue, *, remote: bool = False) -> QueuedBuild:
    """A build with an input, or none for a build on a remote: a fake remote answers no query for its inputs."""
    return await queued(queue, input_srcs=[] if remote else [INPUT], outputs={"out": OUTPUT})


def _asked_to_build(store: FakeStore) -> bool:
    return any(isinstance(call, BuildDerivationRequest) for call in store.conn.calls)


def _status(build: QueuedBuild) -> int:
    return build.answer.result().result.status


async def test_the_sandbox_builds_with_the_service_of_the_build_s_job() -> None:
    """A recursive-nix build's nested builds go through what the job builds for, not through the builder's own."""
    store = FakeStore(LOCAL_STORE_ID)
    sandbox = _building()
    queue = BuildQueue()
    build = await _build(queue)
    service = cast("StoreService", object())
    build.service = service
    await fake_executor(queue, {LOCAL_STORE_ID: store}, here=sandbox).run(build, store)
    assert _status(build) == BuildResultStatus.BUILT
    assert sandbox.services == [service]


async def test_the_local_store_builds_in_place_and_pulls_nothing() -> None:
    store = FakeStore(LOCAL_STORE_ID)
    sandbox = _building()
    stream = Streamed()
    queue = BuildQueue()
    build = await _build(queue)
    await fake_executor(queue, {LOCAL_STORE_ID: store}, here=sandbox, stream=stream).run(build, store)
    assert _status(build) == BuildResultStatus.BUILT
    assert set(sandbox.roots.paths) == {str(build.request.drv_path), OUTPUT}
    assert sandbox.roots.closed
    assert stream.calls == []
    assert not _asked_to_build(store)


async def test_what_the_local_sandbox_refuses_fails_though_the_store_runs_a_daemon() -> None:
    store = FakeStore(LOCAL_STORE_ID)
    assert store.runs_daemon
    store.conn.answer = answering(BuildResultStatus.BUILT)
    queue = BuildQueue()
    build = await _build(queue, remote=True)
    await fake_executor(queue, {LOCAL_STORE_ID: store}, here=FakeSandbox()).run(build, store)
    assert not _asked_to_build(store)
    assert _status(build) == BuildResultStatus.INPUT_REJECTED
    assert build.retries == 0


async def test_another_local_store_gets_the_inputs_holds_them_and_gives_the_outputs_back() -> None:
    store = FakeStore(OTHER)
    store.runs_daemon = False
    sandbox = _building(OTHER)
    local = FakeLocal()
    stream = Streamed()
    queue = BuildQueue()
    build = await _build(queue)
    executor = fake_executor(queue, {OTHER: store}, local=local, sandboxes={OTHER: sandbox}, stream=stream)
    await executor.run(build, store)
    assert _status(build) == BuildResultStatus.BUILT
    sent, pulled = stream.calls
    assert (sent.src, sent.dst, sent.paths) == (local, sandbox, {StorePath(INPUT)})
    assert (pulled.src, pulled.dst, pulled.paths) == (sandbox, local, {StorePath(OUTPUT)})
    assert {INPUT, OUTPUT} <= set(sandbox.roots.paths)
    assert sandbox.roots.closed
    assert not _asked_to_build(store)


async def test_another_local_store_whose_sandbox_refuses_fails_the_build() -> None:
    store = FakeStore(OTHER)
    store.runs_daemon = False
    stream = Streamed()
    queue = BuildQueue()
    build = await _build(queue)
    await fake_executor(queue, {OTHER: store}, sandboxes={OTHER: FakeSandbox(store_id=OTHER)}, stream=stream).run(
        build, store
    )
    assert _status(build) == BuildResultStatus.INPUT_REJECTED
    assert build.retries == 0
    assert stream.calls == []


async def test_a_builder_with_no_sandbox_builds_through_its_daemon() -> None:
    """`Scheduler._sandbox_of` gives no sandbox to a store that runs a daemon, nor to the daemon's route."""
    store = FakeStore(OTHER)
    store.conn.answer = answering(BuildResultStatus.BUILT)
    queue = BuildQueue()
    build = await _build(queue, remote=True)
    await fake_executor(queue, {OTHER: store}).run(build, store)
    assert _asked_to_build(store)
    assert _status(build) == BuildResultStatus.BUILT


async def test_a_pod_builder_comes_before_a_sandbox() -> None:
    store = FakeStore(OTHER)
    store.runs_daemon = False
    pods = FakePods(OTHER)
    queue = BuildQueue()
    build = await _build(queue, remote=True)
    await fake_executor(queue, {OTHER: store}, sandboxes={OTHER: FakeSandbox(store_id=OTHER)}, pods={OTHER: pods}).run(
        build, store
    )
    assert len(pods.pods) == 1
    assert _status(build) == BuildResultStatus.BUILT
