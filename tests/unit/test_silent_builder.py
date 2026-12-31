"""A silent build stays, moves, or is taken as ended: what its builder says over a new session decides.

nixidae/nixidae#1063: macbook's SSH answered keepalives while its daemon
answered nothing, and held 48 builds for 55 min. gx10-1759 was silent too,
and its builds finished: silence alone does not prove a builder is gone.
nixidae/nixidae#2379: a pynixd that hung answered each handshake, so its beat on the build's own session is the proof.
"""

from __future__ import annotations

import errno
import time
from typing import TYPE_CHECKING, Any, cast

import anyio
import pytest

from nix_daemon_protocol.constants import FEATURE_PYNIXD_BUILD_BEAT
from nix_daemon_protocol.ids import StoreId
from nix_daemon_protocol.logs import LogStartActivity, LogStopActivity
from nix_daemon_protocol.protocol import ActivityType
from pynixd import builders, wire
from pynixd.build_queue import BuildQueue
from pynixd.serde import (
    AddTempRootRequest,
    BuildDerivationRequest,
    BuildDerivationResponse,
    BuildMode,
    BuildResult,
    BuildResultStatus,
    DerivationOutput,
    QueryRealisationRequest,
    QueryValidPathsRequest,
    Realisation,
)
from pynixd.serde.context import WriteContext
from pynixd_store.store_path import StorePath
from tests._conftest.execution import FakeLocal, Streamed, fake_executor, queued
from tests._conftest.placement import FakeStore

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping

    from nix_daemon_protocol.context import LogSink
    from nix_daemon_protocol.wire_ops import WireRequest
    from pynixd.build_queue import QueuedBuild

BUILDER = StoreId("builder1")
SILENCE = 0.05
OUT = f"/nix/store/{'a' * 32}-x"


@pytest.fixture(autouse=True)
def _short_grace(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(builders, "_GRACE", SILENCE)


async def _refuses() -> None:
    raise ConnectionRefusedError("daemon socket refused the session")


async def _hangs() -> None:
    await anyio.sleep_forever()


class Remote:
    """What a builder answers: its build ends after *seconds*, and it holds the paths *valid* meanwhile.

    *beats*: how many beats come, one each :data:`SILENCE` / 4; ``None``: they never stop.
    *names*: it names the feature of the beat although none comes.
    """

    def __init__(
        self, seconds: float = 3600, *, valid: set[str] | None = None, beats: int | None = 0, names: bool = False
    ) -> None:
        self.store = FakeStore(BUILDER)
        self.store.conn.answer = self.answer
        if beats != 0 or names:
            self.store.conn.standard_features = frozenset({FEATURE_PYNIXD_BUILD_BEAT})
        self.seconds = seconds
        self.valid = valid or set()
        self.beats = beats
        self.realised: Mapping[str, str] = {}
        self.asked: list[type[WireRequest]] = []

    async def answer(self, request: WireRequest) -> Any:
        if isinstance(request, BuildDerivationRequest):
            async with anyio.create_task_group() as tg:
                tg.start_soon(self._beat)
                await anyio.sleep(self.seconds)
                tg.cancel_scope.cancel()
            return BuildDerivationResponse(result=BuildResult(status=int(BuildResultStatus.BUILT)))
        self.asked.append(type(request))
        # As a real connection does: a field that the wire needs and the request lacks fails here.
        await request.to_writer(WriteContext(writer=wire.BytesWriter("asked"), version=wire.PROTOCOL_VERSION))
        if isinstance(request, QueryValidPathsRequest):
            return type(request).response_type(paths={path for path in request.paths if str(path) in self.valid})
        assert isinstance(request, QueryRealisationRequest)
        key = request.drv_output
        assert key is not None
        found = self.realised.get(key.output_name)
        return type(request).response_type(
            realisations=[] if found is None else [Realisation(id=key, out_path=StorePath(found))]
        )

    async def _beat(self) -> None:
        sent = 0
        while self.beats is None or sent < self.beats:
            self.store.conn.beat()
            sent += 1
            await anyio.sleep(SILENCE / 4)


async def _run(
    store: FakeStore,
    *,
    outputs: Mapping[str, str] | None = None,
    change: Callable[[QueuedBuild], None] | None = None,
    stream: Streamed | None = None,
    silent_build_probe: float = SILENCE,
) -> QueuedBuild:
    queue = BuildQueue()
    build = await queued(queue, outputs=outputs)
    if change is not None:
        change(build)
    executor = fake_executor(
        queue,
        {store.store_id: store},
        local=FakeLocal(),
        stream=stream,
        silent_build_probe=silent_build_probe,
        beat_silence=SILENCE,
        handshake_timeout=SILENCE,
    )
    with anyio.fail_after(10):
        await executor.run(build, store)
    return build


@pytest.mark.parametrize("handshake", [_refuses, _hangs], ids=["refused", "no-answer"])
@pytest.mark.parametrize("beats", [0, 1], ids=["no beat", "a beat"])
async def test_a_silent_build_leaves_a_builder_that_does_not_answer(
    handshake: Callable[[], Awaitable[None]], beats: int
) -> None:
    remote = Remote(beats=beats)
    remote.store.handshake = handshake

    build = await _run(remote.store)

    assert not build.answer.done()
    assert build.is_blacklisted(BUILDER)
    assert "did not answer a new session" in build.store_errors[BUILDER]


async def test_only_the_build_itself_is_taken_from_the_watch_of_silent_connections() -> None:
    """The roots before it and the answers after it have no other limit (``docs/design/liveness.md``, part K)."""
    remote = Remote(0)
    conn, watched = remote.store.conn, dict[type[object], bool]()

    async def answer(request: WireRequest) -> Any:
        watched[type(request)] = not conn.caller_watches
        return await remote.answer(request)

    conn.answer = answer

    await _run(remote.store)

    assert watched.pop(BuildDerivationRequest) is False
    assert all(watched.values())
    assert not conn.caller_watches


async def test_a_silent_build_with_no_beat_stays_on_a_builder_that_answers() -> None:
    remote = Remote(SILENCE * 6)

    build = await _run(remote.store)

    assert remote.store.handshakes >= 2
    assert all(conn.closed for conn in remote.store.hold_conns)
    assert build.store_failures == {}
    assert build.answer.result().result.status == BuildResultStatus.BUILT


async def test_a_build_whose_beat_stopped_moves_though_the_builder_answers() -> None:
    """The outage of nixidae/nixidae#2379: every handshake passed, and the build never ended."""
    remote = Remote(beats=1)

    # Only the beat's limit ends this one.
    build = await _run(remote.store, outputs={"out": OUT}, silent_build_probe=3600)

    assert not build.answer.done()
    assert build.store_failures == {BUILDER: 1}, "one attempt: the store may be the only one that can do it"
    assert "no sign of life" in build.store_errors[BUILDER]
    assert remote.store.conn.closed
    assert remote.store.conn.dirty
    assert [conn.closed for conn in remote.store.hold_conns] == [True]


async def test_a_build_that_beats_is_asked_nothing() -> None:
    remote = Remote(SILENCE * 8, beats=None)

    build = await _run(remote.store, outputs={"out": OUT})

    assert remote.store.handshakes == 0
    assert build.answer.result().result.status == BuildResultStatus.BUILT


@pytest.mark.parametrize("beats", [0, 1], ids=["no beat", "a beat"])
async def test_the_outputs_of_a_build_that_never_answered_are_taken(beats: int) -> None:
    remote = Remote(valid={OUT}, beats=beats)
    stream = Streamed()
    open_then: list[bool] = []
    stream.before = lambda: open_then.extend(not conn.closed for conn in remote.store.hold_conns)

    build = await _run(remote.store, outputs={"out": OUT}, stream=stream)

    result = build.answer.result().result
    assert result.status == BuildResultStatus.ALREADY_VALID
    assert [call.paths for call in stream.calls] == [{StorePath(OUT)}]
    assert open_then == [True], "the connection that roots the outputs closed before the pull"
    assert [conn.closed for conn in remote.store.hold_conns] == [True]
    held = remote.store.hold_conns[0].calls
    assert [type(request) for request in held] == [AddTempRootRequest, QueryValidPathsRequest], "the root comes first"
    assert remote.store.conn.closed
    assert build.store_failures == {}


async def test_some_of_the_outputs_are_not_enough() -> None:
    remote = Remote(valid={OUT}, beats=1)

    build = await _run(remote.store, outputs={"out": OUT, "dev": f"{OUT}-dev"})

    assert not build.answer.done()
    assert build.store_failures == {BUILDER: 1}, "one attempt: the store may be the only one that can do it"


async def test_a_floating_output_is_found_by_its_realisation() -> None:
    remote = Remote(valid={OUT}, beats=1)
    remote.realised = {"out": OUT}
    stream = Streamed()

    build = await _run(remote.store, outputs={"out": ""}, change=_floating, stream=stream)

    assert build.answer.result().result.realised_outputs()["out"].out_path == StorePath(OUT)
    assert [call.paths for call in stream.calls] == [{StorePath(OUT)}]


async def test_a_floating_output_with_no_realisation_is_not_there() -> None:
    remote = Remote(valid={OUT}, beats=1)

    build = await _run(remote.store, outputs={"out": ""}, change=_floating)

    assert not build.answer.done()
    assert QueryValidPathsRequest not in remote.asked


def _floating(build: QueuedBuild) -> None:
    build.request.derivation.outputs["out"] = DerivationOutput(path="", method="r:sha256")


def _checks(build: QueuedBuild) -> None:
    build.request = build.request.model_copy(update={"build_mode": BuildMode.CHECK})


def _impure(build: QueuedBuild) -> None:
    build.request.derivation.outputs["out"] = DerivationOutput(path="", method="r:sha256", hash_digest="impure")


@pytest.mark.parametrize("change", [_checks, _impure], ids=["--check", "impure"])
async def test_valid_outputs_prove_nothing_about_some_builds(change: Callable[[QueuedBuild], None]) -> None:
    remote = Remote(SILENCE * 6, valid={OUT})

    build = await _run(remote.store, outputs={"out": OUT}, change=change)

    assert remote.store.handshakes >= 2, "the handshake still asks whether the builder is there"
    assert remote.asked == []
    assert build.answer.result().result.status == BuildResultStatus.BUILT


async def test_a_post_build_hook_on_the_builder_is_not_cut_off() -> None:
    remote = Remote(SILENCE * 6, valid={OUT})

    async def hook(sink: LogSink) -> None:
        await sink.send(LogStartActivity(act_id=7, type=ActivityType.POST_BUILD_HOOK))

    remote.store.conn.during = hook
    build = await _run(remote.store, outputs={"out": OUT})
    assert build.answer.result().result.status == BuildResultStatus.BUILT
    assert remote.asked == []

    async def ended(sink: LogSink) -> None:
        await hook(sink)
        await sink.send(LogStopActivity(act_id=7))

    remote.store.conn.during = ended
    build = await _run(remote.store, outputs={"out": OUT})
    assert build.answer.result().result.status == BuildResultStatus.ALREADY_VALID


async def test_outputs_that_do_not_come_move_the_build() -> None:
    """After an answer such a pull fails the build (issue #12); here the builder gave none."""
    remote = Remote(valid={OUT}, beats=1)

    build = await _run(remote.store, outputs={"out": OUT}, stream=Streamed(fail_first=99))

    assert not build.answer.done()
    assert build.store_failures == {BUILDER: 1}, "one attempt: the store may be the only one that can do it"
    assert "never answered" in build.store_errors[BUILDER]


async def test_a_byte_that_comes_during_the_check_keeps_the_build() -> None:
    """This process stood still: what the builder sent waited unread, and looked like silence."""
    remote = Remote(SILENCE * 8, beats=1)
    remote.store.handshake = _then(remote.store.conn.beat)

    build = await _run(remote.store, outputs={"out": OUT})

    assert remote.store.handshakes >= 1
    assert build.answer.result().result.status == BuildResultStatus.BUILT


def _then(effect: Callable[[], None]) -> Callable[[], Awaitable[None]]:
    async def handshake() -> None:
        effect()

    return handshake


async def test_a_watch_that_wakes_late_counts_again(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(builders, "_LATE", 0.2)
    remote = Remote(beats=1)
    checked_at: list[float] = []
    remote.store.handshake = _then(lambda: checked_at.append(time.monotonic()))
    woke_at: list[float] = []

    async def stall() -> None:
        await anyio.sleep(SILENCE / 5)
        time.sleep(0.5)  # noqa: ASYNC251 -- the stall is the subject
        woke_at.append(time.monotonic())

    async with anyio.create_task_group() as tg:
        tg.start_soon(stall)
        await _run(remote.store, outputs={"out": OUT})

    assert checked_at[0] - woke_at[0] >= SILENCE


async def test_a_beat_is_no_output_of_the_build() -> None:
    """A holder's `max-silent-time` reads `last_output_at`: a beat that moved it would turn that limit off."""
    remote = Remote(SILENCE * 8, beats=None)
    started = time.monotonic()

    build = await _run(remote.store, outputs={"out": OUT})

    assert build.last_output_at is not None
    assert build.last_output_at - started < SILENCE * 4


async def test_a_builder_that_names_the_beat_and_sends_none_loses_the_build() -> None:
    """Its request or its first beat got lost: nothing else says that the wait ends."""
    remote = Remote(names=True)

    build = await _run(remote.store, outputs={"out": OUT})

    assert not build.answer.done()
    assert build.store_failures == {BUILDER: 1}


async def test_outputs_that_were_found_do_not_stay_on_the_builder() -> None:
    remote = Remote(valid={OUT}, beats=1)
    stream = Streamed()

    def held_by_a_request(build: QueuedBuild) -> None:
        build.wants_here = False
        build.holders.add(cast("Any", "request"))

    build = await _run(remote.store, outputs={"out": OUT}, change=held_by_a_request, stream=stream)

    assert build.held_outputs == {}
    assert len(stream.calls) == 1


async def test_one_build_at_a_time_asks_a_store_and_a_refusal_answers_all() -> None:
    """`sshd` allows ten sessions, and few are left for a question."""
    queue = BuildQueue()
    remote = Remote()
    asking: list[int] = [0, 0]

    async def slow() -> None:
        asking[0] += 1
        asking[1] = max(asking)
        await anyio.sleep(SILENCE)
        asking[0] -= 1
        raise ConnectionRefusedError("no session")

    remote.store.handshake = slow
    executor = fake_executor(
        queue, {BUILDER: remote.store}, local=FakeLocal(), silent_build_probe=SILENCE, handshake_timeout=10
    )
    builds = [await queued(queue, f"b{n}") for n in range(6)]
    with anyio.fail_after(10):
        async with anyio.create_task_group() as tg:
            for build in builds:
                tg.start_soon(executor.run, build, remote.store)

    assert asking[1] == 1
    assert remote.store.handshakes < len(builds)
    assert all(build.is_blacklisted(BUILDER) for build in builds)


async def test_a_hook_whose_end_got_lost_does_not_hold_the_build_for_ever(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(builders, "HOOK_PATIENCE", SILENCE * 2)
    remote = Remote(valid={OUT})

    async def hook(sink: LogSink) -> None:
        await sink.send(LogStartActivity(act_id=7, type=ActivityType.POST_BUILD_HOOK))

    remote.store.conn.during = hook
    build = await _run(remote.store, outputs={"out": OUT})
    assert build.answer.result().result.status == BuildResultStatus.ALREADY_VALID


async def test_a_byte_that_comes_during_a_refused_dial_keeps_the_build() -> None:
    remote = Remote(SILENCE * 8, beats=1)

    async def refuses_after_a_byte() -> None:
        remote.store.conn.beat()
        raise ConnectionRefusedError("no session")

    remote.store.handshake = refuses_after_a_byte

    build = await _run(remote.store, outputs={"out": OUT})

    assert remote.store.handshakes >= 1
    assert build.answer.result().result.status == BuildResultStatus.BUILT


async def test_a_refusal_says_nothing_to_a_later_question() -> None:
    queue = BuildQueue()
    remote = Remote(SILENCE * 4)
    executor = fake_executor(
        queue, {BUILDER: remote.store}, local=FakeLocal(), silent_build_probe=SILENCE, handshake_timeout=10
    )
    remote.store.handshake = _refuses
    refused = await queued(queue, "refused")
    later = await queued(queue, "later")
    with anyio.fail_after(10):
        await executor.run(refused, remote.store)
        remote.store.handshake = None
        await executor.run(later, remote.store)

    assert refused.is_blacklisted(BUILDER)
    assert later.answer.result().result.status == BuildResultStatus.BUILT


async def test_a_beat_that_comes_right_after_the_check_keeps_the_build() -> None:
    """The builder stood still. It wakes, and answers the new session before its beat leaves."""
    remote = Remote(SILENCE * 8, beats=1)
    asked = anyio.Event()
    remote.store.handshake = _then(asked.set)

    async def wakes() -> None:
        await asked.wait()
        await anyio.sleep(SILENCE / 2)
        while True:
            remote.store.conn.beat()
            await anyio.sleep(SILENCE / 4)

    async with anyio.create_task_group() as tg:
        tg.start_soon(wakes)
        build = await _run(remote.store, outputs={"out": OUT})
        tg.cancel_scope.cancel()

    assert build.answer.result().result.status == BuildResultStatus.BUILT


async def test_the_pull_of_found_outputs_waits_for_no_place() -> None:
    """Inside the build connection the pool counts nothing; after it, hung requests may hold every place."""
    remote = Remote(valid={OUT}, beats=1)
    events = remote.store.events = []
    remote.store.conn.events = events

    await _run(remote.store, outputs={"out": OUT}, stream=Streamed(events))

    assert events.index("transfer taken") < events.index("slot given back") < events.index("copy")
    assert events.index("copy") < events.index("transfer given back")


async def test_a_full_disk_here_is_not_the_builder_s() -> None:
    remote = Remote(valid={OUT}, beats=1)

    build = await _run(
        remote.store,
        outputs={"out": OUT},
        stream=Streamed(fail_first=99, error=OSError(errno.ENOSPC, "No space left on device")),
    )

    assert "No space left" in build.store_errors[BUILDER]
    assert remote.store.disk_full_until == 0.0
