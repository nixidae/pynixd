"""The stream of a build on a builder reaches the client as it arrives.

A stream kept with `keep_logs=True` and sent on when the build ends leaves the client of a long build reading
nothing until then, and holds every message as an object (nixidae/nixidae#1632).
"""

from __future__ import annotations

from typing import TYPE_CHECKING, cast

import anyio
import pytest

from nix_daemon_protocol.ids import StoreId
from nix_daemon_protocol.logs import ActivityField, LogResult, LogStartActivity, LogStopActivity
from nix_daemon_protocol.protocol import ActivityType, FieldType, ResultType, Verbosity
from pynixd import builders, wire
from pynixd.build_queue import BuildQueue
from pynixd.builders import _OutputClock
from pynixd.serde import BuildDerivationResponse, BuildResult, BuildResultStatus
from pynixd.serde.context import WriteContext
from tests._conftest.execution import FakeLocal, Logs, fake_executor, queued
from tests._conftest.placement import FakeStore

if TYPE_CHECKING:
    from nix_daemon_protocol.context import LogSink
    from nix_daemon_protocol.logs import LogMessage
    from nix_daemon_protocol.wire_ops import WireRequest
    from pynixd.connection import ClientConn

BUILDER = StoreId("builder1")
LINE = "compiling chrome"
ACTIVITY = 7
LOCAL = 42
"""The id this daemon gives the builder's activity."""


class Client:
    def __init__(self) -> None:
        self.received = b""
        self.got_line = anyio.Event()

    async def send_raw(self, raw: bytes) -> None:
        self.received += raw
        if LINE.encode() in self.received:
            self.got_line.set()


def _line(act_id: int = ACTIVITY, text: str = LINE) -> LogResult:
    return LogResult(
        act_id=act_id,
        result_type=ResultType.BUILD_LOG_LINE,
        fields=[ActivityField(type=FieldType.STRING, valstr=text)],
    )


def _start(act_id: int = ACTIVITY) -> LogStartActivity:
    return LogStartActivity(act_id=act_id, level=Verbosity.INFO, type=ActivityType.BUILD, text="x")


async def _serialized(message: LogMessage) -> bytes:
    writer = wire.BytesWriter()
    await message.to_writer(WriteContext(writer=writer, version=wire.PROTOCOL_VERSION))
    return writer.get_bytes()


async def test_a_line_reaches_the_client_before_the_build_ends() -> None:
    ends = anyio.Event()

    async def prints(sink: LogSink) -> None:
        await sink.send(_start())
        await sink.send(_line())

    async def builds(request: WireRequest) -> BuildDerivationResponse:
        del request
        await ends.wait()
        return BuildDerivationResponse(result=BuildResult(status=int(BuildResultStatus.BUILT)))

    store = FakeStore(BUILDER)
    store.conn.during = prints
    store.conn.answer = builds
    queue = BuildQueue()
    logs = Logs()
    executor = fake_executor(queue, {store.store_id: store}, local=FakeLocal(), logs=logs)
    client = Client()
    async with queue.sending(), anyio.create_task_group() as tg:
        build = await queued(queue)
        await queue.subscribe(build.build_id, cast("ClientConn", client))
        tg.start_soon(executor.run, build, store)

        with anyio.fail_after(5):
            await client.got_line.wait()
        assert not build.answer.done()
        ends.set()
    assert logs.written[0][1] == f"{LINE}\n".encode()


async def test_an_attempt_that_raises_closes_the_activities_it_opened(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(builders, "next_activity_id", lambda: LOCAL)

    async def starts(sink: LogSink) -> None:
        await sink.send(_start())

    async def drops(request: WireRequest) -> BuildDerivationResponse:
        del request
        raise ConnectionResetError(104, "Connection reset by peer")

    store = FakeStore(BUILDER)
    store.conn.during = starts
    store.conn.answer = drops
    queue = BuildQueue()
    executor = fake_executor(queue, {store.store_id: store}, local=FakeLocal())
    build = await queued(queue)

    await executor.run(build, store)

    assert not build.answer.done(), "the build goes back to the queue"
    assert await _serialized(LogStopActivity(act_id=LOCAL)) in build.log_bytes()


async def test_two_builders_with_the_same_activity_id_reach_a_client_apart(monkeypatch: pytest.MonkeyPatch) -> None:
    """Two build pods share a pid, so their ids collide; a stop of one ended the other's activity in the client,
    which aborted on its next result (nixidae/nixidae#1856)."""
    ids = iter((100, 101))
    monkeypatch.setattr(builders, "next_activity_id", lambda: next(ids))
    one, two = await queued(BuildQueue()), await queued(BuildQueue())
    first, second = _OutputClock(one), _OutputClock(two)

    await first.send(_start())
    await second.send(_start())
    await first.send(LogStopActivity(act_id=ACTIVITY))
    await second.send(_line(text="still building"))

    assert one.log_bytes() == await _serialized(_start(100)) + await _serialized(LogStopActivity(act_id=100))
    assert two.log_bytes() == await _serialized(_start(101)) + await _serialized(_line(101, "still building"))


async def test_a_result_for_an_activity_that_never_started_is_dropped() -> None:
    """`handleJSONLogMessage` (`logging.cc:461`) drops it too: a client's progress bar aborts on it."""
    queue = BuildQueue()
    build = await queued(queue)

    await _OutputClock(build).send(_line())

    assert build.log_bytes() == b""
