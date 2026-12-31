"""The beat a daemon sends a pynixd while it works on its build (``docs/design/liveness.md``, part A)."""

from __future__ import annotations

import dataclasses
from typing import TYPE_CHECKING, Any, cast

import anyio
import pytest

from nix_daemon_protocol.constants import FEATURE_PYNIXD_BUILD_BEAT, STDERR_LAST
from nix_daemon_protocol.context import ReadContext as ProtocolReadContext
from nix_daemon_protocol.logs import BUILD_BEAT, LogNext, LogResult, WireLogs
from nix_daemon_protocol.protocol import ResultType
from nix_daemon_protocol.wire_message import _nested_context
from pynixd import wire
from pynixd.build_beat import BEAT_INTERVAL, BEAT_SILENCE, beating
from pynixd.connection import ClientConn, Connection
from pynixd.exceptions import DelegationLoopError
from pynixd.serde import IsValidPathRequest, StorePath
from pynixd.serde.context import ReadContext, WriteContext

if TYPE_CHECKING:
    from nix_daemon_protocol.logs import LogMessage

INTERVAL = 0.02


class Client(ClientConn):
    """A client that counts what is posted to it."""

    def __init__(self, *features: str) -> None:
        super().__init__(cast("wire.NixWriter", None))
        self.standard_features = frozenset(features)
        self.posted: list[bytes] = []
        self.gone = False

    def post(self, data: bytes) -> None:
        self.posted.append(data)
        if self.gone:
            raise RuntimeError("the transport is closed")


async def _works() -> str:
    await anyio.sleep(INTERVAL * 5)
    return "answer"


async def test_a_client_that_named_the_feature_gets_a_beat_at_once_and_none_after_the_work() -> None:
    client = Client(FEATURE_PYNIXD_BUILD_BEAT)
    at_start: list[int] = []

    async def work() -> str:
        await anyio.sleep(INTERVAL / 4)
        at_start.append(len(client.posted))
        return await _works()

    assert await beating(client, work, INTERVAL) == "answer"
    assert at_start == [1]
    sent = len(client.posted)
    assert sent >= 3
    await anyio.sleep(INTERVAL * 3)
    assert len(client.posted) == sent


@pytest.mark.parametrize("client", [None, Client(), Client("pynixd-output-times-1")], ids=["none", "nix", "older"])
async def test_any_other_client_gets_none(client: Client | None) -> None:
    assert await beating(client, _works, INTERVAL) == "answer"
    assert client is None or client.posted == []


async def test_an_error_of_the_work_keeps_its_class() -> None:
    cause = ValueError("why")

    async def refuses() -> None:
        await anyio.sleep(INTERVAL)
        raise DelegationLoopError("/nix/store/x.drv", "s") from cause

    with pytest.raises(DelegationLoopError) as caught:
        await beating(Client(FEATURE_PYNIXD_BUILD_BEAT), refuses, INTERVAL)
    assert caught.value.__cause__ is cause


async def test_a_client_that_left_does_not_end_the_work() -> None:
    client = Client(FEATURE_PYNIXD_BUILD_BEAT)
    client.gone = True
    assert await beating(client, _works, INTERVAL) == "answer"


async def test_the_reader_of_a_log_stream_drops_a_beat() -> None:
    """A Nix client behind a relay aborts on a result of an activity it never saw start (``progress-bar.cc:348``)."""
    progress = LogResult(act_id=5, result_type=ResultType.PROGRESS)
    buf = wire.BytesWriter("stream")
    ctx = WriteContext(writer=buf, version=wire.PROTOCOL_VERSION)
    for msg in (BUILD_BEAT, LogNext(text="line"), BUILD_BEAT, progress):
        await msg.to_writer(ctx)
    buf.write_uint64(STDERR_LAST)
    got: list[LogMessage] = []
    beats: list[None] = []

    class Sink:
        async def send(self, message: LogMessage, /) -> None:
            got.append(message)

    logs = await WireLogs.from_reader(
        ReadContext(
            reader=wire.BytesReader(buf.get_bytes()),
            version=wire.PROTOCOL_VERSION,
            log_sink=Sink(),
            on_beat=lambda: beats.append(None),
        )
    )

    assert got == [LogNext(text="line"), progress]
    assert logs.messages == got
    assert len(beats) == 2


def test_the_context_of_a_nested_message_keeps_every_setting() -> None:
    """A response reads its log stream one level down. A field left out there is lost for every operation."""
    given = ReadContext(
        reader=wire.BytesReader(b""),
        version=7,
        log_sink=Client(),
        buffer_logs=False,
        raise_on_error=False,
        error_factory=ValueError,
        logger=cast("Any", object()),
        features=frozenset({"a"}),
        on_beat=lambda: None,
        experimental_features=frozenset({"b"}),
    )
    unset = ReadContext(reader=given.reader, version=0)
    names = [field.name for field in dataclasses.fields(ProtocolReadContext)]
    same = [name for name in names if getattr(given, name) == getattr(unset, name)]
    assert same == ["reader"], "each other field has a value of its own here, or this test cannot see it get lost"

    nested = _nested_context(given)

    assert {name for name in names if getattr(nested, name) != getattr(given, name)} == {"raise_on_error"}


class _Writer(wire.BytesWriter):
    """A writer whose peer reads nothing, and that counts how often a close waits for it."""

    def __init__(self) -> None:
        super().__init__("deaf")
        self.closes = 0

    async def close(self) -> None:
        self.closes += 1


async def test_a_call_starts_with_no_beat_and_a_connection_closes_once(monkeypatch: pytest.MonkeyPatch) -> None:
    writer = _Writer()
    conn = Connection(wire.BytesReader(b""), writer, "c")
    conn.connected = True
    conn.note_beat()
    at_the_request: list[float | None] = []

    async def send_request(_request: object, _traceparent: str = "") -> None:
        at_the_request.append(conn.beat_at)
        raise EOFError

    monkeypatch.setattr(conn, "send_request", send_request)
    with pytest.raises(EOFError):
        await conn.call(IsValidPathRequest(path=StorePath("/nix/store/x")))
    assert at_the_request == [None], "the beat of an earlier request would start the short limit of this one"

    await conn.close()
    await conn.close()
    assert writer.closes == 1


def test_three_beats_are_missed_before_silence_counts() -> None:
    assert BEAT_SILENCE == 3 * BEAT_INTERVAL
