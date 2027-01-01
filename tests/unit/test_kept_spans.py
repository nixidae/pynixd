"""A rented machine keeps its spans for its controller. `docs/design/builder-traces.md`."""

from __future__ import annotations

import os
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import anyio
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest

from nix_daemon_protocol.constants import PROTOCOL_VERSION
from pynixd.config import PynixdSettings, ReverseInitiatorSettings, TracingSettings
from pynixd.daemon_extensions.pynixd_take_spans import PynixdTakeSpansRequest
from pynixd.handlers.pynixd_take_spans import PynixdTakeSpansHandler
from pynixd.instance import keeps_spans, optional_modules
from pynixd.kept_spans import KeptSpans, SpanStore
from pynixd.serde.auth import Role
from pynixd.serde.context import ReadContext, WriteContext
from pynixd.state import WATCHING_OPS
from pynixd.wire import BytesReader, BytesWriter

EVERYTHING = 10**9


def _names(answer: tuple[bytes, int]) -> list[str]:
    request = ExportTraceServiceRequest.FromString(answer[0])
    return [span.name for one in request.resource_spans for scope in one.scope_spans for span in scope.spans]


async def _started(kept: KeptSpans | None = None) -> SpanStore:
    return await anyio.to_thread.run_sync(SpanStore, TracingSettings(schedule_delay=3600), kept)


async def test_the_controller_takes_each_span_once() -> None:
    """Also one that ended just now, which the processor of the SDK still has."""
    store = await _started()
    store.tracing.span("one", 1, 2, {"pynixd.bytes": 3})
    assert _names(await store.take(EVERYTHING)) == ["one"]
    store.tracing.span("two", 1, 2, {})
    assert _names(await store.take(EVERYTHING)) == ["two"]
    assert await store.take(EVERYTHING) == (b"", 0)


async def test_a_forked_child_has_one_thread() -> None:
    """The SDK starts its thread again in each forked child. ``unshare(CLONE_NEWUSER)`` then fails with EINVAL, and each
    build with a saved tree failed on a rented machine. nixidae/nixidae#2494."""
    store = await _started()
    read, write = os.pipe()
    pid = os.fork()
    if pid == 0:
        try:
            os.write(write, str(len(os.listdir("/proc/self/task"))).encode())  # noqa: ASYNC240 -- in the child
        finally:
            os._exit(0)
    os.close(write)
    try:
        assert os.read(read, 16) == b"1"
    finally:
        os.close(read)
        os.waitpid(pid, 0)
    # The thread of this process goes on.
    store.tracing.span("one", 1, 2, {})
    assert _names(await store.take(EVERYTHING)) == ["one"]


async def test_batches_together_are_one_request() -> None:
    store = await _started()
    for name in ("one", "two", "three"):
        store.tracing.span(name, 1, 2, {})
        store.tracing.provider.force_flush()
    assert _names(await store.take(EVERYTHING)) == ["one", "two", "three"]


async def test_an_answer_is_no_longer_than_asked() -> None:
    store = await _started()
    for name in ("one", "two", "three"):
        store.tracing.span(name, 1, 2, {})
        store.tracing.provider.force_flush()
    batch = len((await (await _with_one_span()).take(EVERYTHING))[0])
    first = await store.take(batch * 2 + 1)
    assert len(first[0]) <= batch * 2 + 1
    assert _names(first) == ["one", "two"]
    assert _names(await store.take(EVERYTHING)) == ["three"]


async def _with_one_span() -> SpanStore:
    store = await _started()
    store.tracing.span("one", 1, 2, {})
    return store


async def test_a_batch_that_never_fits_does_not_stay() -> None:
    store = await _with_one_span()
    assert await store.take(10) == (b"", 1)
    assert await store.take(EVERYTHING) == (b"", 0)


async def test_a_batch_that_never_fits_hides_no_other() -> None:
    """The controller reads an empty answer as the end."""
    store = await _started()
    for name in ("x" * 1000, "two"):
        store.tracing.span(name, 1, 2, {})
        store.tracing.provider.force_flush()
    answer = await store.take(500)
    assert (_names(answer), answer[1]) == (["two"], 1)


async def test_only_an_administrator_takes_spans() -> None:
    store = await _with_one_span()
    refused: list[str] = []

    async def send_error(text: str) -> None:
        refused.append(text)

    writer = BytesWriter("test")
    await PynixdTakeSpansRequest(max_bytes=EVERYTHING).to_writer(WriteContext(writer=writer, version=PROTOCOL_VERSION))
    for role, wanted in ((Role.USER, None), (Role.ADMIN, ["one"])):
        reader = BytesReader(writer.get_bytes()[8:], "test")
        proxy = SimpleNamespace(
            read_context=ReadContext(reader=reader, version=PROTOCOL_VERSION),
            send_error=send_error,
            ctx=SimpleNamespace(kept_spans=store),
        )
        answer = await PynixdTakeSpansHandler().handle(cast("Any", SimpleNamespace(proxy=proxy, role=role)))
        assert (None if answer is None else _names((cast("Any", answer).spans, 0))) == wanted
    assert len(refused) == 1


async def test_a_machine_that_nobody_asks_keeps_the_newest() -> None:
    store = await _started(KeptSpans(limit=2000))
    for number in range(100):
        store.tracing.span(f"span-{number}", 1, 2, {})
        store.tracing.provider.force_flush()
    answer = await store.take(EVERYTHING)
    names = _names(answer)
    assert 0 < len(answer[0]) <= 2000
    assert answer[1] == 100 - len(names)
    assert names == [f"span-{number}" for number in range(100 - len(names), 100)]


def test_who_keeps_spans() -> None:
    dial = ReverseInitiatorSettings(enabled=True, join_ticket=Path("/ticket"))
    plain = ReverseInitiatorSettings(enabled=True)
    rented = PynixdSettings(reverse_initiator=dial)
    assert keeps_spans(rented)
    assert "kept_spans" in optional_modules(rented, [])
    assert not keeps_spans(PynixdSettings(reverse_initiator=plain))
    assert not keeps_spans(PynixdSettings(reverse_initiator=dial, tracing=TracingSettings(endpoint="http://collector")))
    assert not keeps_spans(PynixdSettings(reverse_initiator=dial, more_reverse_initiators={"two": dial}))
    assert not keeps_spans(PynixdSettings())


def test_a_controller_that_asks_is_no_client() -> None:
    """The idle guard of a machine reads this: a question every 5 s would keep it alive for ever."""
    assert PynixdTakeSpansRequest.name in WATCHING_OPS
