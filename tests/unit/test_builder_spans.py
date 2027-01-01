"""The controller forwards the spans of rented machines, and trusts none of them. `docs/design/builder-traces.md`."""

from __future__ import annotations

import contextlib
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import anyio
import pytest
import structlog
from aiohttp import web
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest

from nix_daemon_protocol.constants import STDERR_LAST, STDERR_NEXT
from nix_daemon_protocol.ids import StoreId
from pynixd import Server, builder_spans, metrics
from pynixd.builder_spans import MOST_BYTES, BuilderSpans, Machine, rewritten
from pynixd.config import TracingSettings
from pynixd.daemon_extensions.pynixd_take_spans import PynixdTakeSpansRequest
from pynixd.wire import BytesReader, BytesWriter

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable

    from opentelemetry.proto.trace.v1.trace_pb2 import Span

SECOND = 10**9
NOW = 1_800_000_000 * SECOND
TRACE, SPAN, PARENT = b"t" * 16, b"s" * 8, b"p" * 8
NAME = StoreId("provisioned-1")


def _request(*names: str, **fields: Any) -> ExportTraceServiceRequest:
    request = ExportTraceServiceRequest()
    resource = request.resource_spans.add()
    resource.resource.attributes.add(key="service.name").value.string_value = "pynixd-of-the-controller"
    scope = resource.scope_spans.add()
    for name in names:
        times = {"start_time_unix_nano": NOW - SECOND, "end_time_unix_nano": NOW}
        ids = {"trace_id": TRACE, "span_id": SPAN, "parent_span_id": PARENT}
        scope.spans.add(name=name, **{**times, **ids, **fields})
    return request


def _machine() -> Machine:
    return Machine("rented", str(NAME))


def _spans(body: bytes) -> list[Span]:
    request = ExportTraceServiceRequest.FromString(body)
    return [span for one in request.resource_spans for scope in one.scope_spans for span in scope.spans]


def _rewritten(request: ExportTraceServiceRequest, machine: Machine | None = None) -> tuple[list[Span], int]:
    body, lost = rewritten(request.SerializeToString(), machine or _machine(), "pynixd-builders", NOW)
    return _spans(body), lost


def test_a_span_keeps_its_place_and_gets_where_it_is_from() -> None:
    request = _request("NarFromPath")
    span = request.resource_spans[0].scope_spans[0].spans[0]
    span.attributes.add(key="pynixd.bytes").value.int_value = 7
    span.status.code, span.status.message = 2, "gone"
    span.events.add(time_unix_nano=NOW, name="retry").attributes.add(key="n").value.int_value = 1
    body, lost = rewritten(request.SerializeToString(), _machine(), "pynixd-builders", NOW)

    assert lost == 0
    [resource] = ExportTraceServiceRequest.FromString(body).resource_spans
    assert [(one.key, one.value.string_value) for one in resource.resource.attributes] == [
        ("service.name", "pynixd-builders"),
        ("pynixd.pool", "rented"),
        ("pynixd.machine", NAME),
    ]
    [made] = _spans(body)
    assert made == span


@pytest.mark.parametrize(
    "fields",
    [
        {"end_time_unix_nano": NOW + 301 * SECOND},
        {"start_time_unix_nano": NOW - 86_401 * SECOND},
        {"start_time_unix_nano": NOW + 1},
        {"trace_id": b"short"},
        {"span_id": b""},
        {"parent_span_id": b"x"},
    ],
    ids=["ahead", "old", "ends-before-it-starts", "trace-id", "span-id", "parent-id"],
)
def test_a_span_that_cannot_be_true_goes(fields: dict[str, Any]) -> None:
    assert _rewritten(_request("x", **fields)) == ([], 1)


def test_an_answer_that_is_no_request_is_nothing() -> None:
    assert rewritten(b"\xff" * 100, _machine(), "s", NOW) == (b"", 0)


def test_the_number_of_spans_is_limited() -> None:
    kept, lost = _rewritten(_request(*["x"] * (builder_spans.MOST_SPANS + 5)))
    assert (len(kept), lost) == (builder_spans.MOST_SPANS, 5)


def test_a_machine_has_a_limited_number_of_names_and_attributes() -> None:
    """Over all its answers: the collector has an index of each."""
    machine = _machine()
    first, _lost = _rewritten(_request(*[f"name-{n}" for n in range(builder_spans.MOST_NAMES)]), machine)
    assert "other" not in {span.name for span in first}
    request = _request("name-0", "one-more")
    for span, key in zip(request.resource_spans[0].scope_spans[0].spans, ("known", "one-more"), strict=True):
        span.attributes.add(key=key).value.int_value = 1
    machine.keys |= {"known", *(f"key-{n}" for n in range(builder_spans.MOST_NAMES - 1))}
    second, _lost = _rewritten(request, machine)
    assert [span.name for span in second] == ["name-0", "other"]
    assert [[one.key for one in span.attributes] for span in second] == [["known"], []]


def test_what_a_span_holds_is_limited() -> None:
    request = _request("n" * 5_000)
    span = request.resource_spans[0].scope_spans[0].spans[0]
    span.attributes.add(key="list").value.array_value.values.add().string_value = "x"
    span.attributes.add(key="long").value.string_value = "x" * 5_000
    span.attributes.add(key="k" * 5_000).value.int_value = 1
    for number in range(100):
        span.attributes.add(key=f"key-{number}").value.int_value = number
        span.events.add(name="e" * 5_000, time_unix_nano=NOW)
    span.status.message = "x" * 5_000
    [made], _lost = _rewritten(request)
    assert len(made.name) == 200
    values = {one.key: one.value for one in made.attributes}
    assert len(values["long"].string_value) == 2_000
    assert "list" not in values
    assert max(map(len, values)) <= 200
    assert len(values) == builder_spans.MOST_ATTRIBUTES - 2
    assert (len(made.events), len(made.events[0].name)) == (builder_spans.MOST_EVENTS, 200)
    assert len(made.status.message) == 2_000


def test_an_event_outside_its_span_goes() -> None:
    request = _request("x")
    span = request.resource_spans[0].scope_spans[0].spans[0]
    for at in (NOW - 2 * SECOND, NOW, NOW + 1, 2**63):
        span.events.add(name="e", time_unix_nano=at)
    [made], _lost = _rewritten(request)
    assert [event.time_unix_nano for event in made.events] == [NOW]


def test_a_field_that_nobody_knows_goes() -> None:
    """A copy of the message would carry it, whatever its length."""
    request = _request("x")
    span = request.resource_spans[0].scope_spans[0].spans[0]
    span.attributes.add(key="known").value.int_value = 1
    # Field 99, of the type "length and bytes".
    unknown = b"\x9a\x06\x90\x4e" + b"x" * 10_000
    span.attributes[0].MergeFromString(unknown)
    span.attributes[0].value.MergeFromString(unknown)
    span.MergeFromString(unknown)
    assert len(request.SerializeToString()) > 30_000
    body, _lost = rewritten(request.SerializeToString(), _machine(), "s", NOW)
    assert len(body) < 500
    assert [one.key for one in _spans(body)[0].attributes] == ["known"]


def test_the_builds_of_a_machine_have_one_name() -> None:
    """Each is a name of its own there, and would take the place of the names that say something."""
    machine = _machine()
    _rewritten(_request(*[f"build number-{n}" for n in range(builder_spans.MOST_NAMES + 5)]), machine)
    [made], _lost = _rewritten(_request("NarFromPath"), machine)
    assert made.name == "NarFromPath"
    assert machine.names == {"nested build", "NarFromPath"}


class Fed(BytesReader):
    """The reader of one connection, which each answer goes into."""

    def __init__(self) -> None:
        super().__init__(b"", "machine")

    def feed(self, data: bytes) -> None:
        budget = self.budget
        super().__init__(data, "machine")
        self.budget = budget


class Rented:
    """A machine that gives *answers*, one for each question, and then nothing."""

    def __init__(self, *answers: bytes, says: str = "") -> None:
        self.says = says
        self.store_id = NAME
        self.features = frozenset({PynixdTakeSpansRequest.name})
        self.answers = list(answers)
        self.asked = 0
        self.closed = 0

    async def create_conn(self) -> Any:
        return SimpleNamespace(
            send_request=self._send, w=SimpleNamespace(drain=self._drain), r=Fed(), close=self._close
        )

    async def _send(self, request: PynixdTakeSpansRequest) -> None:
        assert request.max_bytes == MOST_BYTES
        self.asked += 1

    async def _drain(self) -> None: ...

    async def _close(self) -> None:
        self.closed += 1


def _answering(machine: Rented) -> Any:
    create = machine.create_conn

    async def create_conn() -> Any:
        conn = await create()

        async def send(request: PynixdTakeSpansRequest) -> None:
            await machine._send(request)
            writer = BytesWriter("machine")
            if machine.says:
                writer.write_uint64(STDERR_NEXT)
                writer.write_string(machine.says)
            writer.write_uint64(STDERR_LAST)
            writer.write_bytes(machine.answers.pop(0) if machine.answers else b"")
            writer.write_uint64(0)
            conn.r.feed(writer.get_bytes())

        conn.send_request = send
        return conn

    machine.create_conn = create_conn  # type: ignore[method-assign]
    return cast("Any", machine)


@contextlib.asynccontextmanager
async def _collector(answer: Callable[[web.Request], Awaitable[web.StreamResponse]]) -> AsyncIterator[str]:
    app = web.Application()
    app.router.add_post("/v1/traces", answer)
    # The default waits 60 s for a request that a test leaves open.
    runner = web.AppRunner(app, shutdown_timeout=0.1)
    await runner.setup()
    try:
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        host, port = runner.addresses[0][:2]
        yield f"http://{host}:{port}/v1/traces"
    finally:
        await runner.cleanup()


@contextlib.asynccontextmanager
async def _forwarding(url: str, **settings: Any) -> AsyncIterator[tuple[BuilderSpans, anyio.abc.TaskGroup]]:
    spans = BuilderSpans(TracingSettings(endpoint=url, **settings), {"Authorization": "Bearer t"}, lambda: NOW)
    with anyio.fail_after(20):
        async with anyio.create_task_group() as group:
            group.start_soon(spans.run)
            yield spans, group
            group.cancel_scope.cancel()


async def test_the_last_spans_come_before_the_end(monkeypatch: pytest.MonkeyPatch) -> None:
    """More than one answer has room for, and with the token of this pynixd."""
    monkeypatch.setattr(builder_spans, "ASK_SECONDS", 3600)
    got: list[tuple[str | None, list[str]]] = []

    async def take(request: web.Request) -> web.Response:
        got.append((request.headers.get("Authorization"), [span.name for span in _spans(await request.read())]))
        return web.Response()

    machine = Rented()
    async with _collector(take) as url, _forwarding(url) as (spans, group):
        group.start_soon(spans.follow, _answering(machine), "rented")
        while not machine.asked:
            await anyio.lowlevel.checkpoint()
        machine.answers = [_request(name).SerializeToString() for name in ("one", "two", "three")]
        await spans.last(NAME)
        assert machine.closed == 1
        while len(got) < 3:
            await anyio.sleep(0.01)
    assert got == [("Bearer t", ["one"]), ("Bearer t", ["two"]), ("Bearer t", ["three"])]


async def test_a_silent_collector_keeps_no_machine(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(builder_spans, "ASK_SECONDS", 0)
    monkeypatch.setattr(builder_spans, "LAST_SECONDS", 0.2)
    reached = anyio.Event()

    async def silent(_request: web.Request) -> web.Response:
        reached.set()
        await anyio.sleep_forever()
        raise AssertionError

    machine = Rented(*[_request("x").SerializeToString()] * 1000)
    async with _collector(silent) as url, _forwarding(url, export_timeout=5) as (spans, group):
        group.start_soon(spans.follow, _answering(machine), "rented")
        await reached.wait()
        with anyio.fail_after(3):
            await spans.last(NAME)
        # One at the collector, the ones that wait, and the one that the loop holds: the machine keeps the others.
        assert machine.asked <= builder_spans.WAITING_ANSWERS + 3


async def test_a_collector_that_refuses_costs_the_spans_and_a_pause() -> None:
    async def refuse(_request: web.Request) -> web.Response:
        return web.Response(status=500)

    machine = Rented(_request("one", "two").SerializeToString())
    before = metrics.BUILDER_SPANS_DROPPED._value.get()
    async with _collector(refuse) as url, _forwarding(url) as (spans, group):
        group.start_soon(spans.follow, _answering(machine), "rented")
        while not spans._paused:
            await anyio.sleep(0.01)
        assert metrics.BUILDER_SPANS_DROPPED._value.get() - before == 2
        asked = machine.asked
        await spans.last(NAME)
        assert machine.asked == asked, "nobody waits for a collector that does not answer"


async def test_all_machines_together_have_a_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    """Two machines share it, what comes after it is counted, and time gives more."""
    monkeypatch.setattr(builder_spans, "ASK_SECONDS", 0.01)
    # Two answers fit, and not a third.
    monkeypatch.setattr(builder_spans, "MOST_AT_ONCE", 500)
    monkeypatch.setattr(builder_spans, "MOST_A_DAY", 500)
    got: list[str] = []

    async def take(request: web.Request) -> web.Response:
        body = await request.read()
        assert 167 < len(body) <= 250
        got.extend(span.name for span in _spans(body))
        return web.Response()

    machine, other = Rented(), Rented()
    other.store_id = StoreId("provisioned-2")
    dropped = metrics.BUILDER_SPANS_DROPPED._value.get
    before = dropped()
    now = NOW
    with structlog.testing.capture_logs() as lines:
        async with _collector(take) as url, _forwarding(url) as (spans, group):
            spans._clock_ns = lambda: now
            for one in (machine, other):
                group.start_soon(spans.follow, _answering(one), "rented")
            for name, to in (("first", machine), ("second", other)):
                to.answers.append(_request(name).SerializeToString())
                while name not in got:
                    await anyio.sleep(0.01)
            for to in (machine, other):
                to.answers.append(_request("too", "much").SerializeToString())
            while dropped() - before < 4:
                await anyio.sleep(0.01)
            now += builder_spans.DAY_NS // 2
            machine.answers.append(
                _request("tomorrow", start_time_unix_nano=now, end_time_unix_nano=now).SerializeToString()
            )
            while "tomorrow" not in got:
                await anyio.sleep(0.01)
    assert got == ["first", "second", "tomorrow"]
    assert dropped() - before == 4
    assert [line["event"] for line in lines] == ["builder_spans_over_the_limit"], "told once"


def test_what_may_be_sent_grows_with_time_and_has_a_top(monkeypatch: pytest.MonkeyPatch) -> None:
    now = NOW
    spans = BuilderSpans(TracingSettings(endpoint="http://x/"), {}, lambda: now)
    most, day = builder_spans.MOST_AT_ONCE, builder_spans.MOST_A_DAY
    assert spans._fits(most)
    assert not spans._fits(1)
    now += builder_spans.DAY_NS // 10
    assert spans._fits(day // 10)
    assert not spans._fits(1)
    now += 100 * builder_spans.DAY_NS
    assert spans._fits(0)
    now -= 3600 * SECOND
    assert spans._fits(most), "a clock that goes back takes nothing"
    assert not spans._fits(1), "a long pause gives no more than a start"


async def test_an_answer_that_is_too_long_is_not_read(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(builder_spans, "PAUSE_SECONDS", 0)
    machine = Rented(b"x" * (MOST_BYTES + 1), _request("next").SerializeToString())
    got = anyio.Event()

    async def take(request: web.Request) -> web.Response:
        assert [span.name for span in _spans(await request.read())] == ["next"]
        got.set()
        return web.Response()

    async with _collector(take) as url, _forwarding(url) as (spans, group):
        group.start_soon(spans.follow, _answering(machine), "rented")
        await got.wait()
        assert machine.closed == 1, "the connection that lost its place is closed"


async def test_a_machine_that_talks_too_much_is_cut() -> None:
    machine = Rented(says="x" * (builder_spans.MOST_READ + 1))
    spans = BuilderSpans(TracingSettings(endpoint="http://collector"), {})
    with structlog.testing.capture_logs() as lines, anyio.fail_after(10):
        async with anyio.create_task_group() as group:
            group.start_soon(spans.follow, _answering(machine), "rented")
            while "builder_spans_not_fetched" not in {line["event"] for line in lines}:
                await anyio.sleep(0.01)
            group.cancel_scope.cancel()
    # The codec has its own line before.
    assert lines[-1]["event"] == "builder_spans_not_fetched"
    assert machine.closed == 1


async def test_a_machine_that_answers_nonsense_is_asked_less(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(builder_spans, "ASK_SECONDS", 0.01)
    machine = Rented(*[b"\xff" * 100] * 1000)
    with structlog.testing.capture_logs() as lines:
        async with _forwarding("http://127.0.0.1:9") as (spans, group):
            group.start_soon(spans.follow, _answering(machine), "rented")
            while not lines:
                await anyio.sleep(0.01)
            asked = machine.asked
            await anyio.sleep(0.2)
            assert machine.asked == asked
    assert len(lines) == 1


async def test_a_token_that_is_no_header_ends_no_daemon() -> None:
    async def take(_request: web.Request) -> web.Response:
        return web.Response()

    machine = Rented(_request("x").SerializeToString())
    with anyio.fail_after(10):
        async with _collector(take) as url, anyio.create_task_group() as group:
            spans = BuilderSpans(TracingSettings(endpoint=url), {"Authorization": "Bearer a\nb"}, lambda: NOW)
            group.start_soon(spans.run)
            group.start_soon(spans.follow, _answering(machine), "rented")
            while not spans._paused:
                await anyio.sleep(0.01)
            group.cancel_scope.cancel()


async def test_a_machine_that_registers_again_keeps_its_loop() -> None:
    """The old loop can end after the new one began."""
    spans = BuilderSpans(TracingSettings(endpoint="http://collector"), {})
    first, second = Rented(), Rented()
    with anyio.fail_after(10):
        async with anyio.create_task_group() as group:
            old = anyio.CancelScope()

            async def follow_the_old() -> None:
                with old:
                    await spans.follow(_answering(first), "rented")

            group.start_soon(follow_the_old)
            while not first.asked:
                await anyio.lowlevel.checkpoint()
            group.start_soon(spans.follow, _answering(second), "rented")
            while not second.asked:
                await anyio.lowlevel.checkpoint()
            old.cancel()
            while not first.closed:
                await anyio.lowlevel.checkpoint()
            await spans.last(NAME)
            assert second.closed == 1


async def test_the_last_question_comes_after_the_last_build() -> None:
    """The builds that end while the store drains have spans too."""
    did: list[str] = []

    async def drain_store(_store_id: StoreId, *, drain_timeout: float) -> None:
        did.append(f"drain {drain_timeout}")

    async def last(_store_id: StoreId) -> None:
        did.append("last")

    server = SimpleNamespace(
        scheduler=SimpleNamespace(drain_store=drain_store, forget_store=lambda _: did.append("forget")),
        ctx=SimpleNamespace(builder_spans=SimpleNamespace(last=last), _stores={NAME: object()}),
        _configured=set[StoreId](),
    )
    await Server._forget_store(cast("Any", server), NAME, 5.0)
    assert did == ["drain 5.0", "last", "forget"]


async def test_an_older_machine_is_not_asked() -> None:
    machine = Rented()
    machine.features = frozenset()
    spans = BuilderSpans(TracingSettings(endpoint="http://collector"), {})
    with anyio.fail_after(5):
        await spans.follow(cast("Any", machine), "rented")
        await spans.last(NAME)
    assert machine.asked == 0
