"""Fetches the spans of rented machines and sends them to this pynixd's collector. ``docs/design/builder-traces.md``.

A machine is not trusted: every limit here is about what a build that broke out could send.
"""

from __future__ import annotations

import itertools
import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final

import aiohttp
import anyio
import anyio.to_thread
import structlog
from google.protobuf.message import DecodeError
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest

from . import ca_trust, metrics
from .daemon_extensions.pynixd_take_spans import PynixdTakeSpansRequest
from .exceptions import error_text

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable

    from google.protobuf.internal.containers import RepeatedCompositeFieldContainer
    from opentelemetry.proto.common.v1.common_pb2 import KeyValue
    from opentelemetry.proto.trace.v1.trace_pb2 import ScopeSpans, Span

    from nix_daemon_protocol.ids import StoreId

    from .config import TracingSettings
    from .connection import Connection
    from .store.reverse import ReverseStore

log = structlog.get_logger(__name__)

ASK_SECONDS: Final = 5.0
MOST_BYTES: Final = 256 * 1024
"""One answer: about 870 spans, and so 50 KiB/s for each machine."""
ANSWER_SECONDS: Final = 10.0
MOST_READ: Final = 2 * MOST_BYTES
"""One answer and the log lines before it."""
PAUSE_SECONDS: Final = 60.0
"""After a machine or the collector failed."""
LAST_SECONDS: Final = 2.0
"""How long the end of a machine waits for its last spans."""
WAITING_ANSWERS: Final = 4
"""Answers of all machines that wait for the collector. Past it a machine is not asked, and keeps its spans."""

MOST_SPANS: Final = 2_000
"""In one answer. Empty spans take 2 bytes, so the bytes alone allow 130,000."""
MOST_NAMES: Final = 200
"""Different span names of one machine, and different attributes: the collector has an index of each."""
MOST_ATTRIBUTES: Final = 64
MOST_EVENTS: Final = 16
MOST_CHARACTERS: Final = 2_000
"""Of one value. A name has a tenth of it."""
OTHER_NAME: Final = "other"
BUILD_NAME: Final = "nested build"
"""For each ``build NAME`` of a machine that has a queue of its own. ``pynixd.drv_path`` says which."""
AHEAD_NS: Final = 300 * 10**9
BEHIND_NS: Final = 86_400 * 10**9
"""The collector keeps its data by day, and a wrong clock would open days."""
DAY_NS: Final = 86_400 * 10**9
MOST_A_DAY: Final = 500 * 10**6
"""Bytes of all machines together. 38 machines that each send what they may make 170 GB."""
MOST_AT_ONCE: Final = 100 * 10**6
"""What a pynixd may send as soon as it starts: a host that restarts often does not get a new day each time."""

_SCALARS: Final = frozenset({"string_value", "bool_value", "int_value", "double_value"})


@dataclass(slots=True)
class Machine:
    """What a rewrite needs to know of the machine, and what it learned."""

    pool: str
    store_id: str
    names: set[str] = field(default_factory=set)
    keys: set[str] = field(default_factory=set)
    unreadable: bool = False
    """Its last answer was no request of OTLP."""


def rewritten(answer: bytes, machine: Machine, service: str, now_ns: int) -> tuple[bytes, int]:
    """*answer* as this pynixd vouches for it, and how many of its spans are left out. Blocking: run it in a thread.

    The resource is made here. A span is copied field by field, so nothing passes that no line below names.
    """
    try:
        read = ExportTraceServiceRequest.FromString(answer)
    except DecodeError:
        machine.unreadable = True
        return b"", 0
    made = ExportTraceServiceRequest()
    resource = made.resource_spans.add()
    for key, value in (
        ("service.name", service),
        ("pynixd.pool", machine.pool),
        ("pynixd.machine", machine.store_id),
    ):
        resource.resource.attributes.add(key=key).value.string_value = value
    scope = resource.scope_spans.add()
    scope.scope.name = "pynixd"
    seen = 0
    for span in (span for one in read.resource_spans for group in one.scope_spans for span in group.spans):
        seen += 1
        if len(scope.spans) < MOST_SPANS and _plausible(span, now_ns):
            _copy(span, scope, machine)
    kept = len(scope.spans)
    return (made.SerializeToString() if kept else b""), seen - kept


def _plausible(span: Span, now_ns: int) -> bool:
    return (
        len(span.trace_id) == 16
        and len(span.span_id) == 8
        and len(span.parent_span_id) in {0, 8}
        and now_ns - BEHIND_NS <= span.start_time_unix_nano <= span.end_time_unix_nano <= now_ns + AHEAD_NS
    )


def _known(word: str, known: set[str]) -> bool:
    if word not in known and len(known) >= MOST_NAMES:
        return False
    known.add(word)
    return True


def _copy(span: Span, scope: ScopeSpans, machine: Machine) -> None:
    name = BUILD_NAME if span.name.startswith("build ") else span.name[: MOST_CHARACTERS // 10]
    made = scope.spans.add(
        trace_id=span.trace_id,
        span_id=span.span_id,
        parent_span_id=span.parent_span_id,
        name=name if _known(name, machine.names) else OTHER_NAME,
        kind=span.kind,
        start_time_unix_nano=span.start_time_unix_nano,
        end_time_unix_nano=span.end_time_unix_nano,
    )
    _attributes(span.attributes, made.attributes, machine)
    made.status.code = span.status.code
    made.status.message = span.status.message[:MOST_CHARACTERS]
    for event in span.events[:MOST_EVENTS]:
        if span.start_time_unix_nano <= event.time_unix_nano <= span.end_time_unix_nano:
            noted = made.events.add(time_unix_nano=event.time_unix_nano, name=event.name[: MOST_CHARACTERS // 10])
            _attributes(event.attributes, noted.attributes, machine)


def _attributes(
    attributes: Iterable[KeyValue], into: RepeatedCompositeFieldContainer[KeyValue], machine: Machine
) -> None:
    # Made anew: a copy of the message would carry the fields that this protobuf does not know.
    for one in itertools.islice(attributes, MOST_ATTRIBUTES):
        kind = one.value.WhichOneof("value")
        if kind not in _SCALARS or len(one.key) > MOST_CHARACTERS // 10:
            continue
        if not _known(one.key, machine.keys):
            continue
        value = getattr(one.value, kind)
        setattr(into.add(key=one.key).value, kind, value[:MOST_CHARACTERS] if isinstance(value, str) else value)


@dataclass(slots=True, eq=False)
class _Following:
    """The loop of one machine."""

    hurry: anyio.Event = field(default_factory=anyio.Event)
    """The machine ends: ask now, until it has no more."""
    ended: anyio.Event = field(default_factory=anyio.Event)


class BuilderSpans:
    """One loop for each machine that asks it, and one that sends to the collector, an answer at a time."""

    def __init__(
        self, settings: TracingSettings, headers: dict[str, str], clock_ns: Callable[[], int] = time.time_ns
    ) -> None:
        if settings.endpoint is None:
            raise ValueError("the spans of builders need tracing.endpoint")
        self._endpoint = settings.endpoint
        self._headers = {**headers, "Content-Type": "application/x-protobuf"}
        self._timeout = aiohttp.ClientTimeout(total=settings.export_timeout)
        self._service = f"{settings.service_name}-builders"
        self._clock_ns = clock_ns
        self._following: dict[StoreId, _Following] = {}
        self._send, self._receive = anyio.create_memory_object_stream[tuple[Machine, bytes]](WAITING_ANSWERS)
        self._paused = False
        """The collector does not answer: no machine that ends waits for it."""
        self._may_send: float = MOST_AT_ONCE
        self._filled_at = clock_ns()
        self._over = False

    def _fits(self, size: int) -> bool:
        """Take *size* bytes from what may be sent now, which grows by :data:`MOST_A_DAY` in a day."""
        now = self._clock_ns()
        # A clock that goes back gives nothing, and takes nothing.
        grown = max(0, now - self._filled_at) * MOST_A_DAY / DAY_NS
        self._may_send, self._filled_at = min(MOST_AT_ONCE, self._may_send + grown), now
        if self._may_send >= size:
            self._may_send -= size
            self._over = self._over and self._may_send < MOST_AT_ONCE / 2
            return True
        if not self._over:
            self._over = True
            log.warning("builder_spans_over_the_limit", most_a_day=MOST_A_DAY)
        return False

    async def run(self) -> None:
        """Send what the loops bring. What the collector does not take is lost, and nobody is asked for a while."""
        async with aiohttp.ClientSession(timeout=self._timeout) as session:
            async for machine, answer in self._receive:
                body, lost = await anyio.to_thread.run_sync(rewritten, answer, machine, self._service, self._clock_ns())
                metrics.BUILDER_SPANS_DROPPED.inc(lost)
                if not body:
                    continue
                if not self._fits(len(body)):
                    metrics.BUILDER_SPANS_DROPPED.inc(await anyio.to_thread.run_sync(_count, body))
                    continue
                try:
                    async with session.post(
                        self._endpoint, data=body, headers=self._headers, ssl=await ca_trust.context()
                    ) as response:
                        response.raise_for_status()
                except (aiohttp.ClientError, TimeoutError, OSError, ValueError) as error:
                    metrics.BUILDER_SPANS_DROPPED.inc(await anyio.to_thread.run_sync(_count, body))
                    log.warning("builder_spans_not_sent", error=error_text(error), retry_in=PAUSE_SECONDS)
                    self._paused = True
                    await anyio.sleep(PAUSE_SECONDS)
                    self._paused = False

    async def follow(self, store: ReverseStore, pool: str) -> None:
        """Ask the machine of *store* until its connection ends, which cancels this."""
        if PynixdTakeSpansRequest.name not in store.features:
            return
        machine = Machine(pool, str(store.store_id))
        following = self._following[store.store_id] = _Following()
        try:
            while True:
                try:
                    await self._ask(store, machine, following)
                    return
                except Exception as error:  # noqa: BLE001 -- spans are a help, and no reason to lose a machine
                    log.warning("builder_spans_not_fetched", store_id=machine.store_id, error=error_text(error)[:200])
                with anyio.move_on_after(PAUSE_SECONDS):
                    await following.hurry.wait()
                    return
        finally:
            following.ended.set()
            if self._following.get(store.store_id) is following:
                del self._following[store.store_id]

    async def last(self, store_id: StoreId) -> None:
        """Wait until the machine of *store_id* has given its last spans, :data:`LAST_SECONDS` at most."""
        following = self._following.get(store_id)
        if following is None or self._paused:
            return
        following.hurry.set()
        with anyio.move_on_after(LAST_SECONDS):
            await following.ended.wait()

    async def _ask(self, store: ReverseStore, machine: Machine, following: _Following) -> None:
        """Over a connection of its own, as the health samples: no build waits for it. Return at the end of the machine."""
        conn = await store.create_conn()
        try:
            while True:
                last = following.hurry.is_set()
                with anyio.fail_after(ANSWER_SECONDS):
                    answer = await _take(conn)
                if machine.unreadable:
                    machine.unreadable = False
                    raise ValueError("the machine's answer is no OTLP request")
                if answer:
                    await self._send.send((machine, answer))
                elif last:
                    return
                if not last:
                    with anyio.move_on_after(ASK_SECONDS):
                        await following.hurry.wait()
        finally:
            with anyio.CancelScope(shield=True):
                await conn.close()


async def _take(conn: Connection) -> bytes:
    # Not `Connection.call`: its codec reads bytes of any length. The budget also covers what the machine says before.
    conn.r.budget = MOST_READ
    await conn.send_request(PynixdTakeSpansRequest(max_bytes=MOST_BYTES))
    await conn.w.drain()
    await conn.r.drain_stderr()
    answer = await conn.r.read_bytes(MOST_BYTES)
    metrics.BUILDER_SPANS_DROPPED.inc(min(await conn.r.read_uint64(), MOST_BYTES))
    return answer


def _count(body: bytes) -> int:
    return sum(len(s.spans) for r in ExportTraceServiceRequest.FromString(body).resource_spans for s in r.scope_spans)
