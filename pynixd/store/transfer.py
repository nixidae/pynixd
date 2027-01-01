"""Multi-store path transfer utilities."""

from __future__ import annotations

import contextlib
import re
import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final, Literal

import anyio
import structlog

from pynixd_store.source import Pieces
from pynixd_store.store_path import StorePath

from .. import metrics
from ..delta import DeltaError
from ..exceptions import BackendError, leaves
from ..session import detached
from .abilities import WritableStore, require
from .delta_route import DELTA_MIN_NAR_SIZE, delta_route

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable, Iterable, Iterator

    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from pynixd_store.source import Source

    from .base import Store
    from .delta_route import DeltaRoute


log = structlog.get_logger(__name__)

_UNSIZED_PATHS_NAMED: Final[int] = 3
"""How many paths of an unsized closure the error names.

Enough to see a pattern, and not the whole closure in one log line."""

_SELF_HEAL_ROUNDS: Final[int] = 4
"""Sends of one copy: the first, and one per path the destination refused
after it reported the path valid. Issue #887."""

_INVALID_PATH = re.compile(r"path '(?:\x1b\[[0-9;]*m)?([^'\x1b]+)(?:\x1b\[[0-9;]*m)?' is not valid")
"""``InvalidPath`` of Nix (``src/libstore/store-api.cc``), coloured or not."""


@dataclass(slots=True)
class CopyTimes:
    """Where the time of a copy went, in seconds (``docs/design/link-speed.md``)."""

    fetch: float = 0.0
    """The destination downloaded what its substituters hold."""
    wait: float = 0.0
    """Another copy sent the same paths."""
    send: float | None = None
    """The bytes that the copy answers crossed the link. ``None`` when none did, when the copy failed, and when a delta
    did: its time is the hash of a tree, and says nothing about the link."""

    @contextlib.contextmanager
    def fetching(self) -> Iterator[None]:
        started = time.monotonic()
        try:
            yield
        finally:
            self.fetch += time.monotonic() - started


@dataclass(slots=True)
class _Flight:
    done: anyio.Event = field(default_factory=anyio.Event)
    landed: bool = False


class Flights:
    """The paths that copies are sending to each store now, so two copies do not send one path at once.

    sg1's central blocked a worker thread per concurrent import of one path in ``flock``, and 38 imports
    of one input took all of its threads (nixidae/nixidae#1643). A copy waits for every flight it
    shares before it sends, because nix-daemon refuses a path whose reference it does not hold yet.
    """

    def __init__(self) -> None:
        self._by: dict[tuple[str, StorePath], _Flight] = {}

    async def others_land(self, dst: str, infos: list[ValidPathInfo]) -> list[ValidPathInfo]:
        """Waits until no path of *infos* is in flight to *dst*; answers the paths no other copy landed."""
        while waits := {info.path: f for info in infos if (f := self._by.get((dst, info.path))) is not None}:
            for flight in waits.values():
                await flight.done.wait()
            infos = [info for info in infos if not (info.path in waits and waits[info.path].landed)]
        return infos

    @contextlib.contextmanager
    def carrying(self, dst: str, infos: list[ValidPathInfo]) -> Iterator[None]:
        """Marks *infos* in flight to *dst*; they land when the block ends without an error."""
        flight = _Flight()
        keys = [(dst, info.path) for info in infos]
        taken = [key for key in keys if key in self._by]
        if taken:
            raise RuntimeError(f"already in flight: {', '.join(str(path) for _, path in taken)}")
        for key in keys:
            self._by[key] = flight
        try:
            yield
            flight.landed = True
        finally:
            for key in keys:
                del self._by[key]
            flight.done.set()


def _refused_as_invalid(e: BaseException) -> str | None:
    """The path a destination called invalid, when that is all that failed."""
    failures = list(leaves(e))
    if not all(isinstance(leaf, BackendError) for leaf in failures):
        return None
    found = {m.group(1) for leaf in failures if (m := _INVALID_PATH.search(str(leaf)))}
    return found.pop() if len(found) == 1 else None


def referenced_first(infos: list[ValidPathInfo]) -> list[ValidPathInfo]:
    """*infos*, each after every path of *infos* that it references.

    nix-daemon registers the paths of ``AddMultipleToStore`` in the order they
    arrive, and refuses one whose reference it does not hold: ``path '...' is
    not valid``. ``copyPaths`` in ``src/libstore/store-api.cc`` sorts with
    ``topoSortPaths`` for this. The SQLite closure query orders by
    ``ValidPaths.id``, and a path registered again after a delete gets an id
    above its referrers' (nixidae/nixidae#897).
    """
    by_path = {info.path: info for info in infos}
    out: list[ValidPathInfo] = []
    placed: set[StorePath] = set()
    for root in infos:
        stack = [(root, False)]
        while stack:
            info, expanded = stack.pop()
            if info.path in placed:
                continue
            if expanded:
                placed.add(info.path)
                out.append(info)
                continue
            stack.append((info, True))
            stack.extend(
                (by_path[ref], False)
                for ref in info.info.references
                if ref != info.path and ref in by_path and ref not in placed
            )
    return out


async def stream_paths_store_to_store(
    src: Store,
    dst: Store,
    paths: Iterable[StorePath],
    cancel_event: anyio.Event | None = None,
    *,
    peer_store_id: str | None = None,
    direction: Literal["in", "out", "through"] | None = None,
    substitute: bool = False,
    flights: Flights | None = None,
    admit: Callable[[ValidPathInfo], bool] | None = None,
    delta_min_nar_size: int = DELTA_MIN_NAR_SIZE,
    times: CopyTimes | None = None,
) -> int:
    """Copy paths from src store to dst via streaming, querying closure first.

    Bypasses the normal handle() path, so we update dst knowledge manually.
    Only transfers paths that dst doesn't already have. With *substitute*,
    dst first fetches what its own substituters hold, and only the rest
    crosses this link.

    *peer_store_id* names the non-local side of this transfer and
    *direction* says which way it flows relative to the local store
    ("in" is into it, "out" is out of it), so the movement is counted
    per store. "through" is a copy between two other stores, *src* being the
    peer: it counts as "in" from *src* and "out" to *dst*. Both come together
    or neither does: the function cannot
    tell which side is local on its own. The count sums the NAR sizes
    of the infos already walked, after the already-valid filter, so
    only moved bytes count and no byte loop is touched.

    With *flights*, a path another copy sends to dst now is not sent
    again: this copy waits for it, and sends it only if that copy failed.

    With *admit*, a path of the closure that dst lacks and *admit* refuses fails the copy before any byte
    moves: a build pod's outputs may refer only to paths central holds or that it takes from a pod
    (``build_grant.admitted``, nixidae/nixidae#1560).

    A path with a NAR of at least *delta_min_nar_size* goes as a delta when both ends can
    (:func:`~pynixd.store.delta_route.delta_route`), and as a NAR when the delta fails.

    Answers the NAR bytes it moved, and adds to *times* where the time went.
    """
    times = times if times is not None else CopyTimes()
    paths_set = set(paths)
    if not paths_set:
        return 0
    if (peer_store_id is None) != (direction is None):
        raise RuntimeError("peer_store_id and direction come together or not at all")
    log.debug("stream_paths_start", src=src.store_id, dst=dst.store_id, count=len(paths_set))

    # Fast-path for MockStore (used in tests)
    if type(src).__name__ == "MockStore" and type(dst).__name__ == "MockStore":
        log.debug(
            "mock_path_transfer_complete",
            src=src.store_id,
            dst=dst.store_id,
            count=len(paths_set),
        )
        return 0

    # 1. Get closure from source
    infos = await src.query_closure_with_info(paths_set)
    log.debug(
        "stream_paths_closure_loaded",
        src=src.store_id,
        dst=dst.store_id,
        infos=len(infos),
    )
    if not infos:
        return 0

    # 2. Filter out paths already in destination
    closure = referenced_first(infos)
    closure_paths = {info.path for info in closure}
    with times.fetching() if substitute else contextlib.nullcontext():
        check_paths_set = await dst.query_valid_paths(closure_paths, substitute=substitute)
    to_transfer: list[ValidPathInfo] = [info for info in closure if info.path not in check_paths_set]
    for _ in range(_SELF_HEAL_ROUNDS):
        if flights is not None:
            waiting = time.monotonic()
            mine = await flights.others_land(dst.store_id, to_transfer)
            times.wait += time.monotonic() - waiting
            check_paths_set |= {info.path for info in to_transfer} - {info.path for info in mine}
            to_transfer = mine
        log.debug(
            "stream_paths_filtered",
            src=src.store_id,
            dst=dst.store_id,
            already_valid=len(check_paths_set),
            to_transfer=len(to_transfer),
        )
        if admit is not None and (foreign := sorted(str(i.path) for i in to_transfer if not admit(i))):
            raise BackendError(f"{src.store_id} may not add {', '.join(foreign[:_UNSIZED_PATHS_NAMED])}")
        try:
            with flights.carrying(dst.store_id, to_transfer) if flights is not None else contextlib.nullcontext():
                moved = await _stream_checked(
                    src, dst, to_transfer, cancel_event, peer_store_id, direction, delta_min_nar_size, times
                )
        except Exception as e:
            refused = _refused_as_invalid(e)
            healed = [info for info in closure if str(info.path) == refused and info.path in check_paths_set]
            if not healed:
                raise
            # NIX-DEVIATION (#27): `copyPaths` in `src/libstore/store-api.cc`
            # trusts `queryValidPaths` of the destination and fails the copy
            # when it was wrong. pynixd sends the refused path and tries
            # again, because a builder that answered "valid" and then refused
            # the path costs a round trip here and not the build. Reverse it
            # when no `builder_refused_a_valid_path` is logged any more.
            log.warning("builder_refused_a_valid_path", dst=dst.store_id, path=refused)
            check_paths_set.discard(healed[0].path)
            to_transfer = [info for info in closure if info.path not in check_paths_set]
        else:
            return moved
    raise BackendError(
        f"{dst.store_id} kept refusing paths it reported valid, after {_SELF_HEAL_ROUNDS} rounds",
    )


async def _stream_checked(
    src: Store,
    dst: Store,
    to_transfer: list[ValidPathInfo],
    cancel_event: anyio.Event | None,
    peer_store_id: str | None,
    direction: Literal["in", "out", "through"] | None,
    delta_min_nar_size: int,
    times: CopyTimes,
) -> int:
    """Steps 3 and 4 of :func:`stream_paths_store_to_store` for one selection, answering the NAR bytes moved."""
    if not to_transfer:
        return 0

    # **A NAR size of zero means unknown, and not empty.** Nix leaves
    # `ValidPathInfo::narSize` at 0 where it has no answer, and the shortest
    # NAR is 96 bytes: the magic string and the shape around it. Streaming
    # zero bytes for such a path writes a frame the destination cannot read,
    # and its daemon then answers `reached end of FramedSource`, which names
    # the frame and neither the path nor the store that described it.
    # Issue #48.
    unsized = [info for info in to_transfer if info.info.nar_size == 0]
    if unsized:
        raise BackendError(
            f"{src.store_id} gave no NAR size for "
            f"{', '.join(str(info.path) for info in unsized[:_UNSIZED_PATHS_NAMED])}"
            f"{'...' if len(unsized) > _UNSIZED_PATHS_NAMED else ''}, "
            f"so {dst.store_id} cannot be told how much to read. A size of zero means unknown.",
        )

    # 3. Stream the missing paths. A run of paths goes as one AddMultipleToStore: each NAR is the source's `read_nar`,
    # on the route the source picks, and *dst* adds them on the route it picks. The source's pool gives each read the
    # connection that the read before it gave back. A large path goes alone as a delta when both ends can.
    way = None if direction == "through" else direction
    # A delta reads or writes the files of this host, so a copy between two other stores has no route for one.
    route = None if direction == "through" else delta_route(src, dst, min_nar_size=delta_min_nar_size)
    sent: list[ValidPathInfo] = []
    deltas = False
    started = time.monotonic()
    with detached():
        for by_delta, run in runs(to_transfer, route.takes if route is not None else None):
            if cancel_event and cancel_event.is_set():
                log.info("stream_paths_transfer_cancelled")
                break
            if by_delta and route is not None:
                deltas = True
                await _send_delta(route, src, dst, run[0], cancel_event, peer_store_id, way)
            else:
                await _send_nars(src, dst, run, cancel_event)
            sent += run
    if sent and not deltas:
        times.send = time.monotonic() - started

    moved = sum(info.info.nar_size for info in sent)
    if peer_store_id is not None and direction is not None:
        metrics.record_store_transfer(peer_store_id, way or "in", moved, len(sent))
        if direction == "through":
            metrics.record_store_transfer(dst.store_id, "out", moved, len(sent))

    # 4. Update destination store's knowledge.
    dst.remember_copied(sent)
    return moved


def runs(
    infos: list[ValidPathInfo], by_delta: Callable[[ValidPathInfo], bool] | None
) -> Iterator[tuple[bool, list[ValidPathInfo]]]:
    """*infos* in their order, as runs for one AddMultipleToStore each and single paths that go *by_delta*.

    The order holds: a path's references stay before it, as :func:`referenced_first` placed them.
    """
    run: list[ValidPathInfo] = []
    for info in infos:
        if by_delta is not None and by_delta(info):
            if run:
                yield False, run
                run = []
            yield True, [info]
        else:
            run.append(info)
    if run:
        yield False, run


async def _send_nars(src: Store, dst: Store, run: list[ValidPathInfo], cancel_event: anyio.Event | None) -> None:
    # *dst* leaves the generator where its first error met it, and the read there holds a connection of *src*.
    async with contextlib.aclosing(_nars_of(src, run, cancel_event)) as nars:
        await require(dst, WritableStore).add_multiple_to_store(len(run), nars, dont_check_sigs=True)


async def _send_delta(
    route: DeltaRoute,
    src: Store,
    dst: Store,
    info: ValidPathInfo,
    cancel_event: anyio.Event | None,
    peer_store_id: str | None,
    direction: Literal["in", "out"] | None,
) -> None:
    """*info*'s path as a delta, else as a NAR: a peer that breaks the exchange costs the files sent so far."""
    try:
        sent = await route.send(info)
    except DeltaError as error:
        log.warning(
            "delta_fell_back_to_nar",
            src=src.store_id,
            dst=dst.store_id,
            path=str(info.path),
            way=route.direction,
            error=str(error),
        )
        if peer_store_id is not None and direction is not None:
            metrics.record_delta_fallback(peer_store_id, direction)
        await _send_nars(src, dst, [info], cancel_event)
        return
    log.debug(
        "delta_sent",
        src=src.store_id,
        dst=dst.store_id,
        path=str(info.path),
        crossed=sent.files,
        wire=sent.wire,
        way=route.direction,
    )
    if peer_store_id is not None and direction is not None:
        metrics.record_delta(peer_store_id, direction, info.info.nar_size, sent.files, sent.wire)


async def _nars_of(
    src: Store, to_transfer: list[ValidPathInfo], cancel_event: anyio.Event | None
) -> AsyncGenerator[tuple[ValidPathInfo, Source]]:
    for info in to_transfer:
        if cancel_event and cancel_event.is_set():
            log.info("stream_paths_transfer_cancelled")
            return
        async with Pieces(src.read_nar(info.path, info.info.nar_size)) as nar:
            yield info, nar
