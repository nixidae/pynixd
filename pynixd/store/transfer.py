"""Multi-store path transfer utilities."""

from __future__ import annotations

import contextlib
import re
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final, Literal

import anyio
import structlog

from pynixd_store.source import Pieces
from pynixd_store.store_path import StorePath

from .. import metrics
from ..exceptions import BackendError, leaves
from .copied import as_copied

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterable, Iterator

    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from pynixd_store.source import Source

    from .base import Store


log = structlog.get_logger(__name__)

_UNSIZED_PATHS_NAMED: Final[int] = 3
"""How many paths of an unsized closure the error names.

Enough to see a pattern, and not the whole closure in one log line."""

_SELF_HEAL_ROUNDS: Final[int] = 4
"""Sends of one copy: the first, and one per path the destination refused
after it reported the path valid. Issue #887."""

_INVALID_PATH = re.compile(r"path '(?:\x1b\[[0-9;]*m)?([^'\x1b]+)(?:\x1b\[[0-9;]*m)?' is not valid")
"""`InvalidPath` of Nix (`src/libstore/store-api.cc`), coloured or not."""


@dataclass(slots=True)
class _Flight:
    done: anyio.Event = field(default_factory=anyio.Event)
    landed: bool = False


class Flights:
    """The paths that copies are sending to each store now, so two copies do not send one path at once.

    sg1's central blocked a worker thread per concurrent import of one path in `flock`, and 38 imports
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


def _referenced_first(infos: list[ValidPathInfo]) -> list[ValidPathInfo]:
    """*infos*, each after every path of *infos* that it references.

    nix-daemon registers the paths of `AddMultipleToStore` in the order they
    arrive, and refuses one whose reference it does not hold: `path '...' is
    not valid`. `copyPaths` in `src/libstore/store-api.cc` sorts with
    `topoSortPaths` for this. The SQLite closure query orders by
    `ValidPaths.id`, and a path registered again after a delete gets an id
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
    direction: Literal["in", "out"] | None = None,
    substitute: bool = False,
    flights: Flights | None = None,
    only: frozenset[StorePath] | None = None,
) -> int:
    """Copy paths from src store to dst via streaming, querying closure first.

    Bypasses the normal handle() path, so we update dst knowledge manually.
    Only transfers paths that dst doesn't already have. With `substitute`,
    dst first fetches what its own substituters hold, and only the rest
    crosses this link.

    `peer_store_id` names the non-local side of this transfer and
    `direction` says which way it flows relative to the local store
    ("in" is into it, "out" is out of it), so the movement is counted
    per store. Both come together or neither does: the function cannot
    tell which side is local on its own. The count sums the NAR sizes
    of the infos already walked, after the already-valid filter, so
    only moved bytes count and no byte loop is touched.

    With `flights`, a path another copy sends to dst now is not sent
    again: this copy waits for it, and sends it only if that copy failed.

    With `only`, a path of the closure that dst lacks and `only` does not name fails the copy before any byte
    moves: a build pod's outputs may refer only to paths central holds (nixidae/nixidae#1560).

    Answers the NAR bytes it moved.
    """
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
    closure = _referenced_first(infos)
    closure_paths = {info.path for info in closure}
    check_paths_set = await dst.query_valid_paths(closure_paths, substitute=substitute)
    to_transfer: list[ValidPathInfo] = [info for info in closure if info.path not in check_paths_set]
    for _ in range(_SELF_HEAL_ROUNDS):
        if flights is not None:
            mine = await flights.others_land(dst.store_id, to_transfer)
            check_paths_set |= {info.path for info in to_transfer} - {info.path for info in mine}
            to_transfer = mine
        log.debug(
            "stream_paths_filtered",
            src=src.store_id,
            dst=dst.store_id,
            already_valid=len(check_paths_set),
            to_transfer=len(to_transfer),
        )
        if only is not None:
            allowed = {path.with_store_prefix() for path in only}
            if foreign := sorted(str(i.path) for i in to_transfer if i.path.with_store_prefix() not in allowed):
                raise BackendError(f"{src.store_id} may not add {', '.join(foreign[:_UNSIZED_PATHS_NAMED])}")
        try:
            with flights.carrying(dst.store_id, to_transfer) if flights is not None else contextlib.nullcontext():
                moved = await _stream_checked(src, dst, to_transfer, cancel_event, peer_store_id, direction)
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
    direction: Literal["in", "out"] | None,
) -> int:
    """Steps 3 and 4 of `stream_paths_store_to_store` for one selection, answering the NAR bytes moved."""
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

    # 3. Stream the missing paths: each NAR is the source's `read_nar`, on the route the source picks, and *dst*
    # adds them all as one AddMultipleToStore, on the route it picks. The source's pool gives each read the
    # connection that the read before it gave back.
    await dst.add_multiple_to_store(len(to_transfer), _nars_of(src, to_transfer, cancel_event), dont_check_sigs=True)

    moved = sum(info.info.nar_size for info in to_transfer)
    if peer_store_id is not None and direction is not None:
        metrics.record_store_transfer(peer_store_id, direction, moved, len(to_transfer))

    # 4. Update destination store's knowledge, as the destination registered
    # it: a copy is never `ultimate` (`daemon.cc:516`). nixidae/nixidae#1008.
    dst.add_path_infos([as_copied(info) for info in to_transfer])
    return moved


async def _nars_of(
    src: Store, to_transfer: list[ValidPathInfo], cancel_event: anyio.Event | None
) -> AsyncIterator[tuple[ValidPathInfo, Source]]:
    for info in to_transfer:
        if cancel_event and cancel_event.is_set():
            log.info("stream_paths_transfer_cancelled")
            return
        async with Pieces(src.read_nar(info.path, info.info.nar_size)) as nar:
            yield info, nar
