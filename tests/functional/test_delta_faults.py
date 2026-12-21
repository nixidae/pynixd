"""Each point where a delta copy can fail, pushed and pulled: the copy sends the NAR instead, and leaves nothing behind.

``docs/design/delta-transfer.md``; nixidae/nixidae#1976. Each fault is armed in the process that runs both pynixds,
at the step it breaks. Every case asserts:

- the copy ends with the path valid in the destination, with the source's NAR;
- the delta fell back exactly when the fault breaks it (a collection between the two ops does not);
- the destination did not register the path before the fallback sent its NAR;
- no ``tmp-`` directory stays in the destination;
- the connection invariants of the suite hold, apart from the ones a case names with its reason.
"""

from __future__ import annotations

import contextlib
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Literal

import anyio
import pytest
from prometheus_client import REGISTRY

from pynixd.connection import Connection
from pynixd.delta import send_positions
from pynixd.handlers import delta_sink as sink_handlers, delta_source as source_handlers
from pynixd.serde import AddDeltaFilesRequest, ReadDeltaFilesRequest
from pynixd.store import daemon_delta, daemon_writes, transfer
from pynixd_store.manifest import read_files
from pynixd_store.store_path import StorePath
from tests._conftest.fault_proxy import FaultProxy
from tests._conftest.invariants import Invariant
from tests.conftest import NIX_BIN, run_subproc
from tests.functional._delta import add, client, copy, nar, pynixd, version

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Generator
    from pathlib import Path

    from nix_daemon_protocol.valid_path_info import ValidPathInfo
    from nix_daemon_protocol.wire_ops import WireRequest
    from pynixd.store.base import Store
    from pynixd.store.daemon import DaemonStore
    from pynixd.store.engine_store import EngineStore
    from pynixd.wire import NixWriter
    from pynixd_store.manifest import Manifest

Way = Literal["push", "pull"]

PAST_THE_END = 1 << 40


@dataclass
class Ends:
    """The two pynixds of one case: ``a`` holds both versions, ``b`` the first, and the copy takes the second from
    ``a`` to ``b``."""

    base: Path
    way: Way
    a: EngineStore
    b: EngineStore
    b_socket: Path
    a_peer: DaemonStore
    b_peer: DaemonStore
    #: The link of the peer the copy talks to: the destination's for a push, the source's for a pull.
    link: FaultProxy
    first: str
    second: str
    #: Whether the destination held the second version at each NAR fallback.
    held_at_fallback: list[bool] = field(default_factory=list)

    @property
    def src(self) -> Store:
        return self.a if self.way == "push" else self.a_peer

    @property
    def dst(self) -> Store:
        return self.b_peer if self.way == "push" else self.b

    @property
    def second_op(self) -> type[AddDeltaFilesRequest | ReadDeltaFilesRequest]:
        return AddDeltaFilesRequest if self.way == "push" else ReadDeltaFilesRequest


def _garbage(_manifest: Manifest) -> Generator[bytes]:
    yield b"not a manifest"


def _flipped(files: list[tuple[bytes, int]]) -> Generator[bytes]:
    pieces = read_files(files)
    first = next(pieces)
    yield bytes([first[0] ^ 1]) + first[1:]
    yield from pieces


def _broken(files: list[tuple[bytes, int]]) -> Generator[bytes]:
    first = next(read_files(files))
    yield first[: len(first) // 2]
    raise OSError("the disk went away in the middle of a file")


def _before_second_op(
    ends: Ends, act: Callable[[Connection], Awaitable[None]], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Run *act* once, on the copy's connection, just before it sends the second op of the delta."""
    send_request = Connection.send_request
    fired: list[bool] = []

    async def send_after_act(self: Connection, request: WireRequest, traceparent: str = "") -> None:
        if isinstance(request, ends.second_op) and not fired:
            fired.append(True)
            await act(self)
        await send_request(self, request, traceparent)

    monkeypatch.setattr(Connection, "send_request", send_after_act)


def _arm(ends: Ends, fault: str, monkeypatch: pytest.MonkeyPatch) -> None:
    push = ends.way == "push"
    match fault:
        case "corrupt-manifest":
            monkeypatch.setattr(daemon_writes if push else source_handlers, "encode", _garbage)
        case "bad-positions":

            async def past_the_end(dst: NixWriter, positions: list[int]) -> None:
                await send_positions(dst, [*positions, PAST_THE_END])

            monkeypatch.setattr(sink_handlers if push else daemon_delta, "send_positions", past_the_end)
        case "broken-stream":
            monkeypatch.setattr(daemon_writes if push else source_handlers, "read_files", _broken)
        case "digest-mismatch":
            monkeypatch.setattr(daemon_writes if push else source_handlers, "read_files", _flipped)
        case "disconnect":
            # The link drops both ways, as a network does: the peer's session ends, and this end reads its end.
            async def cut(_conn: Connection) -> None:
                ends.link.cut_every_link()

            _before_second_op(ends, cut, monkeypatch)
        case "collection":
            store = f"unix://{ends.b_socket}?root={ends.base / 'b'}"

            async def collect(_conn: Connection) -> None:
                await run_subproc([NIX_BIN, "store", "delete", "--store", store, ends.first])
                await run_subproc([NIX_BIN, "store", "gc", "--store", store])
                assert not await ends.b.engine.is_valid_path_uncached(ends.first)

            _before_second_op(ends, collect, monkeypatch)
        case _:
            raise AssertionError(f"no fault {fault}")


def _watch_fallbacks(ends: Ends, monkeypatch: pytest.MonkeyPatch) -> None:
    send_nars = transfer._send_nars  # noqa: SLF001 -- the step a fallback takes

    async def checked(src: Store, dst: Store, run: list[ValidPathInfo], cancel_event: anyio.Event | None) -> None:
        if any(str(info.path) == ends.second for info in run):
            ends.held_at_fallback.append(await ends.b.engine.is_valid_path_uncached(ends.second))
        await send_nars(src, dst, run, cancel_event)

    monkeypatch.setattr(transfer, "_send_nars", checked)


@contextlib.asynccontextmanager
async def _linked(listen: Path, upstream: Path) -> AsyncIterator[FaultProxy]:
    """A link to the pynixd at *upstream* that a case can cut."""
    proxy = FaultProxy(listen, upstream)
    async with proxy.running():
        await proxy.start()
        yield proxy


def _fallbacks(label: str) -> float:
    return REGISTRY.get_sample_value("pynixd_store_delta_fallbacks_total", {"store_id": label, "direction": "out"}) or 0


def _case(way: Way, fault: str, *, falls_back: bool = True, dirty: str | None = None) -> object:
    marks = [pytest.mark.allows(Invariant.DIRTY_CONNECTION, reason=dirty)] if dirty else []
    return pytest.param(way, fault, falls_back, id=f"{way}-{fault}", marks=marks)


_STOPS = "the exchange stops between its two ops, and the pool closes a connection that holds roots anyway"

CASES = [
    _case("push", "corrupt-manifest"),
    _case("pull", "corrupt-manifest", dirty=_STOPS),
    _case("push", "bad-positions", dirty=_STOPS),
    _case("pull", "bad-positions"),
    _case("push", "broken-stream", dirty="the sender stops in the middle of its body"),
    _case("pull", "broken-stream", dirty="the source ends the session in the middle of its stream"),
    _case("push", "digest-mismatch", dirty="the receiver refuses a file while the rest of the body is unread"),
    _case("pull", "digest-mismatch", dirty="the stage refuses a file while the rest of the stream is unread"),
    _case("push", "disconnect", dirty="the link drops between the two ops"),
    _case("pull", "disconnect", dirty="the link drops between the two ops"),
    _case("push", "collection", falls_back=False),
    _case("pull", "collection", falls_back=False),
]


@pytest.mark.parametrize(("way", "fault", "falls_back"), CASES)
async def test_a_fault_leaves_the_nar_route_and_nothing_else(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, way: Way, fault: str, falls_back: bool
) -> None:
    label = f"{way}-{fault}-{tmp_path.name}"
    first = await add(tmp_path / "a", version(tmp_path, 1))
    second = await add(tmp_path / "a", version(tmp_path, 2))
    async with (
        pynixd(tmp_path, "a", optimise=True) as (a, a_socket),
        pynixd(tmp_path, "b", optimise=True) as (b, b_socket),
        _linked(tmp_path / "a-link.sock", a_socket) as a_link,
        _linked(tmp_path / "b-link.sock", b_socket) as b_link,
        client(a_link.listen, tmp_path / "a") as a_peer,
        client(b_link.listen, tmp_path / "b") as b_peer,
    ):
        await copy(tmp_path, a_socket, b_socket, first)
        link = b_link if way == "push" else a_link
        ends = Ends(tmp_path, way, a, b, b_socket, a_peer, b_peer, link, first, second)
        _arm(ends, fault, monkeypatch)
        _watch_fallbacks(ends, monkeypatch)
        await transfer.stream_paths_store_to_store(
            ends.src, ends.dst, [StorePath(path=second)], peer_store_id=label, direction="out", delta_min_nar_size=0
        )
        assert _fallbacks(label) == (1 if falls_back else 0)
        assert ends.held_at_fallback == ([False] if falls_back else [])
        assert await b.engine.is_valid_path_uncached(second)
    assert nar(tmp_path / "b", second) == nar(tmp_path / "a", second)
    assert not list(b.engine.layout.real_store_dir.glob("tmp-*"))
