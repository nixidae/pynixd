"""Nix's store methods on `Store`, over a store that answers wire requests (`docs/design/store-interface.md`).

The base class builds each request and reads the response. Two rules are its
own: a daemon error raises instead of reading as an empty answer, and
`unmarked()` turns `LocalDBStore`'s access marks off for the calls inside it.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, cast

import pytest

from nix_daemon_protocol.drv_output import DrvOutput
from nix_daemon_protocol.ensure_path import EnsurePathRequest, EnsurePathResponse
from nix_daemon_protocol.logs import LogError
from nix_daemon_protocol.query_path_info import QueryPathInfoRequest, QueryPathInfoResponse
from nix_daemon_protocol.query_valid_paths import QueryValidPathsRequest, QueryValidPathsResponse
from nix_daemon_protocol.realisation import Realisation
from nix_daemon_protocol.register_drv_output import RegisterDrvOutputRequest, RegisterDrvOutputResponse
from nix_daemon_protocol.signature import Signature
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from pynixd.daemon_extensions import QueryClosureWithInfoRequest, QueryClosureWithInfoResponse
from pynixd.exceptions import BackendError
from pynixd.serde import ContentAddress, NARHash, StorePath, Time, UnkeyedValidPathInfo
from pynixd.session import Session, current, entered
from pynixd.store.abilities import Unsupported, WritableStore
from pynixd.store.base import Store, marking, unmarked
from pynixd.store.wire_methods import WireBuilds, WireWrites
from pynixd_store.source import Pieces

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterable

    from nix_daemon_protocol.wire_ops import WireRequest, WireResponse

HELLO = StorePath(path="/nix/store/00000000000000000000000000000001-hello")
GONE = StorePath(path="/nix/store/00000000000000000000000000000002-gone")
HELLO_DRV = StorePath(path="/nix/store/00000000000000000000000000000003-hello.drv")

INFO = UnkeyedValidPathInfo(
    deriver=StorePath(path=""),
    nar_hash=NARHash("0" * 64),
    references=set(),
    registration_time=Time(0),
    nar_size=1,
    ultimate=False,
    sigs={Signature(name="k", signature="x")},
    ca=ContentAddress(""),
)


class WireStore:
    """Answers each request with the response the test gave, and keeps what it was asked."""

    def __init__(self, answer: WireResponse) -> None:
        self.answer = answer
        self.asked: list[tuple[WireRequest, Any]] = []
        self.marked: list[bool] = []

    async def execute(self, request: WireRequest) -> WireResponse:
        """Keep *request* with the client of the session it runs under."""
        self.asked.append((request, current().client))
        self.marked.append(marking())
        return self.answer

    async def query_closure_with_info(self, paths: Iterable[StorePath]) -> list[ValidPathInfo]:
        """`Store`'s own, so a method built on it asks this fake."""
        return await Store.query_closure_with_info(_store(self), paths)


def _store(fake: WireStore) -> Store:
    return cast("Store", fake)


async def test_query_path_info_gives_the_info_with_its_path() -> None:
    fake = WireStore(QueryPathInfoResponse.fast(valid=True, info=INFO))

    info = await Store.query_path_info(_store(fake), HELLO)

    assert info is not None
    assert info.path == HELLO
    assert info.info == INFO
    [(request, _)] = fake.asked
    assert isinstance(request, QueryPathInfoRequest)
    assert request.path == HELLO


async def test_query_path_info_gives_none_for_a_path_the_store_lacks() -> None:
    fake = WireStore(QueryPathInfoResponse.fast(valid=False))

    assert await Store.query_path_info(_store(fake), GONE) is None


async def test_a_daemon_error_raises_and_is_not_an_empty_answer() -> None:
    """`call` keeps the error in the logs and the body empty: "nothing valid" was the answer before."""
    answer = QueryValidPathsResponse()
    answer.logs.add(LogError(msg="error: cannot open the database"))
    fake = WireStore(answer)

    with pytest.raises(BackendError, match="cannot open the database"):
        await Store.query_valid_paths(_store(fake), {HELLO})


async def test_query_valid_paths_streams_a_substitution_to_the_client() -> None:
    fake = WireStore(QueryValidPathsResponse(paths={HELLO}))
    client = object()

    with entered(Session(client=cast("Any", client))):
        valid = await Store.query_valid_paths(_store(fake), {HELLO, GONE}, substitute=True)

    assert valid == {HELLO}
    [(request, asked_with)] = fake.asked
    assert isinstance(request, QueryValidPathsRequest)
    assert request.substitute == 1
    assert request.paths == {HELLO, GONE}
    assert asked_with is client


async def test_unmarked_turns_the_marks_off_inside_its_block_only() -> None:
    fake = WireStore(QueryPathInfoResponse.fast(valid=False))

    await Store.query_path_info(_store(fake), HELLO)
    with unmarked():
        await Store.query_path_info(_store(fake), HELLO)
    await Store.query_path_info(_store(fake), HELLO)

    assert fake.marked == [True, False, True]


async def test_register_drv_output_sends_both_shapes_of_the_realisation() -> None:
    """The codec writes the shape the peers agreed on (`realisation-with-path-not-hash`), so the request holds both."""
    fake = WireStore(RegisterDrvOutputResponse())
    signature = Signature(name="k", signature="x")
    realisation = Realisation(
        id=DrvOutput(drv_hash="sha256:" + "0" * 64, output_name="out"), out_path=HELLO, signatures=[signature]
    )

    await WireWrites.register_drv_output(cast("Any", _store(fake)), realisation, HELLO_DRV)

    [(request, _)] = fake.asked
    assert isinstance(request, RegisterDrvOutputRequest)
    assert request.realisation == realisation
    assert request.keyed_drv_output is not None
    assert request.keyed_drv_output.drv_path == HELLO_DRV
    assert request.keyed_drv_output.output_name == "out"
    assert request.unkeyed_realisation is not None
    assert str(request.unkeyed_realisation.out_path) == str(HELLO)
    assert request.unkeyed_realisation.signatures == {signature}


async def test_register_drv_output_refuses_a_realisation_with_no_output_path() -> None:
    fake = WireStore(RegisterDrvOutputResponse())

    with pytest.raises(ValueError, match="no output path"):
        await WireWrites.register_drv_output(cast("Any", _store(fake)), Realisation(), HELLO_DRV)
    assert fake.asked == []


async def test_ensure_path_streams_to_the_client_and_raises_a_daemon_error() -> None:
    """The substitute goal reads the raised error as a miss."""
    answer = EnsurePathResponse(value=1)
    answer.logs.add(LogError(msg="error: path is not valid"))
    fake = WireStore(answer)
    client = object()

    with entered(Session(client=cast("Any", client))), pytest.raises(BackendError, match="path is not valid"):
        await WireBuilds.ensure_path(cast("Any", _store(fake)), HELLO)
    [(request, asked_with)] = fake.asked
    assert isinstance(request, EnsurePathRequest)
    assert request.path == HELLO
    assert asked_with is client


async def test_query_closure_sizes_reads_each_size_from_the_closure() -> None:
    """A store with no faster answer reads the sizes from `query_closure_with_info`."""
    seed = ValidPathInfo(path=HELLO, info=INFO.model_copy(update={"nar_size": 42}))
    reference = ValidPathInfo(path=GONE, info=INFO.model_copy(update={"nar_size": 7}))
    fake = WireStore(QueryClosureWithInfoResponse(infos=[seed, reference]))

    sizes = await Store.query_closure_sizes(_store(fake), [HELLO])

    assert sizes == {HELLO: 42, GONE: 7}
    [(request, _)] = fake.asked
    assert isinstance(request, QueryClosureWithInfoRequest)
    assert request.paths == {HELLO}


async def test_a_store_has_no_external_builders() -> None:
    assert await Store.external_builder_systems(_store(WireStore(QueryPathInfoResponse.fast(valid=False))), None) == (
        frozenset()
    )


class NativeStore:
    """A store with no daemon that adds one path at a time, as a binary cache does."""

    store_id = "native"
    daemon_client = None

    def __init__(self) -> None:
        self.added: list[tuple[StorePath, bytes, bool]] = []

    async def add_to_store(
        self, info: ValidPathInfo, source: Pieces, *, repair: bool = False, dont_check_sigs: bool = False
    ) -> None:
        del repair
        self.added.append((info.path, await source.read(64), dont_check_sigs))


async def _two_paths() -> AsyncIterator[tuple[ValidPathInfo, Pieces]]:
    for path, nar in ((HELLO, b"hello"), (GONE, b"gone")):
        yield ValidPathInfo(path=path, info=INFO), Pieces(_pieces(nar))


async def _pieces(nar: bytes) -> AsyncIterator[bytes]:
    yield nar


async def test_a_store_with_no_wire_adds_many_paths_one_at_a_time() -> None:
    """`Store::addMultipleToStore` (`store-api.cc:220`): `addToStore` per path, in the order of the stream."""
    fake = NativeStore()

    await WritableStore.add_multiple_to_store(cast("Any", fake), 2, _two_paths(), dont_check_sigs=True)

    assert fake.added == [(HELLO, b"hello", True), (GONE, b"gone", True)]


async def test_a_wire_store_with_no_daemon_refuses_a_write() -> None:
    fake = NativeStore()

    with pytest.raises(Unsupported, match="store native has no daemon to write to"):
        await WireWrites.add_to_store(cast("Any", fake), ValidPathInfo(path=HELLO, info=INFO), Pieces(_pieces(b"")))
