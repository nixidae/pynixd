"""A builder fetches the fixed-output inputs it lacks from upstream, so pynixd does not push them.

An EC2 builder took the Chromium engine's 11.3 GB of fixed-output inputs from dynhetz at 9 MB/s on 2026-12-21.
`docs/design/fixed-input-fetch.md`.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from nix_daemon_protocol.build_derivation import BuildDerivationRequest
from nix_daemon_protocol.build_result import BuildMode, BuildResultStatus
from nix_daemon_protocol.ids import StoreId
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from pynixd.build_queue import BuildQueue
from pynixd.input_fetch import candidates, fetch_of
from pynixd.serde import (
    AddTempRootsRequest,
    ContentAddress,
    NARHash,
    QueryValidPathsRequest,
    QueryValidPathsResponse,
    StorePath,
    Time,
    UnkeyedValidPathInfo,
)
from pynixd.wire import FEATURE_ADD_TEMP_ROOTS
from pynixd_store.drv_parser import ChildMapNode, parse_drv
from tests._conftest.execution import FakeConn, FakeLocal, Streamed, answering, fake_executor, log_bytes, queued
from tests._conftest.placement import FakeStore

if TYPE_CHECKING:
    from nix_daemon_protocol.wire_ops import WireRequest
    from pynixd_store.drv_parser import Derivation

FOD = f"/nix/store/{'a' * 32}-chromium-src.tar.zst"
FOD_DRV = f"/nix/store/{'b' * 32}-chromium-src.tar.zst.drv"
CURL_DRV = f"/nix/store/{'c' * 32}-curl.drv"
CURL = f"/nix/store/{'d' * 32}-curl"
BUILDER = f"/nix/store/{'f' * 32}-builder.sh"
LIB = f"/nix/store/{'g' * 32}-libfoo"
FIXED = f"fixed:r:sha256:{'0' * 52}"
GB = 10**9


def _info(path: str, *, ca: str = "", deriver: str | None = None, size: int = 96) -> ValidPathInfo:
    return ValidPathInfo(
        path=StorePath(path=path),
        info=UnkeyedValidPathInfo(
            deriver=None if deriver is None else StorePath(path=deriver),
            nar_hash=NARHash(hash="0" * 64),
            references=set(),
            registration_time=Time(ts=1),
            nar_size=size,
            ultimate=True,
            sigs=set(),
            ca=ContentAddress(value=ca),
        ),
    )


def _fod(out: str = FOD, platform: str = "aarch64-linux") -> Derivation:
    return parse_drv(
        f'Derive([("out","{out}","r:sha256","{"0" * 64}")],[("{CURL_DRV}",["out"])],["{BUILDER}"],'
        f'"{platform}","/bin/sh",["-c","fetch"],[("out","{out}")])'
    )


def _dynamic_fod() -> Derivation:
    """`_fod`, with an input that a derivation makes: its path is in no derivation the store holds."""
    drv = _fod()
    drv.dynamic_input_drvs = {StorePath(path=CURL_DRV): ChildMapNode(children={"out": ChildMapNode(outputs=["out"])})}
    return drv


def _curl(out: str = CURL) -> Derivation:
    return parse_drv(f'Derive([("out","{out}","","")],[],[],"aarch64-linux","/bin/sh",[],[("out","{out}")])')


def _fixed(size: int = GB) -> ValidPathInfo:
    return _info(FOD, ca=FIXED, deriver=FOD_DRV, size=size)


@pytest.mark.parametrize(
    "info",
    [
        pytest.param(_fixed(), id="deriver"),
        pytest.param(_info(FOD, ca=FIXED, size=GB), id="no-deriver"),
        pytest.param(_info(FOD, ca=FIXED, deriver="", size=GB), id="empty-deriver"),
    ],
)
def test_a_fixed_path_the_builder_lacks_is_a_candidate(info: ValidPathInfo) -> None:
    assert [i.path for i in candidates([info], set(), GB)] == [StorePath(path=FOD)]


@pytest.mark.parametrize(
    ("info", "held"),
    [
        pytest.param(_fixed(), {StorePath(path=FOD)}, id="held"),
        pytest.param(_fixed(GB - 1), set(), id="small"),
        pytest.param(_info(FOD, ca=f"text:sha256:{'0' * 52}", deriver=FOD_DRV, size=GB), set(), id="text"),
        pytest.param(_info(LIB, deriver=FOD_DRV, size=GB), set(), id="input-addressed"),
    ],
)
def test_other_paths_are_not_candidates(info: ValidPathInfo, held: set[StorePath]) -> None:
    assert candidates([info], held, GB) == []


def test_the_fetch_resolves_its_inputs_as_a_build_does() -> None:
    fetch = fetch_of(_fixed(), StorePath(path=FOD_DRV), _fod(), {StorePath(path=CURL_DRV): _curl()})

    assert fetch is not None
    assert fetch.path == StorePath(path=FOD)
    assert fetch.request.drv_path == StorePath(path=FOD_DRV)
    assert fetch.request.build_mode == BuildMode.NORMAL
    assert {str(p) for p in fetch.request.derivation.input_srcs} == {CURL, BUILDER}


@pytest.mark.parametrize(
    ("drv", "inputs"),
    [
        pytest.param(_fod(), {}, id="input-derivation-missing"),
        pytest.param(_fod(), {StorePath(path=CURL_DRV): _curl("")}, id="input-output-unknown"),
        pytest.param(_fod(f"/nix/store/{'h' * 32}-other"), {StorePath(path=CURL_DRV): _curl()}, id="another-path"),
        pytest.param(_curl(FOD), {}, id="not-fixed-output"),
        pytest.param(_dynamic_fod(), {StorePath(path=CURL_DRV): _curl()}, id="dynamic-input"),
    ],
)
def test_no_fetch_without_what_the_build_needs(drv: Derivation, inputs: dict[StorePath, Derivation | None]) -> None:
    assert fetch_of(_fixed(), StorePath(path=FOD_DRV), drv, inputs) is None


class _Builder(FakeStore):
    """Holds *held*, and gains a fetched path when its `BuildDerivation` succeeds with *status*."""

    def __init__(self, held: set[str], *, status: BuildResultStatus = BuildResultStatus.BUILT) -> None:
        super().__init__(StoreId("provisioned-aws"))
        self.held = {StorePath(path=p) for p in held}
        self.fetch_fixed_inputs_from = GB
        self.answer = self._valid
        self.conn = FakeConn(frozenset({FEATURE_ADD_TEMP_ROOTS}))
        built = answering(status)

        async def build(request: WireRequest) -> object:
            if isinstance(request, BuildDerivationRequest) and status == BuildResultStatus.BUILT:
                self.held |= {p for p in request.derivation.output_paths().values() if p}
            return await built(request)

        self.conn.answer = build

    async def _valid(self, request: WireRequest) -> QueryValidPathsResponse:
        assert isinstance(request, QueryValidPathsRequest)
        return QueryValidPathsResponse(paths={p for p in request.paths if p in self.held})

    def fetches(self) -> list[BuildDerivationRequest]:
        return [r for r in self.conn.calls if isinstance(r, BuildDerivationRequest)]


def _local(*, curl: bool = True) -> FakeLocal:
    infos = [_fixed(), _info(BUILDER)] + ([_info(CURL)] if curl else [])
    return FakeLocal(infos, {FOD_DRV: _fod(), CURL_DRV: _curl()})


async def _prepare(builder: _Builder, local: FakeLocal) -> tuple[Streamed, bytes]:
    queue = BuildQueue()
    stream = Streamed()
    build = await queued(queue, input_srcs=[FOD])
    executor = fake_executor(queue, {builder.store_id: builder}, local=local, stream=stream)
    await executor.remote.prepare_build(build, builder, builder.conn)
    return stream, log_bytes(build)


@pytest.mark.anyio
async def test_the_builder_fetches_a_fixed_input_and_the_build_says_so() -> None:
    builder = _Builder({CURL, BUILDER})

    stream, log = await _prepare(builder, _local())

    assert [str(r.drv_path) for r in builder.fetches()] == [FOD_DRV]
    assert StorePath(path=FOD) in builder.held
    assert b"provisioned-aws fetched 1 fixed-output inputs, 1.0 GB" in log
    # The push still runs, and its own validity check skips what the builder fetched.
    assert len(stream.calls) == 1


@pytest.mark.parametrize(
    "recorded",
    [
        pytest.param(f"/nix/store/{'e' * 32}-chromium-src.tar.zst.drv", id="recorded-deriver-gone"),
        pytest.param(None, id="no-recorded-deriver"),
    ],
)
@pytest.mark.anyio
async def test_a_valid_deriver_stands_in_for_the_recorded_one(recorded: str | None) -> None:
    builder = _Builder({CURL, BUILDER})
    local = FakeLocal(
        [_info(FOD, ca=FIXED, deriver=recorded, size=GB), _info(BUILDER), _info(CURL)],
        {FOD_DRV: _fod(), CURL_DRV: _curl()},
        {FOD: {FOD_DRV}},
    )

    await _prepare(builder, local)

    assert [str(r.drv_path) for r in builder.fetches()] == [FOD_DRV]


@pytest.mark.anyio
async def test_a_deriver_for_another_platform_is_passed_over() -> None:
    x86_drv = f"/nix/store/{'0' * 32}-chromium-src.tar.zst.drv"
    builder = _Builder({CURL, BUILDER})
    builder.systems = {"aarch64-linux"}
    local = FakeLocal(
        [_info(FOD, ca=FIXED, size=GB), _info(BUILDER), _info(CURL)],
        {x86_drv: _fod(platform="x86_64-linux"), FOD_DRV: _fod(), CURL_DRV: _curl()},
        {FOD: {x86_drv, FOD_DRV}},
    )

    await _prepare(builder, local)

    assert [str(r.drv_path) for r in builder.fetches()] == [FOD_DRV]


@pytest.mark.anyio
async def test_the_fetchers_inputs_are_rooted_before_the_fetch() -> None:
    builder = _Builder({CURL, BUILDER})

    await _prepare(builder, _local())

    kinds = [type(r) for r in builder.conn.calls]
    roots = [r for r in builder.conn.calls if isinstance(r, AddTempRootsRequest)]
    assert any({StorePath(path=CURL), StorePath(path=BUILDER)} <= set(r.paths) for r in roots)
    assert kinds.index(AddTempRootsRequest) < kinds.index(BuildDerivationRequest)


@pytest.mark.anyio
async def test_a_fetcher_input_the_builder_lacks_is_pushed_first() -> None:
    builder = _Builder({BUILDER})

    stream, _ = await _prepare(builder, _local())

    assert [str(r.drv_path) for r in builder.fetches()] == [FOD_DRV]
    assert {CURL} in [{str(p) for p in call.paths} for call in stream.calls]


@pytest.mark.anyio
async def test_a_fetcher_input_nowhere_leaves_the_path_to_the_push() -> None:
    builder = _Builder({BUILDER})

    stream, log = await _prepare(builder, _local(curl=False))

    assert builder.fetches() == []
    assert b"fetched" not in log
    assert [{str(p) for p in call.paths} for call in stream.calls] == [{FOD}]


@pytest.mark.anyio
async def test_a_failed_fetch_leaves_the_path_to_the_push() -> None:
    builder = _Builder({CURL, BUILDER}, status=BuildResultStatus.TRANSIENT_FAILURE)

    stream, log = await _prepare(builder, _local())

    assert len(builder.fetches()) == 1
    assert StorePath(path=FOD) not in builder.held
    assert b"fetched" not in log
    assert [{str(p) for p in call.paths} for call in stream.calls] == [{FOD}]


@pytest.mark.anyio
async def test_an_error_in_the_plan_leaves_the_path_to_the_push() -> None:
    builder = _Builder({CURL, BUILDER})
    local = _local()

    async def unreadable(drv_store_path: object) -> None:
        raise ValueError(f"{drv_store_path!r} is not a path of the store")

    local.read_derivation = unreadable  # type: ignore[method-assign]

    stream, log = await _prepare(builder, local)

    assert builder.fetches() == []
    assert b"fetched" not in log
    assert [{str(p) for p in call.paths} for call in stream.calls] == [{FOD}]


@pytest.mark.anyio
async def test_a_store_without_the_setting_pushes_everything() -> None:
    builder = _Builder({CURL, BUILDER})
    builder.fetch_fixed_inputs_from = None

    stream, _ = await _prepare(builder, _local())

    assert builder.fetches() == []
    assert [{str(p) for p in call.paths} for call in stream.calls] == [{FOD}]
