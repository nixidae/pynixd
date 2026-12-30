"""A builder that has a build's outputs already gets none of its inputs. ``docs/design/cache-in-a-bucket.md``."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd.build_queue import BuildQueue
from pynixd.exceptions import BackendError
from pynixd.serde import (
    AddTempRootRequest,
    BuildMode,
    QueryClosureWithInfoRequest,
    QueryClosureWithInfoResponse,
    QueryValidPathsRequest,
    QueryValidPathsResponse,
    StorePath,
)
from tests._conftest.execution import FakeConn, FakeLocal, Streamed, fake_executor, log_bytes, queued
from tests._conftest.placement import FakeStore
from tests.unit.test_builder_holds_inputs import INPUT, _info

if TYPE_CHECKING:
    from collections.abc import Callable

    from nix_daemon_protocol.wire_ops import WireRequest

BUILDER = StoreId("aws-arm-big")
OUT = "/nix/store/cccccccccccccccccccccccccccccccc-chromium-prepared"
DEV = "/nix/store/dddddddddddddddddddddddddddddddd-chromium-prepared-dev"


class _Asked:
    """A builder that answers the *n*-th question about paths with those of *held(n)*, and notes each question."""

    def __init__(self, held: Callable[[int], set[str]]) -> None:
        self.questions: list[tuple[set[str], int]] = []
        self.events: list[str] = []
        """Each question and each root, in their order."""
        self.held = held

    async def __call__(self, request: WireRequest) -> QueryValidPathsResponse | QueryClosureWithInfoResponse:
        if isinstance(request, QueryClosureWithInfoRequest):
            return QueryClosureWithInfoResponse(infos=[_info(str(path)) for path in request.paths])
        assert isinstance(request, QueryValidPathsRequest)
        asked = {str(path) for path in request.paths}
        self.events.append("ask")
        self.questions.append((asked, int(request.substitute or 0)))
        return QueryValidPathsResponse(paths={StorePath(path=p) for p in asked & self.held(len(self.questions))})


async def _prepare(
    asked: _Asked,
    outputs: dict[str, str],
    mode: BuildMode = BuildMode.NORMAL,
    *,
    pool: str | None = "aws-arm-big",
    downloads: bool = False,
) -> tuple[Streamed, FakeConn, bytes]:
    queue = BuildQueue()
    streamed = Streamed()
    conn = FakeConn(events=asked.events)
    store = FakeStore(BUILDER, pool=pool)
    store.answer = asked
    store.downloads_results = downloads
    build = await queued(queue, input_srcs=[INPUT], outputs=outputs)
    build.request = build.request.model_copy(update={"build_mode": mode})
    executor = fake_executor(queue, {BUILDER: store}, local=FakeLocal([_info(INPUT)]), stream=streamed)
    await executor.remote.prepare_build(build, store, conn)
    return streamed, conn, log_bytes(build)


def _roots(conn: FakeConn) -> set[str]:
    return {str(call.path) for call in conn.calls if isinstance(call, AddTempRootRequest)}


@pytest.mark.anyio
async def test_no_input_moves_when_the_builder_has_the_result() -> None:
    asked = _Asked(lambda _n: {OUT, DEV})
    streamed, conn, text = await _prepare(asked, {"out": OUT, "dev": DEV})
    assert streamed.calls == []
    assert asked.questions == [({OUT, DEV}, 0), ({OUT, DEV}, 0)], "no input is asked for, so none is downloaded there"
    assert _roots(conn) == {OUT, DEV}, "a collection there must not delete the result before the build answers"
    assert asked.events == ["ask", "hold", "hold", "ask"], (
        "the last answer counts, and nothing deletes the paths after it"
    )
    assert b"has the result already" in text


@pytest.mark.parametrize(
    ("held", "times", "why"),
    [
        (lambda _n: set[str](), 1, "it has nothing"),
        (lambda _n: {OUT}, 1, "it has one of two"),
        (lambda n: {OUT, DEV} if n == 1 else set[str](), 2, "a collection took it before the root"),
    ],
)
@pytest.mark.anyio
async def test_a_builder_without_the_whole_result_gets_the_inputs(
    held: Callable[[int], set[str]], times: int, why: str
) -> None:
    asked = _Asked(held)
    streamed, _, text = await _prepare(asked, {"out": OUT, "dev": DEV})
    assert [paths for paths, _ in asked.questions].count({OUT, DEV}) == times, why
    assert [sent.paths for sent in streamed.calls] == [{StorePath(INPUT)}], why
    assert b"has the result already" not in text


@pytest.mark.anyio
async def test_a_builder_of_no_pool_gets_the_inputs() -> None:
    """It can be a pynixd that gives the build to a machine of its own, which lacks the outputs."""
    asked = _Asked(lambda _n: {OUT})
    streamed, _, _ = await _prepare(asked, {"out": OUT}, pool=None)
    assert len(streamed.calls) == 1
    assert [paths for paths, _ in asked.questions] == [{INPUT}]


@pytest.mark.parametrize("mode", [BuildMode.CHECK, BuildMode.REPAIR])
@pytest.mark.anyio
async def test_a_build_that_must_run_gets_its_inputs(mode: BuildMode) -> None:
    streamed, _, _ = await _prepare(_Asked(lambda _n: {OUT}), {"out": OUT}, mode)
    assert len(streamed.calls) == 1


@pytest.mark.anyio
async def test_an_output_without_a_path_is_not_asked_for() -> None:
    """A content-addressed output gets its path from the build."""
    asked = _Asked(lambda _n: {OUT})
    streamed, _, _ = await _prepare(asked, {"out": OUT, "doc": ""})
    assert len(streamed.calls) == 1
    assert [paths for paths, _ in asked.questions] == [{INPUT}]


@pytest.mark.anyio
async def test_a_builder_that_cannot_say_gets_the_inputs() -> None:
    def held(n: int) -> set[str]:
        if n == 1:
            raise BackendError("no answer")
        return set()

    streamed, _, _ = await _prepare(_Asked(held), {"out": OUT})
    assert len(streamed.calls) == 1


@pytest.mark.anyio
async def test_a_machine_of_a_pool_with_a_bucket_downloads_the_result() -> None:
    asked = _Asked(lambda n: {OUT, DEV} if n > 1 else set())
    streamed, conn, text = await _prepare(asked, {"out": OUT, "dev": DEV}, downloads=True)
    assert streamed.calls == []
    assert asked.questions == [({OUT, DEV}, 0), ({OUT, DEV}, 1)]
    assert asked.events == ["ask", "hold", "hold", "ask"], "a collection must not take a path right after its download"
    assert _roots(conn) == {OUT, DEV}
    assert b"downloaded the result" in text


@pytest.mark.anyio
async def test_a_result_that_the_bucket_lacks_is_built() -> None:
    asked = _Asked(lambda _n: {DEV})
    streamed, _, text = await _prepare(asked, {"out": OUT, "dev": DEV}, downloads=True)
    assert [sent.paths for sent in streamed.calls] == [{StorePath(INPUT)}]
    assert b"the result" not in text


@pytest.mark.anyio
async def test_a_machine_that_has_the_result_downloads_nothing() -> None:
    asked = _Asked(lambda _n: {OUT})
    await _prepare(asked, {"out": OUT}, downloads=True)
    assert asked.questions == [({OUT}, 0), ({OUT}, 0)]
