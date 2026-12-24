"""A build that recursive Nix in a build pod asks for goes ahead of shallower builds, and its outer build's slot
is free while it waits. nixidae/nixidae#1576.

Without both, N slots and N outer builds that each start a nested build leave
no slot free, and every build waits for ever.
"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, cast

import anyio
import pytest

from nix_daemon_protocol.ids import BuildId, RequestId, StoreId
from pynixd.answer import Answer
from pynixd.build_queue import BuildQueue, QueuedBuild
from pynixd.build_result import failure
from pynixd.config import PynixdSettings
from pynixd.connection import ClientConn
from pynixd.context import PynixdContext
from pynixd.recursive import RestrictedProxy
from pynixd.scheduler import nest, running_builds, waits_on_nested
from pynixd.serde import BasicDerivation, BuildDerivationRequest, BuildDerivationResponse, BuildMode, StorePath
from pynixd.wire import BytesReader, BytesWriter
from pynixd_store.builder.restriction import RestrictionContext

if TYPE_CHECKING:
    from pynixd.service import StoreService
    from pynixd_store.engine import StoreEngine
    from pynixd_store.temp_roots import TempRoots


def _build(build_id: int, name: str) -> QueuedBuild:
    request = BuildDerivationRequest(
        drv_path=StorePath(f"/nix/store/{build_id:032d}-{name}.drv"),
        derivation=BasicDerivation(platform="x86_64-linux", builder="/bin/sh"),
        build_mode=BuildMode.NORMAL,
    )
    return QueuedBuild(BuildId(build_id), request, Answer[BuildDerivationResponse]())


def _running(build: QueuedBuild) -> QueuedBuild:
    build.worker = anyio.CancelScope()
    return build


def _pod_session(outer: QueuedBuild) -> ClientConn:
    client = ClientConn(w=None)  # type: ignore[arg-type]  # nest reads the session's grant alone
    client.serves_build = str(outer.request.drv_path)
    return client


@pytest.mark.anyio
async def test_a_nested_build_goes_first_and_frees_its_outer_builds_slot() -> None:
    outer = _running(_build(1, "outer"))
    other = _build(2, "aardvark")
    nested = _build(3, "zebra")
    deeper = _build(4, "zebra-inner")

    nest(nested, [outer, other, nested], [_pod_session(outer)])
    assert nested.nested_in == {outer.build_id} and nested.depth == 1
    # A client's own build is nested in nothing.
    nest(other, [outer, other, nested], [])
    assert not other.nested_in and other.depth == 0
    # A build that only waits to run is no outer build.
    nest(deeper, [outer, other, nested, deeper], [_pod_session(nested)])
    assert not deeper.nested_in

    assert waits_on_nested([outer, other, nested]) == {outer.build_id}
    nested.answer.set(BuildDerivationResponse(result=failure("done")))
    assert waits_on_nested([outer, other, nested]) == set()

    queue = BuildQueue()
    deep = _build(5, "zebra")
    deep.depth = 1
    queue._queue.extend([_build(6, "aardvark"), deep])
    # Nix's order is by name; depth comes before it.
    assert [b.build_id for b in await queue.get_pending()] == [deep.build_id, BuildId(6)]


@pytest.mark.anyio
async def test_a_local_recursive_session_frees_its_outer_builds_slot() -> None:
    """#1616: only a build pod's session named its outer build, so a local recursive-nix build held its slot."""
    outer = _running(_build(1, "outer"))
    outer.assigned_store_id = StoreId("local")
    nested = _build(2, "inner")
    restriction = RestrictionContext(set(), None, lambda path: Path("/nix/store") / path.name, submitting=False)
    proxy = RestrictedProxy(
        BytesReader(b""),
        BytesWriter(),
        PynixdContext(settings=PynixdSettings(), _stores={}),
        restriction,
        cast("StoreService", None),
        cast("StoreEngine", None),
        str(outer.request.drv_path),
        cast("TempRoots", None),
    )

    nest(nested, [outer, nested], [proxy.client])

    assert nested.nested_in == {outer.build_id}
    assert running_builds([outer, nested]) == {}


@pytest.mark.anyio
async def test_the_outer_build_holds_its_nested_build_until_it_ends() -> None:
    """A preempted outer pod's session lets go, and the nested build runs on.

    A nested pod preempts its own outer pod on a full node. Cancelled there, the
    nested build was asked again by the outer build's next pod, which the next
    nested pod preempted again, every 12 s (run `provk-evict2`).
    """
    queue = BuildQueue()
    outer_id, outer_answer = await queue.enqueue(
        _build(0, "outer").request, from_goal_path=True, goal_request_id=RequestId(1)
    )
    nested_id, nested_answer = await queue.enqueue(
        _build(0, "inner").request, from_goal_path=True, goal_request_id=RequestId(2)
    )
    queue.by_id[nested_id].nested_in.add(outer_id)

    await queue.release_request(RequestId(2))
    assert not nested_answer.done()

    await queue.complete(outer_id, BuildDerivationResponse(result=failure("the outer build failed")))
    assert outer_answer.done()
    assert nested_answer.done()
    assert "nested in ended" in str(nested_answer.result().result.error_msg)
