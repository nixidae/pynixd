"""The session as a context variable, and `SharedGroup` (`docs/design/store-architecture.md`, "Sessions").

anyio's `start_soon` copies the caller's context: a child of an operation keeps the session, and work in a
`SharedGroup` runs under the session its `spawn` names. These tests hold that on the anyio pynixd pins.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any, cast

import anyio
import pytest

from pynixd import session
from pynixd.session import NO_SESSION, Session, SharedGroup, entered
from pynixd.store.daemon import for_the_session


async def test_outside_an_operation_the_session_is_no_session() -> None:
    assert session.current() is NO_SESSION


async def test_entered_restores_the_session_before_it() -> None:
    outer, inner = Session(), Session()
    with entered(outer):
        with entered(inner):
            assert session.current() is inner
        assert session.current() is outer
    assert session.current() is NO_SESSION


async def test_a_child_of_an_operation_keeps_its_session() -> None:
    op = Session()
    seen: list[Session] = []

    async def child() -> None:
        seen.append(session.current())

    async with anyio.create_task_group() as tg:
        with entered(op):
            tg.start_soon(child)
    assert seen == [op]


async def test_shared_work_runs_under_the_session_spawn_names() -> None:
    op, shared = Session(), Session()
    seen: list[Session] = []
    done = anyio.Event()

    async def work() -> None:
        seen.append(session.current())
        done.set()

    group = SharedGroup("test")
    async with group.running():
        with entered(op):
            group.spawn(work, session=shared)
        await done.wait()
    assert seen == [shared]


async def test_shared_work_with_no_client_runs_under_no_session() -> None:
    seen: list[Session] = []
    done = anyio.Event()

    async def work() -> None:
        seen.append(session.current())
        done.set()

    group = SharedGroup("test")
    async with group.running():
        with entered(Session()):
            group.spawn(work, session=NO_SESSION)
        await done.wait()
    assert seen == [NO_SESSION]


async def test_spawn_without_a_session_refuses() -> None:
    async def work() -> None:
        raise AssertionError("never runs")

    group = SharedGroup("test")
    async with group.running():
        with pytest.raises(TypeError, match="session"):
            group.spawn(work)  # type: ignore[call-arg]  # the refusal under test


def test_sessions_compare_by_identity() -> None:
    """A session keys subscriptions and watcher lists: two empty sessions are two clients."""
    assert Session() != Session()
    assert len({Session(), Session()}) == 2


async def _sent(**kwargs: Any) -> dict[str, Any]:  # noqa: ANN401 -- what `Connection.call` took
    return kwargs


async def test_a_store_call_carries_the_session_s_client() -> None:
    """A handler names no client: the session gives `Connection.call` its options, its trace context and its log.

    A nested call with no options discards the pooled connection, and the handler pays a fresh handshake: the
    `AddToStore` half of a NixOS system instantiation measured 80 s against 7 s.
    """
    client = SimpleNamespace(options=object(), traceparent="00-trace-span-01")

    with entered(Session(client=cast("Any", client))):
        sent = await for_the_session(_sent)()

    assert sent == {"sink": client, "traceparent": client.traceparent, "options": client.options}


async def test_a_store_call_outside_a_session_carries_nothing() -> None:
    assert await for_the_session(_sent)() == {}
