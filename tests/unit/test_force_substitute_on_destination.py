"""The deployment can force substitute-on-destination. Issue #54.

`nix copy --substitute-on-destination` is a client flag, and
`nix-copy-ssh-common.sh:69-70` of the Nix functional suite asserts what it
buys: a copy from a store that lacks the path fetches it from the
destination's substituter instead of failing. A client that forgets the
flag sends the whole closure over the link even when the destination sits
next to a cache that holds every path, so the deployment takes the choice
over with `force_substitute_on_destination`: every client op 31 that did
not set the flag gets it set. On a store pynixd manages, pynixd's goals
then substitute before the store answers, as Nix's daemon runs
`substitutePaths` ahead of `queryValidPaths` (`daemon.cc:377`); a relay
forwards the flag to its daemon.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any, cast

from pynixd.config import PynixdSettings
from pynixd.proxy import DaemonProxy
from pynixd.serde import QueryValidPathsRequest, QueryValidPathsResponse, StorePath
from tests._conftest.not_a_store import NotAStore


class _RecordingStore(NotAStore):
    """A local store that answers empty and keeps what it was asked."""

    def __init__(self) -> None:
        self.seen: list[QueryValidPathsRequest] = []

    async def execute(self, request: Any, client: Any = None) -> QueryValidPathsResponse:
        self.seen.append(request)
        return QueryValidPathsResponse(paths=set())


async def _none_held(paths: set[StorePath], client: object = None) -> set[StorePath]:
    del paths, client
    return set()


def _proxy(force: bool) -> tuple[Any, _RecordingStore]:
    """A proxy whose local store records op 31, with the setting on or off.

    Built with `object.__new__`, so the instance is a `DaemonProxy` and
    internal `self.` calls resolve: calling `DaemonProxy.execute` unbound
    on a `SimpleNamespace` fails attribute lookup for the helpers it calls.
    """
    store = _RecordingStore()
    proxy = cast("Any", object.__new__(DaemonProxy))
    proxy.ctx = SimpleNamespace(
        settings=PynixdSettings(force_substitute_on_destination=force),
        local_store=store,
        scheduler=None,
        store_for_output_path=lambda _path: None,
        backend_holds=_none_held,
    )
    proxy.client = None
    proxy.session = "test"
    return proxy, store


async def _forwarded_substitute(force: bool, sent: int | None) -> int | None:
    proxy, store = _proxy(force)
    await proxy.execute(QueryValidPathsRequest(paths=set(), substitute=sent))
    return store.seen[0].substitute


async def test_an_unset_flag_is_forwarded_unset_by_default() -> None:
    """Off keeps the bytes: the client asked, pynixd forwards."""
    assert await _forwarded_substitute(False, 0) == 0


async def test_an_unset_flag_is_forced_when_the_deployment_says_so() -> None:
    """On rewrites the flag, so the upstream substitutes from its own caches."""
    assert await _forwarded_substitute(True, 0) == 1


async def test_a_set_flag_is_never_cleared() -> None:
    """Forcing only adds: a client that asked keeps its answer."""
    assert await _forwarded_substitute(True, 1) == 1


async def test_an_old_client_is_covered_too() -> None:
    """`None` is a client whose protocol predates the flag, and forcing covers
    it: the upstream reads the field exactly when its version carries it."""
    assert await _forwarded_substitute(True, None) == 1
