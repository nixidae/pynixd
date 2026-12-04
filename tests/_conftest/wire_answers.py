"""Nix's store methods for a test fake that answers only `execute`."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from nix_daemon_protocol.query_valid_paths import QueryValidPathsRequest

if TYPE_CHECKING:
    from collections.abc import Iterable

    from pynixd_store.store_path import StorePath


async def valid_over_execute(
    store: Any,  # noqa: ANN401 -- any fake with an `execute` that answers QueryValidPaths
    paths: Iterable[StorePath],
    *,
    substitute: bool = False,
    logs: object = None,
) -> set[StorePath]:
    """`Store.query_valid_paths` for a fake whose `execute` takes no client: `query_valid_paths = valid_over_execute`."""
    del logs
    response = await store.execute(QueryValidPathsRequest(paths=set(paths), substitute=int(substitute)))
    return set(response.paths)
