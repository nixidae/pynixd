"""Nix's store methods for a test fake that answers only `execute`."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from nix_daemon_protocol.is_valid_path import IsValidPathRequest
from nix_daemon_protocol.query_all_valid_paths import QueryAllValidPathsRequest
from nix_daemon_protocol.query_path_info import QueryPathInfoRequest
from nix_daemon_protocol.query_valid_paths import QueryValidPathsRequest
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from pynixd.daemon_extensions import QueryClosureRequest, QueryClosureWithInfoRequest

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


async def path_info_over_execute(
    store: Any,  # noqa: ANN401 -- any fake with an `execute` that answers QueryPathInfo
    path: StorePath,
) -> ValidPathInfo | None:
    """`Store.query_path_info` for a fake whose `execute` takes no client: `query_path_info = path_info_over_execute`."""
    response = await store.execute(QueryPathInfoRequest(path=path))
    if not response.valid or response.info is None:
        return None
    return ValidPathInfo(path=path, info=response.info)


async def valid_path_over_execute(
    store: Any,  # noqa: ANN401 -- any fake with an `execute` that answers IsValidPath
    path: StorePath,
) -> bool:
    """`Store.is_valid_path` for a fake whose `execute` takes no client: `is_valid_path = valid_path_over_execute`."""
    response = await store.execute(IsValidPathRequest(path=path))
    return bool(response.valid)


async def closure_over_execute(
    store: Any,  # noqa: ANN401 -- any fake with an `execute` that answers QueryClosure
    paths: Iterable[StorePath],
) -> set[StorePath]:
    """`Store.query_closure` for a fake whose `execute` takes no client: `query_closure = closure_over_execute`."""
    response = await store.execute(QueryClosureRequest(paths=set(paths)))
    return set(response.paths)


async def closure_with_info_over_execute(
    store: Any,  # noqa: ANN401 -- any fake with an `execute` that answers QueryClosureWithInfo
    paths: Iterable[StorePath],
) -> list[ValidPathInfo]:
    """`Store.query_closure_with_info` for such a fake: `query_closure_with_info = closure_with_info_over_execute`."""
    response = await store.execute(QueryClosureWithInfoRequest(paths=set(paths)))
    return list(response.infos)


async def all_valid_over_execute(
    store: Any,  # noqa: ANN401 -- any fake with an `execute` that answers QueryAllValidPaths
) -> set[StorePath]:
    """`Store.query_all_valid_paths` for such a fake: `query_all_valid_paths = all_valid_over_execute`."""
    response = await store.execute(QueryAllValidPathsRequest())
    return set(response.paths)
