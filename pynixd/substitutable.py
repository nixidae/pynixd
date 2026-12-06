"""What the substituters hold: ops 32, 21 and 30 over the substitution queue, which the goals own.

`None` from each is "the daemon answers": the client names a substituter no backend stands for, or the instance
has no queue. `docs/design/store-architecture.md`, "StoreService".
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import anyio

from nix_daemon_protocol.query_substitutable_path_info import (
    QuerySubstitutablePathInfoResponse,
    UnkeyedSubstitutablePathInfo,
)
from nix_daemon_protocol.query_substitutable_path_infos import (
    QuerySubstitutablePathInfosResponse,
    SubstitutablePathInfo,
)
from nix_daemon_protocol.query_substitutable_paths import QuerySubstitutablePathsResponse
from pynixd_store.content_address import ContentAddress

from .session import current

if TYPE_CHECKING:
    from collections.abc import Mapping

    from nix_daemon_protocol.query_substitutable_path_info import QuerySubstitutablePathInfoRequest
    from nix_daemon_protocol.query_substitutable_path_infos import QuerySubstitutablePathInfosRequest
    from nix_daemon_protocol.query_substitutable_paths import QuerySubstitutablePathsRequest
    from pynixd_store.store_path import StorePath

    from .substitution_queue import SubstitutionQueue


async def substitutable_paths(
    queue: SubstitutionQueue | None, request: QuerySubstitutablePathsRequest
) -> QuerySubstitutablePathsResponse | None:
    """QuerySubstitutablePaths: the paths some substituter holds, from the scheduler's race.

    `Store::querySubstitutablePaths` at `store-api.cc:504` skips each
    substituter without `want-mass-query` (`:526`), so a cache that opts
    out of mass queries gets none, and pynixd skips it too
    (`binary-cache.sh:53`). Nix then asks the others one after another;
    pynixd asks them at once for each path and takes the first hit
    (`SubstitutionQueue.can_substitute`). The set is the same: a path
    counts when any of them holds it.

    A client that names its own substituters is asked of backends for
    those (`SubstitutionQueue.substituters_for`). A substituter no backend
    stands for, the client's or the daemon's, sends the question to the
    daemon. Without `substitute`, nothing is substitutable
    (`store-api.cc:506`).
    """
    if queue is None:
        return None
    stores = await queue.substituters_for(current().client)
    if stores is None:
        return None
    massed = tuple(store for store in stores if store.store.want_mass_query)
    if not massed:
        return QuerySubstitutablePathsResponse.fast(paths=set())

    found: set[StorePath] = set()

    async def ask(path: StorePath) -> None:
        if (await queue.can_substitute(path, massed)).available:
            found.add(path)

    async with anyio.create_task_group() as tg:
        for path in request.paths:
            tg.start_soon(ask, path)
    return QuerySubstitutablePathsResponse.fast(paths=found)


async def substitutable_path_info(
    queue: SubstitutionQueue | None, request: QuerySubstitutablePathInfoRequest
) -> QuerySubstitutablePathInfoResponse | None:
    """QuerySubstitutablePathInfo (`daemon.cc:819`): op 30 for one path, with no path in the answer."""
    found = await _substitutable_path_infos(queue, {request.path: None})
    if found is None:
        return None
    if not found:
        return QuerySubstitutablePathInfoResponse.fast(found=False)
    (info,) = found
    return QuerySubstitutablePathInfoResponse.fast(
        found=True,
        info=UnkeyedSubstitutablePathInfo(
            deriver=info.deriver,
            references=info.references,
            download_size=info.download_size,
            nar_size=info.nar_size,
        ),
    )


async def substitutable_path_infos(
    queue: SubstitutionQueue | None, request: QuerySubstitutablePathInfosRequest
) -> QuerySubstitutablePathInfosResponse | None:
    """QuerySubstitutablePathInfos (`daemon.cc:837`): what a substituter knows of each path it holds.

    A content address lets a substituter of another store directory hold the path (`store-api.cc:461`).
    """
    addresses = {path: ContentAddress.parse(str(ca)) if ca else None for path, ca in request.paths.items()}
    found = await _substitutable_path_infos(queue, addresses)
    if found is None:
        return None
    return QuerySubstitutablePathInfosResponse.fast(infos=found)


async def _substitutable_path_infos(
    queue: SubstitutionQueue | None, paths: Mapping[StorePath, ContentAddress | None]
) -> list[SubstitutablePathInfo] | None:
    """What the highest-priority backend holding each path knows of it, in Nix's map order.

    `querySubstitutablePathInfos` (`misc.cc:90`) walks the substituters
    in priority order and takes the first that holds the path, which is
    the one `SubstitutionQueue.get_substituter` picks. Without
    `substitute` nothing is substitutable (`misc.cc:92`). `None` where
    the daemon answers, as `substitutable_paths` decides.

    NIX-DEVIATION (#27): a substituter whose query fails reads as one
    that lacks the path. With `fallback` off Nix raises that error
    (`misc.cc:151`). pynixd's race counts the failure against the
    store's health instead, so one unreachable cache does not fail every
    plan. To reverse it, measure how often a plan fails that way on Nix.
    """
    if queue is None:
        return None
    stores = await queue.substituters_for(current().client)
    if stores is None:
        return None
    if not stores:
        return []

    found: list[SubstitutablePathInfo] = []

    async def ask(path: StorePath, ca: ContentAddress | None) -> None:
        candidate = await queue.get_substituter(path, stores, ca=ca)
        if candidate is None:
            return
        info = candidate.path_info.info
        found.append(
            SubstitutablePathInfo(
                path=path,
                deriver=info.deriver,
                references=set(info.references),
                download_size=candidate.download_size,
                nar_size=info.nar_size,
            )
        )

    async with anyio.create_task_group() as tg:
        for path, ca in paths.items():
            tg.start_soon(ask, path, ca)
    return sorted(found, key=lambda info: info.path.name)
