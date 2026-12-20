"""The :func:`execute` of a native store: each wire request to the plain method that answers it.

A native store (``docs/design/store-interface.md``) overrides Nix's plain
methods and has no wire of its own. What it does not override answers as Nix's
base ``Store`` does, where Nix gives one. A handler still forwards a client's op as
a request, so this maps each request to the method and the answer back to the
response. A row answers only when the store overrides its method: :class:`Store`'s
own method asks :func:`execute`, which is this function, and would loop.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from nix_daemon_protocol.add_temp_root import AddTempRootRequest, AddTempRootResponse
from nix_daemon_protocol.add_temp_roots import AddTempRootsRequest, AddTempRootsResponse
from nix_daemon_protocol.query_valid_derivers import QueryValidDeriversRequest, QueryValidDeriversResponse

from ..exceptions import OpNotImplementedError
from ..serde import (
    IsValidPathRequest,
    IsValidPathResponse,
    QueryPathFromHashPartRequest,
    QueryPathFromHashPartResponse,
    QueryPathInfoRequest,
    QueryPathInfoResponse,
    QueryValidPathsRequest,
    QueryValidPathsResponse,
)
from .base import Store

if TYPE_CHECKING:
    from nix_daemon_protocol.wire_ops import WireRequest, WireResponse


async def execute(store: Store, request: WireRequest) -> WireResponse | None:
    """The response of *store*'s plain method to *request*; :exc:`OpNotImplementedError` for an op it does not override.

    ``None`` is the answer to a hash part the store does not hold, as ``QueryPathFromHashPart`` has no empty response.
    """
    kind = type(store)
    if isinstance(request, IsValidPathRequest) and kind.is_valid_path is not Store.is_valid_path:
        return IsValidPathResponse.fast(valid=await store.is_valid_path(request.path))
    if isinstance(request, QueryPathInfoRequest) and kind.query_path_info is not Store.query_path_info:
        info = await store.query_path_info(request.path)
        if info is None:
            return QueryPathInfoResponse.fast(valid=False)
        return QueryPathInfoResponse.fast(valid=True, info=info.info)
    if (
        isinstance(request, QueryPathFromHashPartRequest)
        and kind.query_path_from_hash_part is not Store.query_path_from_hash_part
    ):
        path = await store.query_path_from_hash_part(request.path)
        return None if path is None else QueryPathFromHashPartResponse(value=path)
    if isinstance(request, QueryValidPathsRequest) and kind.query_valid_paths is not Store.query_valid_paths:
        valid = await store.query_valid_paths(request.paths, substitute=bool(request.substitute))
        return QueryValidPathsResponse(paths=valid)
    # Nix's base `Store` answers these for every store that does not override them.
    if isinstance(request, QueryValidDeriversRequest):
        return QueryValidDeriversResponse(paths=set())  # `Store::queryValidDerivers`, `store-api.hh:603`
    if isinstance(request, AddTempRootRequest):
        return AddTempRootResponse(value=1)  # `Store::addTempRoots`, `store-api.hh:822`: a store without GC
    if isinstance(request, AddTempRootsRequest):
        return AddTempRootsResponse(value=1)
    raise OpNotImplementedError(f"{kind.__name__} does not support {type(request).__name__}")
