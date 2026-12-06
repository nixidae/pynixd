"""A store with no wire answers what Nix's base `Store` answers: no derivers, and temporary roots it does not keep.

Before, a binary cache refused both ops ("does not support"). Nix's `Store::queryValidDerivers` returns the empty
set (`store-api.hh:603`) and `Store::addTempRoots` does nothing (`store-api.hh:822`): a store without GC keeps no
roots. `docs/design/store-architecture.md`, step 5.
"""

from __future__ import annotations

import pytest

from nix_daemon_protocol.add_temp_root import AddTempRootRequest, AddTempRootResponse
from nix_daemon_protocol.add_temp_roots import AddTempRootsRequest, AddTempRootsResponse
from nix_daemon_protocol.query_valid_derivers import QueryValidDeriversRequest, QueryValidDeriversResponse
from nix_daemon_protocol.store_path import StorePath
from pynixd.store.local_binary_cache import LocalBinaryCacheStore
from tests._conftest.bare_store import bare

PATH = StorePath(path="/nix/store/00000000000000000000000000000001-out")


@pytest.mark.anyio
async def test_a_cache_knows_no_derivers() -> None:
    answer = await bare(LocalBinaryCacheStore).execute(QueryValidDeriversRequest(path=PATH))

    assert isinstance(answer, QueryValidDeriversResponse)
    assert answer.paths == set()


@pytest.mark.anyio
async def test_a_cache_takes_a_temporary_root_and_keeps_none() -> None:
    store = bare(LocalBinaryCacheStore)

    one = await store.execute(AddTempRootRequest(path=PATH))
    many = await store.execute(AddTempRootsRequest(paths={PATH}))

    assert isinstance(one, AddTempRootResponse)
    assert one.value == 1
    assert isinstance(many, AddTempRootsResponse)
    assert many.value == 1
