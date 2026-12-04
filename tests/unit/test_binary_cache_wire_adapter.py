"""A binary cache answers the wire through its plain methods (`docs/design/store-interface.md`).

Each request a client sends reaches `execute`, and the answer is the one the
cache gave before it had plain methods: the same response, the same miss.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from nix_daemon_protocol.query_all_valid_paths import QueryAllValidPathsRequest
from pynixd.config import LocalBinaryCacheSpec
from pynixd.exceptions import OpNotImplementedError
from pynixd.serde import (
    IsValidPathRequest,
    QueryPathFromHashPartRequest,
    QueryPathInfoRequest,
    QueryValidPathsRequest,
)
from pynixd_store.store_path import StorePath

if TYPE_CHECKING:
    from pathlib import Path

    from pynixd.store.local_binary_cache import LocalBinaryCacheStore

HELD = StorePath("/nix/store/00000000000000000000000000000001-hello")
SAME_HASH = StorePath("/nix/store/00000000000000000000000000000001-other")
ABSENT = StorePath("/nix/store/00000000000000000000000000000002-gone")


async def _store(tmp_path: Path) -> LocalBinaryCacheStore:
    root = tmp_path / "cache"
    root.mkdir()
    (root / "nix-cache-info").write_text("StoreDir: /nix/store\n")
    (root / f"{HELD.hash_part()}.narinfo").write_text(
        f"StorePath: {HELD}\n"
        "URL: nar/abc.nar\n"
        "Compression: none\n"
        "NarHash: sha256:1b8m03r63zqhnjf7l5wnldhh7c134ap5vpj0850ymkq1iyzicy5s\n"
        "NarSize: 42\n"
        "References: \n"
    )
    store = LocalBinaryCacheSpec(path=root).to_store("file-cache")
    await store.start()
    return store


async def test_is_valid_path_answers_a_hit_and_a_miss(tmp_path: Path) -> None:
    store = await _store(tmp_path)

    assert (await store.execute(IsValidPathRequest(path=HELD))).valid
    assert not (await store.execute(IsValidPathRequest(path=ABSENT))).valid


async def test_another_path_under_the_same_hash_is_not_held(tmp_path: Path) -> None:
    store = await _store(tmp_path)

    assert not (await store.execute(IsValidPathRequest(path=SAME_HASH))).valid
    assert not (await store.execute(QueryPathInfoRequest(path=SAME_HASH))).valid


async def test_query_path_info_answers_the_narinfo_and_keeps_it(tmp_path: Path) -> None:
    store = await _store(tmp_path)

    response = await store.execute(QueryPathInfoRequest(path=HELD))

    assert response.valid
    assert response.info.nar_size == 42
    cached = store.get_path_info(HELD)
    assert cached is not None
    assert cached.info == response.info


async def test_query_path_info_answers_from_the_cache_before_the_narinfo(tmp_path: Path) -> None:
    store = await _store(tmp_path)
    await store.execute(QueryPathInfoRequest(path=HELD))
    (tmp_path / "cache" / f"{HELD.hash_part()}.narinfo").unlink()

    response = await store.execute(QueryPathInfoRequest(path=HELD))

    assert response.valid
    assert response.info.nar_size == 42


async def test_query_path_info_of_a_missing_path_is_not_valid(tmp_path: Path) -> None:
    store = await _store(tmp_path)

    response = await store.execute(QueryPathInfoRequest(path=ABSENT))

    assert not response.valid
    assert response.info is None


async def test_query_path_from_hash_part_answers_the_path_or_no_response(tmp_path: Path) -> None:
    store = await _store(tmp_path)

    response = await store.execute(QueryPathFromHashPartRequest(path=HELD.hash_part()))

    assert response is not None
    assert str(response.value) == str(HELD)
    assert await store.execute(QueryPathFromHashPartRequest(path=ABSENT.hash_part())) is None


async def test_query_valid_paths_answers_the_held_paths(tmp_path: Path) -> None:
    store = await _store(tmp_path)

    response = await store.execute(QueryValidPathsRequest(paths={HELD, ABSENT, SAME_HASH}))

    assert response.paths == {HELD}


async def test_another_operation_is_not_supported(tmp_path: Path) -> None:
    """The adapter answers only what the store overrides: the base method asks `execute` and would loop."""
    store = await _store(tmp_path)

    with pytest.raises(OpNotImplementedError, match="LocalBinaryCacheStore does not support QueryAllValidPathsRequest"):
        await store.execute(QueryAllValidPathsRequest())
