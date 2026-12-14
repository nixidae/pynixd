"""A store's seed: what the spec refuses, the take-in order, and a seed that cannot answer. nixidae/nixidae#1922."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from nix_daemon_protocol.ids import StoreId
from nix_daemon_protocol.store_path import StorePath
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from pynixd.config import LocalBinaryCacheSpec, LocalSocketStoreSpec
from pynixd.store.bucket_store import BucketStore
from pynixd.store.local_store_substituter import LocalStoreSubstituter
from pynixd.store.seed import Seed, references_first

CACHE = LocalBinaryCacheSpec(path=Path("/cache"), secret_key=Path("/cache.sec"))
STORE = "/nix/store"


def _spec(**update: Any) -> LocalSocketStoreSpec:
    fields = {"store_id": StoreId("central"), "store_path": Path("/s"), "bucket": CACHE, "seed": "local?root=/old"}
    return LocalSocketStoreSpec(**{**fields, **update})


@pytest.mark.parametrize(
    ("update", "message"),
    [
        ({"managed": False, "socket_path": Path("/d.sock"), "bucket": None}, "seed needs a store pynixd serves"),
        ({"bucket": None, "lower_store": Path("/lower")}, "seed takes no read_only, overlay or lower_store"),
        ({"bucket": None, "read_only": True}, "seed takes no read_only, overlay or lower_store"),
    ],
)
def test_a_seed_needs_a_store_pynixd_writes(update: dict[str, Any], message: str) -> None:
    with pytest.raises(ValidationError, match=message):
        _spec(**update)


def test_a_bucket_store_opens_its_seed_as_a_store() -> None:
    store = BucketStore(_spec())
    assert store.seed is not None
    assert isinstance(store.seed.store, LocalStoreSubstituter)
    assert store.seed.store.store_id == StoreId("central-seed")


def test_a_seed_url_pynixd_opens_no_store_for_is_refused() -> None:
    with pytest.raises(ValueError, match="is no store URL pynixd opens"):
        BucketStore(_spec(seed="daemon"))


def _info(name: str, *refs: str) -> ValidPathInfo:
    path = f"{STORE}/{name * 32}-{name}"
    references = {StorePath(path=f"{STORE}/{ref * 32}-{ref}") for ref in refs}
    return ValidPathInfo.model_validate(
        {
            "path": StorePath(path=path),
            "info": {
                "deriver": StorePath(),
                "nar_hash": "0" * 64,
                "references": references,
                "registration_time": 0,
                "nar_size": 1,
                "ultimate": False,
                "sigs": set(),
                "ca": "",
            },
        }
    )


def test_the_take_in_puts_each_reference_first() -> None:
    """A self-reference and a reference outside the set do not hold a path back."""
    infos = {info.path: info for info in (_info("a", "b", "c", "a"), _info("b", "c"), _info("c", "z"), _info("d", "a"))}
    order = [info.path.name[-1] for info in references_first(infos)]
    assert sorted(order) == ["a", "b", "c", "d"]
    for info in infos.values():
        for ref in info.info.references:
            if ref in infos and ref != info.path:
                assert order.index(ref.name[-1]) < order.index(info.path.name[-1])


class _DownStore:
    store_id = StoreId("down")

    async def query_valid_paths(self, paths: Any) -> set[StorePath]:
        raise ConnectionError("the seed is down")

    async def query_path_from_hash_part(self, hash_part: str) -> StorePath | None:
        raise ConnectionError("the seed is down")


async def test_a_seed_that_cannot_answer_holds_nothing() -> None:
    seed = Seed(_DownStore(), "central")  # type: ignore[arg-type]  # the two reads a lookup makes
    assert await seed.held([StorePath(path=f"{STORE}/{'a' * 32}-a")]) == set()
    assert await seed.path_from_hash_part("a" * 32) is None
