"""A store spec with a `bucket`: what it refuses, and the store it makes. nixidae/nixidae#1845."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from nix_daemon_protocol.ids import StoreId
from pynixd.config import LocalBinaryCacheSpec, LocalSocketStoreSpec, OverlaySpec
from pynixd.store.local_binary_cache import LocalBinaryCacheStore
from pynixd.store.local_db import LocalDBStore
from pynixd_store.bucket_content import BucketContent

CACHE = LocalBinaryCacheSpec(path=Path("/cache"), secret_key=Path("/cache.sec"))


def _spec(**update: Any) -> LocalSocketStoreSpec:
    fields = {"store_id": StoreId("central"), "store_path": Path("/s"), "daemon": False, "pynixd_writes": True}
    return LocalSocketStoreSpec(**{**fields, "bucket": CACHE, **update})


@pytest.mark.parametrize(
    ("update", "message"),
    [
        ({"daemon": True}, "bucket needs daemon = false"),
        ({"lower_store": Path("/lower")}, "bucket takes no overlay, lower_store or read_only"),
        (
            {"overlay": OverlaySpec(lower_store=Path("/lower"), upper_layer=Path("/upper"))},
            "bucket takes no overlay, lower_store or read_only",
        ),
        ({"bucket": LocalBinaryCacheSpec(path=Path("/cache"))}, "bucket needs a secret_key"),
        ({"gc_target_usage": 0.8}, "bucket takes no gc_target_usage"),
    ],
)
def test_a_bucket_store_refuses_what_needs_files_or_unsigned_writes(update: dict[str, Any], message: str) -> None:
    with pytest.raises(ValidationError, match=message):
        _spec(**update)


def test_a_bucket_store_keeps_its_nars_in_the_bucket_and_builds_nothing() -> None:
    store = LocalDBStore(_spec())
    assert isinstance(store.engine.content, BucketContent)
    assert not store.engine.keeps_files
    assert isinstance(store.bucket, LocalBinaryCacheStore)
    assert store.engine.content.bucket is store.bucket
    assert store.local_builder is None
    assert store.proven_feature_matrix is None
    # `min-free` would measure this machine's disk and collect paths in the bucket.
    assert store.router.new_auto_gc is None


def test_a_store_without_a_bucket_keeps_its_engine_and_builder() -> None:
    store = LocalDBStore(_spec(bucket=None))
    assert not isinstance(store.engine.content, BucketContent)
    assert store.engine.keeps_files
    assert store.bucket is None
    assert store.local_builder is not None
    assert store.router.new_auto_gc is not None
