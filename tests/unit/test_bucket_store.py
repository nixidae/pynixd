"""A store spec with a `bucket`: what it refuses, and the store it makes. nixidae/nixidae#1845."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from nix_daemon_protocol.ids import StoreId
from pynixd.config import LocalBinaryCacheSpec, LocalSocketStoreSpec, OverlaySpec
from pynixd.exceptions import NoDaemonError
from pynixd.op_routes import OpRoute
from pynixd.store import local_store_for
from pynixd.store.bucket_store import BucketStore
from pynixd.store.engine_store import engine_store_of
from pynixd.store.local_binary_cache import LocalBinaryCacheStore
from pynixd.store.local_engine_store import LocalEngineStore
from pynixd.store.no_daemon import NoDaemonStore
from pynixd.store.routed_store import RoutedStore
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
    store = BucketStore(_spec())
    assert isinstance(store.engine.content, BucketContent)
    assert not store.engine.keeps_files
    assert isinstance(store.bucket, LocalBinaryCacheStore)
    assert store.engine.content.bucket is store.bucket
    assert store.local_builder is None
    assert store.proven_feature_matrix is None
    # `min-free` would measure this machine's disk and collect paths in the bucket.
    assert store.auto_gc is None


async def test_a_bucket_store_answers_for_its_host_and_its_spec(monkeypatch: pytest.MonkeyPatch) -> None:
    """What a bucket store reads from its spec and asks its host, where `Store` has a default that would answer
    in its place with no error."""
    spec = _spec(gc_max_age=3600, gc_allow_execute=True)
    store = BucketStore(spec)
    engine_store = engine_store_of(store)
    assert engine_store is not None
    host = engine_store.host
    assert isinstance(host, NoDaemonStore)
    assert store.settings is host.settings
    assert store.layout is host.layout
    # With no daemon every answer is pynixd's: a NAR comes from the bucket's objects.
    assert store.nar_route is OpRoute.pynixd
    assert (store.nix_config, store.gc_max_age, store.gc_target_usage, store.gc_allow_execute) == (
        spec.nix_config,
        3600,
        None,
        True,
    )
    assert store.post_build_hook is not None
    assert store.post_build_hook.target is store
    assert store.daemon_client is host
    assert store.local_builder is None
    assert store.sandbox_builder is None
    assert store.features == host.features
    host.feature_matrix = {"x86_64-linux": {"kvm"}}
    host.version = 1234
    assert (store.feature_matrix, store.version) == ({"x86_64-linux": {"kvm"}}, 1234)
    monkeypatch.setattr(type(host), "is_healthy", property(lambda _: False))
    monkeypatch.setattr(type(host), "in_flight", property(lambda _: 7))
    assert (store.is_healthy, store.in_flight) == (False, 7)
    header, config = object(), {"from": "host"}

    async def header_of() -> object:
        return header

    async def config_of() -> dict[str, str]:
        return config

    monkeypatch.setattr(host, "daemon_header", header_of)
    monkeypatch.setattr(host, "read_nix_config", config_of)
    assert await store.daemon_header() is header
    assert await store.read_nix_config() is config
    with pytest.raises(NoDaemonError):
        async with store.transfer_conn():
            pass


def test_the_spec_builds_a_bucket_store_or_a_disk_store() -> None:
    """The path production takes: `LocalSocketStoreSpec.to_store` and `local_store_for`."""
    assert type(_spec().to_store("central")) is BucketStore
    assert type(local_store_for(_spec())) is BucketStore
    assert type(_spec(bucket=None).to_store("central")) is LocalEngineStore
    assert type(local_store_for(_spec(bucket=None))) is LocalEngineStore
    assert type(_spec(bucket=None, daemon=True).to_store("central")) is RoutedStore
    assert type(local_store_for(_spec(bucket=None, daemon=True))) is RoutedStore


def test_each_class_refuses_the_other_s_spec() -> None:
    with pytest.raises(TypeError, match="`local_store_for` builds a `BucketStore`"):
        RoutedStore(_spec())
    with pytest.raises(TypeError, match="names no bucket"):
        BucketStore(_spec(bucket=None))
    with pytest.raises(TypeError, match="keeps its paths in a bucket"):
        LocalEngineStore(_spec())
    with pytest.raises(TypeError, match="runs a daemon: `local_store_for` builds its store"):
        LocalEngineStore(_spec(bucket=None, daemon=True))
    with pytest.raises(TypeError, match="runs no daemon: `local_store_for` builds a `LocalEngineStore`"):
        RoutedStore(_spec(bucket=None))


def test_a_store_without_a_bucket_keeps_its_engine_and_builder() -> None:
    store = local_store_for(_spec(bucket=None))
    assert not isinstance(store.engine.content, BucketContent)
    assert store.engine.keeps_files
    assert store.engine_store.bucket is None
    assert store.local_builder is not None
    assert store.auto_gc is not None


def test_a_routed_store_runs_its_engine_store_s_auto_gc() -> None:
    """The goals ask the served store, and a routed store serves its engine store's AutoGC."""
    store = local_store_for(_spec(bucket=None, daemon=True, pynixd_writes=False))
    assert isinstance(store, RoutedStore)
    assert store.auto_gc is not None
    assert store.auto_gc is store.engine_store.auto_gc
