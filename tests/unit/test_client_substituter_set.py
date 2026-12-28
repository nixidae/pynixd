"""The substituters a client names become its own set of backends.

The Nix client folds `extra-substituters` into `substituters` before it sends
`SetOptions` (`configuration.cc:27`), so a client's list replaces the
daemon's. A substituter pynixd has no backend for sends the question to the
daemon, as before.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

from pynixd.config import HTTPBinaryCacheSpec, LocalBinaryCacheSpec, PynixdSettings
from pynixd.store.local_binary_cache import LocalBinaryCacheStore
from pynixd.substitution_queue import SubstitutionQueue
from pynixd_store.store_path import StorePath

if TYPE_CHECKING:
    from pathlib import Path

    from pynixd.connection import ClientConn
    from pynixd.context import PynixdContext
    from pynixd.store import Store
    from pynixd.substituters import Substituter


def _client(*, use_substitutes: bool = True, **overrides: str) -> ClientConn:
    return cast(
        "ClientConn", SimpleNamespace(options=SimpleNamespace(use_substitutes=use_substitutes, overrides=overrides))
    )


def _queue(
    stores: dict[Any, Store] | None = None,
    settings: PynixdSettings | None = None,
    starting: list[object] | None = None,
) -> SubstitutionQueue:
    """*starting* holds the stores whose start runs (:meth:`PynixdContext.started` is false for them)."""
    away = starting if starting is not None else []
    ctx = SimpleNamespace(
        started=lambda store: all(store is not each for each in away),
        settings=settings or PynixdSettings(),
        stores=stores or {},
    )
    return SubstitutionQueue(cast("PynixdContext", ctx))


def _stores(substituters: tuple[Substituter, ...]) -> tuple[Store, ...]:
    return tuple(substituter.store for substituter in substituters)


def _cache(root: Path) -> Path:
    root.mkdir()
    (root / "nix-cache-info").write_text("StoreDir: /nix/store\nPriority: 30\n")
    return root


async def test_without_a_list_the_daemons_set_holds() -> None:
    daemon_cache = HTTPBinaryCacheSpec(url="https://cache.example/").to_store("http-cache.example")
    queue = _queue({"http-cache.example": daemon_cache})
    assert _stores(await queue.substituters_for(None)) == (daemon_cache,)
    assert _stores(await queue.substituters_for(_client())) == (daemon_cache,)


async def test_a_named_substituter_with_no_backend_is_left_out(tmp_path: Path) -> None:
    """A `file://` directory pynixd cannot read has no backend (`substituter_spec`)."""
    root = _cache(tmp_path / "cache")
    unreadable = tmp_path / "unreadable"
    unreadable.mkdir(mode=0)
    named = _client(substituters=f"file://{unreadable} file://{root}")
    try:
        queue = _queue()
        async with queue.running():
            stores = await queue.substituters_for(named)
    finally:
        unreadable.chmod(0o700)
    assert [cast("LocalBinaryCacheStore", substituter.store).path for substituter in stores] == [root]


async def test_use_substitutes_off_leaves_none() -> None:
    """`worker.cc:32`: no substituter at all."""
    assert await _queue().substituters_for(_client(use_substitutes=False, substituters="s3://bucket")) == ()


async def test_a_list_replaces_the_daemons_set(tmp_path: Path) -> None:
    daemon_cache = HTTPBinaryCacheSpec(url="https://cache.example/").to_store("http-cache.example")
    queue = _queue({"http-cache.example": daemon_cache})
    root = _cache(tmp_path / "cache")
    async with queue.running():
        stores = await queue.substituters_for(_client(substituters=f"file://{root}"))
    assert stores is not None
    assert len(stores) == 1
    store = stores[0].store
    assert isinstance(store, LocalBinaryCacheStore)
    assert store.path == root


async def test_a_named_cache_takes_its_priority_from_nix_cache_info_or_the_url(tmp_path: Path) -> None:
    """`binary-cache-store.cc:67` sets the cache's priority as a default; `?priority=` wins."""
    first, second = _cache(tmp_path / "first"), _cache(tmp_path / "second")
    queue = _queue()
    async with queue.running():
        stores = await queue.substituters_for(_client(substituters=f"file://{first} file://{second}?priority=10"))
    assert stores is not None
    assert [store.priority for store in stores] == [30.0, 10.0]


async def test_a_named_backend_is_made_once_and_kept(tmp_path: Path) -> None:
    root = _cache(tmp_path / "cache")
    queue = _queue()
    async with queue.running():
        one = await queue.substituters_for(_client(substituters=f"file://{root}"))
        two = await queue.substituters_for(_client(substituters=f"file://{root}"))
    assert one == two
    assert one is not None
    assert len(one) == 1


async def test_a_named_substituter_the_daemon_has_reuses_its_backend() -> None:
    daemon_cache = HTTPBinaryCacheSpec(url="https://cache.example/").to_store("http-cache.example")
    queue = _queue({"http-cache.example": daemon_cache})
    assert _stores(await queue.substituters_for(_client(substituters="https://cache.example"))) == (daemon_cache,)


async def test_a_cache_whose_start_runs_is_asked_by_no_query(tmp_path: Path) -> None:
    """A configured store is in the stores before its start ends, and a directory cache counts as open from
    construction. Asked while it started, it answered for a store that had not opened. A client that names its URL
    gets no second backend for it: the starting one stands for the URL and is left out too. nixidae/nixidae#2377.
    """
    root = _cache(tmp_path / "cache")
    daemon_cache = LocalBinaryCacheSpec(path=root).to_store("file-cache")
    starting: list[object] = [daemon_cache]
    queue = _queue({"file-cache": daemon_cache}, starting=starting)
    async with queue.running():
        assert await queue.substituters_for(None) == ()
        assert await queue.substituters_for(_client(substituters=f"file://{root}")) == ()
        assert queue.http_substituters() == []

        starting.clear()
        assert _stores(await queue.substituters_for(None)) == (daemon_cache,)
        assert _stores(await queue.substituters_for(_client(substituters=f"file://{root}"))) == (daemon_cache,)
        assert _stores(tuple(queue.http_substituters())) == (daemon_cache,)


async def test_a_trusted_spelling_gets_a_backend_of_its_own(tmp_path: Path) -> None:
    """`?trusted=1` skips the signature check (`substitution-goal.cc:116`), so it is another store."""
    root = _cache(tmp_path / "cache")
    daemon_cache = LocalBinaryCacheSpec(path=root).to_store("file-cache")
    queue = _queue({"file-cache": daemon_cache})
    async with queue.running():
        stores = await queue.substituters_for(_client(substituters=f"file://{root}?trusted=1"))
        assert stores is not None
        assert len(stores) == 1
        assert stores[0].store is not daemon_cache
        assert isinstance(stores[0].store, LocalBinaryCacheStore)
        assert stores[0].trusted
        assert _stores(await queue.substituters_for(_client(substituters=f"file://{root}"))) == (daemon_cache,)


async def test_a_named_bucket_or_a_missing_directory_is_left_out(tmp_path: Path) -> None:
    root = _cache(tmp_path / "cache")
    queue = _queue()
    async with queue.running():
        stores = await queue.substituters_for(_client(substituters=f"file://{root} s3://bucket"))
        missing = await queue.substituters_for(_client(substituters=f"file://{tmp_path}/missing"))
    assert [cast("LocalBinaryCacheStore", substituter.store).path for substituter in stores] == [root]
    assert missing == ()


async def test_a_named_cache_of_another_store_directory_is_dropped(tmp_path: Path) -> None:
    """`BinaryCacheStore::init` (`binary-cache-store.cc:58`) refuses it, and `getDefaultSubstituters`
    (`store-registration.cc:88`) drops it with a warning. The daemon would answer no better."""
    other = tmp_path / "other"
    other.mkdir()
    (other / "nix-cache-info").write_text("StoreDir: /other/store\n")
    root = _cache(tmp_path / "cache")
    queue = _queue()
    async with queue.running():
        stores = await queue.substituters_for(_client(substituters=f"file://{other} file://{root}"))
    assert stores is not None
    assert [store.store.path for store in stores if isinstance(store.store, LocalBinaryCacheStore)] == [root]
    assert len(stores) == 1


async def test_pynixds_own_cache_named_by_a_client_needs_no_backend() -> None:
    """The cache serves the store pynixd answers from, so every path in it is already valid there."""
    queue = _queue(settings=PynixdSettings(http_port=8080))
    async with queue.running():
        assert await queue.substituters_for(_client(substituters="http://127.0.0.1:8080")) == ()


async def test_one_import_per_path_and_set(monkeypatch: Any) -> None:
    """A client must not join an import from another client's set: each set imports on its own."""
    queue = _queue()
    sets: list[tuple[Any, ...]] = []

    async def uncached(
        path: StorePath, stores: tuple[Any, ...], *, repair: bool = False, ca: Any = None, checked: bool = False
    ) -> Any:
        sets.append(stores)
        return SimpleNamespace(substituted=False, path=path)

    monkeypatch.setattr(queue, "_substitute_uncached", uncached)
    first = SimpleNamespace(store_id="a")
    second = SimpleNamespace(store_id="b")
    path = StorePath("/nix/store/00000000000000000000000000000001-hello")
    async with queue.running():
        await queue.substitute(path, cast("list[Substituter]", [first]))
        await queue.substitute(path, cast("list[Substituter]", [second]))
    assert sets == [(first,), (second,)]
