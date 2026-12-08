"""Store abilities as classes, and `require` with Nix's refusal (`docs/design/store-architecture.md`, P1 and P6)."""

from __future__ import annotations

import importlib
import inspect
import pkgutil
from pathlib import Path

import pytest

from pynixd.store.abilities import (
    Ability,
    BuildingStore,
    GcStore,
    IndexedStore,
    LocalBuildStore,
    LocalFSStore,
    LogStore,
    NarHashIndex,
    OptimiseStore,
    PolicyGcStore,
    SignatureStore,
    Unsupported,
    VerifyStore,
    WritableStore,
    require,
)
from pynixd.store.base import Store
from pynixd.store.binary_cache import BinaryCacheStore
from pynixd.store.bucket_store import BucketStore
from pynixd.store.daemon import DaemonStore
from pynixd.store.gha_cache import GhaCacheStore, WritableGhaCacheStore
from pynixd.store.local_binary_cache import LocalBinaryCacheStore, WritableLocalBinaryCacheStore
from pynixd.store.local_db import DiskDBStore
from pynixd.store.local_engine_store import LocalEngineStore
from pynixd.store.local_store_substituter import LocalStoreSubstituter
from pynixd.store.s3_binary_cache import S3BinaryCacheStore, WritableS3BinaryCacheStore
from tests._conftest.bare_store import bare

ABILITIES: frozenset[type[Ability]] = frozenset(
    {
        WritableStore,
        IndexedStore,
        BuildingStore,
        LocalFSStore,
        GcStore,
        PolicyGcStore,
        LogStore,
        SignatureStore,
        VerifyStore,
        OptimiseStore,
        NarHashIndex,
        LocalBuildStore,
    }
)

DATABASE = {WritableStore, IndexedStore, BuildingStore, GcStore, PolicyGcStore, SignatureStore, NarHashIndex}
"""What every database store has. `BuildingStore` stays until `DaemonSubstitution` takes EnsurePath and QueryMissing (step 9c)."""

DECLARED: dict[type[Store], set[type[Ability]]] = {
    DiskDBStore: DATABASE | {LogStore, VerifyStore, OptimiseStore, LocalFSStore, LocalBuildStore},
    LocalEngineStore: DATABASE | {LogStore, VerifyStore, OptimiseStore, LocalFSStore, LocalBuildStore},
    BucketStore: DATABASE | {LogStore, VerifyStore},
    DaemonStore: {
        WritableStore,
        IndexedStore,
        BuildingStore,
        GcStore,
        LogStore,
        SignatureStore,
        VerifyStore,
        OptimiseStore,
    },
    LocalStoreSubstituter: {LocalFSStore},
    LocalBinaryCacheStore: set(),
    S3BinaryCacheStore: set(),
    GhaCacheStore: set(),
    WritableLocalBinaryCacheStore: {WritableStore},
    WritableS3BinaryCacheStore: {WritableStore},
    WritableGhaCacheStore: {WritableStore},
}
"""What each store class answers to `isinstance`, both ways: a missing ability and an extra one both fail."""


def _every_store_class() -> set[type[Store]]:
    for module in pkgutil.walk_packages([str(Path(inspect.getfile(Store)).parent)], "pynixd.store."):
        importlib.import_module(module.name)
    found: set[type[Store]] = set()
    todo: list[type[Store]] = [Store]
    while todo:
        cls = todo.pop()
        for sub in cls.__subclasses__():
            if sub not in found and sub.__module__.startswith("pynixd."):
                found.add(sub)
                todo.append(sub)
    return found


@pytest.mark.parametrize("cls", DECLARED, ids=lambda cls: cls.__name__)
def test_each_store_declares_its_abilities(cls: type[Store]) -> None:
    assert {ability for ability in ABILITIES if issubclass(cls, ability)} == DECLARED[cls]


def test_every_store_a_spec_builds_implements_its_abilities() -> None:
    """A final class and a class with no subclass are what a spec builds: none may leave a method abstract.

    zuban reports one missing method of several on a final class, so the count here is the full list.
    """
    classes = _every_store_class()
    built = {
        cls
        for cls in classes
        if getattr(cls, "__final__", False) or not any(sub in classes for sub in cls.__subclasses__())
    }
    built -= ABILITIES
    assert {DiskDBStore, BucketStore, LocalEngineStore, WritableS3BinaryCacheStore, LocalStoreSubstituter} <= built
    assert {cls.__name__: sorted(cls.__abstractmethods__) for cls in built if cls.__abstractmethods__} == {}


def test_a_cache_without_a_key_is_not_writable() -> None:
    assert not issubclass(BinaryCacheStore, WritableStore)
    assert not issubclass(LocalBinaryCacheStore, WritableStore)


def test_require_answers_the_store_it_was_given() -> None:
    store = bare(DiskDBStore, store_id="local")
    assert require(store, LogStore) is store


def test_require_refuses_in_nix_words() -> None:
    """`store-cast.hh`: "%s not supported by store '%s'", the ability's `operationName` and the store's URI."""
    store = bare(BucketStore, store_id="bucket")
    with pytest.raises(Unsupported) as refused:
        require(store, OptimiseStore)
    assert str(refused.value) == "Optimising the store not supported by store 'bucket'"


def test_each_ability_names_its_own_refusal() -> None:
    names = [ability.operation_name for ability in ABILITIES]
    assert len(set(names)) == len(names)
    for ability in ABILITIES:
        assert "operation_name" in vars(ability), ability.__name__
