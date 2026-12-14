"""Public API for pynixd stores.

**A store type loads when a configuration or a client names it.**
`http_binary_cache` pulls `aiohttp`, `s3_binary_cache` `botocore`, and `ssh`
`asyncssh`, which `reverse` pulls in turn. A daemon that serves a Unix socket
uses none of them. Issue #30 holds the measurement of start time, #1931 of
memory.

`__getattr__` (PEP 562) resolves each name on the first read, so
`from pynixd.store import SSHSocketStore` still works and pays for `asyncssh`
only at that moment. `config.py` already imports each store class inside its
`to_store`, so a spec that no configuration holds now costs nothing.

A store a client names (a substituter, a builder) loads through
`StoreSpecBase.load_backend` in a worker thread, so its import does not
read files on the event loop.

The table is written twice, once for the interpreter and once for the type checker.
"""

from __future__ import annotations

import importlib
import sys
from typing import TYPE_CHECKING, TypeGuard

if TYPE_CHECKING:
    from .base import (
        Store as Store,
        get_current_system as get_current_system,
    )
    from .binary_cache import BinaryCacheStore as BinaryCacheStore
    from .build_pods import BuildPodStore as BuildPodStore
    from .daemon import DaemonStore as DaemonStore
    from .external_unix import ExternalUnixStore as ExternalUnixStore
    from .gha_cache import GhaCacheStore as GhaCacheStore
    from .http_binary_cache import HTTPBinaryCacheStore as HTTPBinaryCacheStore
    from .local import LocalSocketStore as LocalSocketStore
    from .local_binary_cache import LocalBinaryCacheStore as LocalBinaryCacheStore
    from .local_daemon import LocalStore as LocalStore
    from .local_store_substituter import LocalStoreSubstituter as LocalStoreSubstituter
    from .postgres import open_postgres_db as open_postgres_db
    from .reverse import ReverseStore as ReverseStore
    from .s3_binary_cache import (
        S3BinaryCacheStore as S3BinaryCacheStore,
        resolve_aws_credentials as resolve_aws_credentials,
    )
    from .scheduled import (
        ProbeState as ProbeState,
        ScheduledStore as ScheduledStore,
    )
    from .served import local_store_for as local_store_for
    from .ssh import (
        SSHSocketStore as SSHSocketStore,
        SSHSubprocessStore as SSHSubprocessStore,
    )

ORIGIN: dict[str, str] = {
    "BinaryCacheStore": "binary_cache",
    "DaemonStore": "daemon",
    "ExternalUnixStore": "external_unix",
    "GhaCacheStore": "gha_cache",
    "HTTPBinaryCacheStore": "http_binary_cache",
    "LocalBinaryCacheStore": "local_binary_cache",
    "LocalSocketStore": "local",
    "LocalStore": "local_daemon",
    "LocalStoreSubstituter": "local_store_substituter",
    "ProbeState": "scheduled",
    "ScheduledStore": "scheduled",
    "ReverseStore": "reverse",
    "S3BinaryCacheStore": "s3_binary_cache",
    "SSHSocketStore": "ssh",
    "SSHSubprocessStore": "ssh",
    "Store": "base",
    "get_current_system": "base",
    "local_store_for": "served",
    "open_postgres_db": "postgres",
    "resolve_aws_credentials": "s3_binary_cache",
}
"""Each public name, and the submodule that defines it."""

__all__ = [
    "BinaryCacheStore",
    "DaemonStore",
    "ExternalUnixStore",
    "GhaCacheStore",
    "HTTPBinaryCacheStore",
    "LocalBinaryCacheStore",
    "LocalSocketStore",
    "LocalStore",
    "LocalStoreSubstituter",
    "ProbeState",
    "ReverseStore",
    "S3BinaryCacheStore",
    "SSHSocketStore",
    "SSHSubprocessStore",
    "ScheduledStore",
    "Store",
    "get_current_system",
    "is_binary_cache",
    "is_build_pod_store",
    "is_gha_cache",
    "is_http_binary_cache",
    "is_s3_binary_cache",
    "load",
    "local_store_for",
    "open_postgres_db",
    "resolve_aws_credentials",
]


def __getattr__(name: str) -> object:
    """Import the submodule that defines *name*, and keep the name here."""
    origin = ORIGIN.get(name)
    if origin is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = getattr(importlib.import_module(f".{origin}", __name__), name)
    globals()[name] = value
    return value


def load(name: str) -> None:
    """Import the module that defines *name*, a key of `ORIGIN`."""
    importlib.import_module(f".{ORIGIN[name]}", __name__)


def is_binary_cache(store: Store) -> TypeGuard[BinaryCacheStore]:
    """Whether *store* is a `BinaryCacheStore`, HTTP or a directory, and never load one to ask.

    `False` when nothing imported `binary_cache`, as `is_http_binary_cache` says.
    """
    module = sys.modules.get(f"{__name__}.binary_cache")
    if module is None:
        return False
    return isinstance(store, module.BinaryCacheStore)


def is_build_pod_store(store: Store) -> TypeGuard[BuildPodStore]:
    """Whether *store* is a `BuildPodStore`, and never load one to ask, as `is_http_binary_cache` says.

    The module loads `kr8s` and `asyncssh`: 49 and 43 MiB of a node agent that runs no build pod.
    """
    module = sys.modules.get(f"{__name__}.build_pods")
    if module is None:
        return False
    return isinstance(store, module.BuildPodStore)


def is_gha_cache(store: Store) -> TypeGuard[GhaCacheStore]:
    """Whether *store* is a `GhaCacheStore`, and never load one to ask, as `is_http_binary_cache` says."""
    module = sys.modules.get(f"{__name__}.gha_cache")
    if module is None:
        return False
    return isinstance(store, module.GhaCacheStore)


def is_http_binary_cache(store: Store) -> TypeGuard[HTTPBinaryCacheStore]:
    """Whether *store* is an `HTTPBinaryCacheStore`, and never load one to ask.

    A `TypeGuard` and not a `bool`, so a caller past the check may reach the
    methods only this store has. With `bool` a checker keeps the argument at
    `Store`, and `substitution_queue` calling `get_narinfo` and `stream_nar`
    inside the guarded branch read as errors. The class is imported under
    TYPE_CHECKING already, so the annotation loads nothing at runtime, which
    is the whole point of the function.

    `False` when nothing imported `http_binary_cache`, because an instance of
    a class cannot exist before the class does. `HTTPBinaryCacheSpec.to_store`
    is the only maker of one, and it imports the module itself, so a `True`
    answer always finds the module already there.

    This exists so that an `isinstance` check over a set of stores does not
    load `aiohttp` for a configuration that holds no cache. Issue #30.
    """
    module = sys.modules.get(f"{__name__}.http_binary_cache")
    if module is None:
        return False
    return isinstance(store, module.HTTPBinaryCacheStore)


def is_s3_binary_cache(store: Store) -> TypeGuard[S3BinaryCacheStore]:
    """Whether *store* is an `S3BinaryCacheStore`, and never load one to ask, as `is_http_binary_cache` says.

    The module loads `botocore` and `aiohttp`: 37 and 42 MiB of a node agent that holds no bucket.
    """
    module = sys.modules.get(f"{__name__}.s3_binary_cache")
    if module is None:
        return False
    return isinstance(store, module.S3BinaryCacheStore)
