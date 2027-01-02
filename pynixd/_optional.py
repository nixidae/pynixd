"""The modules that a configuration may never use: servers, the cold tier, the REAPI runner.

Each one loads :mod:`asyncssh`, :mod:`aiohttp`, :mod:`botocore` or :mod:`grpclib`, and
:meth:`Server.start` runs a server only when its port or its :attr:`enabled` flag is set. A daemon that serves a Unix socket
starts none of them, and it used to load all four anyway: 232 modules and
0.28 s of every start. Issue #30 holds the measurement.

**Read the module through this one, and not with an import.** ``instance.py``
does ``from . import _optional`` at the top, and
``_optional.ssh_server.start_ssh_server(...)`` inside :meth:`Server.start`. That is an
attribute read on a module object, so :func:`__getattr__` below runs and imports the
module at the moment the configuration asks for it, unless :func:`preload` loaded
it in a worker thread as the server started. :func:`preload` loads only what the
settings run (:func:`instance.optional_modules`).

The table is written twice, once for the interpreter and once for the type checker.
"""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterable
    from types import ModuleType

    from . import (
        builder_spans as builder_spans,
        cold_tier as cold_tier,
        holder_route as holder_route,
        http_server as http_server,
        kept_spans as kept_spans,
        pool_store_writer as pool_store_writer,
        reapi_runner as reapi_runner,
        reverse_client as reverse_client,
        reverse_server as reverse_server,
        ssh_auth as ssh_auth,
        ssh_server as ssh_server,
        tracing_otel as tracing_otel,
    )

MODULES = frozenset(
    {
        "builder_spans",
        "cold_tier",
        "holder_route",
        "http_server",
        "kept_spans",
        "pool_store_writer",
        "reapi_runner",
        "reverse_client",
        "reverse_server",
        "ssh_auth",
        "ssh_server",
        "tracing_otel",
    }
)
"""The submodules of :mod:`pynixd` that this module resolves. Nothing else."""


def preload(names: Iterable[str]) -> None:
    """Import each module of *names*, a subset of :data:`MODULES`."""
    for name in sorted(names):
        __getattr__(name)


def __getattr__(name: str) -> ModuleType:
    """Import ``pynixd.<name>`` on the first read, and keep it here."""
    if name not in MODULES:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module = importlib.import_module(f".{name}", __package__)
    globals()[name] = module
    return module
