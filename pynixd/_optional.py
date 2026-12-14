"""The modules that a configuration may never use: servers, the cold tier, the REAPI runner.

Each one loads `asyncssh`, `aiohttp`, `botocore` or `grpclib`, and
`Server.start` runs a server only when its port or its `enabled` flag is set. A daemon that serves a Unix socket
starts none of them, and it used to load all four anyway: 232 modules and
0.28 s of every start. Issue #30 holds the measurement.

**Read the module through this one, and not with an import.** `instance.py`
does `from . import _optional` at the top, and
`_optional.ssh_server.start_ssh_server(...)` inside `Server.start`. That is an
attribute read on a module object, so `__getattr__` below runs and imports the
module at the moment the configuration asks for it, unless `preload` loaded
it in a worker thread as the server started. `preload` loads only what the
settings run (`instance.optional_modules`).

The table is written twice, once for the interpreter and once for the type checker.
"""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterable
    from types import ModuleType

    from . import (
        cold_tier as cold_tier,
        http_server as http_server,
        reapi_runner as reapi_runner,
        reverse_client as reverse_client,
        reverse_server as reverse_server,
        ssh_server as ssh_server,
        tracing_otel as tracing_otel,
    )

MODULES = frozenset(
    {"cold_tier", "http_server", "reapi_runner", "reverse_client", "reverse_server", "ssh_server", "tracing_otel"}
)
"""The submodules of `pynixd` that this module resolves. Nothing else."""


def preload(names: Iterable[str]) -> None:
    """Import each module of *names*, a subset of `MODULES`."""
    for name in sorted(names):
        __getattr__(name)


def __getattr__(name: str) -> ModuleType:
    """Import `pynixd.<name>` on the first read, and keep it here."""
    if name not in MODULES:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module = importlib.import_module(f".{name}", __package__)
    globals()[name] = module
    return module
