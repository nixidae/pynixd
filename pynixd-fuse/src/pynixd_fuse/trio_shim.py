"""The part of trio that pyfuse3 calls, answered by anyio.

pyfuse3 reads every trio name through its module global `trio`, and `pyfuse3.asyncio.enable()` swaps that global
for a fake whose nursery starts loose `create_task`s and never reads their exceptions. `install()` swaps in this
namespace instead, so pyfuse3's workers run in an anyio task group on whatever loop anyio runs.

`NAMES` is every trio name pyfuse3 3.5.0 calls (`internal.pxi`, `__init__.pyx`). A name missing here fails as an
`AttributeError` inside a request, not at import: `tests/test_trio_shim.py` checks the list against the pyfuse3
source.
"""

from __future__ import annotations

import types
from typing import Final

import anyio
import pyfuse3

TOKEN: Final = "anyio"
"""What `trio_token` holds while `pyfuse3.main()` runs. pyfuse3 only stores it."""


def _current_trio_token() -> str:
    return TOKEN


NAMES: Final = frozenset(
    {
        "ClosedResourceError",
        "Lock",
        "lowlevel.current_task",
        "lowlevel.current_trio_token",
        "lowlevel.notify_closing",
        "lowlevel.wait_readable",
        "open_nursery",
    }
)

TRIO: Final = types.SimpleNamespace(
    ClosedResourceError=anyio.ClosedResourceError,
    Lock=anyio.Lock,
    # `start_soon(fn, *args, name=...)` is the call pyfuse3 makes, and a TaskGroup takes the same.
    open_nursery=anyio.create_task_group,
    lowlevel=types.SimpleNamespace(
        # pyfuse3 reads `.name` for its log lines; anyio's TaskInfo has it.
        current_task=anyio.get_current_task,
        current_trio_token=_current_trio_token,
        notify_closing=anyio.notify_closing,
        wait_readable=anyio.wait_readable,
    ),
)


def install() -> None:
    """Point pyfuse3 at `TRIO`. Idempotent."""
    pyfuse3.trio = TRIO  # type: ignore[attr-defined]  # the global pyfuse3.asyncio.enable() writes; the stub omits it
