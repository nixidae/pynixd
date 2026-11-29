"""Record each async generator a running loop finalizes: one left unfinished and closed by the loop later.

A loop's finalizer runs when an async generator that never finished is collected. The loop then schedules
`aclose()`, so the generator's `finally` runs at some later turn of the loop, not where its caller stopped.
In nixidae/nixidae#1679 that late `finally` returned a half-read connection to its pool as clean.

`install` wraps `sys.set_asyncgen_hooks`, which asyncio and uvloop call each time a loop starts, so every
loop's finalizer is wrapped with no reference to the loop. `drain` hands `test_logging` what was recorded
since the last drain, as events for the invariants registry (`invariants.LATE_ASYNCGEN`).
"""

from __future__ import annotations

import sys
from typing import TYPE_CHECKING, Any, Final

if TYPE_CHECKING:
    from collections.abc import Callable
    from types import AsyncGeneratorType

LATE_ASYNCGEN: Final = "test_asyncgen_finalized_by_the_loop"

_seen: list[dict[str, Any]] = []
_set_hooks: Final = sys.set_asyncgen_hooks


def _record(agen: AsyncGeneratorType[Any, Any]) -> None:
    code = agen.ag_code
    # A list append and nothing else: this runs inside the collector, at any allocation of any code.
    _seen.append({"event": LATE_ASYNCGEN, "file": code.co_filename, "qualname": code.co_qualname})


def _wrapped(
    finalizer: Callable[[AsyncGeneratorType[Any, Any]], object],
) -> Callable[[AsyncGeneratorType[Any, Any]], object]:
    def finalize(agen: AsyncGeneratorType[Any, Any]) -> object:
        _record(agen)
        return finalizer(agen)

    finalize._asyncgen_probe = True  # type: ignore[attr-defined]  # a loop restores the hooks it found, wrapped already
    return finalize


_UNSET: Final = object()
"""An argument not given: `None` is a value, and clears the hook."""


def _set_asyncgen_hooks(firstiter: Any = _UNSET, finalizer: Any = _UNSET) -> None:
    kwargs: dict[str, Any] = {}
    if firstiter is not _UNSET:
        kwargs["firstiter"] = firstiter
    if finalizer is not _UNSET:
        kwargs["finalizer"] = (
            finalizer if finalizer is None or getattr(finalizer, "_asyncgen_probe", False) else _wrapped(finalizer)
        )
    _set_hooks(**kwargs)


def install() -> None:
    """Wrap the finalizer of every loop started from now on."""
    sys.set_asyncgen_hooks = _set_asyncgen_hooks


def begin() -> None:
    """Nothing: an event recorded between two tests belongs to the next one."""


def end(_begun: None) -> list[dict[str, Any]]:
    return drain()


def drain() -> list[dict[str, Any]]:
    """The generators finalized since the last drain, as events."""
    out = list(_seen)
    del _seen[: len(out)]
    return out
