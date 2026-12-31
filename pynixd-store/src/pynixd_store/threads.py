"""A worker thread beside the pool of 40 that all other work shares (``docs/design/waits.md``)."""

from __future__ import annotations

import anyio


def own_thread() -> anyio.CapacityLimiter:
    """A place for one call that waits for somebody else, as ``run_sync(..., limiter=own_thread())``.

    In the shared pool such a call keeps a place for as long as the other side is silent. Two of them can also wait
    for each other: 40 unpacks held every place, and the decompression that each waited for needed one more
    (nixidae/nixidae#2479). A build's end can need a place in the same way, behind builds that wait for its lock.
    """
    return anyio.CapacityLimiter(1)
