"""A process whose worker threads all wait, as when many builds wait for one lock."""

from __future__ import annotations

import contextlib
import threading
from typing import TYPE_CHECKING

import anyio
import anyio.to_thread

if TYPE_CHECKING:
    from collections.abc import AsyncIterator


@contextlib.asynccontextmanager
async def full_pool_of_threads() -> AsyncIterator[None]:
    """No place is free in anyio's own pool until the context ends."""
    pool, ends = anyio.to_thread.current_default_thread_limiter(), threading.Event()
    async with anyio.create_task_group() as others:
        try:
            for _ in range(int(pool.total_tokens)):
                others.start_soon(anyio.to_thread.run_sync, ends.wait, 30)
            await anyio.wait_all_tasks_blocked()
            if pool.available_tokens:
                raise RuntimeError(f"{pool.available_tokens} places are free")
            yield
        finally:
            ends.set()
