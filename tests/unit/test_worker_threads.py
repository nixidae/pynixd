"""The metrics that say what the worker threads do, and how long calls wait for one."""

from __future__ import annotations

import functools
import os
import pkgutil
import threading
from typing import TYPE_CHECKING

import anyio
import pytest
import structlog
from prometheus_client import REGISTRY

import pynixd
import pynixd_store
from pynixd.worker_threads import (
    _BY_MODULE,
    _BY_NAME,
    _SHARED,
    LONGEST_SAMPLE_SECONDS,
    Use,
    WorkerThreadUse,
    use_of,
)
from pynixd_store import add, collect, gc, verify
from pynixd_store.add import PathLock, delete_path
from pynixd_store.background_sync import BackgroundSync
from pynixd_store.builder import containerfile, impure_cache, local, refscan
from pynixd_store.builder.local import _optimise
from pynixd_store.optimise import optimise_path

if TYPE_CHECKING:
    from collections.abc import Callable, Coroutine
    from pathlib import Path


class _Clock:
    now = 0.0

    def __call__(self) -> float:
        return self.now


def _seconds(name: str, limiter: str, **labels: str) -> float:
    return REGISTRY.get_sample_value(name, {"limiter": limiter, **labels}) or 0.0


@pytest.mark.parametrize(
    ("function", "caller", "use"),
    [
        pytest.param(_optimise, "pynixd_store.builder.local", "optimise", id="links equal files at the end of a build"),
        pytest.param(functools.partial(optimise_path, None), "pynixd_store.content", "optimise", id="a partial"),
        pytest.param(PathLock.acquire, "pynixd_store.add", "lock", id="waits for a path's lock"),
        pytest.param(PathLock.release, "pynixd_store.add", "nar", id="gives it back"),
        pytest.param(delete_path, "pynixd_store.builder.local", "build", id="removes a build's directory"),
        pytest.param(delete_path, "pynixd_store.add", "nar", id="removes what an add left"),
        pytest.param(next, "pynixd_store.source", "nar", id="a function that says nothing"),
        pytest.param(os.stat, "pynixd.unix_server", "other", id="none of these"),
    ],
)
def test_the_function_names_the_use(function: Callable[..., object], caller: str, use: Use) -> None:
    assert use_of(function, caller) == use


def test_each_name_is_a_function() -> None:
    """A function that is renamed would count for its module, and nobody would see it."""
    modules = (add, collect, containerfile, gc, impure_cache, local, os, verify)
    known = {"PathLock.acquire", impure_cache.KeyLock.open_key.__qualname__, BackgroundSync._syncfs.__qualname__} | {
        name for module in modules for name in vars(module)
    }
    assert set(_BY_NAME) | _SHARED <= known | {"scan_for_references"}
    assert callable(refscan.scan_for_references)


def test_each_prefix_names_a_module() -> None:
    """A module that is renamed would count as `other`, and nobody would see it."""
    modules = [
        name
        for package in (pynixd, pynixd_store)
        for _, name, _ in pkgutil.walk_packages(package.__path__, f"{package.__name__}.")
    ]
    assert [prefix for prefix, _ in _BY_MODULE if not any(name.startswith(prefix) for name in modules)] == []


async def test_a_full_pool_and_what_fills_it(tmp_path: Path) -> None:
    """One thread waits for a path's lock, a second call waits for the thread: 2.5 s later both have 2.5 s."""
    clock, limiter = _Clock(), anyio.CapacityLimiter(1)
    use = WorkerThreadUse(clock)
    use.watch("test", limiter)
    holder, waiter = PathLock(tmp_path / "x"), PathLock(tmp_path / "x")
    holder.acquire()
    used = {"limiter": "test", "use": "lock"}

    async with anyio.create_task_group() as tg:
        tg.start_soon(lambda: anyio.to_thread.run_sync(waiter.acquire, limiter=limiter))
        while limiter.borrowed_tokens < 1:
            await anyio.lowlevel.checkpoint()
        tg.start_soon(lambda: anyio.to_thread.run_sync(threading.get_ident, limiter=limiter))
        while not limiter.statistics().tasks_waiting:
            await anyio.lowlevel.checkpoint()

        with structlog.testing.capture_logs() as logs:
            for clock.now in (0.5, 1.0, 1.5, 2.0, 2.5):
                use.sample()

        assert REGISTRY.get_sample_value("pynixd_worker_threads", used) == 1
        assert REGISTRY.get_sample_value("pynixd_worker_thread_waiters", {"limiter": "test"}) == 1
        assert _seconds("pynixd_worker_thread_seconds_total", "test", use="lock") == pytest.approx(2.5)
        assert _seconds("pynixd_worker_thread_wait_seconds_total", "test") == pytest.approx(2.5)
        assert [(log["event"], log["waiting"], log["uses"]) for log in logs] == [
            ("worker_threads_full", 1, {"lock": 1})
        ]
        holder.release(delete=False)

    waiter.release(delete=False)
    clock.now = 3.0
    use.sample()
    # Nothing holds a thread now, so nothing is added.
    assert REGISTRY.get_sample_value("pynixd_worker_threads", used) == 0
    assert _seconds("pynixd_worker_thread_seconds_total", "test", use="lock") == pytest.approx(2.5)


async def test_a_file_call_of_anyio_counts_for_the_module_that_made_it(tmp_path: Path) -> None:
    """`anyio.Path` runs a function of :mod:`pathlib`, which says nothing. A NAR is read in an async generator."""
    path = tmp_path / "fifo"
    os.mkfifo(path)
    limiter = anyio.to_thread.current_default_thread_limiter()
    use = WorkerThreadUse(_Clock())
    use.watch("file", limiter)
    async with anyio.create_task_group() as tg:
        tg.start_soon(_read_as("pynixd.delta"), anyio.Path(path))
        while not limiter.borrowed_tokens:
            await anyio.lowlevel.checkpoint()
        use.sample()
        # Before the assert: a thread that waits for the FIFO keeps the task group open.
        await anyio.to_thread.run_sync(path.write_bytes, b"done", limiter=anyio.CapacityLimiter(1))
        assert REGISTRY.get_sample_value("pynixd_worker_threads", {"limiter": "file", "use": "nar"}) == 1


def _read_as(module: str) -> Callable[[anyio.Path], Coroutine[object, object, None]]:
    """A coroutine function whose code belongs to *module*."""
    scope: dict[str, object] = {"__name__": module}
    code = "async def reads(path):\n    yield await path.read_text()\nasync def read(path):\n    async for _ in reads(path): pass\n"
    exec(code, scope)  # noqa: S102 -- the module's name is what is tested
    return scope["read"]  # type: ignore[return-value]  # what the line above defines


async def test_a_stall_of_the_loop_is_not_blamed_on_the_pool() -> None:
    """The first sample after a stall of 30 s finds one thread taken and one call waiting."""
    clock, limiter, done = _Clock(), anyio.CapacityLimiter(1), threading.Event()

    def waits() -> None:
        done.wait()

    use = WorkerThreadUse(clock)
    use.watch("stall", limiter)
    async with anyio.create_task_group() as tg:
        for _ in range(2):
            tg.start_soon(lambda: anyio.to_thread.run_sync(waits, limiter=limiter))
        while not limiter.statistics().tasks_waiting:
            await anyio.lowlevel.checkpoint()
        clock.now = 30.0
        with structlog.testing.capture_logs() as logs:
            use.sample()
        done.set()
    assert _seconds("pynixd_worker_thread_seconds_total", "stall", use="other") == LONGEST_SAMPLE_SECONDS
    assert _seconds("pynixd_worker_thread_wait_seconds_total", "stall") == LONGEST_SAMPLE_SECONDS
    assert logs == []


async def test_the_default_pool_is_sampled_and_an_error_does_not_end_the_server(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    use = WorkerThreadUse()
    calls = 0

    def fails() -> None:
        nonlocal calls
        calls += 1
        raise LookupError

    monkeypatch.setattr("pynixd.worker_threads.SAMPLE_SECONDS", 0.001)
    monkeypatch.setattr(use, "sample", fails)
    with structlog.testing.capture_logs() as logs, anyio.move_on_after(30):
        async with anyio.create_task_group() as tg:
            tg.start_soon(use.run)
            while calls < 3:
                await anyio.sleep(0.001)
            tg.cancel_scope.cancel()
    assert calls >= 3
    assert [log["event"] for log in logs] == ["worker_threads_not_sampled"]
    assert use._limiters == {"default": anyio.to_thread.current_default_thread_limiter()}
