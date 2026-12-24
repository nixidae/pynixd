"""`pynixd/serving.py`: a signal or a drain ends the block, and leaving it closes the server.

Real signals to this process: `anyio.open_signal_receiver` is what the daemon and nixkube's pods run on.
"""

from __future__ import annotations

import contextlib
import os
import signal
import sys
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, cast

import anyio
import pytest

from pynixd.serving import serving

if TYPE_CHECKING:
    from types import TracebackType

    from pynixd.instance import Server


@dataclass
class FakeServer:
    drained: anyio.Event = field(default_factory=anyio.Event)
    closed: bool = False

    async def __aenter__(self) -> FakeServer:
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        self.closed = True


def _server(fake: FakeServer) -> Server:
    return cast("Server", fake)


@pytest.mark.parametrize("signum", [signal.SIGTERM, signal.SIGINT])
async def test_a_signal_stops_and_closes_the_server(signum: signal.Signals) -> None:
    fake = FakeServer()
    with anyio.fail_after(5):
        async with serving(_server(fake)) as stop:
            await anyio.wait_all_tasks_blocked()
            assert not stop.is_set()
            os.kill(os.getpid(), signum)
            await stop.wait()
            assert not fake.closed
    assert fake.closed


async def test_without_a_signal_the_server_keeps_serving() -> None:
    """The control: nothing sets the event on its own."""
    fake = FakeServer()
    async with serving(_server(fake)) as stop:
        with anyio.move_on_after(0.3):
            await stop.wait()
        assert not stop.is_set()
        assert not fake.closed
        stop.set()


async def test_a_drain_stops_the_server() -> None:
    fake = FakeServer()
    with anyio.fail_after(5):
        async with serving(_server(fake)) as stop:
            fake.drained.set()
            await stop.wait()
    assert fake.closed


_CHILD = """
import anyio, sys
from pynixd import startup
from pynixd.serving import serving

class Fake:
    drained = None
    async def __aenter__(self): return self
    async def __aexit__(self, *_): await anyio.sleep(30)  # a close that hangs: only the second signal ends it

async def main():
    fake = Fake()
    fake.drained = anyio.Event()
    async with serving(fake) as stop:
        print("serving", flush=True)
        await stop.wait()
        print("stopping", flush=True)

startup.run(main)
"""


async def _child(signals: int) -> tuple[int | None, str]:
    """A process in :func:`serving`, sent *signals* SIGTERMs: its status after 10 s (``None``: still running)."""
    async with await anyio.open_process([sys.executable, "-c", _CHILD]) as child:
        if child.stdout is None:
            raise AssertionError("no stdout")
        said = b""
        with anyio.fail_after(30):
            while b"serving" not in said:
                said += await child.stdout.receive()
        for _ in range(signals):
            child.send_signal(signal.SIGTERM)
            with anyio.fail_after(10):
                while b"stopping" not in said:
                    said += await child.stdout.receive()
        with anyio.move_on_after(10):
            await child.wait()
        status = child.returncode
        if status is None:
            child.kill()
            await child.wait()
        errors = b""
        if child.stderr is not None:
            with contextlib.suppress(anyio.EndOfStream), anyio.move_on_after(5):
                while True:
                    errors += await child.stderr.receive()
        return status, f"status {status}\nstdout:\n{said.decode()}\nstderr:\n{errors.decode()[-3000:]}"


async def test_a_second_signal_exits_at_once() -> None:
    status, said = await _child(2)
    assert status == 1, said


async def test_one_signal_waits_for_the_close() -> None:
    """The control: a close that hangs keeps the process up after one signal."""
    status, said = await _child(1)
    assert status is None, said
