"""The build's log ends with the helper, whatever still holds the terminal (nixidae/nixidae#2387).

`tests/functional/test_build_without_sandbox.py` runs the whole build.
"""

from __future__ import annotations

import contextlib
import os
import signal
import subprocess
import sys
import termios
import threading
import time
import tty
from typing import TYPE_CHECKING

import anyio
import pytest

from pynixd_store.builder import child
from pynixd_store.builder.local import _Terminal

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from anyio.abc import Process

pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="on darwin the log ends as in Nix")


@contextlib.asynccontextmanager
async def _helper(script: str, *left: str) -> AsyncIterator[tuple[int, Process]]:
    """A helper that runs *script* on a terminal, which the command *left* holds too: the terminal and the helper."""
    master, slave = os.openpty()
    mode = termios.tcgetattr(slave)
    tty.cfmakeraw(mode)
    termios.tcsetattr(slave, termios.TCSANOW, mode)
    async with (
        await anyio.open_process(left, stdin=subprocess.DEVNULL, stdout=slave, stderr=slave) as held,
        await anyio.open_process(["/bin/sh", "-c", script], stdin=None, stdout=slave, stderr=slave) as process,
    ):
        os.close(slave)
        try:
            yield master, process
        finally:
            with anyio.CancelScope(shield=True):
                for one in (held, process):
                    with contextlib.suppress(ProcessLookupError):
                        one.kill()
                    await one.wait()
            os.close(master)


async def test_the_log_is_whole_when_the_helper_ends_and_the_terminal_stays_open() -> None:
    async with _helper("n=0; while [ $n -lt 5000 ]; do n=$((n+1)); echo $n; done", "sleep", "60") as (master, process):
        terminal, log = _Terminal(master, process), b""
        with anyio.fail_after(20):
            async with terminal.watching():
                while piece := await terminal.read(None):
                    log += piece
                await process.wait()
    assert log.split() == [str(n).encode() for n in range(1, 5001)]


async def test_a_process_that_writes_without_end_does_not_hold_the_log() -> None:
    async with _helper("exit 0", "yes") as (master, process):
        terminal = _Terminal(master, process)
        with anyio.fail_after(20):
            async with terminal.watching():
                while await terminal.read(None):
                    pass
                await process.wait()


async def test_silence_ends_the_read_and_an_error_leaves_as_itself() -> None:
    async with _helper("sleep 60", "sleep", "60") as (master, process):
        terminal = _Terminal(master, process)
        with pytest.raises(TimeoutError):
            async with terminal.watching():
                try:
                    await terminal.read(0.05)
                finally:
                    process.kill()
                    with anyio.CancelScope(shield=True):
                        await process.wait()


def test_one_empty_look_at_the_builders_group_does_not_end_the_helper(monkeypatch: pytest.MonkeyPatch) -> None:
    """A look misses a process that forks and exits while it goes on, and the rest of the log would be lost."""
    looks = iter([True, False, True, False, False])
    monkeypatch.setattr(child, "_others_in_group", lambda _leader: next(looks))
    monkeypatch.setattr(child, "GROUP_POLL_SECONDS", 0.001)
    # The group is this worker's own: a kill would end the worker, and no report would say why.
    monkeypatch.setattr(child, "_kill_group", lambda _leader: pytest.fail("the group was ended"))
    before = signal.pthread_sigmask(signal.SIG_BLOCK, ())
    try:
        child._end_group(os.getpid())
    finally:
        signal.pthread_sigmask(signal.SIG_SETMASK, before)
    assert list(looks) == []


def test_another_signal_does_not_end_what_the_builder_left(monkeypatch: pytest.MonkeyPatch) -> None:
    """Only SIGTERM says that the log ended. `sigtimedwait` answers with no signal at all when another one interrupts it."""
    answers: list[object] = []
    wait = signal.sigtimedwait

    def waited(signals: set[int], seconds: float) -> object:
        answers.append(wait(signals, seconds))
        return answers[-1]

    monkeypatch.setattr(signal, "sigtimedwait", waited)
    monkeypatch.setattr(child, "_others_in_group", lambda _leader: len(answers) < 200)
    monkeypatch.setattr(child, "GROUP_POLL_SECONDS", 0.001)
    monkeypatch.setattr(child, "_kill_group", lambda _leader: pytest.fail("the group was ended"))
    mask = signal.pthread_sigmask(signal.SIG_BLOCK, ())
    # The handler outlasts the wait, as it does on a busy machine.
    handler = signal.signal(signal.SIGUSR1, lambda *_: time.sleep(0.002))
    ended = threading.Event()

    def interrupt() -> None:
        while not ended.wait(0.005):  # slower than the handler, or the handler runs in itself
            signal.pthread_kill(threading.main_thread().ident or 0, signal.SIGUSR1)

    sender = threading.Thread(target=interrupt)
    sender.start()
    try:
        child._end_group(os.getpid())
    finally:
        ended.set()
        sender.join()
        signal.signal(signal.SIGUSR1, handler)
        signal.pthread_sigmask(signal.SIG_SETMASK, mask)
    assert any(answer is not None for answer in answers), "the control: CPython has the flaw"
