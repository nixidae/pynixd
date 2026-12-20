"""The process setup every long-running pynixd needs, whatever program starts it.

``pynixd daemon`` and nixkube's central and builder pods each run a :class:`Server`. A step one of them lacked showed as a
fault in that one alone: sg1's central kept containerd's open-files soft limit of 1024 and ran out at 192 SSH sessions
(nixidae/nixidae#1822), and it ran on the asyncio loop, not uvloop.
"""

from __future__ import annotations

import sys
from typing import TYPE_CHECKING

import anyio
import uvloop

from pynixd_store.limits import bump_file_limit
from pynixd_store.mount_namespace import enter_private as enter_private_mount_namespace

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable


def prepare() -> None:
    """Raise the open-files limit and enter a private mount namespace, while the process has one thread."""
    if sys.platform == "linux":
        bump_file_limit()
    # `unshare(CLONE_NEWNS)` fails in a process with a second thread: a store on a read-only mount is remounted in it.
    enter_private_mount_namespace()


def loop(main: Callable[[], Awaitable[None]]) -> None:
    """Run *main* on uvloop. Call :func:`prepare` first."""
    anyio.run(main, backend="asyncio", backend_options={"loop_factory": uvloop.new_event_loop})


def run(main: Callable[[], Awaitable[None]]) -> None:
    """:func:`prepare`, then run *main* on uvloop."""
    prepare()
    loop(main)
