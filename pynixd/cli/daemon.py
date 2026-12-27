"""pynixd daemon — the server itself."""

from __future__ import annotations

import gc
import os
import tracemalloc
from typing import TYPE_CHECKING

from .. import startup
from ..handover import Inherited, say_ready, take_ready_fd
from ..instance import Server
from ..serving import serving
from ..systemd import notify
from .base import load_settings, setup_logging

if TYPE_CHECKING:
    import argparse


def register(subparsers: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """Register the ``daemon`` subcommand on the root argument parser."""
    parser = subparsers.add_parser("daemon", help="Start the pynixd daemon server")
    parser.set_defaults(func=daemon_main)


async def async_daemon_main() -> None:
    """Async entry point: load settings, create server, and run until shutdown."""
    settings = load_settings()
    stores = settings.to_stores()
    inherited = Inherited.from_env(os.environ)
    ready_fd = take_ready_fd(os.environ)

    server = Server(stores=stores, settings=settings, inherited=inherited)
    async with serving(server) as stop:
        # What the start made lives as long as the process: about 150,000 objects, which a full collection of Python's
        # memory collector then skips. It stops the loop for 60 ms to visit them (nixidae/nixidae#2169).
        gc.collect()
        gc.freeze()
        # After every listener is bound: in `replace` mode the daemon
        # socket is one, and `Type=notify` holds back what is ordered
        # after us. A successor takes the main pid in the same message.
        notify(f"MAINPID={os.getpid()}\nREADY=1" if inherited is not None else "READY=1")
        if ready_fd is not None:
            say_ready(ready_fd)
        await stop.wait()
        # A process that handed over is no longer the unit's main: under `NotifyAccess=all` its
        # STOPPING=1 would stop the successor's unit.
        if not server.draining:
            notify("STOPPING=1")


def daemon_main(_args: argparse.Namespace) -> None:
    """CLI entry point for ``pynixd daemon`` — sets up logging and runs the async loop."""
    startup.prepare()
    settings = load_settings()
    if undecided := settings.undecided_store():
        raise SystemExit(f"pynixd daemon: {undecided}")
    setup_logging(settings)

    if os.environ.get("PYNIXD_BENCH"):
        # Allocation census for the growth benchmark. Off unless asked:
        # tracing costs throughput and keeps a traceback per allocation.
        tracemalloc.start(5)

    startup.loop(async_daemon_main)
