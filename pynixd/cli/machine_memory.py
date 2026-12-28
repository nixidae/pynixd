"""pynixd machine-memory — keep a machine's other work out of swap for a pynixd in a container that may not do so."""

from __future__ import annotations

import signal
import sys
from pathlib import Path
from typing import TYPE_CHECKING

from pynixd_store.builder.machine_memory import serve

if TYPE_CHECKING:
    import argparse


def register(subparsers: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """Register the ``machine-memory`` subcommand on the root argument parser."""
    parser = subparsers.add_parser(
        "machine-memory",
        help="Free page cache of a cgroup, and hold two settings of the kernel, when a pynixd asks on SOCKET",
    )
    parser.add_argument("--socket", type=Path, required=True, help="The Unix socket to make")
    parser.add_argument("--reclaim", type=Path, required=True, help="The memory.reclaim of the cgroup")
    parser.add_argument("--floor-mb", type=int, required=True, help="The MiB of the machine's memory to keep free")
    parser.add_argument("--swappiness", type=Path, help="vm.swappiness, to hold while builds run")
    parser.add_argument("--lru-gen", type=Path, help="lru_gen/enabled, the same; needs --swappiness")
    parser.add_argument("--swap-saved", type=Path, help="A file for the machine's own values meanwhile")
    parser.set_defaults(func=machine_memory_main)


def machine_memory_main(args: argparse.Namespace) -> None:
    """CLI entry point for ``pynixd machine-memory``."""
    # The first process of a container ignores a SIGTERM that it has no handler for.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    if (args.swappiness is None) != (args.lru_gen is None):
        raise SystemExit("pynixd machine-memory: --swappiness and --lru-gen go together")
    swap = None if args.swappiness is None else (args.swappiness, args.lru_gen, args.swap_saved)
    serve(args.socket, args.reclaim, args.floor_mb * 1024 * 1024, swap)
