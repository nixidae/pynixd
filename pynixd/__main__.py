"""Entry point: ``python -m pynixd``, and one module of :mod:`pynixd.cli` for each subcommand."""

from __future__ import annotations

import argparse
import importlib
import sys
from typing import TYPE_CHECKING, Final

if TYPE_CHECKING:
    from collections.abc import Iterable

COMMANDS: Final = {
    "daemon": ".cli.daemon",
    "handover": ".cli.handover",
    "shares-store": ".cli.shares_store",
    "check-settings": ".cli.check_settings",
    "gc": ".cli.gc",
    "gha-cache": ".cli.gha_cache",
    "machine-memory": ".cli.machine_memory",
    "reapi-runner": ".cli.reapi_runner",
    "roots": ".cli.roots",
    "sign-build-trace": ".cli.sign_build_trace",
    "state": ".cli.state",
    "store": ".cli.store",
    "build-pod": ".pod_build",
}
"""The module of each subcommand. :func:`main` imports the one it runs and no other, so a client command
starts without the daemon's modules (nixidae/nixidae#2322)."""


def build_parser(commands: Iterable[str] = COMMANDS) -> argparse.ArgumentParser:
    """The parser of *commands*, which imports the module of each."""
    parser = argparse.ArgumentParser(prog="pynixd", description="A Nix daemon in Python")
    root_sub = parser.add_subparsers(dest="subcommand", required=True)
    for name in commands:
        importlib.import_module(COMMANDS[name], __package__).register(root_sub)
    if len(root_sub.choices) < len(COMMANDS):
        # An unknown option after the subcommand prints the usage of the whole program.
        root_sub.metavar = f"{{{','.join(COMMANDS)}}}"
    return parser


def main() -> None:
    """Top-level CLI entry point: parse args and dispatch to subcommand handlers."""
    named = sys.argv[1:2]
    parser = build_parser(named) if named and named[0] in COMMANDS else build_parser()
    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
