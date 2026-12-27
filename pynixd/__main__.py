"""Entry point: ``python -m pynixd``

Subcommands::

  daemon    Start the pynixd daemon server
  gc        Trigger garbage collection on stores
"""

from __future__ import annotations

import argparse
import gc
import json
import os
import tracemalloc

import anyio
import structlog

from pynixd_store.create_store import shared_database_refusal
from pynixd_store.nix_config import read_nix_version

from . import startup
from .cli.base import load_settings, setup_logging
from .cli.check_settings import register as register_check_settings
from .cli.gc import register as register_gc
from .cli.gha_cache import register as register_gha_cache
from .cli.reapi_runner import register as register_reapi_runner
from .cli.roots import register as register_roots
from .cli.state import register as register_state
from .cli.store import register as register_store
from .handover import Inherited, Offer, hand_over, keeps_bucket, restart_instead, say_ready, take_ready_fd
from .instance import Server
from .pod_build import register as register_build_pod
from .serving import serving
from .systemd import notify

log = structlog.get_logger(__name__)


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
    setup_logging(settings)

    if os.environ.get("PYNIXD_BENCH"):
        # Allocation census for the growth benchmark. Off unless asked:
        # tracing costs throughput and keeps a traceback per allocation.
        tracemalloc.start(5)

    startup.loop(async_daemon_main)


def handover_main(args: argparse.Namespace) -> None:
    """CLI entry point for ``pynixd handover``: the unit's ``ExecReload=``."""
    settings = load_settings()
    setup_logging(settings)
    if settings.handover_path is None:
        raise SystemExit(anyio.run(restart_instead, args.unit, "the new settings turn the hand-over off"))
    command = list(args.command)
    if command[:1] == ["--"]:
        command = command[1:]
    if not command:
        raise SystemExit("pynixd handover: name the successor's command after --")
    offer = Offer.of(settings)
    bucket = keeps_bucket(settings)
    raise SystemExit(
        anyio.run(lambda: hand_over(settings.handover_path, command, offer, unit=args.unit, bucket=bucket))
    )


def shares_store_main(args: argparse.Namespace) -> None:
    """CLI entry point for ``pynixd shares-store``: :func:`shared_database_refusal` as JSON, exit 1 on a refusal."""
    own = anyio.run(read_nix_version, args.nix_bin, dict(os.environ))
    refusal = shared_database_refusal(own, args.other_nix)
    print(json.dumps({"pynixd_nix": own, "other_nix": args.other_nix, "refusal": refusal}))  # noqa: T201
    raise SystemExit(0 if refusal is None else 1)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="pynixd", description="A Nix daemon in Python")
    root_sub = parser.add_subparsers(dest="subcommand", required=True)

    daemon_parser = root_sub.add_parser("daemon", help="Start the pynixd daemon server")
    daemon_parser.set_defaults(func=daemon_main)

    handover_parser = root_sub.add_parser(
        "handover", help="Start a successor with the running daemon's listeners, then drain the running one"
    )
    handover_parser.add_argument("--unit", help="Restart this unit when the running daemon cannot hand over")
    handover_parser.add_argument("command", nargs=argparse.REMAINDER, help="-- the successor's command")
    handover_parser.set_defaults(func=handover_main)

    shares_parser = root_sub.add_parser(
        "shares-store", help="Whether a daemonless pynixd may write a store database that a Nix of OTHER_NIX opens"
    )
    shares_parser.add_argument("other_nix", metavar="OTHER_NIX", help="That Nix's version, such as 2.35.3")
    shares_parser.add_argument("--nix-bin", default="nix", help="The Nix pynixd writes the database as (default: nix)")
    shares_parser.set_defaults(func=shares_store_main)

    register_check_settings(root_sub)
    register_gc(root_sub)
    register_gha_cache(root_sub)
    register_reapi_runner(root_sub)
    register_roots(root_sub)
    register_state(root_sub)
    register_store(root_sub)
    register_build_pod(root_sub)
    return parser


def main() -> None:
    """Top-level CLI entry point: parse args and dispatch to subcommand handlers."""
    args = build_parser().parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
