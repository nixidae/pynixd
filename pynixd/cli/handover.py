"""pynixd handover — start a successor and drain the running daemon."""

from __future__ import annotations

import argparse

import anyio

from ..handover import Offer, hand_over, keeps_bucket, restart_instead
from .base import load_settings, setup_logging


def register(subparsers: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """Register the ``handover`` subcommand on the root argument parser."""
    parser = subparsers.add_parser(
        "handover", help="Start a successor with the running daemon's listeners, then drain the running one"
    )
    parser.add_argument("--unit", help="Restart this unit when the running daemon cannot hand over")
    parser.add_argument("command", nargs=argparse.REMAINDER, help="-- the successor's command")
    parser.set_defaults(func=handover_main)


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
