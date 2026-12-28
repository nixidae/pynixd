"""pynixd shares-store — whether another Nix may open a store database that pynixd writes."""

from __future__ import annotations

import json
import os
from typing import TYPE_CHECKING

import anyio

from pynixd_store.create_store import shared_database_refusal
from pynixd_store.nix_config import read_nix_version

if TYPE_CHECKING:
    import argparse


def register(subparsers: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """Register the ``shares-store`` subcommand on the root argument parser."""
    parser = subparsers.add_parser(
        "shares-store", help="Whether a daemonless pynixd may write a store database that a Nix of OTHER_NIX opens"
    )
    parser.add_argument("other_nix", metavar="OTHER_NIX", help="That Nix's version, such as 2.35.3")
    parser.add_argument("--nix-bin", default="nix", help="The Nix pynixd writes the database as (default: nix)")
    parser.set_defaults(func=shares_store_main)


def shares_store_main(args: argparse.Namespace) -> None:
    """CLI entry point for ``pynixd shares-store``: :func:`shared_database_refusal` as JSON, exit 1 on a refusal."""
    own = anyio.run(read_nix_version, args.nix_bin, dict(os.environ))
    refusal = shared_database_refusal(own, args.other_nix)
    print(json.dumps({"pynixd_nix": own, "other_nix": args.other_nix, "refusal": refusal}))  # noqa: T201
    raise SystemExit(0 if refusal is None else 1)
