"""pynixd store — work on the local store's files while pynixd is stopped."""

from __future__ import annotations

import json
import sys
from typing import TYPE_CHECKING

import anyio

from nix_daemon_protocol.ids import LOCAL_STORE_ID
from pynixd_store.database_move import MoveRefused, move_to_postgres

from ..config import LocalSocketStoreSpec
from .base import load_settings, setup_logging

if TYPE_CHECKING:
    import argparse


def register(subparsers: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """Register the ``store`` subcommand on the root argument parser."""
    parser = subparsers.add_parser("store", help="Work on the local store's files while pynixd is stopped")
    actions = parser.add_subparsers(dest="store_action", required=True)
    move = actions.add_parser(
        "move-to-postgres",
        help="Copy db.sqlite to the PostgreSQL database that stores.local.postgres names, then rename db.sqlite",
    )
    move.set_defaults(func=move_main)


def move_main(args: argparse.Namespace) -> None:
    """``pynixd store move-to-postgres``: docs/design/database-move.md. The report goes to stdout as JSON."""
    del args
    settings = load_settings()
    setup_logging(settings)
    spec = settings.stores.get(str(LOCAL_STORE_ID))
    if not isinstance(spec, LocalSocketStoreSpec) or spec.postgres is None:
        print(  # noqa: T201
            "pynixd: the settings name no stores.local.postgres to move the store to; PYNIXD_CONFIG names the "
            "daemon's settings file (/etc/pynixd/pynixd.json on NixOS)",
            file=sys.stderr,
        )
        raise SystemExit(1)
    try:
        report = anyio.run(move_to_postgres, spec.layout(), spec.postgres.conninfo.get_secret_value())
    except MoveRefused as e:
        print(f"pynixd: {e}", file=sys.stderr)  # noqa: T201
        raise SystemExit(1) from None
    print(json.dumps(report.as_json()))  # noqa: T201
