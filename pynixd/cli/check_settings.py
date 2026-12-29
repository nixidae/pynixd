"""pynixd check-settings — whether the daemon would take a settings file, before a daemon reads it."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import TYPE_CHECKING

from pydantic import ValidationError

from pynixd_store.builder.plugin import PluginError

from ..config import settings_of_file
from ..rule_plugin import rule_plugin
from ..unknown_settings import dotted

if TYPE_CHECKING:
    import argparse


def register(subparsers: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """Register the ``check-settings`` subcommand on the root argument parser."""
    parser = subparsers.add_parser(
        "check-settings", help="Check a settings file, without the environment, and exit 1 when pynixd refuses it"
    )
    parser.add_argument("file", type=Path, metavar="FILE", help="The JSON file, as PYNIXD_CONFIG names it")
    parser.set_defaults(func=check_main)


def check_main(args: argparse.Namespace) -> None:
    """The stores of the file go to stdout as JSON; each fault to stderr, without the value it is about."""
    try:
        settings = settings_of_file(args.file)
        # Not loaded: its options can name files of the machine, which a build does not see.
        chosen = rule_plugin(settings)
    except ValidationError as e:
        for fault in e.errors(include_input=False, include_url=False):
            print(f"{args.file}: {dotted(fault['loc'])}: {fault['msg']}", file=sys.stderr)  # noqa: T201
        raise SystemExit(1) from None
    except PluginError as e:
        print(f"{args.file}: rules.plugin.factory: {e}", file=sys.stderr)  # noqa: T201
        raise SystemExit(1) from None
    if undecided := settings.undecided_store():
        print(f"{args.file}: {undecided}", file=sys.stderr)  # noqa: T201
        raise SystemExit(1)
    skipped = [*settings.unknown_settings, *(chosen.unknown_settings if chosen is not None else ())]
    report = {"stores": sorted(settings.stores), "unknown_settings": skipped}
    print(json.dumps(report))  # noqa: T201
