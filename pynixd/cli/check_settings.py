"""pynixd check-settings — whether the daemon would take a settings file, before a daemon reads it."""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from typing import TYPE_CHECKING

import anyio
from pydantic import ValidationError

from pynixd_store.builder.plugin import PluginError
from pynixd_store.store_layout import DEFAULT_STORE_DIR

from ..config import settings_of_file
from ..host_rules import HostRuleError, read_host_rules
from ..rule_plugin import rule_plugin
from ..unknown_settings import dotted

if TYPE_CHECKING:
    import argparse
    from collections.abc import Sequence

    from ..rule_plugin import ChosenRulePlugin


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
    if chosen is not None and settings.rules.files:
        try:
            _check_rules(args.file, settings.rules.files, chosen)
        except (HostRuleError, PluginError) as e:
            print(f"{args.file}: {e}", file=sys.stderr)  # noqa: T201
            raise SystemExit(1) from None
    skipped = [*settings.unknown_settings, *(chosen.unknown_settings if chosen is not None else ())]
    report = {"stores": sorted(settings.stores), "unknown_settings": skipped}
    print(json.dumps(report))  # noqa: T201


def _is_seen(path: Path) -> bool:
    """Whether to check *path* here. One in the store counts as seen: a build has it, unless its name is wrong."""
    return path.is_relative_to(DEFAULT_STORE_DIR) or os.access(path, os.R_OK)


def _check_rules(settings_file: Path, files: Sequence[Path], chosen: ChosenRulePlugin) -> None:
    """Open the rules that this process sees. A build sees those in its closure, and not the machine's other files."""
    seen = []
    for file in files:
        if _is_seen(file):
            seen.append(file)
        else:
            print(f"{settings_file}: rules.files: '{file}' is not there, so it is not checked here", file=sys.stderr)  # noqa: T201
    if unseen := [value for _, value in chosen.options if isinstance(value, Path) and not _is_seen(value)]:
        print(  # noqa: T201
            f"{settings_file}: the rules are not checked here: '{unseen[0]}' of rules.plugin.options is not there",
            file=sys.stderr,
        )
        return
    plugin = chosen.load(None)
    # No owners: the sandbox of a build shows others than the machine.
    anyio.run(read_host_rules, seen, plugin, None)
