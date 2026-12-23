"""pynixd roots — full and exclusive storage per root, and what goes if roots go."""

from __future__ import annotations

import json
import re
import time
from typing import TYPE_CHECKING

from ..daemon_extensions.pynixd_roots_report import PynixdRootsReportRequest, RootsReportRow
from ..exceptions import BackendError
from .base import StderrLines, add_socket_argument, load_settings, open_pynixd, run_client, setup_logging

if TYPE_CHECKING:
    import argparse
    from collections.abc import Sequence

    from pydantic import JsonValue

    from ..daemon_extensions.pynixd_roots_report import PynixdRootsReportResponse, RootsReportGroup

_UNITS = {"m": 60, "h": 3600, "d": 86400, "w": 7 * 86400}


def _human(n: int) -> str:
    """Bytes as the hog-finder reads them: ``96.9G``, not twelve digits."""
    value = float(n)
    for unit in ("B", "K", "M", "G", "T"):
        if value < 1024 or unit == "T":
            text = f"{value:.1f}".removesuffix(".0")
            return f"{text}{unit}"
        value /= 1024
    return f"{value:.1f}T"  # unreachable: the loop returns at "T"


def _age(since: int, now: float) -> str:
    """The time since *since*, in its largest unit; ``-`` when it is unknown."""
    if not since:
        return "-"
    seconds = max(0, int(now - since))
    for unit, size in (("d", 86400), ("h", 3600), ("m", 60)):
        if seconds >= size:
            return f"{seconds // size}{unit}"
    return f"{seconds}s"


def duration(text: str) -> int:
    """``14d`` in seconds, for :mod:`argparse`: a count and one of ``m``, ``h``, ``d``, ``w``."""
    found = re.fullmatch(r"(\d+)([mhdw])", text)
    if found is None:
        raise ValueError(text)
    return int(found[1]) * _UNITS[found[2]]


def register(subparsers: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """Register the ``roots`` subcommand on the root argument parser."""
    parser = subparsers.add_parser(
        "roots",
        help="Full and exclusive storage per root",
        description="What each group of roots keeps in the store. EXCLUSIVE is what goes dead if that row alone goes; "
        "sizes are NAR sizes, an upper bound on what a collection frees.",
    )
    parser.add_argument(
        "--expand",
        action="store_true",
        help="A row per root, not per group",
    )
    parser.add_argument(
        "--group",
        action="append",
        default=[],
        metavar="NAME",
        help="A row per root of this group alone, such as 'processes' (repeatable)",
    )
    parser.add_argument(
        "--top",
        type=int,
        default=20,
        help="Show this many rows, by exclusive bytes (default: 20)",
    )
    parser.add_argument(
        "--without",
        action="append",
        default=[],
        metavar="GLOB",
        help="Say what goes dead if the roots GLOB matches go, and list them (repeatable; '*' crosses '/')",
    )
    parser.add_argument(
        "--older-than",
        type=duration,
        default=None,
        metavar="AGE",
        help="The same for the roots older than AGE, such as 14d; with --without, only for those of its roots",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Print every row as one JSON object",
    )
    add_socket_argument(parser)
    parser.set_defaults(func=roots_main)


def roots_main(args: argparse.Namespace) -> None:
    """Entry point for ``pynixd roots`` — connect to daemon and issue a report request."""
    if args.top < 1:
        raise SystemExit(f"pynixd roots: error: --top takes a count, and {args.top} is not one")
    run_client(_roots_main, args)


async def _roots_main(args: argparse.Namespace) -> None:
    settings = load_settings()
    setup_logging(settings)
    what_if = bool(args.without) or args.older_than is not None

    async with open_pynixd(settings, args.socket, PynixdRootsReportRequest.name) as daemon:
        try:
            resp = await daemon.call(
                PynixdRootsReportRequest(
                    without=args.without,
                    has_older_than=args.older_than is not None,
                    older_than=args.older_than or 0,
                ),
                raise_on_error=True,
                sink=StderrLines(),
            )
        except BackendError as exc:
            raise SystemExit(f"pynixd roots: error: {exc}") from exc

    if args.json:
        print(json.dumps(as_json(resp, what_if=what_if), indent=2))  # noqa: T201
        return
    now = time.time()
    if what_if:
        lines = what_if_lines(resp, args.top, now)
    elif args.group:
        lines = table(members(resp, args.group), args.top, now)
    else:
        lines = table(resp.rows if args.expand else resp.groups, args.top, now)
    print("\n".join(lines))  # noqa: T201


def members(resp: PynixdRootsReportResponse, names: Sequence[str]) -> list[RootsReportRow]:
    """The roots of the groups *names*. A name that is no group exits: an empty table would read as no roots."""
    known = {group.name for group in resp.groups}
    if unknown := [name for name in names if name not in known]:
        raise SystemExit(f"pynixd roots: error: no group {unknown[0]!r}; the groups are {', '.join(sorted(known))}")
    return [row for row in resp.rows if row.group in names]


def table(rows: Sequence[RootsReportRow | RootsReportGroup], top: int, now: float) -> list[str]:
    """The first *top* of *rows* by exclusive bytes. The name comes last: it has no width limit."""
    ranked = sorted(rows, key=lambda row: row.exclusive_bytes, reverse=True)
    lines = [f"{'EXCLUSIVE':>10}{'EXCL_PATHS':>12}{'FULL':>10}{'PATHS':>9}{'AGE':>6}  ROOT"]
    for row in ranked[:top]:
        name = f"{row.label}  {row.detail}".rstrip() if isinstance(row, RootsReportRow) else f"{row.name} ({row.roots})"
        lines.append(
            f"{_human(row.exclusive_bytes):>10}{row.exclusive_paths:>12}{_human(row.full_bytes):>10}"
            f"{row.full_paths:>9}{_age(row.since, now):>6}  {name}"
        )
    if len(ranked) > top:
        lines.append(f"{len(ranked) - top} more; --top shows them")
    return lines


def what_if_lines(resp: PynixdRootsReportResponse, top: int, now: float) -> list[str]:
    """What goes dead without the matched roots, and which they are."""
    gone = [row for row in resp.rows if row.matched]
    if not gone:
        return ["no root matches"]
    return [
        f"without these {len(gone)} roots: {resp.freed_paths} paths go dead, up to {_human(resp.freed_bytes)}",
        *table(gone, top, now),
    ]


def as_json(resp: PynixdRootsReportResponse, *, what_if: bool) -> dict[str, JsonValue]:
    """Every row, by exclusive bytes; a time nobody knows is ``null``."""

    def fields(row: RootsReportRow | RootsReportGroup) -> dict[str, JsonValue]:
        dumped: dict[str, JsonValue] = row.model_dump()
        dumped["since"] = row.since or None
        return dumped

    def rows(models: Sequence[RootsReportRow | RootsReportGroup]) -> list[JsonValue]:
        return [fields(row) for row in sorted(models, key=lambda row: row.exclusive_bytes, reverse=True)]

    result: dict[str, JsonValue] = {"groups": rows(resp.groups), "roots": rows(resp.rows)}
    if what_if:
        result["without"] = {
            "roots": sum(row.matched for row in resp.rows),
            "paths": resp.freed_paths,
            "bytes": resp.freed_bytes,
        }
    return result
