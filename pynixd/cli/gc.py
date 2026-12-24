"""pynixd gc — collect garbage in the daemon's local store, the one store it collects."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

from pynixd_store.optimise import render_size

from ..daemon_extensions.pynixd_collect_garbage import PynixdCollectGarbageRequest
from ..exceptions import BackendError
from ..serde.protocol import PynixdGCAction
from .base import StderrLines, add_socket_argument, load_settings, open_pynixd, run_client, setup_logging

if TYPE_CHECKING:
    import argparse

    from pydantic import JsonValue

    from ..daemon_extensions.pynixd_collect_garbage import PynixdCollectGarbageResponse


def register(subparsers: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """Register the ``gc`` subcommand on the root argument parser."""
    parser = subparsers.add_parser("gc", help="Collect garbage in the daemon's local store")
    parser.add_argument(
        "--execute",
        action="store_true",
        help="Actually run GC (default is dry-run)",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Take the first N paths in weight order, and the paths that refer to them (default: the whole plan)",
    )
    parser.add_argument(
        "--show-paths",
        action="store_true",
        help="List every planned path, sorted (default: count and bytes only)",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Print the result as one JSON object",
    )
    add_socket_argument(parser)
    parser.set_defaults(func=gc_main)


def gc_main(args: argparse.Namespace) -> None:
    """Entry point for ``pynixd gc`` — connect to daemon and issue a GC request."""
    run_client(_gc_main, args)


async def _gc_main(args: argparse.Namespace) -> None:
    settings = load_settings()
    setup_logging(settings)

    action = PynixdGCAction.EXECUTE if args.execute else PynixdGCAction.DRY_RUN
    if args.limit is not None and args.limit < 0:
        parser_error = f"--limit takes a count, and {args.limit} is not one"
        raise SystemExit(f"pynixd gc: error: {parser_error}")

    async with open_pynixd(settings, args.socket, PynixdCollectGarbageRequest.name) as daemon:
        try:
            resp = await daemon.call(
                PynixdCollectGarbageRequest(
                    action=action,
                    has_limit=args.limit is not None,
                    limit=args.limit or 0,
                ),
                raise_on_error=True,
                sink=StderrLines(),
            )
        except BackendError as exc:
            raise SystemExit(f"pynixd gc: error: {exc}") from exc

    dry = action == PynixdGCAction.DRY_RUN
    if args.json:
        print(json.dumps(as_json(resp, dry=dry, paths=args.show_paths), indent=2))  # noqa: T201
        return
    if args.show_paths:
        # Sorted, not weight order: the response carries the set, and the
        # weights stay on the daemon. Per-path sizes would ride the wire;
        # that change is bigger than this flag.
        for path in sorted(str(path) for path in resp.store_paths):
            print(path)  # noqa: T201
    for line in dry_run_lines(resp) if dry else [executed_line(resp)]:
        print(line)  # noqa: T201


def executed_line(resp: PynixdCollectGarbageResponse) -> str:
    """What a pass deleted. Plugin state frees bytes and is no path."""
    if not resp.store_paths and not resp.bytes:
        return "gc: no paths eligible"
    return f"gc: {len(resp.store_paths)} paths, {resp.bytes} bytes ({render_size(resp.bytes)}) freed"


def dry_run_lines(resp: PynixdCollectGarbageResponse) -> list[str]:
    """What may go, what an ``--execute`` takes of it now, and what stays although it is dead."""
    count = len(resp.store_paths)
    # NAR sizes: sparse files count their holes and shared files count per
    # link. An upper bound on what deleting frees, never a measurement.
    lines = [
        f"dry-run: {count} paths, up to {resp.bytes} bytes ({render_size(resp.bytes)})"
        if count
        else "dry-run: no paths eligible",
        f"--execute now: {_executes(resp)}",
    ]
    if resp.dead_bytes > resp.bytes:
        lines.append(
            f"dead in all: up to {render_size(resp.dead_bytes)}, with the paths used too recently or held back"
        )
    if resp.held_back:
        lines.append(f"held back: {resp.held_back} paths that the cold tier does not hold yet")
    return lines


def _executes(resp: PynixdCollectGarbageResponse) -> str:
    """What an ``--execute`` does with the plan of *resp*."""
    if not resp.may_execute:
        return "refused, the store does not set gc_allow_execute"
    if not resp.has_target:
        return f"all {resp.would_take} paths" if resp.would_take else "nothing"
    now, target = (f"{part / resp.capacity:.1%}" for part in (resp.used, resp.target_used))
    if resp.used <= resp.target_used:
        return f"no paths, {now} used is not over the target of {target}"
    freed = f"{resp.would_take} paths, about {render_size(resp.would_free)}"
    if resp.used - resp.would_free <= resp.target_used:
        return f"{freed}, to go from {now} to {target} used"
    left = max(0, resp.used - resp.would_free) / resp.capacity
    return f"{freed}, to go from {now} to {left:.1%} used, over the target of {target}"


def as_json(resp: PynixdCollectGarbageResponse, *, dry: bool, paths: bool) -> dict[str, JsonValue]:
    """The result as one object; a figure the daemon does not know is ``null``."""
    result: dict[str, JsonValue] = {
        "action": "dry-run" if dry else "execute",
        "paths": len(resp.store_paths),
        "bytes": resp.bytes,
    }
    if dry:
        outlook: dict[str, JsonValue] = {
            "execute": {"permitted": resp.may_execute, "paths": resp.would_take, "bytes": resp.would_free},
            "used_bytes": resp.used if resp.capacity else None,
            "capacity_bytes": resp.capacity or None,
            "target_bytes": resp.target_used if resp.has_target else None,
            "dead_bytes": resp.dead_bytes or None,
            "held_back_paths": resp.held_back,
        }
        result |= outlook
    if paths:
        result["store_paths"] = [*sorted(str(path) for path in resp.store_paths)]
    return result
