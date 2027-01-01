"""pynixd sign-build-trace — sign the entries of the build trace that the store has already."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Final

from ..daemon_extensions.pynixd_sign_build_trace import PynixdSignBuildTraceRequest
from ..exceptions import BackendError
from .base import StderrLines, add_socket_argument, load_settings, open_pynixd, run_client, setup_logging

if TYPE_CHECKING:
    import argparse

    from ..daemon_extensions.pynixd_sign_build_trace import PynixdSignBuildTraceResponse

_WORDS: Final = {
    "signed": "signed",
    "already_signed": "had the signature already",
    "path_gone": "left: the store has no such output any more",
    "path_not_signed": "left: the output has no signature of this store",
    "unproven": "left: the output has one, and its derivation does not name it (--unproven signs these)",
    "unvouched": "left: pynixd does not answer for the output",
    "changed": "left: changed during the run",
}


def _row_id(text: str) -> int:
    if (row := int(text)) < 0:
        raise ValueError(text)
    return row


def register(subparsers: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """Register the ``sign-build-trace`` subcommand on the root argument parser."""
    parser = subparsers.add_parser(
        "sign-build-trace",
        help="Sign the build-trace entries that the store has already",
        description="Sign each entry of the build trace whose output has a signature of this store, with the keys of "
        "'secret-key-files'. An entry says which output a derivation has. pynixd signs the new ones by itself.",
    )
    unproven = parser.add_mutually_exclusive_group()
    unproven.add_argument(
        "--unproven",
        action="store_const",
        const=0,
        dest="unproven_after",
        help="Also sign an entry whose derivation does not name the output, as for a floating content-addressed output. "
        "Only when you trust everybody who recorded entries in this store",
    )
    unproven.add_argument(
        "--unproven-after",
        type=_row_id,
        metavar="ID",
        help="As --unproven, but only for the entries whose id in the database is higher than ID: a later entry has a "
        "higher id",
    )
    parser.add_argument("--dry-run", action="store_true", help="Count, and sign nothing")
    parser.add_argument("--json", action="store_true", help="Print the counts as one JSON object")
    add_socket_argument(parser)
    parser.set_defaults(func=sign_build_trace_main)


def sign_build_trace_main(args: argparse.Namespace) -> None:
    """Entry point for ``pynixd sign-build-trace``."""
    run_client(_sign_build_trace_main, args)


async def _sign_build_trace_main(args: argparse.Namespace) -> None:
    settings = load_settings()
    setup_logging(settings)
    async with open_pynixd(settings, args.socket, PynixdSignBuildTraceRequest.name) as daemon:
        try:
            response = await daemon.call(
                PynixdSignBuildTraceRequest(
                    unproven=args.unproven_after is not None,
                    unproven_after=args.unproven_after or 0,
                    dry_run=args.dry_run,
                ),
                raise_on_error=True,
                sink=StderrLines(),
            )
        except BackendError as exc:
            raise SystemExit(f"pynixd sign-build-trace: error: {exc}") from exc
    if args.json:
        print(json.dumps(response.model_dump(include=set(_WORDS)), indent=2))  # noqa: T201
        return
    print("\n".join(lines(response, dry_run=args.dry_run)))  # noqa: T201


def lines(response: PynixdSignBuildTraceResponse, *, dry_run: bool) -> list[str]:
    """One line for each count that is not zero. The first says what the run signed, also when that is nothing."""
    counts = response.model_dump(include=set(_WORDS))
    words = _WORDS | ({"signed": "to sign"} if dry_run else {})
    return [f"{counts[name]:>10}  {text}" for name, text in words.items() if counts[name] or name == "signed"]
