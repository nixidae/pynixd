"""Publish installer tarballs under names whose content never changes: nixidae/nixidae#2347.

The name has the hash of the tarball's store path, which evaluation alone gives, so the pynixd that rents a
machine can name the installer built from its own source. Commits that change nothing in pynixd share a name.

DIR holds `pynixd-<system>.tar.*` and `out-path-<system>` for each system. A name that is already published is
left alone. A tarball older than KEEP is deleted, but never one of this run or the newest of its system.

Runs on a runner with the runner's python3 and `gh`, and the standard library only.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final

if TYPE_CHECKING:
    from collections.abc import Iterable

KEEP: Final = timedelta(days=90)
_STORE_PATH: Final = re.compile(r"/nix/store/([0-9a-z]{32})-")
_NAMED: Final = re.compile(r"pynixd-[0-9a-z]{32}-(?P<system>[0-9a-z_]+-[a-z]+)\.tar\.\w+")


@dataclass(frozen=True, slots=True)
class Asset:
    """A file of the release."""

    name: str
    created: datetime
    complete: bool
    """Whether its upload ended. GitHub keeps the name of one that did not."""


def named(tarball: str, out_path: str) -> str:
    """The published name of *tarball* (``pynixd-<system>.tar.*``), whose store path is *out_path*."""
    found = _STORE_PATH.match(out_path)
    if found is None:
        raise ValueError(f"not a store path: {out_path!r}")
    name = tarball.replace("pynixd-", f"pynixd-{found[1]}-", 1)
    if _NAMED.fullmatch(name) is None:
        raise ValueError(f"not an installer tarball: {tarball!r}")
    return name


def expired(assets: Iterable[Asset], keep: set[str], now: datetime) -> list[str]:
    """The installers of *assets* that are older than :data:`KEEP`, without *keep* and the newest of each system."""
    systems: dict[str, list[Asset]] = {}
    for asset in assets:
        if found := _NAMED.fullmatch(asset.name):
            systems.setdefault(found["system"], []).append(asset)
    old: list[str] = []
    for group in systems.values():
        newest = max(group, key=lambda asset: (asset.complete, asset.created))
        old += [a.name for a in group if a != newest and a.name not in keep and now - a.created > KEEP]
    return sorted(old)


def _gh(*args: str) -> str:
    return subprocess.run(["gh", *args], check=True, stdout=subprocess.PIPE, text=True).stdout


def _assets(tag: str) -> list[Asset]:
    # GitHub's own JSON.
    found: list[dict[str, Any]] = json.loads(_gh("release", "view", tag, "--json", "assets"))["assets"]
    return [Asset(a["name"], datetime.fromisoformat(a["createdAt"]), a["state"] == "uploaded") for a in found]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("tag", help="the tag of the release, which exists")
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()

    published = {asset.name for asset in _assets(args.tag) if asset.complete}
    ours: set[str] = set()
    for tarball in sorted(args.directory.glob("pynixd-*.tar.*")):
        system = tarball.name.removeprefix("pynixd-").split(".tar.")[0]
        name = named(tarball.name, (args.directory / f"out-path-{system}").read_text().strip())
        ours.add(name)
        if name in published:
            print(f"{name}: published before", file=sys.stderr)
            continue
        # `--clobber` replaces only an upload that did not end: a complete one was skipped above.
        _gh("release", "upload", args.tag, str(tarball.rename(tarball.with_name(name))), "--clobber")
        print(f"{name}: uploaded", file=sys.stderr)
    if not ours:
        raise SystemExit(f"no tarball in {args.directory}")

    for name in expired(_assets(args.tag), ours, datetime.now(UTC)):
        _gh("release", "delete-asset", args.tag, name, "--yes")
        print(f"{name}: deleted", file=sys.stderr)


if __name__ == "__main__":
    main()
