"""Push store paths to a cachix cache: the last step of a CI job.

With no path named, it pushes what pynixd built: `install.py --record-built` makes pynixd note each path.
A path that came from a cache is not in that list, so a job that publishes a result names it. cachix pushes
the closure of each path, less what cache.nixos.org has.

cachix is not in the tarball: its closure is 180 MB, and most jobs only read. The bundle names the one of
the nixpkgs that built it, and Nix substitutes that path here.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import TYPE_CHECKING, Final

if TYPE_CHECKING:
    from collections.abc import Iterable

ROOT: Final = Path("/nix/.pynixd")
BUILT: Final = Path("/nix/var/nix/pynixd-built")
TOKEN_ENV: Final = "CACHIX_AUTH_TOKEN"


def chosen(built: Iterable[str], exclude: str | None) -> list[str]:
    """Each path of *built* once, in order, less those that the regular expression *exclude* finds a match in."""
    refused = re.compile(exclude) if exclude else None
    return [path for path in dict.fromkeys(built) if refused is None or not refused.search(path)]


def cachix_program() -> str:
    """The `cachix` that the bundle names, substituted into the store."""
    manifest = json.loads((ROOT / "manifest.json").read_text())
    subprocess.run(
        [f"{manifest['nix']}/bin/nix-store", "--realise", manifest["cachix"]], check=True, stdout=subprocess.DEVNULL
    )
    return f"{manifest['cachix']}/bin/cachix"


def main() -> None:
    parser = argparse.ArgumentParser(prog="pynixd-push", description=__doc__.splitlines()[0])
    parser.add_argument("cache", help="the name of the cachix cache")
    parser.add_argument("path", nargs="*", type=Path, help="a store path or a link to one (default: what pynixd built)")
    parser.add_argument("--exclude", metavar="REGEX", help="push no path that this expression finds a match in")
    parser.add_argument("--cachix", metavar="PROGRAM", help="the cachix to run (default: the one the tarball names)")
    args = parser.parse_args()
    if not os.environ.get(TOKEN_ENV):
        # A pull request from a fork gets no secret.
        print(f"pynixd-push: no {TOKEN_ENV}, so this job pushes nothing", file=sys.stderr)
        return
    if args.path:
        paths = chosen((str(path.resolve(strict=True)) for path in args.path), args.exclude)
    elif BUILT.exists():
        paths = [path for path in chosen(BUILT.read_text().splitlines(), args.exclude) if Path(path).exists()]
    else:
        raise SystemExit(f"pynixd-push: no {BUILT}: pynixd-install ran without --record-built")
    print(f"pynixd-push: {len(paths)} paths go to {args.cache}", file=sys.stderr)
    if not paths:
        return
    program = args.cachix or cachix_program()
    result = subprocess.run(
        [program, "push", args.cache], input="".join(f"{p}\n" for p in paths), text=True, check=False
    )
    raise SystemExit(result.returncode)


if __name__ == "__main__":
    main()
