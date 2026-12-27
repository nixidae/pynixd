"""Nix's post-build hook of a CI job: note each path that pynixd builds, for `push.py`.

pynixd runs it as root after each build, one on another store too.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Final

BUILT: Final = Path("/nix/var/nix/pynixd-built")


def main() -> None:
    lines = "".join(f"{path}\n" for path in os.environ["OUT_PATHS"].split())
    # Builds end at the same time. One write to a file open for append keeps their lines apart.
    fd = os.open(BUILT, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
    try:
        os.write(fd, lines.encode())
    finally:
        os.close(fd)


if __name__ == "__main__":
    main()
