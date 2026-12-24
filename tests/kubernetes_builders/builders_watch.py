"""How a node fares while a build eats its memory: a line of JSON every tenth of a second, until killed.

``at`` is the monotonic clock. A gap between two lines is time in which this process did not run; ``api`` is how long
the API server took to say it is ready, and ``kubelet`` the same of the kubelet, or null for no answer in 5 s.
``evictable`` is the free memory that the kubelet compares with its eviction threshold. ``builds`` is what the builds hold, in MiB and without their page cache: every cgroup below ``CGROUPS`` named ``builds``.
"""

from __future__ import annotations

import contextlib
import json
import ssl
import sys
import threading
import time
import urllib.request
from pathlib import Path
from typing import Final

BEAT: Final = 0.1
CGROUPS: Final = Path("/sys/fs/cgroup")
HELD: Final = ("anon ", "shmem ")
ANSWER_SECONDS: Final = 5.0
PROBES: Final = {"api": "https://127.0.0.1:6443/readyz", "kubelet": "http://127.0.0.1:10248/healthz"}
_UNVERIFIED = ssl._create_unverified_context()


def ask(name: str, url: str, latest: dict[str, float | None]) -> None:
    while True:
        began = time.monotonic()
        try:
            with urllib.request.urlopen(url, timeout=ANSWER_SECONDS, context=_UNVERIFIED) as answer:
                answer.read()
            latest[name] = round(time.monotonic() - began, 3)
        except OSError:
            latest[name] = None
        time.sleep(BEAT)


def meminfo_mib(name: str) -> int:
    text = Path("/proc/meminfo").read_text()
    return next(int(line.split()[1]) for line in text.splitlines() if line.startswith(name)) // 1024


def kubelet_available_mib(total: int) -> int:
    """The kubelet's ``memory.available``: active page cache counts as used, which ``MemAvailable`` counts as free."""
    stat = dict(line.split() for line in (CGROUPS / "memory.stat").read_text().splitlines())
    used = int(stat["anon"]) + int(stat["file"]) - int(stat["inactive_file"])
    return total - (used >> 20)


def find(latest: list[Path]) -> None:
    while True:
        latest[:] = CGROUPS.glob("**/builds")
        time.sleep(1)


def held_mib(cgroups: list[Path]) -> int:
    total = 0
    for cgroup in list(cgroups):
        with contextlib.suppress(OSError):  # a build pod's cgroup goes with it
            lines = (cgroup / "memory.stat").read_text().splitlines()
            total += sum(int(line.split()[1]) for line in lines if line.startswith(HELD))
    return total >> 20


def main() -> None:
    latest: dict[str, float | None] = dict.fromkeys(PROBES, 0.0)
    for name, url in PROBES.items():
        threading.Thread(target=ask, args=(name, url, latest), daemon=True).start()
    total = meminfo_mib("MemTotal")
    cgroups: list[Path] = []
    threading.Thread(target=find, args=(cgroups,), daemon=True).start()
    with Path(sys.argv[1]).open("w", buffering=1) as out:
        while True:
            full = Path("/proc/pressure/memory").read_text().rsplit("total=", 1)[1]
            row = {
                "at": time.monotonic(),
                "available": meminfo_mib("MemAvailable"),
                "evictable": kubelet_available_mib(total),
                "builds": held_mib(cgroups),
                "full_us": int(full),
                **latest,
            }
            out.write(json.dumps(row) + "\n")
            time.sleep(BEAT)


if __name__ == "__main__":
    main()
