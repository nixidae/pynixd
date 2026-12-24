"""How a node fares while a build eats its memory: a line of JSON every tenth of a second, until killed.

``at`` is the monotonic clock. A gap between two lines is time in which this process did not run; ``api`` is how long
the API server took to say it is ready, and ``kubelet`` the same of the kubelet, or null for no answer in 5 s.
"""

from __future__ import annotations

import json
import ssl
import sys
import threading
import time
import urllib.request
from pathlib import Path
from typing import Final

BEAT: Final = 0.1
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


def available_mib() -> int:
    text = Path("/proc/meminfo").read_text()
    return next(int(line.split()[1]) for line in text.splitlines() if line.startswith("MemAvailable")) // 1024


def main() -> None:
    latest: dict[str, float | None] = dict.fromkeys(PROBES, 0.0)
    for name, url in PROBES.items():
        threading.Thread(target=ask, args=(name, url, latest), daemon=True).start()
    with Path(sys.argv[1]).open("w", buffering=1) as out:
        while True:
            full = Path("/proc/pressure/memory").read_text().rsplit("total=", 1)[1]
            row = {"at": time.monotonic(), "available": available_mib(), "full_us": int(full), **latest}
            out.write(json.dumps(row) + "\n")
            time.sleep(BEAT)


if __name__ == "__main__":
    main()
