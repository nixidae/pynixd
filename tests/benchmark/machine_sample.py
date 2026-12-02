"""Print the machine's processor times and one network link's bytes, one JSON line per half second.

Usage: `machine_sample.py <link>`.
"""

from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path


def main() -> None:
    statistics = Path("/sys/class/net", sys.argv[1], "statistics")
    ticks = os.sysconf("SC_CLK_TCK")
    while True:
        fields = [int(field) for field in Path("/proc/stat").read_text().splitlines()[0].split()[1:]]
        row = {
            "at": round(time.time(), 3),
            "user": (fields[0] + fields[1]) / ticks,
            "system": (fields[2] + fields[5] + fields[6]) / ticks,
            "idle": (fields[3] + fields[4]) / ticks,
            "received": int((statistics / "rx_bytes").read_text()),
            "sent": int((statistics / "tx_bytes").read_text()),
        }
        print(json.dumps(row), flush=True)
        time.sleep(0.5)


if __name__ == "__main__":
    main()
