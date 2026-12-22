"""Power an EC2 spot builder off at its interruption notice, so its store stops cleanly.

EC2 gives a spot instance two minutes' notice, then stops it. A builder whose
``/nix`` is a remembered store volume (``docs/design/remembered-store.md``)
then loses the writes in flight, and its next start hashes every recent path
again (``pynixd_store/unclean.py``). The build on it is lost either way: the
controller drains the builder at the same notice. So this watcher powers the
machine off at once. systemd stops pynixd, which removes its unclean marker,
and then unmounts ``/nix`` (``RequiresMountsFor`` on the units).
"""

from __future__ import annotations

import argparse
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request
from typing import Final

IMDS: Final = "http://169.254.169.254/latest"
TOKEN_TTL: Final = 21600
INTERVAL: Final = 5.0
"""AWS's advice for the notice: the metadata service has no watch, so the watcher reads it again."""
TIMEOUT: Final = 2.0


def noticed(status: int) -> bool:
    """Whether a read of ``spot/instance-action`` that answered *status* carries a notice: 404 until one comes."""
    return status == 200


def _token() -> str:
    request = urllib.request.Request(
        f"{IMDS}/api/token", method="PUT", headers={"X-aws-ec2-metadata-token-ttl-seconds": str(TOKEN_TTL)}
    )
    with urllib.request.urlopen(request, timeout=TIMEOUT) as response:
        return response.read().decode()


def _status(token: str) -> int:
    request = urllib.request.Request(
        f"{IMDS}/meta-data/spot/instance-action", headers={"X-aws-ec2-metadata-token": token}
    )
    try:
        with urllib.request.urlopen(request, timeout=TIMEOUT) as response:
            return response.status
    except urllib.error.HTTPError as error:
        return error.code


def main() -> None:
    parser = argparse.ArgumentParser(prog="pynixd-spot-notice", description=__doc__.splitlines()[0])
    parser.parse_args()
    token: str | None = None
    while True:
        try:
            token = token or _token()
            status = _status(token)
        except OSError as error:
            # The metadata service answers late at boot; the unit's restart would only repeat this wait.
            print(f"pynixd-spot-notice: {error}", file=sys.stderr)
            time.sleep(INTERVAL)
            continue
        if noticed(status):
            break
        if status == 401:
            token = None
        time.sleep(INTERVAL)
    print("pynixd-spot-notice: interruption notice, powering off", file=sys.stderr)
    systemctl = shutil.which("systemctl") or "/usr/bin/systemctl"
    subprocess.run([systemctl, "poweroff"], check=True)


if __name__ == "__main__":
    main()
