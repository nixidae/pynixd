"""Power a builder off after a quiet spell, whatever its controller does: nixidae/nixidae#1198.

The controller ends an idle builder itself. This guard ends one that a dead,
unreachable or wrong controller never ends. A systemd timer runs it each
minute. Quiet means no build process runs, pynixd (`PYNIXD`) serves no client
operation, no session holds a temporary root and the store database has not
changed. A cloud machine launched to terminate on shutdown then costs nothing.

A build process is not all of a build: Nix registers the output as root
after it ends, and for a large tree writes nothing for longer than the limit
(nixidae/nixidae#2045). The operation that waits for it stays in flight in
pynixd, which `pynixd state` reports. An operation it marks `watching`
does not count: a controller holds its health stream open while connected,
also when it hangs, and this guard exists for that controller.

A controller that admits the builder sends its idle limit (`pynixd-lease`),
and the builder's pynixd writes it to `LEASE`. The guard then ends the
machine `LEASE_MARGIN` after that limit, in place of its own argument, and
counts quiet from the lease's arrival, as the controller counts idle from
registration. A lease that lets the machine work after its builds (`housekeeping_seconds`) counts when it is
the longer one: an upload is no operation of a client and changes no database.

`--wait` holds a CI job instead (nixidae/nixidae#1473): a runner has no
poweroff that ends its job cleanly, so the guard returns once quiet, and the
job's last step ends with it.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import shutil
import subprocess
import sys
import time
from pathlib import Path
from typing import TYPE_CHECKING, Final, TypeGuard

if TYPE_CHECKING:
    from collections.abc import Iterable

DB_FILES: Final = (Path("/nix/var/nix/db/db.sqlite"), Path("/nix/var/nix/db/db.sqlite-wal"))
"""A build's outputs are registered here; a query writes neither file."""
SEEN: Final = Path("/run/pynixd-idle/build-seen")
"""Touched while a build runs. /run empties at boot, so a stamp never outlives the machine's uptime."""
# `start-id` and `id-count`'s defaults (`globals.hh`): the installer sets neither.
FIRST_BUILD_UID: Final = 0x34000000
BUILD_UIDS: Final = 128 << 16
WAIT_INTERVAL: Final = 15.0
LEASE: Final = Path("/run/pynixd-idle/lease.json")
"""`ReverseInitiatorSettings.idle_lease` of a builder the installer sets up."""
PYNIXD: Final = Path("/nix/var/nix/profiles/default/bin/pynixd")
"""The installer's profile (`install.PROFILE`). It binds pynixd to Nix's own socket, where `pynixd state` looks."""
STATE_TIMEOUT: Final = 20.0
"""A pynixd that cannot answer in this long serves nothing the guard should wait for."""
LEASE_MARGIN: Final = 60.0
"""Past the controller's own end: its step comes each `heartbeat` (30 s by default), the guard's each minute."""


def building(uids: Iterable[int]) -> bool:
    """Whether a process runs as an auto-allocated build user: a build in progress writes nothing until it ends."""
    return any(FIRST_BUILD_UID <= uid < FIRST_BUILD_UID + BUILD_UIDS for uid in uids)


def serving(state: str | None) -> bool:
    """Whether `pynixd state --section clients` names an operation in flight that does more than watch, or a session
    that holds temporary roots: a controller keeping built outputs here for its next build."""
    if state is None:
        return False
    try:
        clients = json.loads(state).get("clients") or []
    except (ValueError, AttributeError):
        return False
    return any(
        isinstance(client, dict)
        and ((client.get("op") is not None and not client.get("watching")) or bool(client.get("holds_roots")))
        for client in clients
    )


def read_state(pynixd: Path | None) -> str | None:
    """pynixd's clients as JSON; ``None``, with the reason on stderr, when there is none to ask or it does not answer.

    A failed query reads as quiet, so its reason goes to the journal each time: otherwise a guard that never
    gets an answer looks the same as one that sees nothing to wait for.
    """
    if pynixd is None:
        return None
    try:
        answer = subprocess.run(
            [str(pynixd), "state", "--json", "--section", "clients"],
            capture_output=True,
            text=True,
            timeout=STATE_TIMEOUT,
            check=False,
        )
    except subprocess.TimeoutExpired:
        print(f"pynixd-idle-guard: {pynixd} state gave no answer in {STATE_TIMEOUT:g} s", file=sys.stderr)
        return None
    except OSError as error:
        print(f"pynixd-idle-guard: {pynixd} state: {error}", file=sys.stderr)
        return None
    if answer.returncode != 0:
        print(f"pynixd-idle-guard: {pynixd} state exited {answer.returncode}: {answer.stderr.strip()}", file=sys.stderr)
        return None
    return answer.stdout


def quiet_for(now: float, booted: float, changes: Iterable[float]) -> float:
    """Seconds since boot or the last change, whichever came later."""
    return now - max([booted, *changes])


def limit(seconds: float, lease: str | None) -> float:
    """The quiet seconds that end this machine: the lease's longer limit and margin, else *seconds*."""
    if lease is None:
        return seconds
    try:
        said = json.loads(lease)
        idle = said["idle_seconds"]
        work = said.get("housekeeping_seconds")
    except (ValueError, TypeError, KeyError, AttributeError):
        return seconds
    if not _is_seconds(idle):
        return seconds
    return max(float(idle), float(work) if _is_seconds(work) else 0.0) + LEASE_MARGIN


def _is_seconds(value: object) -> TypeGuard[int | float]:
    return isinstance(value, int | float) and not isinstance(value, bool) and value >= 0


def read_lease(path: Path = LEASE) -> str | None:
    try:
        return path.read_text()
    except (FileNotFoundError, UnicodeDecodeError):
        return None


def process_uids(proc: Path = Path("/proc")) -> list[int]:
    uids = []
    for entry in proc.iterdir():
        if entry.name.isdigit():
            # A process that ended since the listing.
            with contextlib.suppress(FileNotFoundError, ProcessLookupError):
                uids.append(entry.stat().st_uid)
    return uids


def _mtimes(paths: Iterable[Path]) -> list[float]:
    times = []
    for path in paths:
        with contextlib.suppress(FileNotFoundError):
            times.append(path.stat().st_mtime)
    return times


def quiet(pynixd: Path | None = None) -> float:
    """Seconds this machine has been quiet; 0 while a build runs or pynixd serves an operation."""
    now = time.time()
    if building(process_uids()) or serving(read_state(pynixd)):
        SEEN.parent.mkdir(parents=True, exist_ok=True)
        SEEN.touch()
        return 0.0
    booted = now - float(Path("/proc/uptime").read_text().split()[0])
    return quiet_for(now, booted, _mtimes([*DB_FILES, SEEN, LEASE]))


def main() -> None:
    parser = argparse.ArgumentParser(prog="pynixd-idle-guard", description=__doc__.splitlines()[0])
    parser.add_argument("seconds", type=float, help="power off after this many quiet seconds, until a lease comes")
    parser.add_argument("--wait", action="store_true", help="return once quiet, instead of powering off")
    parser.add_argument("--pynixd", type=Path, default=PYNIXD, help="the pynixd to ask for operations in flight")
    args = parser.parse_args()
    if args.wait:
        # Neither a build's start nor its end notifies anyone, so the guard looks again, as its timer does.
        while (spell := quiet(args.pynixd)) < (seconds := limit(args.seconds, read_lease())):
            time.sleep(WAIT_INTERVAL)
        print(f"pynixd-idle-guard: quiet for {spell:.0f} s of {seconds:.0f} s, ending", file=sys.stderr)
        return
    spell = quiet(args.pynixd)
    seconds = limit(args.seconds, read_lease())
    if spell < seconds:
        return
    print(f"pynixd-idle-guard: quiet for {spell:.0f} s of {seconds:.0f} s, powering off", file=sys.stderr)
    systemctl = shutil.which("systemctl") or "/usr/bin/systemctl"
    subprocess.run([systemctl, "poweroff"], check=True)


if __name__ == "__main__":
    main()
