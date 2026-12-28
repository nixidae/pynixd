"""What the daemon session's phases share: running as the user, and reading answers.

The work runs as `tester`, never root. Nix's `auto` store opens the store
directly for a user who can write it, so a root `nix build` on the pynixd
guest would never reach pynixd, and would pass for the wrong reason.
"""

from __future__ import annotations

import json
import re
import shlex
import signal
from typing import TYPE_CHECKING

from vivarium_runner import Machine

if TYPE_CHECKING:
    from collections.abc import Mapping

SERVERS = ("daemon", "control")

VOLATILE = ("registrationTime",)
"""Fields that differ between two correct builds: when each was registered."""

type PathInfo = dict[str, object]
"""One `nix path-info --json` entry. Its keys are Nix's, and they vary by version."""


PYNIXD = "pynixd.service"


async def stop_and_wait(vm: Machine, unit: str = PYNIXD, *, timeout: float = 120) -> None:
    """Stop *unit* and wait until it is down, as a blocking ``systemctl stop``."""
    await vm.units.stop(unit)

    async def down() -> bool | None:
        return True if await vm.units.state(unit) in ("inactive", "failed") else None

    await vm.until(f"{unit} to stop", down, timeout)


async def start_and_wait(vm: Machine, unit: str = PYNIXD, *, timeout: float = 120) -> None:
    """Start *unit* and wait until it is active, as a blocking ``systemctl start``."""
    await vm.units.start(unit)
    await vm.units.wait(unit, timeout)


async def restart_to_new_process(vm: Machine, unit: str = PYNIXD, *, timeout: float = 120) -> None:
    """Restart *unit* and wait until a new process replaced the old one, active or not.

    For a unit that may stay activating, such as a pynixd that waits for the lease. ``units.restart`` alone returns
    while the old process still serves, and a probe then takes that process for the new one.
    """
    before = await vm.units.main_pid(unit)
    await vm.units.restart(unit)

    async def new() -> bool | None:
        return True if await vm.units.main_pid(unit) not in (0, before) else None

    await vm.until(f"a new process of {unit}", new, timeout)


async def restart_and_wait(vm: Machine, unit: str = PYNIXD, *, timeout: float = 120) -> None:
    """Restart *unit* and wait until a new process is active, as a blocking ``systemctl restart``."""
    await restart_to_new_process(vm, unit, timeout=timeout)
    await vm.units.wait(unit, timeout)


async def kill_and_keep_down(vm: Machine, unit: str = PYNIXD) -> None:
    """SIGKILL every process of *unit*, then keep it down: a crash that ``Restart=`` does not undo."""
    await vm.units.kill(unit, signal.SIGKILL)
    await stop_and_wait(vm, unit)


async def socket_holders(vm: Machine, path: str) -> str:
    """The names of the processes that listen on the Unix socket *path*, with a space between; empty for none."""
    pids = {pid for one in await vm.net.unix_sockets(path) if one["listening"] for pid in one["pids"]}
    return " ".join(one["name"] for one in await vm.proc.find() if one["pid"] in pids)


async def as_tester(vm: Machine, command: str, *, timeout: float = 300) -> str:
    """`command`'s stdout, run as tester. Nix's progress and warnings stay
    on stderr, which reaches a failure's message."""
    return (await vm.succeed(f"su - tester -c {shlex.quote(command)}", timeout=timeout)).stdout


async def attempt(vm: Machine, command: str, *, user: str = "tester", timeout: float = 120) -> tuple[int, str]:
    """`command`'s exit status and its stderr, run as `user`, for a command that may fail."""
    done = await vm.execute(f"su - {user} -c {shlex.quote(command)}", timeout=timeout)
    return done.returncode, done.stderr


def errors(stderr: str) -> list[str]:
    """The `error:` and `warning:` lines of a client's stderr, without colour.

    A temporary link's name carries a pid and a random number, so two
    correct runs name different ones.
    """
    plain = re.sub(r"\x1b\[[0-9;]*m", "", stderr)
    plain = re.sub(r"\.tmp-link-\d+-\d+", ".tmp-link-N", plain)
    return [line.strip() for line in plain.splitlines() if line.strip().startswith(("error:", "warning:"))]


def store_path(output: str) -> str:
    """The last store path in a command's stdout."""
    paths = [line.strip() for line in output.splitlines() if line.strip().startswith("/nix/store/")]
    if not paths:
        raise AssertionError(f"no store path in: {output!r}")
    return paths[-1]


async def instantiate(vm: Machine, settings: Mapping[str, str], job: str, *, remote: str = "auto") -> str:
    """The `.drv` of one piece of work, written into `vm`'s store by its daemon, or by the one *remote* names.

    `builtins.storePath` gives the builder its context, so busybox is an
    input the sandbox mounts, not a string it cannot reach.
    """
    expression = (
        "derivation {"
        f' name = "pynixd-daemon-{job}";'
        f' system = "{settings["system"]}";'
        f' builder = "${{builtins.storePath "{settings["busybox"]}"}}/bin/sh";'
        f' args = [ "-c" "echo {job} > $out" ];'
        " }"
    )
    return store_path(await as_tester(vm, f"NIX_REMOTE={remote} nix-instantiate --expr {shlex.quote(expression)}"))


async def path_info(vm: Machine, path: str, *, store: str | None = None) -> PathInfo:
    """`nix path-info --json` for one path, without the fields that differ by time.

    Nix has written this as an object keyed by path and as a list, so both
    are accepted.
    """
    where = f"--store {shlex.quote(store)} " if store else ""
    raw: object = json.loads(await as_tester(vm, f"nix path-info --json {where}{shlex.quote(path)}"))
    entry: object
    if isinstance(raw, dict):
        entry = next(iter(raw.values()))
    elif isinstance(raw, list):
        entry = raw[0]
    else:
        raise AssertionError(f"nix path-info --json for {path} is neither an object nor a list: {raw!r}")
    if not isinstance(entry, dict):
        raise AssertionError(f"nix path-info --json entry for {path} is not an object: {entry!r}")
    return {key: value for key, value in entry.items() if key not in VOLATILE}


def differences(daemon: PathInfo, control: PathInfo) -> dict[str, tuple[object, object]]:
    return {
        key: (daemon.get(key), control.get(key))
        for key in sorted(set(daemon) | set(control))
        if daemon.get(key) != control.get(key)
    }
