"""An operator builds through the fallback nix-daemon while pynixd hangs, and puts it away again. nixidae/nixidae#2365.

``nix-daemon-fallback.socket`` lies beside a pynixd that manages the store, and nothing starts it. `step.py` checks
that after each switch.
"""

from __future__ import annotations

import signal
from typing import TYPE_CHECKING

from daemon_helpers import as_tester, instantiate, socket_holders, store_path
from step import DEFAULT, FALLBACK_UNITS, UPSTREAM, build, is_pynixd

if TYPE_CHECKING:
    from collections.abc import Mapping

    from vivarium_runner import Machine, Machines

SOCKET, SERVICE = FALLBACK_UNITS
PYNIXD = "pynixd.service"
REMOTE = f"unix://{UPSTREAM}"


async def build_through_fallback(vm: Machine, settings: Mapping[str, str], job: str) -> str:
    """As the guide says: ``NIX_REMOTE`` for the whole command, so no part of it asks pynixd."""
    drv = await instantiate(vm, settings, job, remote=REMOTE)
    return store_path(await as_tester(vm, f"NIX_REMOTE={REMOTE} nix-store --realise {drv}", timeout=60))


async def test(vms: Machines) -> None:
    vm = vms.machine
    settings = vms.settings

    # The relay of an earlier step left it: its socket unit is gone, and systemd removes no file by default.
    assert await vm.files.exists(UPSTREAM), "no dead socket file lies there, so this proves less than it says"
    assert not await socket_holders(vm, UPSTREAM)

    # Hung, not dead: the kernel still accepts for it, on the daemon socket and on the port of its HTTP server.
    await vm.units.kill(PYNIXD, signal.SIGSTOP)

    await vm.succeed(f"systemctl start {SOCKET}", timeout=30)
    assert "systemd" in await socket_holders(vm, UPSTREAM)
    during = await build_through_fallback(vm, settings, "emergency-hung")
    print(f"[test] with pynixd hung, tester built {during}")

    # Alive again on the same store, while the fallback still runs.
    before = await vm.units.main_pid(PYNIXD)
    await vm.units.kill(PYNIXD, signal.SIGKILL)

    async def restarted() -> bool | None:
        info = await vm.units.info(PYNIXD)
        return True if info["ActiveState"] == "active" and info["MainPID"] not in ("0", str(before)) else None

    await vm.until("systemd to restart pynixd", restarted, 120)
    assert is_pynixd(await socket_holders(vm, DEFAULT))
    await as_tester(vm, f"nix-store --check-validity {during}")
    beside = await build(vm, settings, "emergency-pynixd")
    await as_tester(vm, f"nix-store --store {REMOTE} --check-validity {beside}")
    print("[test] each daemon reads what the other built")

    # A switch that changes Nix, and with it both units, leaves the operator's daemon alone.
    daemon = await vm.units.main_pid(SERVICE)
    assert daemon
    for target in ("replace-other-nix", "replace"):
        done = await vm.switch_to(target, check=False)
        assert done.returncode == 0, f"{done.stdout}\n{done.stderr}"
        await vm.units.wait_no_jobs(timeout=120)
        assert await vm.units.main_pid(SERVICE) == daemon, f"the switch to {target} touched the running fallback"
        assert await vm.units.state(SOCKET) == "active"
    await build_through_fallback(vm, settings, "emergency-switched")

    await vm.succeed(f"systemctl stop {SOCKET}", timeout=60)
    await vm.units.wait_no_jobs(timeout=60)
    for unit in FALLBACK_UNITS:
        assert (state := await vm.units.state(unit)) == "inactive", f"{unit} is {state} after the stop"
    assert not await vm.files.exists(UPSTREAM), "a dead socket file stays: scripts that test for it fail"
    assert await vm.proc.count("nix-daemon") == 0
    await build(vm, settings, "emergency-over")
