"""A holder frozen past ttl + grace wakes after a takeover: its next write fails in the database, and it exits 75.

The holder runs with its local deadline off, so only the database fence stands between its write and the new
holder's rows. The control (``control``) turns the database fence off too: the stale write then lands.
"""

from __future__ import annotations

import anyio
from cloud_helpers import until
from ha_helpers import exited_with, holder, reset, set_knobs, takeover_bound
from vivarium_runner import Machines

NAME = "after-pause"


async def test(vms: Machines) -> None:
    control = bool(vms.settings["control"])
    active, standby = await holder(vms, takeover_bound(vms))
    await set_knobs(active, local_deadline=False, fence_database=not control)
    # A restart releases the lease: the standby takes it, and the knobs reach the instance that waits next.
    await active.succeed("systemctl restart --no-block pynixd.service")
    active, standby = await holder(vms, takeover_bound(vms))
    await set_knobs(active, local_deadline=False, fence_database=not control)
    await active.succeed("systemctl restart --no-block pynixd.service")
    active, standby = await holder(vms, takeover_bound(vms))
    print(
        f"[test] {active.name} holds the lease with its local deadline off, database fence {'off' if control else 'on'}"
    )

    pid = (await active.succeed("systemctl show -p MainPID --value pynixd.service")).stdout.strip()
    await active.succeed(f"kill -STOP {pid}")
    result: list[int] = []

    async def add() -> None:
        # Queued in the frozen instance's backlog: it runs when the instance wakes, after the takeover.
        done = await active.execute(
            f"echo {NAME} > /tmp/{NAME} && nix store add-file --store daemon /tmp/{NAME}", timeout=300
        )
        result.append(done.returncode)

    async with anyio.create_task_group() as tg:
        tg.start_soon(add)
        new, _old = await holder(vms, takeover_bound(vms))
        assert new is standby
        await active.succeed(f"kill -CONT {pid}")
    listed = (await standby.succeed("nix path-info --store daemon --all", timeout=60)).stdout.split()
    landed = [path for path in listed if path.endswith(f"-{NAME}")]
    if control:
        assert result == [0], f"with no fence the stale add should land; it exited {result}"
        assert landed, "the stale add reported success, and the new holder's database lacks its path"
        print("[test] control: with both fences off the frozen holder's write landed after the takeover")
        await reset(vms)
        return
    assert result and result[0] != 0, "the frozen holder's add succeeded after another instance took the lease"
    assert landed == [], f"{landed} is valid: the stale write landed"
    await until(lambda: exited_with(active, 75), 60)
    # The database fence refused the write: with the local deadline off, nothing else stops the instance.
    refused = await active.execute("journalctl -u pynixd.service --no-pager -o cat | grep -c lease_write_refused")
    assert int(refused.stdout.strip() or 0) > 0, "the instance stopped, and not because the database refused a write"
    print("[test] the frozen holder's write failed in the database after the takeover, and it exited 75")
    await reset(vms)
