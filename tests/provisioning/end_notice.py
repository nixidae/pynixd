"""A machine that reads its own notice says so, and what only it has comes here before it goes. ``docs/design/end-notice.md``.

The provider's list never shows this notice: the builder finds it in a metadata service, a fake one on the controller.
"""

from __future__ import annotations

import json
import shlex
import time
from datetime import UTC, datetime

from cloud_helpers import exists, feature_expression, pool_instances, rows, until
from daemon_helpers import as_tester, store_path
from vivarium_runner import Machines

NOTICE = "/run/metadata/instance-action"
"""What the service of the controller answers, once it exists."""
NOTICE_SECONDS = 90


async def test(vms: Machines) -> None:
    cloud, controller = vms.cloud, vms.controller
    assert cloud is not None
    held = feature_expression(vms.settings, "notice-held", "echo held > $out")
    # It needs `held`, so `held` is built once it runs: of two builds that are ready, either one may take the slot first.
    slow = feature_expression(
        vms.settings, "notice-slow", "read -r a < $held; ${bb}/bin/sleep 20; echo slow > $out", extra="inherit held;"
    )
    names = " ".join(f"{name} = {text};" for name, text in (("held", held), ("slow", slow)))
    last = feature_expression(
        vms.settings,
        "notice-last",
        "read -r a < $held; read -r b < $slow; echo $a $b > $out",
        extra="inherit held slow;",
    )
    drv = store_path(await as_tester(controller, f"nix-instantiate --expr {shlex.quote(f'let {names} in {last}')}"))
    out = (await controller.succeed(f"nix-store -q --outputs {drv}")).stdout.strip()
    inputs = (await controller.succeed(f"nix-store -q --references {drv}")).stdout.split()
    outputs = {
        name: (await controller.succeed(f"nix-store -q --outputs {path}")).stdout.strip()
        for name in ("held", "slow")
        for path in inputs
        if path.endswith(f"notice-{name}.drv")
    }
    command = f"/run/current-system/sw/bin/nix-store --realise {drv}; echo $? > /tmp/notice.rc"
    await controller.units.run("notice", ["/bin/sh", "-c", command], user="tester", output="/tmp/notice.out")

    async def building_slow() -> bool:
        state = json.loads((await controller.succeed("pynixd state")).stdout)
        return any(
            row["state"] == "building"
            and "notice-slow" in row["drv"]
            and (row["store"] or "").startswith("provisioned-")
            for row in state["builds"]
        )

    async def here(name: str) -> bool:
        return (await controller.execute(f"nix-store --check-validity {outputs[name]}")).returncode == 0

    await until(building_slow, 300)
    [first] = [one for one in await pool_instances(controller) if one["state"] == "running"]
    assert not await here("held"), "nothing on the controller needs it"

    ends_at = datetime.fromtimestamp(time.time() + NOTICE_SECONDS, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    await controller.files.write_text(NOTICE, json.dumps({"action": "terminate", "time": ends_at}))
    noticed = time.monotonic()
    await until(lambda: here("held"), 30)
    print(f"[test] the held output came {time.monotonic() - noticed:.0f} s after the notice")
    # The replacement reads the same service.
    await controller.succeed(f"rm {NOTICE}")
    assert not await here("slow"), "it still builds"
    await until(lambda: here("slow"), NOTICE_SECONDS - 30)
    print("[test] the build that ran there ended there, and its output came too")
    await cloud.terminate(first["id"])

    await until(lambda: exists(controller, "/tmp/notice.rc"), 600)
    said = await controller.files.read_text("/tmp/notice.out")
    assert (await controller.files.read_text("/tmp/notice.rc")).strip() == "0", said[-4000:]
    assert (await controller.files.read_text(out)).strip() == "held slow"
    assert "went away" not in said, "the machine took an output along"

    *_, ended, replacement = await rows(controller)
    assert ended["endReason"] == "interrupted", ended
    assert replacement["storeId"] is not None, replacement
