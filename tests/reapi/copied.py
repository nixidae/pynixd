"""The results of one store in another: a copy of `reapi-result` paths is the whole cache.

The other store has another pynixd, and nothing but those copies and what each build reads. It runs no action.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from reapi_guest import arms, first, second

if TYPE_CHECKING:
    from vivarium_runner import Machines


async def test(vms: Machines) -> None:
    one, two = first(vms), second(vms)
    await two.start(nix=vms.settings["nix"], runner=vms.settings["runner"])
    wrong = []
    try:
        listed = await one.vm.succeed(
            f"find {one.store}/nix/store -maxdepth 1 -name '*-reapi-result' -printf '/nix/store/%f\\n' > /root/results; "
            "wc -l < /root/results"
        )
        print(f"{listed.stdout.strip()} results")
        await one.vm.succeed(
            f"xargs nix copy --no-check-sigs --from '{one.url}' --to '{two.url}' < /root/results", timeout=300
        )
        for arm in arms(vms):
            if arm.name in {"first", "both"}:
                wrong += await two.check(arm, ())
    finally:
        await two.keep_log()
    if wrong:
        raise AssertionError("\n".join(wrong))
