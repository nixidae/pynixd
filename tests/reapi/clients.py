"""Each REAPI client on one project: which actions a change of the source runs again (`clients/default.nix`).

pynixd's own log is the count: an action that is built is work, whatever the client calls it. The outputs are those
of a build with no server.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from reapi_guest import arms, first

if TYPE_CHECKING:
    from vivarium_runner import Machines


async def test(vms: Machines) -> None:
    pynixd = first(vms)
    wrong = []
    try:
        for arm in arms(vms):
            wrong += await pynixd.check(arm, await pynixd.ran(arm))
    finally:
        await pynixd.keep_log()
    if wrong:
        raise AssertionError("\n".join(wrong))
