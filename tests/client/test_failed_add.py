"""An add whose reference is not valid leaves no file in pynixd; the control keeps its file, rooted and live.

The NIX-DEFECT of `ops._debris_only`. This fails once Nix removes the file of a failed add: then the exemption
goes too.
"""

from __future__ import annotations

import anyio
import huggorm  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix

from tests.client.arms import open_arms
from tests.client.ops import Add, Collect, Derive, Divergence, Op, Outcome, run

# Index 0 is the absent path, so the `.drv` names a reference that is not valid.
OPS: list[Op] = [
    Add(name="0", data=b"", method=huggorm.ContentAddressMethod.FLAT, references=()),
    Derive(name="0", inputs=(0,)),
    Collect(action=huggorm.GCAction.RETURN_LIVE, targets=(1,)),
]
EXAMPLE = 1_000_000
"""Apart from the examples of `test_store_operations`, which count up from 0."""


async def _left(socket: anyio.Path) -> list[str]:
    store = socket.with_suffix("") / "nix" / "store"
    return sorted([path.name async for path in store.glob("*-0.drv")])


async def _failed_add() -> tuple[Divergence | None, list[Outcome], list[str], list[str]]:
    answers: list[Outcome] = []
    async with open_arms(EXAMPLE) as arms, huggorm.AsyncSession() as session:
        uris = [f"unix://{arms.control}", f"unix://{arms.pynixd}"]
        stores = {uri: session.store(uri) for uri in uris}
        staging = session.store("dummy://?read-only=false")
        divergence = await run(stores, OPS, arms.control.parent / f"data{EXAMPLE}", staging, session.store, answers)
        control, pynixd = await _left(anyio.Path(arms.control)), await _left(anyio.Path(arms.pynixd))
    return divergence, answers, control, pynixd


def test_a_failed_add_leaves_no_file() -> None:
    divergence, answers, control, pynixd = anyio.run(_failed_add)
    assert divergence is None, divergence
    assert answers[1].error is not None, answers[1]
    live = answers[2].value
    assert isinstance(live, tuple), live
    assert isinstance(live[0], tuple), live
    assert control, "the control removed the file of its failed add: drop `ops._debris_only`"
    assert any(str(path).endswith(control[0]) for path in live[0]), live
    assert pynixd == []
