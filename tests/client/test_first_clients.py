"""Two first clients of a new store, both kept open, each get an answer from pynixd.

NIX-DEFECT (#23): `LocalStore::LocalStore` (`src/libstore/local-store.cc:349`) runs `upgradeDBSchema` as a dry run
under the shared `big-lock`, then waits for the exclusive lock with no second look at the schema. The first of two
new workers migrates and keeps the shared lock while its client stays connected (`:354`); the second waits for the
exclusive lock until that client leaves. Measured 5 of 5 with two huggorm clients of a fresh `nix daemon` store.
pynixd opens its store once per process, before any client, so no client waits on another. The client suite opens
each arm's store before its first operation, so that this case is here and not a divergence of every list that
starts with a race. Lillecarl/nix#450, the class of NixOS/nix#6666.
"""

from __future__ import annotations

import anyio
import huggorm  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix

from tests._conftest.helpers import rmtree_robust
from tests.client.arms import CLIENT_PREFIX, pynixd_daemon
from tests.client.ops import ABSENT, OP_DEADLINE, Plain, _build

CLIENTS = 2


async def _first_clients() -> list[Plain]:
    root = CLIENT_PREFIX / "first"
    rmtree_robust(root)
    root.mkdir(parents=True)
    answers: list[Plain] = []
    try:
        async with pynixd_daemon(root) as socket, huggorm.AsyncSession() as session:
            stores = [session.store(f"unix://{socket}") for _ in range(CLIENTS)]

            async def one(index: int) -> None:
                answers.append(await _build(stores[index], ABSENT))

            with anyio.fail_after(OP_DEADLINE):
                async with anyio.create_task_group() as group:
                    for index in range(CLIENTS):
                        group.start_soon(one, index)
    finally:
        rmtree_robust(root)
    return answers


def test_two_first_clients_of_a_new_store_both_answer() -> None:
    answers = anyio.run(_first_clients)
    assert len(answers) == CLIENTS
    assert all(isinstance(answer, tuple) and answer[:2] == ("failure", "no-substituters") for answer in answers)
