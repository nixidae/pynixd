"""A build that ends before its helper connects (`RestrictionContext.close`)."""

from __future__ import annotations

from pathlib import Path

import anyio
import pytest

from nix_daemon_protocol.store_path import StorePath
from pynixd_store.builder.restriction import AddDependencyError, RestrictionContext

ADDED = StorePath("/nix/store/0123456789abcdfghijklmnpqrsvwxyz-x")


async def test_the_end_of_a_build_ends_a_shielded_wait_for_its_helper() -> None:
    """A build VM's guest may never open the control port, and a session adds its paths under a shield."""
    restriction = RestrictionContext(set(), None, lambda path: Path("/nix/store") / path.name, submitting=False)
    waiting = anyio.Event()
    failures: list[str] = []

    async def session() -> None:
        waiting.set()
        with anyio.CancelScope(shield=True):
            try:
                await restriction.add_dependency(ADDED)
            except AddDependencyError as e:
                failures.append(str(e))

    with anyio.fail_after(5):
        async with anyio.create_task_group() as sessions:
            sessions.start_soon(session)
            await waiting.wait()
            await anyio.wait_all_tasks_blocked()
            restriction.close()
            sessions.cancel_scope.cancel()
    assert failures == ["the build ended before its sandbox could take the path"]


async def test_a_path_added_after_the_end_fails_at_once() -> None:
    restriction = RestrictionContext(set(), None, lambda path: Path("/nix/store") / path.name, submitting=False)
    restriction.close()
    with anyio.fail_after(5), pytest.raises(AddDependencyError):
        await restriction.add_dependency(ADDED)
