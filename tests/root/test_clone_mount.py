"""A mount that shows root's files as those of a build user (``builder/clone_mount.py``)."""

from __future__ import annotations

import os
import threading
from typing import TYPE_CHECKING

import anyio.to_thread
import pytest

from pynixd_store.builder import clone_mount
from pynixd_store.builder.clone_mount import Owner, mount_clone, unmount
from tests._conftest.helpers import rmtree_robust
from tests.root._own import ROOT

if TYPE_CHECKING:
    from collections.abc import Iterator

HERE = ROOT / "clone-mount"
OWNER = Owner(300_000, 300_001)

pytestmark = pytest.mark.skipif(os.geteuid() != 0, reason="root makes the mount")

_forks_get_a_thread = False
"""Python keeps an at-fork hook for the life of the process, so the hook asks this."""


def _start_a_thread() -> None:
    if _forks_get_a_thread:
        threading.Thread(target=threading.Event().wait, daemon=True).start()


@pytest.fixture
def _a_thread_in_each_fork(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """What OpenTelemetry's batch processor does: the kernel refuses a user namespace to such a child."""
    os.register_at_fork(after_in_child=_start_a_thread)
    monkeypatch.setitem(globals(), "_forks_get_a_thread", True)
    yield


def _source() -> int:
    rmtree_robust(HERE)
    (HERE / "tree").mkdir(parents=True)
    (HERE / "tree/file").write_text("root's\n")
    return os.open(HERE / "tree", os.O_PATH | os.O_DIRECTORY)


@pytest.mark.usefixtures("_a_thread_in_each_fork")
async def test_the_owner_shows_when_each_fork_gets_a_thread() -> None:
    def shown() -> tuple[int, int]:
        source = _source()
        try:
            mount = mount_clone(HERE / "plugin", source, "build", owner=OWNER)
        finally:
            os.close(source)
        try:
            st = (mount / "file").stat()
            return st.st_uid, st.st_gid
        finally:
            unmount(mount)

    assert await anyio.to_thread.run_sync(shown) == (OWNER.uid, OWNER.gid)


async def test_a_namespace_that_the_kernel_refuses_says_why(monkeypatch: pytest.MonkeyPatch) -> None:
    refused = clone_mount._IN_A_NAMESPACE.replace("os.unshare(os.CLONE_NEWUSER)", "raise OSError(22, 'not today')")  # noqa: SLF001 -- no setting makes the kernel refuse
    assert refused != clone_mount._IN_A_NAMESPACE  # noqa: SLF001 -- as above
    monkeypatch.setattr(clone_mount, "_IN_A_NAMESPACE", refused)
    source = _source()
    try:
        with pytest.raises(OSError, match="not today"):
            await anyio.to_thread.run_sync(lambda: mount_clone(HERE / "plugin", source, "build", owner=OWNER))
    finally:
        os.close(source)
