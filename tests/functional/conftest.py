"""The functional suite runs only where a chroot store builds (nixidae/nixidae#402)."""

from __future__ import annotations

import sys

import pytest

OFF_LINUX = (
    "a chroot store cannot build off Linux "
    "(`building using a diverted store is not supported on this platform`); "
    "run this suite under vzrun"
)


def unmet_requirement(platform: str) -> str | None:
    """Why *platform* cannot run this suite, or `None` when it can."""
    return None if platform == "linux" else OFF_LINUX


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    """Skip every test of this directory on a host that cannot run it.

    At collection, not from a fixture: `pynixd_server` in the conftest above is session-scoped and autouse,
    and starts a chroot-store daemon before any fixture here. A test with a skip marker never sets it up.
    """
    reason = unmet_requirement(sys.platform)
    if reason is None:
        return
    for item in items:
        if "functional" in item.path.parent.parts:
            item.add_marker(pytest.mark.skip(reason=reason))
