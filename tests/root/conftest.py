"""Overrides for the root suite: each test starts the servers it needs, over a store of its own."""

from __future__ import annotations

import pytest


@pytest.fixture(scope="session", autouse=False)
def pynixd_server() -> None:
    """Override: a root test starts its own daemons."""
    return
