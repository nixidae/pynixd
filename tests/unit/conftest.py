"""Unit test overrides: disable the session-scoped pynixd_server fixture.

The default conftest.py has an autouse session-scoped fixture that starts
a real pynixd daemon (SSH, HTTP, Unix socket). Unit tests don't need this,
and it adds ~30s of startup time.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from nix_daemon_protocol.store_dir import reset_store_dir
from pynixd import _optional, store
from pynixd.instance import preload

if TYPE_CHECKING:
    from collections.abc import Iterator


@pytest.fixture(autouse=True)
def own_store_dir() -> Iterator[None]:
    """Forget the store directories a test's `Server` gave the process, or the next test reads a deleted store."""
    yield
    reset_store_dir()


@pytest.fixture(scope="session", autouse=False)
def pynixd_server() -> None:
    """Override: unit tests don't need a real pynixd server."""
    return


@pytest.fixture(scope="session", autouse=True)
def preloaded() -> None:
    """Load what `Server.start` loads in a worker thread, for every configuration.

    A unit test drives store code with no server, so without this the first
    test to touch a model compiles its codec on the event loop, and the loop
    audit fails whichever test that is.
    """
    preload(_optional.MODULES)
    for name in store.ORIGIN:
        store.load(name)
