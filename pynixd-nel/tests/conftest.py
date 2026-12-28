"""Every test runs on uvloop, as pynixd does. ``PYNIXD_NEL_LIB`` names nixpkgs' ``lib``."""

from __future__ import annotations

import pytest
import uvloop


@pytest.fixture
def anyio_backend() -> tuple[str, dict[str, object]]:
    return "asyncio", {"loop_factory": uvloop.new_event_loop}
