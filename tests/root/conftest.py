"""Overrides for the root suite: each test starts the servers it needs, over a store of its own."""

from __future__ import annotations

import os
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from tests.root._own import GROUP, ROOT

if TYPE_CHECKING:
    from collections.abc import Iterator


@pytest.fixture(scope="session", autouse=False)
def pynixd_server() -> None:
    """Override: a root test starts its own daemons."""
    return


@pytest.fixture(scope="session", autouse=True)
def own_build_group() -> Iterator[None]:
    """A store that names no build group takes the machine's, so that one is the worker's own too (`_own.py`)."""
    if os.geteuid() != 0 or GROUP == "nixbld":
        yield
        return
    conf = ROOT / "conf"
    conf.mkdir(parents=True, exist_ok=True)
    machine = Path("/etc/nix/nix.conf").read_text()
    (conf / "nix.conf").write_text(f"{machine}\nbuild-users-group = {GROUP}\n")
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("NIX_CONF_DIR", str(conf))
        yield
