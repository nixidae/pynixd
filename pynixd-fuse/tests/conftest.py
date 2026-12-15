"""The mount tests skip without `/dev/fuse`. `PYNIXD_FUSE_REQUIRED=1` makes that a usage error instead, so a guest
that lacks the device cannot pass with every mount test skipped."""

from __future__ import annotations

import os
from pathlib import Path

import pytest


def pytest_configure(config: pytest.Config) -> None:
    del config
    if os.environ.get("PYNIXD_FUSE_REQUIRED") == "1" and not Path("/dev/fuse").exists():
        raise pytest.UsageError("PYNIXD_FUSE_REQUIRED is set, and this machine has no /dev/fuse")
