"""`trio_shim.TRIO` answers every name pyfuse3 calls.

`NAMES` is read off pyfuse3's source by hand. Each name must resolve on `TRIO`; with `PYFUSE3_SRC` set to the
pyfuse3 source tree, the names the source calls must equal `NAMES` too, so an upgrade that calls a new one fails
here and not inside a request.
"""

from __future__ import annotations

import os
import re
from functools import reduce
from pathlib import Path

import pyfuse3
import pytest

from pynixd_fuse import trio_shim

_CALL = re.compile(r"\btrio\.((?:lowlevel\.)?[A-Za-z_]+)")


def test_every_name_resolves() -> None:
    for name in trio_shim.NAMES:
        assert reduce(getattr, name.split("."), trio_shim.TRIO) is not None, name


def test_install_points_pyfuse3_at_the_shim() -> None:
    trio_shim.install()
    assert pyfuse3.trio is trio_shim.TRIO  # type: ignore[attr-defined]  # the stub omits the global


def test_names_match_the_source() -> None:
    root = os.environ.get("PYFUSE3_SRC")
    if root is None:
        pytest.skip("PYFUSE3_SRC is not set")
    called: set[str] = set()
    sources = [*Path(root, "src", "pyfuse3").glob("*.pyx"), *Path(root, "src", "pyfuse3").glob("*.pxi")]
    assert sources, root
    for source in sources:
        for line in source.read_text().splitlines():
            code = line.split("#", 1)[0]
            called.update(_CALL.findall(code))
    # Documentation in docstrings, never called.
    called -= {"from_thread", "run_sync_in_worker_thread", "readthedocs"}
    assert called == trio_shim.NAMES
