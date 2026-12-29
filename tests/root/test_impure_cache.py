"""The tree of an ``impure-cache`` build on its real mount, for a user of a build group (``docs/design/impure-cache.md``)."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

import pytest

from pynixd.config import ImpureCachePluginSpec
from pynixd.serde import BuildResultStatus
from pynixd.store.probe import probe_request
from tests._conftest.client_options import set_options
from tests._conftest.helpers import rmtree_robust
from tests._conftest.reference_daemon import Side, serve
from tests.conftest import make_test_spec
from tests.functional._delta import client
from tests.root._own import ROOT

if TYPE_CHECKING:
    from pathlib import Path

HERE = ROOT / "impure-cache"

pytestmark = pytest.mark.skipif(os.geteuid() != 0, reason="root makes the mount")


async def test_a_build_makes_a_file_and_the_next_one_changes_it(tmp_path: Path) -> None:
    """The number of a build user is not that of its group, and the kernel makes a file only when the mount maps both."""
    rmtree_robust(HERE)
    plugin = ImpureCachePluginSpec(kind="impure-cache", cache_root=HERE / "caches")
    spec = make_test_spec(store_path=HERE / "store", derivation_plugins=[plugin])
    async with serve(Side.pynixd, spec, tmp_path / "s"), client(tmp_path / "s", HERE / "store") as peer:
        for name, script in (("first", "echo one > $T/new"), ("second", "read x < $T/new && echo $x-two > $T/new")):
            script = script.replace("$T", "$PYNIXD_IMPURE_CACHE") + " && echo done > $out"
            asked = probe_request(
                name, os.uname().machine + "-linux", "impure-cache", ["-c", script], {"impureCacheKey": "key"}
            )
            async with peer.build_conn() as conn:
                answer = await conn.call(asked, options=set_options(max_build_jobs=1))
            assert answer.result.status == BuildResultStatus.BUILT, answer.result.error_msg
    made = HERE / "caches/key/tree/new"
    assert made.read_text() == "one-two\n"
    assert (made.stat().st_uid, made.stat().st_gid) == (0, 0)
