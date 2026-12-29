"""A build with a memory limit of its own, on the kernel's cgroups (``docs/design/build-terms.md``)."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from pynixd import Server
from pynixd.config import PressureSettings
from pynixd.daemon_extensions import BuildWithTermsRequest
from pynixd.reach import RouteSource
from pynixd.routes import Rule
from pynixd.serde import BuildResultStatus
from pynixd.store.probe import probe_request
from pynixd.terms import Terms
from pynixd_store.builder import cgroup
from tests._conftest.client_options import set_options
from tests._conftest.helpers import rmtree_robust
from tests._conftest.reference_daemon import LOCAL, Side, serve
from tests.conftest import NIX_BIN, make_test_spec, run_subproc
from tests.functional._delta import client
from tests.functional.test_rule_limits_here import ByName
from tests.root._own import ROOT

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator

    from pynixd.serde import BuildResult
    from pynixd.store import ExternalUnixStore

HERE = ROOT / "memory-limit"
MIB = 1 << 20

pytestmark = pytest.mark.skipif(os.geteuid() != 0, reason="root makes the cgroup")

EATS_200_MIB = "x=0123456789abcdef; while [ ${#x} -lt 134217728 ]; do x=$x$x; done; echo done > $out"
"""A shell that holds a string of 128 MiB, and half of it once more while the string doubles."""


@pytest.fixture
def parent(monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    """A cgroup that systemd would delegate, for the builds of this test alone."""
    rmtree_robust(HERE)
    monkeypatch.setattr(cgroup, "_placed", None)
    monkeypatch.setattr(cgroup, "_lock", None)
    (cgroup.ROOT / "cgroup.subtree_control").write_text(" ".join(f"+{name}" for name in cgroup.CONTROLLERS))
    path = cgroup.ROOT / f"memory-limit-{ROOT.name}"
    path.mkdir()
    yield path
    (path / "cgroup.kill").write_text("1")
    if (lock := cgroup._lock) is not None:
        os.close(lock)
    assert cgroup._remove_tree(path)


@pytest.fixture
async def peer(tmp_path: Path, parent: Path) -> AsyncIterator[ExternalUnixStore]:
    spec = make_test_spec(store_path=HERE / "store", pressure=PressureSettings(builds_parent=parent))
    async with (
        serve(Side.pynixd, spec, tmp_path / "pynixd.sock"),
        client(tmp_path / "pynixd.sock", HERE / "store") as peer,
    ):
        yield peer


async def _build(peer: ExternalUnixStore, terms: Terms | None) -> tuple[BuildResult, str]:
    asked = probe_request("eats", os.uname().machine + "-linux", "", ["-c", EATS_200_MIB])
    if terms is not None:
        asked = BuildWithTermsRequest(
            drv_path=asked.drv_path, derivation=asked.derivation, build_mode=asked.build_mode, terms=terms.to_text()
        )
    async with peer.build_conn() as conn:
        answer = await conn.call(asked, keep_logs=True, options=set_options(max_build_jobs=1, build_cores=4))
    return answer.result, " ".join(str(message) for message in answer.logs.messages)


async def test_a_build_that_outgrows_its_limit_ends_after_one_core(peer: ExternalUnixStore) -> None:
    assert any(name.endswith(":pynixd-memory-limit") for name in peer.features)

    result, said = await _build(peer, Terms(memory=100 * MIB))
    assert result.status == BuildResultStatus.PERMANENT_FAILURE, result.error_msg
    assert "ended by the memory limit of 100 MiB, on 1 core" in str(result.error_msg)
    assert said.count("its memory limit of 100 MiB ended the build") == 2, said

    for terms in (None, Terms(memory=1024 * MIB)):
        result, _said = await _build(peer, terms)
        assert result.status == BuildResultStatus.BUILT, result.error_msg


async def test_a_kill_for_the_limit_of_all_builds_does_not_name_the_build_s_own(peer: ExternalUnixStore) -> None:
    placed = cgroup.placed()
    assert placed is not None
    (placed / "memory.max").write_text(str(100 * MIB))
    (placed / "memory.swap.max").write_text("0")

    result, said = await _build(peer, Terms(memory=1024 * MIB))

    assert result.status != BuildResultStatus.BUILT
    assert "memory limit" not in str(result.error_msg)
    assert "the OOM killer ended the build" in said
    assert "memory limit" not in said


async def test_a_build_without_a_cgroup_does_not_start(peer: ExternalUnixStore) -> None:
    placed = cgroup.placed()
    assert placed is not None
    placed.rmdir()

    result, _said = await _build(peer, Terms(memory=1024 * MIB))

    assert result.status != BuildResultStatus.BUILT
    assert "cannot hold the build to its memory limit" in str(result.error_msg)


async def test_a_rule_limits_a_build_of_a_stock_nix_and_the_error_names_it(tmp_path: Path, parent: Path) -> None:
    spec = make_test_spec(store_path=HERE / "store", pressure=PressureSettings(builds_parent=parent))
    server = Server(stores={LOCAL: spec.to_store(LOCAL)}, unix_path=tmp_path / "s", ssh_port=None, http_port=None)
    expr = (
        "{ name, script }: derivation { inherit name; system = builtins.currentSystem; "
        'builder = "/bin/sh"; args = [ "-c" script ]; }'
    )
    url = f"unix://{tmp_path}/s?root={HERE}/store"
    async with server:
        server.ctx.rule_plugin = ByName()
        rule = {"limited": {"limits": {"memory": 100 * MIB, "cores": 2}}}
        server.ctx.host_rules = (Rule("/limits.nix", json.dumps(rule), RouteSource.HOST),)
        ran = {}
        for name in ("limited", "free"):
            command = [NIX_BIN, "build", "--store", url, "--impure", "--no-link", "--expr", expr]
            command += ["--argstr", "name", name, "--argstr", "script", EATS_200_MIB]
            ran[name] = await run_subproc(command, expected_retcode=None)
    code, _out, err, _both = ran["limited"]
    assert code != 0
    assert "ended by the memory limit of 100 MiB, on 1 core" in err
    assert "'/limits.nix' sets memory = 100 MiB" in err
    assert "on 2 cores; building it again with 1" in err, "the rule's cores count too"
    code, _out, err, _both = ran["free"]
    assert code == 0, err
