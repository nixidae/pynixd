"""A collection during a build request leaves what the request made for its client (nixidae/nixidae#1636).

dynhetz, 2026-11-26: an `ekn kubeapply` read `...-dynatron.drv`, a `.drv` that `dynatron.drv.drv` produces. Its
request had made that `.drv` again, and a collection under disk pressure deleted it before the client resolved
through it: "store path '...-dynatron.drv' does not exist". Nix's worker roots each path as its goal makes it
valid, for the client's whole session.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import TYPE_CHECKING

import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.daemon_extensions import PynixdGCAction
from pynixd.gc import Collector
from pynixd.goals.ensure import EnsureDerivedPathGoal
from pynixd.goals.requests import BuildPathsWithResultsGoal
from pynixd.store import local_store_for
from pynixd.store.engine_store import EngineStore
from pynixd_store.asked import HOLD_SECONDS, AskedPaths
from tests._conftest.constants import SESSION_NIX_CONFIG
from tests._conftest.nix_config import for_dynamic_derivations, host_daemon_substituters
from tests.conftest import CLIENT_BIN, TEST_NIX, make_test_spec, run_subproc
from tests.functional.test_gc_max_age import MAX_AGE, _freeze_tracker

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

    from nix_daemon_protocol.build_paths_with_results import BuildPathsWithResultsResponse
    from pynixd_store.store_path import StorePath

DYN_NIX_CONFIG = for_dynamic_derivations(substituters=host_daemon_substituters())


class _HoldsNothing(AskedPaths):
    def holds(self, path: str) -> bool:
        del path
        return False

    def held(self) -> set[str]:
        return set()


@asynccontextmanager
async def _pressed(tmp_path: Path, asked: AskedPaths | None = None) -> AsyncIterator[tuple[Server, str]]:
    """A server whose store no collection can bring under its target, so a pass takes every dead path."""
    store = tmp_path / "store"
    socket = tmp_path / "pynixd.sock"
    spec = make_test_spec(
        store_id="local",
        store_path=store,
        nix_config=SESSION_NIX_CONFIG,
        no_probe=True,
        postgres=None,
        gc_max_age=MAX_AGE,
        gc_target_usage=1e-9,
        gc_allow_execute=True,
    )
    async with Server(
        stores={StoreId("local"): local_store_for(spec)}, unix_path=socket, ssh_port=None, http_port=None
    ) as server:
        _freeze_tracker(server)
        # The client named every path here in this session. That hold would hide a missing root.
        local = server.ctx.local_store
        assert isinstance(local, EngineStore)
        local.engine.asked = asked or _HoldsNothing()
        yield server, f"unix://{socket}?root={store}"


@pytest.mark.ca_derivations
async def test_a_collection_during_the_request_leaves_the_drv_it_made_again(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with _pressed(tmp_path) as (server, uri):
        store = ["--option", "builders", "", "--store", uri]
        by_attr = ["--impure", "--file", str(TEST_NIX), "dyn.nestedCaUser"]
        build = [str(CLIENT_BIN), "build", *store, "--no-link", "--print-out-paths"]
        _, producer, _, _ = await run_subproc(
            [
                str(CLIENT_BIN),
                "eval",
                *store,
                "--impure",
                "--file",
                str(TEST_NIX),
                "dyn.producingCaWrapper.drvPath",
                "--raw",
            ],
            nix_config=DYN_NIX_CONFIG,
            expected_retcode=0,
        )
        await run_subproc([*build, *by_attr], nix_config=DYN_NIX_CONFIG, expected_retcode=0)
        _, produced, _, _ = await run_subproc(
            [*build, f"{producer.strip()}^out"], nix_config=DYN_NIX_CONFIG, expected_retcode=0
        )
        produced = produced.strip()
        rc, _, _, deleted = await run_subproc(
            [str(CLIENT_BIN), "store", "delete", *store, produced], nix_config=DYN_NIX_CONFIG
        )
        assert rc == 0, f"could not delete {produced}:\n{deleted}"
        decoy = tmp_path / "decoy"
        decoy.write_text("dead")
        _, dead, _, _ = await run_subproc(
            [str(CLIENT_BIN), "store", "add", *store, "--mode", "flat", str(decoy)],
            nix_config=DYN_NIX_CONFIG,
            expected_retcode=0,
        )

        # The pass lands where dynhetz's background pass did: after the goals, before the answer.
        result = BuildPathsWithResultsGoal.result
        swept: list[set[str]] = []

        async def then_a_pass(self: BuildPathsWithResultsGoal) -> BuildPathsWithResultsResponse:
            response = await result(self)
            done = await Collector(server.ctx).run(PynixdGCAction.EXECUTE)
            swept.append({str(path) for path in done.store_paths})
            return response

        monkeypatch.setattr(BuildPathsWithResultsGoal, "result", then_a_pass)
        read = [str(CLIENT_BIN), "eval", *store, *by_attr, "--apply", "builtins.readFile", "--raw"]
        rc, stdout, _, stdboth = await run_subproc(read, nix_config=DYN_NIX_CONFIG)
    assert swept, "no pass ran"
    assert dead.strip() in swept[0], "the pass left a dead path, so it proves nothing"
    assert rc == 0, f"the read after a pass during its request failed:\n{stdboth}"
    assert stdout.strip() == "hello", stdout


@pytest.mark.parametrize("command", ["nix build", "nix-store --realise"])
@pytest.mark.parametrize("seconds", [HOLD_SECONDS, 0])
async def test_the_output_of_a_build_stays_for_who_reads_it_next(tmp_path: Path, seconds: float, command: str) -> None:
    """A program builds, disconnects, and names the path somewhere else a moment later (nixidae/nixidae#1223)."""
    expression = f'''(derivation {{
      name = "read-later"; system = builtins.currentSystem; builder = "/bin/sh"; args = [ "-c" "echo hi > $out" ];
      tag = "{tmp_path.name}";
    }}).drvPath'''
    async with _pressed(tmp_path, AskedPaths(hold_seconds=seconds)) as (server, uri):
        nix = [str(CLIENT_BIN), "--option", "builders", "", "--store", uri]
        _, drv, _, _ = await run_subproc([*nix, "eval", "--impure", "--raw", "--expr", expression])
        if command == "nix build":
            build = [*nix, "build", "--no-link", "--print-out-paths", f"{drv.strip()}^out"]
        else:
            build = [str(CLIENT_BIN.with_name("nix-store")), *nix[1:], "--realise", drv.strip()]
        _, out, _, _ = await run_subproc(build)
        done = await Collector(server.ctx).run(PynixdGCAction.EXECUTE)
    assert (out.strip() in {str(path) for path in done.store_paths}) is (seconds == 0)


async def test_a_collection_after_the_check_leaves_an_input_that_was_valid(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """sg1, 2026-11-30: a pass deleted a valid input between its goal's check and its root (nixidae/nixidae#1701).

    The build of its referrer then failed as "path '...-kubevirt-disk-images' is not valid".
    """
    async with _pressed(tmp_path) as (server, uri):
        store = ["--option", "builders", "", "--store", uri]
        build = [str(CLIENT_BIN), "build", *store, "--no-link", "--print-out-paths", "--file", str(TEST_NIX)]
        _, leaf, _, _ = await run_subproc([*build, "minimal.leaf"], expected_retcode=0)
        leaf = leaf.strip()
        decoy = tmp_path / "decoy"
        decoy.write_text("dead")
        _, dead, _, _ = await run_subproc(
            [str(CLIENT_BIN), "store", "add", *store, "--mode", "flat", str(decoy)], expected_retcode=0
        )

        checked = EnsureDerivedPathGoal._input_outputs_requiring_goals
        swept: list[set[str]] = []

        # A valid input gets no goal. The pass lands where sg1's did: after that check, before the build.
        async def then_a_pass(self: EnsureDerivedPathGoal, drv_path: StorePath, output_names: list[str]) -> set[str]:
            needed = await checked(self, drv_path, output_names)
            if not needed:
                done = await Collector(server.ctx).run(PynixdGCAction.EXECUTE)
                swept.append({str(path) for path in done.store_paths})
            return needed

        monkeypatch.setattr(EnsureDerivedPathGoal, "_input_outputs_requiring_goals", then_a_pass)
        rc, _, _, stdboth = await run_subproc([*build, "minimal.dependent"], expected_retcode=None)
    assert swept, "no pass ran after the input's check"
    assert dead.strip() in swept[0], "the pass left a dead path, so it proves nothing"
    assert leaf not in swept[0], f"the pass deleted the input {leaf}"
    assert rc == 0, f"the build after a pass failed:\n{stdboth}"
