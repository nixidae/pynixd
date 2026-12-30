"""A pool's machine that has a build's outputs, and lacks its input, answers the build. ``docs/design/cache-in-a-bucket.md``."""

from __future__ import annotations

import time
from typing import TYPE_CHECKING

import asyncssh

from nix_daemon_protocol.ids import StoreId
from nix_daemon_protocol.protocol import GCAction, Verbosity
from pynixd import Server
from pynixd.config import SSHSubprocessStoreSpec
from pynixd.store import SSHSubprocessStore
from pynixd.store.local_engine_store import LocalEngineStore
from pynixd_store.collect import GCOptions, GCSettings
from pynixd_store.store_path import StorePath
from tests.conftest import CLIENT_BIN, NIX_BIN, STORE_PREFIX, make_test_spec, rmtree_robust, run_subproc

if TYPE_CHECKING:
    from pathlib import Path


BUILDER = StoreId("machine")

EXPRESSION = """
let input = builtins.toFile "has-the-result-input" "%s"; in
derivation {
  name = "has-the-result"; system = builtins.currentSystem; builder = "/bin/sh";
  args = [ "-c" "read -r line < ${input}; echo built > $out" ];
  inherit input;
}
"""


async def _delete(store: LocalEngineStore, path: str) -> None:
    """Delete *path* from *store*, as a collection does."""

    async def report(_level: Verbosity, _text: str) -> None:
        pass

    options = GCOptions(GCAction.DELETE_SPECIFIC, paths=frozenset({path}), ignore_liveness=True)
    await store.engine.collect_garbage(options, settings=GCSettings(), report=report)
    assert not await store.query_valid_paths({StorePath(path)})


def _root(name: str) -> Path:
    return STORE_PREFIX / f"has-the-result-{name}"


def _store(name: str, *, no_schedule: bool = False) -> LocalEngineStore:
    root = _root(name)
    rmtree_robust(root)
    root.mkdir(parents=True)
    return LocalEngineStore(make_test_spec(store_id=name, store_path=root, no_probe=True, no_schedule=no_schedule))


async def test_a_pools_machine_answers_from_its_store_without_the_input(tmp_path: Path) -> None:
    await _build_twice(tmp_path, pool="rented", input_comes_back=False)


async def test_another_builder_gets_the_input_again(tmp_path: Path) -> None:
    await _build_twice(tmp_path, pool=None, input_comes_back=True)


async def _build_twice(tmp_path: Path, *, pool: str | None, input_comes_back: bool) -> None:
    """Build, delete the input on the machine and the output here, and build again."""
    key = asyncssh.generate_private_key("ssh-ed25519")
    admins = tmp_path / "admins"
    admins.write_bytes(key.export_public_key())
    machine_store, here = _store("machine"), _store("here", no_schedule=True)
    sock = tmp_path / "here.sock"
    expression = tmp_path / "t.nix"
    expression.write_text(EXPRESSION % time.time_ns())
    uri = f"unix://{sock}?root={_root('here')}"

    async def build() -> tuple[str, str]:
        command = [str(CLIENT_BIN), "build", "--file", str(expression), "--store", uri, "--impure", "--no-link"]
        _, out, err, _ = await run_subproc([*command, "--print-out-paths", "--print-build-logs"])
        return out.strip(), err

    async with Server(
        stores={StoreId("local"): machine_store}, ssh_port=0, http_port=None, ssh_admin_keys=[admins]
    ) as machine:
        spec = SSHSubprocessStoreSpec(
            store_id=BUILDER,
            host="127.0.0.1",
            port=machine.port,
            username=machine.username,
            client_keys=[key],
            known_hosts="accept-any",
            nix_bin=str(NIX_BIN),
            monitor=False,
            pool=pool,
        )
        async with Server(
            stores={StoreId("local"): here, BUILDER: SSHSubprocessStore(spec)},
            ssh_port=None,
            unix_path=sock,
            http_port=None,
        ):
            out, first = await build()
            assert "has the result already" not in first
            (source,) = [
                str(path)
                for path in await machine_store.query_all_valid_paths()
                if str(path).endswith("-has-the-result-input")
            ]
            await _delete(machine_store, source)
            await _delete(here, out)

            again, second = await build()
            assert again == out
            assert await here.query_valid_paths({StorePath(out)}), "the result came back from the machine"
            assert ("has the result already" in second) is not input_comes_back
            assert bool(await machine_store.query_valid_paths({StorePath(source)})) is input_comes_back
