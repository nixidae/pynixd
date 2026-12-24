"""A path a recursive-nix builder adds stays until the build ends, though its connection ended before (nixidae/nixidae#2209).

Nix's worker of the outer build holds the temporary roots of every recursive client (``gc.cc``, ``addTempRoot``), so
``pydd-drv add``, a connection for each derivation, may name in one add what an earlier one added.
"""

from __future__ import annotations

import os
from functools import partial
from typing import TYPE_CHECKING

import anyio

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.store import Store, local_store_for
from tests._conftest.nix_config import for_test_store
from tests.conftest import NIX_BIN, make_test_spec, run_subproc
from tests.functional.test_gc_concurrent_writes import _add, _collect, _valid

if TYPE_CHECKING:
    from pathlib import Path

BUILD = """
derivation {
  name = "gc-recursive"; system = builtins.currentSystem; builder = "/bin/sh";
  requiredSystemFeatures = [ "recursive-nix" ];
  PATH = "${builtins.storePath "@NIX@"}/bin";
  args = [ "-c" ''
    set -e
    opts="--extra-experimental-features nix-command"
    echo added > added
    added=$(nix $opts store add-path ./added)
    echo "$added" > /sync/added
    read go < /sync/go
    nix $opts path-info "$added"
    echo "$added" > $out
  '' ];
}
"""


async def test_a_path_a_recursive_builder_added_stays_until_the_build_ends(tmp_path: Path) -> None:
    nix = "/".join(os.path.realpath(NIX_BIN).split("/")[:4])
    root, socket, sync = tmp_path / "store", tmp_path / "pynixd.sock", tmp_path / "sync"
    sync.mkdir()
    # A build user of the sandbox opens them.
    sync.chmod(0o777)
    for name in ("added", "go"):
        os.mkfifo(sync / name)
        (sync / name).chmod(0o666)
    spec = make_test_spec(
        store_id="local",
        store_path=root,
        no_probe=True,
        managed=True,
        nix_config=for_test_store(substituters=(), experimental_features=("recursive-nix",)),
    )
    stores: dict[StoreId, Store] = {StoreId("local"): local_store_for(spec)}
    built: list[str] = []

    async with Server(stores=stores, unix_path=socket, ssh_port=None, http_port=None):
        url = f"unix://{socket}?root={root}"
        await run_subproc([NIX_BIN, "copy", "--no-check-sigs", "--to", url, nix])

        async def build() -> None:
            command = [NIX_BIN, "build", "--store", url, "--impure", "--no-link", "--print-out-paths"]
            sandbox = ("--option", "extra-sandbox-paths", f"/sync={sync}")
            _rc, out, _err, _both = await run_subproc([*command, *sandbox, "--expr", BUILD.replace("@NIX@", nix)])
            built.append(out.strip())

        with anyio.fail_after(120):
            async with anyio.create_task_group() as tg:
                tg.start_soon(build)
                read = partial(anyio.to_thread.run_sync, abandon_on_cancel=True)
                added = (await read((sync / "added").read_text)).strip()
                unrooted = await _add(url, tmp_path, "unrooted")
                await _collect(url)
                during = await _valid(url)
                await read(partial((sync / "go").write_text, "go\n"))
        assert unrooted not in during, "the collection deletes a path no root keeps"
        assert added in during, "the running build holds what it added"

        (out,) = built
        assert (root / out.lstrip("/")).read_text().strip() == added  # noqa: ASYNC240 -- the build is over
        await _collect(url)
        assert not {out, added} & await _valid(url), "the build's roots end with it"
