"""pynixd signs what a configured builder built with the local store's `secret-key-files`.

Nix copies a hook build's outputs back unsigned (`build-remote.cc:432`), and a client that trusts only pynixd's
key then refused them: "lacks a signature by a trusted key". The instance `Signer` signs them once they are in the
local store, and reads each output's info from that store, on whatever route answers it.
"""

from __future__ import annotations

import json
import tempfile
from pathlib import Path

import asyncssh
import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.config import SSHSubprocessStoreSpec
from pynixd.op_routes import OpRoute
from pynixd.store import SSHSubprocessStore, local_store_for
from tests._conftest.config import TEST_OP_ROUTES
from tests._conftest.nix_config import for_test_store
from tests.conftest import NIX_BIN, make_test_spec, run_subproc

KEY_NAME = "sign-pulled-1"
LEAF = (
    'derivation { name = "sign-pulled-leaf"; system = builtins.currentSystem; builder = "/bin/sh"; '
    'args = [ "-c" "echo pulled > $out" ]; }'
)


async def _nix(*args: str) -> str:
    rc, stdout, _stderr, both = await run_subproc([str(NIX_BIN), *args], verbose=False)
    assert rc == 0, both
    return stdout.strip()


@pytest.mark.parametrize("daemon", [True, False], ids=["daemon", "no-daemon"])
async def test_an_output_a_builder_built_carries_the_local_store_s_signature(tmp_path: Path, daemon: bool) -> None:
    key = tmp_path / "secret"
    key.write_text(await _nix("key", "generate-secret", "--key-name", KEY_NAME))  # noqa: ASYNC240 -- test setup
    ssh_key = asyncssh.generate_private_key("ssh-ed25519")
    admin_keys = tmp_path / "admin_keys"
    admin_keys.write_bytes(ssh_key.export_public_key())  # noqa: ASYNC240 -- test setup
    builder_spec = make_test_spec(
        store_id="b-local",
        store_path=tmp_path / "builder",
        no_probe=True,
        nix_config=for_test_store(substituters=()),
        op_routes={"BuildDerivation": OpRoute.pynixd},
    )
    async with Server(
        stores={StoreId("local"): local_store_for(builder_spec)},
        ssh_port=0,
        http_port=None,
        ssh_admin_keys=[admin_keys],
    ) as builder:
        remote = SSHSubprocessStore(
            SSHSubprocessStoreSpec(
                store_id=StoreId("builder-b"),
                host="127.0.0.1",
                port=builder.port,
                username=builder.username,
                client_keys=[ssh_key],
                known_hosts="accept-any",
                nix_bin=str(NIX_BIN),
                monitor=False,
            )
        )
        nix_config = for_test_store(substituters=())
        nix_config.secret_key_files = [str(key)]
        store = local_store_for(
            make_test_spec(
                store_id="local",
                store_path=tmp_path / "central",
                no_probe=True,
                daemon=daemon,
                nix_config=nix_config,
                op_routes={} if daemon else dict.fromkeys(TEST_OP_ROUTES, OpRoute.pynixd),
            )
        )
        # Not `tmp_path`: a unix socket path holds at most 107 bytes.
        with tempfile.TemporaryDirectory(prefix="pynixd-signpull-") as directory:
            sock = Path(directory) / "sock"
            async with Server(
                stores={StoreId("local"): store, StoreId("builder-b"): remote},
                unix_path=sock,
                ssh_port=None,
                http_port=None,
            ):
                uri = f"unix://{sock}"
                # `max-jobs 0`: the local store builds nothing, so the builder does.
                out = await _nix(
                    "build", "--store", uri, "--max-jobs", "0", "--no-link", "--print-out-paths", "--impure",
                    "--expr", LEAF,
                )  # fmt: skip
                info = json.loads(await _nix("path-info", "--json", "--store", uri, out))
    entry = info[out] if isinstance(info, dict) else info[0]
    assert [sig for sig in entry.get("signatures", []) if sig.startswith(f"{KEY_NAME}:")]
