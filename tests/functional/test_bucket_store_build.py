"""A build through a bucket store: the store builds nothing, a pynixd builder does. nixidae/nixidae#1845.

The top derivation takes the output of an input derivation. The bucket store sends both derivations to the
builder, gives it the input's output from the bucket, and keeps each output in the bucket with its references.
"""

from __future__ import annotations

import tempfile
from pathlib import Path

import asyncssh

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.config import LocalBinaryCacheSpec, SSHSubprocessStoreSpec
from pynixd.op_routes import OpRoute
from pynixd.store import LocalDBStore, SSHSubprocessStore
from pynixd_store.store_path import StorePath
from tests._conftest.config import TEST_OP_ROUTES
from tests._conftest.nix_config import for_test_store
from tests.conftest import NIX_BIN, make_test_spec, run_subproc

GRAPH = (
    'let dep = derivation { name = "bucket-dep"; system = builtins.currentSystem; builder = "/bin/sh"; '
    'args = [ "-c" "echo dep > $out" ]; }; '
    'top = derivation { name = "bucket-top"; system = builtins.currentSystem; builder = "/bin/sh"; '
    'args = [ "-c" "echo ${dep} > $out" ]; }; in '
)


async def _nix(*args: str) -> str:
    rc, stdout, _stderr, both = await run_subproc([str(NIX_BIN), *args], verbose=False)
    assert rc == 0, both
    return stdout.strip()


async def test_a_bucket_store_builds_on_a_builder_and_keeps_the_references(tmp_path: Path) -> None:
    key = tmp_path / "bucket.sec"
    key.write_text(await _nix("key", "generate-secret", "--key-name", "bucket-build"))  # noqa: ASYNC240 -- test setup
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
        stores={StoreId("local"): LocalDBStore(builder_spec)}, ssh_port=0, http_port=None, ssh_admin_keys=[admin_keys]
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
        central = tmp_path / "central"
        store = LocalDBStore(
            make_test_spec(
                store_id="local",
                store_path=central,
                no_probe=True,
                daemon=False,
                nix_config=for_test_store(substituters=()),
                op_routes={op: "pynixd" for op in TEST_OP_ROUTES},
                bucket=LocalBinaryCacheSpec(path=tmp_path / "cache", secret_key=key),
            )
        )
        assert store.local_builder is None
        # Not `tmp_path`: a unix socket path holds at most 107 bytes.
        with tempfile.TemporaryDirectory(prefix="pynixd-bucket-") as directory:
            sock = Path(directory) / "sock"
            async with Server(
                stores={StoreId("local"): store, StoreId("builder-b"): remote},
                unix_path=sock,
                ssh_port=None,
                http_port=None,
            ):
                uri = f"unix://{sock}"
                top = await _nix(
                    "build", "--store", uri, "--no-link", "--print-out-paths", "--impure", "--expr", f"{GRAPH} top"
                )
                dep = await _nix("eval", "--store", uri, "--raw", "--impure", "--expr", f"{GRAPH} dep.outPath")
                top_info = await store.engine.query_path_info(top)
                dep_info = await store.engine.query_path_info(dep)
                nar = b"".join([piece async for piece in store.nar_pieces(StorePath(path=top))])
    assert top_info is not None
    assert dep_info is not None
    assert {ref.path for ref in top_info.info.references} == {dep}
    assert dep.encode() in nar
    assert not any((central / "nix" / "store").glob("*-*"))


async def test_a_bucket_store_refuses_what_it_cannot_do_in_nix_words(tmp_path: Path) -> None:
    """A store with no files of its own optimises and verifies nothing: `require<T>`'s text (`store-cast.hh`).

    The refusal comes after `startWork`, so the daemon stays up and answers the next client.
    """
    key = tmp_path / "bucket.sec"
    key.write_text(await _nix("key", "generate-secret", "--key-name", "bucket-refusal"))  # noqa: ASYNC240 -- test setup
    store = LocalDBStore(
        make_test_spec(
            store_id="local",
            store_path=tmp_path / "central",
            no_probe=True,
            daemon=False,
            nix_config=for_test_store(substituters=()),
            op_routes={op: "pynixd" for op in TEST_OP_ROUTES},
            bucket=LocalBinaryCacheSpec(path=tmp_path / "cache", secret_key=key),
        )
    )
    with tempfile.TemporaryDirectory(prefix="pynixd-bucket-") as directory:
        sock = Path(directory) / "sock"
        async with Server(stores={StoreId("local"): store}, unix_path=sock, ssh_port=None, http_port=None):
            uri = f"unix://{sock}"
            refused: dict[str, tuple[bool, bool]] = {}
            for name, command, ability in (
                ("optimise", [str(NIX_BIN), "store", "optimise", "--store", uri], "Optimising the store"),
                ("verify", [str(NIX_BIN.with_name("nix-store")), "--verify", "--store", uri], "Verifying the store"),
            ):
                rc, _stdout, stderr, _both = await run_subproc(command, verbose=False, expected_retcode=None)
                refused[name] = (rc != 0, f"{ability} not supported by store 'local'" in stderr)
            # `_nix` asserts the exit code: the daemon still answers after both refusals.
            await _nix("store", "info", "--store", uri)
    assert refused == {"optimise": (True, True), "verify": (True, True)}
