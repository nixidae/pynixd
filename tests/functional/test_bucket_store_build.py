"""A build through a bucket store: the store builds nothing, a pynixd builder does. nixidae/nixidae#1845.

The top derivation takes the output of an input derivation. The bucket store sends both derivations to the
builder, gives it the input's output from the bucket, and keeps each output in the bucket with its references.
"""

from __future__ import annotations

import lzma
import os
import tempfile
from contextlib import asynccontextmanager
from pathlib import Path
from typing import TYPE_CHECKING

import asyncssh

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.config import LocalBinaryCacheSpec, SSHSubprocessStoreSpec
from pynixd.nar import NarRegular, write_nar
from pynixd.op_routes import OpRoute
from pynixd.store import SSHSubprocessStore, local_store_for
from pynixd.store.bucket_store import BucketStore
from pynixd_store.store_path import StorePath
from tests._conftest.config import TEST_OP_ROUTES
from tests._conftest.nix_config import for_test_store
from tests.conftest import NIX_BIN, make_test_spec, run_subproc

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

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
        central = tmp_path / "central"
        store = BucketStore(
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


@asynccontextmanager
async def _bucket_server(tmp_path: Path) -> AsyncIterator[str]:
    """A bucket store with its cache at `tmp_path / "cache"`, served on a socket; its store URI."""
    key = tmp_path / "bucket.sec"
    key.write_text(await _nix("key", "generate-secret", "--key-name", "bucket-test"))  # noqa: ASYNC240 -- test setup
    store = BucketStore(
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
            yield f"unix://{sock}"


async def test_a_bucket_store_refuses_what_it_cannot_do_in_nix_words(tmp_path: Path) -> None:
    """A store with no files of its own optimises nothing: `require<T>`'s text (`store-cast.hh`). It verifies.

    The refusal comes after `startWork`, so the daemon stays up and answers the next client.
    """
    async with _bucket_server(tmp_path) as uri:
        command = [str(NIX_BIN), "store", "optimise", "--store", uri]
        rc, _stdout, stderr, _both = await run_subproc(command, verbose=False, expected_retcode=None)
        refused = (rc != 0, "Optimising the store not supported by store 'local'" in stderr)
        # `_nix` asserts the exit code: the daemon still answers after the refusal.
        await _nix("store", "info", "--store", uri)
        verify = [str(NIX_BIN.with_name("nix-store")), "--verify", "--check-contents", "--store", uri]
        verified, _stdout, _stderr, _both = await run_subproc(verify, verbose=False, expected_retcode=None)
    assert refused == (True, True)
    assert verified == 0


async def test_a_signature_the_bucket_refuses_fails_the_client_and_goes_at_the_next_signing(tmp_path: Path) -> None:
    """`nix store sign` sends AddSignatures (op 37). A narinfo the cache refuses fails that client, after `startWork`.

    The daemon answers the next client, and the next signing writes the narinfo with the signature.
    """
    other = tmp_path / "other.sec"
    other.write_text(await _nix("key", "generate-secret", "--key-name", "other"))  # noqa: ASYNC240 -- test setup
    source = tmp_path / "signed.txt"
    source.write_text("signed in the bucket\n")  # noqa: ASYNC240 -- test setup
    cache = tmp_path / "cache"
    async with _bucket_server(tmp_path) as uri:
        path = await _nix("store", "add", "--store", uri, str(source))
        narinfo = cache / f"{StorePath(path=path).hash_part()}.narinfo"
        sign = [str(NIX_BIN), "store", "sign", "--store", uri, "--key-file", str(other), path]
        cache.chmod(0o555)  # noqa: ASYNC240 -- test setup
        try:
            refused, _stdout, stderr, _both = await run_subproc(sign, verbose=False, expected_retcode=None)
        finally:
            cache.chmod(0o755)  # noqa: ASYNC240 -- test setup
        await _nix("store", "info", "--store", uri)
        unsigned = narinfo.read_text()  # noqa: ASYNC240 -- test check
        await _nix(*sign[1:])
        signed = narinfo.read_text()  # noqa: ASYNC240 -- test check
    assert (refused != 0, "Permission denied" in stderr) == (True, True), stderr
    assert ("other:" in unsigned, "other:" in signed) == (False, True)


async def test_a_bucket_store_verifies_a_path_and_cannot_repair_it_alone(tmp_path: Path) -> None:
    """Verify walks a real path, finds its object modified, and repair has nothing to repair it from.

    `Store::repairPath` (`entry-points.cc:118`) substitutes the path, else builds its deriver. An added path has
    neither, so Nix's text comes back (`cannot repair path`), and the daemon answers the next client.
    """
    source = tmp_path / "verified.txt"
    source.write_text("verified in the bucket\n")  # noqa: ASYNC240 -- test setup
    cache = tmp_path / "cache"
    verify = [str(NIX_BIN.with_name("nix-store")), "--verify", "--check-contents"]
    async with _bucket_server(tmp_path) as uri:
        path = await _nix("store", "add", "--store", uri, str(source))
        whole, _stdout, whole_err, _both = await run_subproc(
            [*verify, "--store", uri], verbose=False, expected_retcode=None
        )
        narinfo = (cache / f"{StorePath(path=path).hash_part()}.narinfo").read_text()  # noqa: ASYNC240 -- test setup
        url = next(line.split(": ", 1)[1] for line in narinfo.splitlines() if line.startswith("URL: "))
        damaged = lzma.compress(write_nar(NarRegular(b"modified\n")), format=lzma.FORMAT_XZ)
        (cache / url).write_bytes(damaged)  # noqa: ASYNC240 -- test setup
        found, _stdout, found_err, _both = await run_subproc(
            [*verify, "--store", uri], verbose=False, expected_retcode=None
        )
        repair = [*verify, "--repair", "--store", uri]
        repaired, _stdout, repair_err, _both = await run_subproc(repair, verbose=False, expected_retcode=None)
        await _nix("store", "info", "--store", uri)
    assert whole == 0, whole_err
    assert (found != 0, f"path '{path}' was modified!" in found_err) == (True, True), found_err
    assert (repaired != 0, f"cannot repair path '{path}'" in repair_err) == (True, True), repair_err


async def test_a_build_log_a_client_sends_goes_to_the_bucket(tmp_path: Path) -> None:
    """`nix store copy-log` sends AddBuildLog (op 45, `store-copy-log.cc:32`); the log lands as the cache's `log/<drv>`.

    `nix log` reads a cache's log there (`BinaryCacheStore::getBuildLogExact`).
    """
    marker = f"bucket-log-{os.getpid()}"
    expr = (
        'derivation { name = "bucket-log"; system = builtins.currentSystem; builder = "/bin/sh"; '
        f'args = [ "-c" "echo {marker}; echo x > $out" ]; }}'
    )
    source = f"local?root={tmp_path / 'src'}"
    out = await _nix("build", "--impure", "--store", source, "--expr", expr, "--no-link", "--print-out-paths")
    async with _bucket_server(tmp_path) as uri:
        await _nix("store", "copy-log", "--from", source, "--to", uri, out.strip())
    logs = list((tmp_path / "cache" / "log").iterdir())  # noqa: ASYNC240 -- test check
    assert [log.name.endswith("-bucket-log.drv") for log in logs] == [True]
    assert marker.encode() in logs[0].read_bytes()  # noqa: ASYNC240 -- test check
    assert not any((tmp_path / "central").rglob("*.bz2"))
