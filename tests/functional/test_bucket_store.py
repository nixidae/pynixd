"""A store whose NARs are in a bucket, written by stock Nix over the daemon protocol. nixidae/nixidae#1845.

Nix copies a closure and a derivation into pynixd, reads them back through pynixd, and then copies them from
the bucket as a binary cache, which checks each NAR hash and the bucket's signature. The store directory stays
empty.
"""

from __future__ import annotations

import json
import tempfile
from pathlib import Path

import anyio.to_thread

from nix_daemon_protocol.ids import StoreId
from pynixd import Server
from pynixd.config import LocalBinaryCacheSpec
from pynixd.store.bucket_store import BucketStore
from pynixd_store.bucket_content import BucketContent
from pynixd_store.nar_fs import dump_path
from pynixd_store.store_path import StorePath
from tests._conftest.config import TEST_OP_ROUTES
from tests.conftest import NIX_BIN, make_test_spec, run_subproc

EXPR = 'let r = builtins.toFile "r" "x"; in [ r (builtins.toFile "t" "refers to ${r}") ]'
DRV = '(derivation { name = "bucket-drv"; system = "x86_64-linux"; builder = "/bin/sh"; }).drvPath'
EVALUATED = (
    '(derivation { name = "bucket-eval"; system = "x86_64-linux"; builder = "/bin/sh"; '
    'args = [ (builtins.toFile "bucket-script" "echo hi") ]; }).drvPath'
)


def _dump(path: Path) -> bytes:
    return b"".join(dump_path(path))


async def _nix(*args: str, stdin: bytes | None = None) -> str:
    _rc, stdout, _stderr, _both = await run_subproc([str(NIX_BIN), *args], verbose=False, stdin=stdin)
    return stdout.strip()


async def test_nix_writes_into_the_bucket_and_reads_it_back_as_a_cache(tmp_path: Path) -> None:
    src, central, cache, target = (tmp_path / name for name in ("src", "central", "cache", "target"))
    reference, text = json.loads(await _nix("eval", "--store", str(src), "--json", "--expr", EXPR))
    drv = await _nix("eval", "--store", str(src), "--raw", "--expr", DRV)
    key = tmp_path / "bucket.sec"
    key.write_text(await _nix("key", "generate-secret", "--key-name", "bucket-e2e"))  # noqa: ASYNC240 -- test setup
    public = await _nix("key", "convert-secret-to-public", stdin=key.read_bytes())
    spec = make_test_spec(
        store_id="local",
        store_path=central,
        no_probe=True,
        daemon=False,
        op_routes={op: "pynixd" for op in TEST_OP_ROUTES},
        bucket=LocalBinaryCacheSpec(path=cache, secret_key=key),
    )
    store = BucketStore(spec)
    assert isinstance(store.engine.content, BucketContent)
    # Not `tmp_path`: a unix socket path holds at most 107 bytes.
    with tempfile.TemporaryDirectory(prefix="pynixd-bucket-") as directory:
        socket = f"unix://{Path(directory) / 'sock'}"
        async with Server(
            stores={StoreId("local"): store}, unix_path=Path(directory) / "sock", ssh_port=None, http_port=None
        ):
            await _nix("copy", "--no-check-sigs", "--from", str(src), "--to", socket, text, drv)
            assert set((await _nix("path-info", "--store", socket, "--recursive", text, drv)).split()) == {
                reference,
                text,
                drv,
            }
            # `unix://` reads NARs from the client's own disk (`UDSRemoteStore` is a `LocalFSStore`), so the
            # reads go through the store: op 38 serves `nar_pieces`.
            for path in (reference, text, drv):
                ours = b"".join([piece async for piece in store.nar_pieces(StorePath(path=path))])
                theirs = await anyio.to_thread.run_sync(_dump, src / "nix" / "store" / StorePath(path=path).name)
                assert ours == theirs, path
            parsed = await store.read_derivation(drv)
            assert parsed is not None
            assert parsed.env["name"] == "bucket-drv"
            # AddToStore (op 7): a flat file, a tree as a NAR, and what an evaluation writes as text.
            plain, tree = tmp_path / "plain.txt", tmp_path / "tree"
            plain.write_text("a flat file\n")  # noqa: ASYNC240 -- test setup
            (tree / "bin").mkdir(parents=True)  # noqa: ASYNC240 -- test setup
            (tree / "bin" / "run").write_text("#!/bin/sh\n")  # noqa: ASYNC240 -- test setup
            (tree / "bin" / "run").chmod(0o755)  # noqa: ASYNC240 -- test setup
            flat = await _nix("store", "add-file", "--store", socket, str(plain))
            nar = await _nix("store", "add-path", "--store", socket, str(tree))
            evaluated = await _nix("eval", "--store", socket, "--raw", "--expr", EVALUATED)
            dumped = set((await _nix("path-info", "--store", socket, "--recursive", flat, nar, evaluated)).split())
            assert len(dumped) == 4
    # Every path is in the bucket; nothing is in the store directory.
    assert not any((central / "nix" / "store").glob("*-*"))
    await _nix(
        "copy",
        "--option",
        "require-sigs",
        "true",
        "--option",
        "trusted-public-keys",
        public,
        "--from",
        f"file://{cache}",
        "--to",
        str(target),
        text,
        drv,
        *dumped,
    )
    copied = set((await _nix("path-info", "--store", str(target), "--all")).split())
    assert copied == {reference, text, drv} | dumped
