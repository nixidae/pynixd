"""What a bucket store answers today, held before the store classes move. nixidae/nixidae#1855, step 9a.

Each test pins one place where pynixd asks whether the local store is a `LocalDBStore`: NarFromPath over
ssh-ng and HTTP, the substitutable queries and EnsurePath, active builds, the collector, the signer, a
realisation, and the refusals a bucket store words as a store with no daemon.
"""

from __future__ import annotations

import base64
import json
import tempfile
from contextlib import asynccontextmanager
from pathlib import Path
from typing import TYPE_CHECKING

import asyncssh

from nix_daemon_protocol.content_address import ContentAddress
from nix_daemon_protocol.ensure_path import EnsurePathRequest
from nix_daemon_protocol.ids import StoreId
from nix_daemon_protocol.query_active_builds import QueryActiveBuildsRequest
from nix_daemon_protocol.query_path_from_hash_part import QueryPathFromHashPartRequest
from nix_daemon_protocol.query_substitutable_path_infos import QuerySubstitutablePathInfosRequest
from nix_daemon_protocol.query_substitutable_paths import QuerySubstitutablePathsRequest
from nix_daemon_protocol.query_valid_paths import QueryValidPathsRequest
from nix_daemon_protocol.store_path import StorePath
from pynixd import Server
from pynixd.config import LocalBinaryCacheSpec, PynixdSettings
from pynixd.connection import Connection
from pynixd.daemon_extensions import PynixdGCAction
from pynixd.exceptions import BackendError
from pynixd.gc import Collector
from pynixd.store import LocalDBStore
from pynixd.unix_socket import open_unix_connection
from pynixd.wire import UnixNixReader, UnixNixWriter
from tests._conftest.client_options import set_options
from tests._conftest.config import TEST_OP_ROUTES
from tests._conftest.nix_config import for_test_store
from tests._conftest.ssh_keys import SESSION_SSH_KEYS
from tests.conftest import NIX_BIN, make_test_spec, run_subproc
from tests.functional.test_gc_max_age import MAX_AGE, STALE_AGE, _backdate, _freeze_tracker

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from nix_daemon_protocol.wire_ops import WireRequest
    from pynixd.nix_config import NixConfig

LEAF = (
    'derivation { name = "bucket-serves-leaf"; system = builtins.currentSystem; builder = "/bin/sh"; '
    'args = [ "-c" "echo leaf > $out" ]; }'
)
CA = (
    'derivation { name = "bucket-serves-ca"; system = builtins.currentSystem; builder = "/bin/sh"; '
    'args = [ "-c" "echo ca > $out" ]; __contentAddressed = true; '
    'outputHashMode = "recursive"; outputHashAlgo = "sha256"; }'
)
CA_FEATURES = ("--extra-experimental-features", "ca-derivations")


async def _nix(*args: str | Path, stdin: bytes | None = None) -> str:
    rc, stdout, _stderr, both = await run_subproc([NIX_BIN, *args], verbose=False, stdin=stdin)
    assert rc == 0, both
    return stdout.strip()


async def _fails(*args: str | Path) -> str:
    """The stderr of a Nix command that must fail."""
    rc, _stdout, stderr, _both = await run_subproc([NIX_BIN, *args], verbose=False, expected_retcode=None)
    assert rc != 0, stderr
    return stderr


class Bucket:
    """A bucket store behind a unix socket, and optionally SSH and HTTP."""

    def __init__(self, server: Server, uri: str, cache: Path, socket: Path, host_key: asyncssh.SSHKey) -> None:
        self.server = server
        self.uri = uri
        self.cache = cache
        self.socket = socket
        self.host_key = host_key

    def ssh_ng(self) -> str:
        encoded = base64.b64encode(self.host_key.export_public_key()).decode()
        return (
            f"ssh-ng://admin-user@127.0.0.1:{self.server.port}?ssh-key={SESSION_SSH_KEYS / 'id_admin'}"
            f"&base64-ssh-public-host-key={encoded}"
        )

    def narinfo(self, path: str) -> Path:
        return self.cache / f"{StorePath(path=path).hash_part()}.narinfo"

    async def call(self, request: WireRequest, *, options: dict[str, str] | None = None) -> object:
        """One request on its own connection: the response, or the text of the error."""
        link = await open_unix_connection(self.socket)
        conn = Connection(UnixNixReader(link, identifier="t"), UnixNixWriter(link, identifier="t"), "t")
        await conn.connect()
        try:
            if options is not None:
                await conn.call(set_options(overrides=options), raise_on_error=True)
            return await conn.call(request, raise_on_error=True)
        except BackendError as error:
            return str(error)
        finally:
            await conn.close()


@asynccontextmanager
async def _bucket(
    tmp_path: Path,
    *,
    nix_config: NixConfig | None = None,
    settings: PynixdSettings | None = None,
    gc_max_age: int | None = None,
) -> AsyncIterator[Bucket]:
    key = tmp_path / "bucket.sec"
    key.write_text(await _nix("key", "generate-secret", "--key-name", "bucket-serves"))  # noqa: ASYNC240 -- test setup
    host_key = asyncssh.generate_private_key("ssh-ed25519")
    host_key_path = tmp_path / "host_key"
    host_key.write_private_key(str(host_key_path))
    cache = tmp_path / "cache"
    spec = make_test_spec(
        store_id="local",
        store_path=tmp_path / "central",
        no_probe=True,
        daemon=False,
        nix_config=nix_config or for_test_store(substituters=()),
        op_routes={op: "pynixd" for op in TEST_OP_ROUTES},
        bucket=LocalBinaryCacheSpec(path=cache, secret_key=key),
        gc_max_age=gc_max_age,
        gc_allow_execute=gc_max_age is not None,
    )
    if settings is not None:
        spec.settings = settings
    # Not `tmp_path`: a unix socket path holds at most 107 bytes.
    with tempfile.TemporaryDirectory(prefix="pynixd-bucket-") as directory:
        socket = Path(directory) / "sock"
        async with Server(
            stores={StoreId("local"): LocalDBStore(spec)},
            unix_path=socket,
            ssh_port=0,
            ssh_host_key=host_key_path,
            http_port=0,
        ) as server:
            yield Bucket(server, f"unix://{socket}", cache, socket, host_key)


async def _text(tmp_path: Path, uri: str, name: str) -> str:
    source = tmp_path / name
    source.write_text(f"{name} in the bucket\n")  # noqa: ASYNC240 -- test setup
    return await _nix("store", "add", "--store", uri, source)


async def test_a_client_reads_a_bucket_path_over_ssh_ng_and_http(tmp_path: Path) -> None:
    """NarFromPath (op 38) over ssh-ng, and the HTTP cache's NAR (`NarReader`), both from the bucket's objects.

    `unix://` reads a NAR from the client's own disk, so neither read happens there.
    """
    async with _bucket(tmp_path) as bucket:
        path = await _text(tmp_path, bucket.uri, "served")
        http = f"http://127.0.0.1:{bucket.server.http_bound_port}"
        for name, source in (("over-ssh", bucket.ssh_ng()), ("over-http", http)):
            target = f"local?root={tmp_path / name}"
            await _nix("copy", "--no-check-sigs", "--from", source, "--to", target, path)
            assert await _nix("store", "cat", "--store", target, path) == "served in the bucket", name
    assert not any((tmp_path / "central" / "nix" / "store").glob("*-*"))


async def test_a_bucket_store_substitutes_into_the_bucket(tmp_path: Path) -> None:
    """Ops 32 and 30 ask the goals' queue; EnsurePath (op 10) substitutes, and the path lands in the bucket."""
    source = f"local?root={tmp_path / 'source'}"
    leaf = await _nix("build", "--store", source, "--impure", "--no-link", "--print-out-paths", "--expr", LEAF)
    upstream = f"file://{tmp_path / 'upstream'}"
    await _nix("copy", "--from", source, "--to", upstream, leaf)
    # Ops 32 and 30 skip a cache without `want-mass-query` (`store-api.cc:526`), as Nix does.
    (tmp_path / "upstream" / "nix-cache-info").write_text("StoreDir: /nix/store\nWantMassQuery: 1\n")  # noqa: ASYNC240 -- test setup
    absent = StorePath(path=f"{Path(leaf).parent}/{'0' * 32}-absent")
    options = {"substituters": upstream}
    async with _bucket(tmp_path, nix_config=for_test_store(substituters=(upstream,))) as bucket:
        found = await bucket.call(QuerySubstitutablePathsRequest(paths={StorePath(path=leaf), absent}), options=options)
        infos = await bucket.call(
            QuerySubstitutablePathInfosRequest(
                paths={StorePath(path=leaf): ContentAddress(""), absent: ContentAddress("")}
            ),
            options=options,
        )
        ensured = await bucket.call(EnsurePathRequest(path=StorePath(path=leaf)), options=options)
        valid = await _nix("path-info", "--store", bucket.uri, leaf)
        narinfo = bucket.narinfo(leaf).is_file()
    assert {str(path) for path in found.paths} == {leaf}, found  # type: ignore[attr-defined]  # a response
    assert [str(info.path) for info in infos.infos] == [leaf], infos  # type: ignore[attr-defined]  # a response
    assert ensured.value == 1, ensured  # type: ignore[attr-defined]  # a response
    assert (valid, narinfo) == (leaf, True)


async def test_a_bucket_store_refuses_active_builds(tmp_path: Path) -> None:
    """QueryActiveBuilds (op 48): a bucket store runs no build and no daemon, so no store answers it."""
    async with _bucket(tmp_path) as bucket:
        answer = await bucket.call(QueryActiveBuildsRequest())
        await _nix("store", "info", "--store", bucket.uri)
    assert isinstance(answer, str), answer
    assert "Querying active builds not supported by store" in answer, answer


async def test_a_bucket_store_deletes_and_collects_in_the_bucket(tmp_path: Path) -> None:
    """CollectGarbage (op 20, `own_collect_garbage`): a deleted path leaves the bucket, and so does garbage."""
    async with _bucket(tmp_path) as bucket:
        deleted = await _text(tmp_path, bucket.uri, "deleted")
        collected = await _text(tmp_path, bucket.uri, "collected")
        await _nix("store", "delete", "--store", bucket.uri, deleted)
        after_delete = (bucket.narinfo(deleted).exists(), bucket.narinfo(collected).exists())
        await _nix("store", "gc", "--store", bucket.uri)
        after_gc = bucket.narinfo(collected).exists()
        missing = await _fails("path-info", "--store", bucket.uri, deleted, collected)
    assert after_delete == (False, True)
    assert after_gc is False
    assert "is not valid" in missing, missing


async def test_pynixd_s_collector_deletes_garbage_from_the_bucket(tmp_path: Path) -> None:
    """pynixd's own collector (`Collector`) deletes on the engine (`gc.py`): the garbage leaves the bucket."""
    async with _bucket(tmp_path, gc_max_age=MAX_AGE) as bucket:
        _freeze_tracker(bucket.server)
        garbage = await _text(tmp_path, bucket.uri, "garbage")
        await _backdate(tmp_path / "central", {garbage}, STALE_AGE)
        done = await Collector(bucket.server.ctx).run(PynixdGCAction.EXECUTE)
        left = bucket.narinfo(garbage).exists()
    assert ({str(path) for path in done.store_paths}, left) == ({garbage}, False)


async def test_a_bucket_store_signs_what_an_admin_copies(tmp_path: Path) -> None:
    """The instance signer (`sign_added_paths`) signs into the bucket's narinfo, beside the bucket's own key."""
    key = tmp_path / "admin.sec"
    key.write_text(await _nix("key", "generate-secret", "--key-name", "bucket-admin-1"))  # noqa: ASYNC240 -- test setup
    config = for_test_store(substituters=())
    config.secret_key_files = [str(key)]
    source = f"local?root={tmp_path / 'source'}"
    leaf = await _nix("build", "--store", source, "--impure", "--no-link", "--print-out-paths", "--expr", LEAF)
    async with _bucket(tmp_path, nix_config=config, settings=PynixdSettings(sign_added_paths=True)) as bucket:
        await _nix("copy", "--no-check-sigs", "--from", source, "--to", bucket.uri, leaf)
        info = json.loads(await _nix("path-info", "--json", "--store", bucket.uri, leaf))
        narinfo = bucket.narinfo(leaf).read_text()  # noqa: ASYNC240 -- test check
    entry = info[leaf] if isinstance(info, dict) else info[0]
    signers = sorted(sig.split(":", 1)[0] for sig in entry.get("signatures", []))
    assert signers == ["bucket-admin-1", "bucket-serves"], entry
    assert "Sig: bucket-admin-1:" in narinfo, narinfo


async def test_a_bucket_store_keeps_a_realisation(tmp_path: Path) -> None:
    """RegisterDrvOutput (op 42) and QueryRealisation (op 43): a copied floating output keeps its realisation."""
    config = for_test_store(substituters=(), experimental_features=("ca-derivations",))
    config.sandbox = "false"
    source = f"local?root={tmp_path / 'source'}"
    expr = tmp_path / "ca.nix"
    expr.write_text(CA)  # noqa: ASYNC240 -- test setup
    build = ("--option", "sandbox", "false", *CA_FEATURES)
    out = await _nix("build", "--store", source, *build, "--no-link", "--print-out-paths", "--file", expr)
    async with _bucket(tmp_path, nix_config=config) as bucket:
        await _nix("copy", *CA_FEATURES, "--no-check-sigs", "--from", source, "--to", bucket.uri, "--file", expr)
        # `realisation info` reads the derivation in the store it asks, and `unix://` reads it from the
        # client's own disk (`UDSRemoteStore` is a `LocalFSStore`), where a bucket store keeps nothing.
        await _nix("copy", *CA_FEATURES, "--derivation", "--to", bucket.uri, "--from", source, "--file", expr)
        info = json.loads(
            await _nix("realisation", "info", *CA_FEATURES, "--store", bucket.ssh_ng(), "--json", "--file", expr)
        )
    traced = [entry["value"]["outPath"] for entry in info if "key" in entry]
    assert [path.endswith(Path(out).name) for path in traced] == [True], info


async def test_a_bucket_store_refuses_as_a_store_with_no_daemon(tmp_path: Path) -> None:
    """Where pynixd has no answer of its own, a bucket store refuses in `NoDaemonError`'s words, and stays up.

    QueryValidPaths with `substitute` asks the goals' queue, which names no substituter here: an empty answer.
    """
    async with _bucket(tmp_path) as bucket:
        # A valid path needs no substituter, and the engine answers it.
        absent = StorePath(path=f"/nix/store/{'0' * 32}-absent")
        substitute = await bucket.call(QueryValidPathsRequest(paths={absent}, substitute=1))
        short = await bucket.call(QueryPathFromHashPartRequest(path="tooshort"))
        await _nix("store", "info", "--store", bucket.uri)
    prefix = "pynixd: store local runs no Nix daemon, and pynixd has no answer of its own to "
    assert substitute.paths == set(), substitute  # type: ignore[attr-defined]  # a response
    assert short == f"{prefix}QueryPathFromHashPartRequest"
