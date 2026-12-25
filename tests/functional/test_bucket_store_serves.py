"""What a bucket store answers today, held before the store classes move. nixidae/nixidae#1855, step 9a.

Each test pins one place where pynixd serves a bucket store as its engine store: NarFromPath over
ssh-ng and HTTP, the substitutable queries and EnsurePath, active builds, the collector, the signer, a
realisation, and the refusals a bucket store words as a store with no daemon.
"""

from __future__ import annotations

import base64
import json
import re
import shutil
import tempfile
from contextlib import asynccontextmanager
from pathlib import Path
from typing import TYPE_CHECKING

import anyio
import asyncssh
import pytest
from structlog.testing import capture_logs

from nix_daemon_protocol.add_temp_root import AddTempRootRequest
from nix_daemon_protocol.content_address import ContentAddress
from nix_daemon_protocol.ensure_path import EnsurePathRequest
from nix_daemon_protocol.find_roots import FindRootsRequest
from nix_daemon_protocol.ids import StoreId
from nix_daemon_protocol.is_valid_path import IsValidPathRequest
from nix_daemon_protocol.query_active_builds import QueryActiveBuildsRequest
from nix_daemon_protocol.query_all_valid_paths import QueryAllValidPathsRequest
from nix_daemon_protocol.query_derivation_output_map import QueryDerivationOutputMapRequest
from nix_daemon_protocol.query_path_from_hash_part import QueryPathFromHashPartRequest
from nix_daemon_protocol.query_path_info import QueryPathInfoRequest
from nix_daemon_protocol.query_path_infos import QueryPathInfosRequest
from nix_daemon_protocol.query_referrers import QueryReferrersRequest
from nix_daemon_protocol.query_substitutable_path_info import QuerySubstitutablePathInfoRequest
from nix_daemon_protocol.query_substitutable_path_infos import QuerySubstitutablePathInfosRequest
from nix_daemon_protocol.query_substitutable_paths import QuerySubstitutablePathsRequest
from nix_daemon_protocol.query_valid_derivers import QueryValidDeriversRequest
from nix_daemon_protocol.query_valid_paths import QueryValidPathsRequest
from nix_daemon_protocol.store_path import StorePath
from pynixd import Server
from pynixd.config import LocalBinaryCacheSpec, PostgresSpec, PynixdSettings
from pynixd.connection import Connection
from pynixd.daemon_extensions import PynixdGCAction
from pynixd.daemon_extensions.query_closure import QueryClosureRequest
from pynixd.daemon_extensions.query_closure_with_info import QueryClosureWithInfoRequest
from pynixd.daemon_extensions.query_derivation_output_map_batch import QueryDerivationOutputMapBatchRequest
from pynixd.exceptions import BackendError, PynixdError
from pynixd.gc import Collector
from pynixd.store.base import unmarked
from pynixd.store.bucket_store import BucketStore
from pynixd.store.engine_store import EngineStore
from pynixd.unix_socket import open_unix_connection
from pynixd.wire import UnixNixReader, UnixNixWriter
from tests._conftest.client_options import set_options
from tests._conftest.nix_config import for_test_store
from tests._conftest.ssh_keys import SESSION_SSH_KEYS
from tests.conftest import NIX_BIN, make_test_spec, run_subproc
from tests.functional.test_gc_max_age import MAX_AGE, STALE_AGE, _freeze_tracker, backdate_in

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable
    from typing import Any

    from nix_daemon_protocol.wire_ops import WireRequest
    from pynixd.nix_config import NixConfig
    from pynixd_store.engine import StoreEngine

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
    seed: str | None = None,
    postgres: PostgresSpec | None = None,
) -> AsyncIterator[Bucket]:
    key = tmp_path / "bucket.sec"
    key.write_text(await _nix("key", "generate-secret", "--key-name", "bucket-serves"))  # noqa: ASYNC240 -- test setup
    host_key = asyncssh.generate_private_key("ssh-ed25519")
    host_key_path = tmp_path / "host_key"
    host_key.write_private_key(str(host_key_path))
    cache = tmp_path / "cache"
    # Unnamed, the store keeps its lane's database (`make_test_spec`).
    database: dict[str, Any] = {} if postgres is None else {"postgres": postgres}
    spec = make_test_spec(
        store_id="local",
        store_path=tmp_path / "central",
        no_probe=True,
        managed=True,
        nix_config=nix_config or for_test_store(substituters=()),
        bucket=LocalBinaryCacheSpec(path=cache, secret_key=key),
        gc_max_age=gc_max_age,
        gc_allow_execute=gc_max_age is not None,
        seed=seed,
        **database,
    )
    if settings is not None:
        spec.settings = settings
    # Not `tmp_path`: a unix socket path holds at most 107 bytes.
    with tempfile.TemporaryDirectory(prefix="pynixd-bucket-") as directory:
        socket = Path(directory) / "sock"
        async with Server(
            stores={StoreId("local"): BucketStore(spec)},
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


async def test_a_bucket_store_substitutes_from_a_local_store(tmp_path: Path) -> None:
    """A `local?root=` substituter seeds the bucket from a store on disk. Its files are a fast path for a store
    that keeps files; the bucket takes the NAR. sg1, 2026-12-14: central's old PVC store as the seed."""
    root = tmp_path / "old"
    old = f"local?root={root}"
    leaf = await _nix("build", "--store", old, "--impure", "--no-link", "--print-out-paths", "--expr", LEAF)
    # The store's own list, as central's nix.conf names it; no client names it.
    seed = f"{old}&trusted=1"
    async with _bucket(tmp_path, nix_config=for_test_store(substituters=(seed,))) as bucket:
        ensured = await bucket.call(EnsurePathRequest(path=StorePath(path=leaf)))
        valid = await _nix("path-info", "--store", bucket.uri, leaf)
        narinfo = bucket.narinfo(leaf).is_file()
    assert ensured.value == 1, ensured  # type: ignore[attr-defined]  # a response
    assert (valid, narinfo) == (leaf, True)
    assert not any((tmp_path / "central" / "nix" / "store").glob("*-*"))


def _engine(bucket: Bucket) -> StoreEngine:
    store = bucket.server.ctx.local_store
    assert isinstance(store, BucketStore)
    return store.engine


async def _lose_object(bucket: Bucket, path: str) -> Path:
    """Delete *path*'s NAR object behind pynixd's back; where it was."""
    nar = await _engine(bucket).db.bucket_nar.find(path)
    assert nar is not None
    file = bucket.cache / nar.url
    file.unlink()  # noqa: ASYNC240 -- test setup
    return file


async def _until(what: str, check: Callable[[], Awaitable[bool]]) -> None:
    with anyio.move_on_after(20):
        # Polled: pynixd tells no client that it corrected its database.
        while not await check():
            await anyio.sleep(0.05)
        return
    raise AssertionError(f"not within 20 s: {what}")


async def _read_over_http(bucket: Bucket, tmp_path: Path, path: str, name: str) -> int:
    """The exit code of a client that copies *path*'s NAR."""
    http = f"http://127.0.0.1:{bucket.server.http_bound_port}"
    target = f"local?root={tmp_path / name}"
    # One attempt: Nix tries a broken download again, and pynixd may have the object back by then.
    once = ("--option", "download-attempts", "1")
    args = ("copy", *once, "--no-check-sigs", "--from", http, "--to", target, path)
    rc, *_ = await run_subproc([NIX_BIN, *args], verbose=False, expected_retcode=None)
    return rc


async def test_a_read_of_a_lost_object_makes_its_path_invalid(tmp_path: Path) -> None:
    """nixidae/nixidae#2042: the path stayed valid, so no client got it again and each read of it failed."""
    async with _bucket(tmp_path) as bucket:
        lost = await _text(tmp_path, bucket.uri, "lost")
        kept = await _text(tmp_path, bucket.uri, "kept")
        await _lose_object(bucket, lost)
        assert await _read_over_http(bucket, tmp_path, lost, "first") != 0
        engine = _engine(bucket)

        async def gone() -> bool:
            # The row goes last, after the narinfo.
            return await engine.db.bucket_nar.find(lost) is None

        await _until("the lost path is gone", gone)
        assert not await engine.is_valid_path_uncached(lost)
        assert not bucket.narinfo(lost).exists()
        assert await engine.is_valid_path_uncached(kept)
        # The same path goes in again, and reads.
        assert await _text(tmp_path, bucket.uri, "lost") == lost
        assert await _read_over_http(bucket, tmp_path, lost, "second") == 0


@pytest.mark.parametrize("held", [True, False], ids=["a-substituter-has-it", "nothing-has-it"])
async def test_a_lost_object_that_a_valid_path_refers_to(tmp_path: Path, held: bool) -> None:
    source = f"local?root={tmp_path / 'source'}"
    both = f"let leaf = {LEAF}; in " + (
        'derivation { name = "bucket-serves-top"; system = builtins.currentSystem; builder = "/bin/sh"; '
        'args = [ "-c" "echo ${leaf} > $out" ]; }'
    )
    leaf, top = [
        await _nix("build", "--store", source, "--impure", "--no-link", "--print-out-paths", "--expr", expr)
        for expr in (LEAF, both)
    ]
    upstream = tmp_path / "upstream"
    await _nix("copy", "--from", source, "--to", f"file://{upstream}", top)
    async with _bucket(tmp_path, nix_config=for_test_store(substituters=(f"file://{upstream}",))) as bucket:
        ensured = await bucket.call(EnsurePathRequest(path=StorePath(path=top)))
        assert ensured.value == 1, ensured  # type: ignore[attr-defined]  # a response
        file = await _lose_object(bucket, leaf)
        if not held:
            shutil.rmtree(upstream / "nar")
        with capture_logs() as logs:
            assert await _read_over_http(bucket, tmp_path, leaf, "first") != 0

            async def answered() -> bool:
                return any(entry["event"] == "bucket_object_lost" for entry in logs)

            await _until("pynixd handled the loss", answered)
        engine = _engine(bucket)
        assert await engine.is_valid_path_uncached(leaf), "a valid path refers to it"
        assert file.exists() is held
        said = next(entry for entry in logs if entry["event"] == "bucket_object_lost")
        assert said["log_level"] == ("warning" if held else "error"), said
        if held:
            assert await _read_over_http(bucket, tmp_path, leaf, "second") == 0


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
        db = bucket.server.ctx.db
        assert db is not None
        await backdate_in(db, {garbage}, STALE_AGE)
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


def _named(value: object, names: dict[str, str]) -> object:
    """*value* with each store path in *names* replaced by its name, and each set sorted."""
    if isinstance(value, StorePath):
        return names.get(str(value), str(value))
    if isinstance(value, str):
        value = re.sub(r"\x1b\[[0-9;]*m", "", value)
        for path, name in names.items():
            value = value.replace(path, name).replace(Path(path).name, name)
        return value
    if isinstance(value, (set, frozenset, list)):
        named = [_named(item, names) for item in value]
        return named if isinstance(value, list) else sorted(named, key=repr)
    if isinstance(value, dict):
        return {_named(key, names): _named(item, names) for key, item in value.items()}
    return value


async def test_a_bucket_store_answers_each_query_op(tmp_path: Path) -> None:
    """Each query op a client sends a bucket store, and its answer: the engine's, a refusal, or a default.

    `wire_adapter` answers QueryValidDerivers and AddTempRoot with Nix's base defaults, so this table holds what
    a bucket store answers to both before it is served through the adapter.
    """
    source = f"local?root={tmp_path / 'source'}"
    leaf = await _nix("build", "--store", source, "--impure", "--no-link", "--print-out-paths", "--expr", LEAF)
    drv = await _nix("eval", "--store", source, "--impure", "--raw", "--expr", f"({LEAF}).drvPath")
    async with _bucket(tmp_path) as bucket:
        held = StorePath(path=await _text(tmp_path, bucket.uri, "held"))
        absent = StorePath(path=f"{Path(str(held)).parent}/{'0' * 32}-absent")
        await _nix("copy", "--no-check-sigs", "--from", source, "--to", bucket.uri, leaf, drv)
        built, derivation = StorePath(path=leaf), StorePath(path=drv)
        names = {str(held): "HELD", str(absent): "ABSENT", leaf: "LEAF", drv: "DRV"}
        cases: dict[str, tuple[WireRequest, Callable[[Any], object]]] = {
            "1 held": (IsValidPathRequest(path=held), lambda r: r.valid),
            "1 absent": (IsValidPathRequest(path=absent), lambda r: r.valid),
            "6": (QueryReferrersRequest(path=held), lambda r: r.paths),
            "11": (AddTempRootRequest(path=held), lambda r: r.value),
            "14": (FindRootsRequest(), lambda r: type(r).__name__),
            "21": (QuerySubstitutablePathInfoRequest(path=held), lambda r: r.found),
            "23": (QueryAllValidPathsRequest(), lambda r: r.paths),
            "26 held": (QueryPathInfoRequest(path=held), lambda r: (r.valid, r.info.nar_size > 0)),
            "26 absent": (QueryPathInfoRequest(path=absent), lambda r: r.valid),
            "29 held": (QueryPathFromHashPartRequest(path=held.hash_part()), lambda r: r.value),
            "29 absent": (QueryPathFromHashPartRequest(path=absent.hash_part()), lambda r: r.value),
            "31": (QueryValidPathsRequest(paths={held, absent}, substitute=0), lambda r: r.paths),
            "33 held": (QueryValidDeriversRequest(path=held), lambda r: r.paths),
            "33 built": (QueryValidDeriversRequest(path=built), lambda r: r.paths),
            "41 drv": (QueryDerivationOutputMapRequest(path=derivation), lambda r: r.items),
            "41 held": (QueryDerivationOutputMapRequest(path=held), lambda r: r.items),
            "41 absent": (QueryDerivationOutputMapRequest(path=absent), lambda r: r.items),
            "50": (QueryPathInfosRequest(paths={held, absent}), lambda r: [info.path for info in r.infos]),
            "104": (QueryClosureRequest(paths={held}), lambda r: r.paths),
            "105": (QueryClosureWithInfoRequest(paths={held}), lambda r: [info.path for info in r.infos]),
            "106 drv": (QueryDerivationOutputMapBatchRequest(drv_paths={derivation}), lambda r: r.outputs),
            "106 held": (QueryDerivationOutputMapBatchRequest(drv_paths={held, derivation}), lambda r: r.outputs),
        }
        answers: dict[str, object] = {}
        for case, (request, shape) in cases.items():
            answer = await bucket.call(request)
            answers[case] = _named(answer if isinstance(answer, str) else shape(answer), names)
        await _nix("store", "info", "--store", bucket.uri)
    assert answers == {
        "1 held": True,
        "1 absent": False,
        "6": [],
        "11": 1,
        "14": "FindRootsResponse",
        "21": False,
        "23": ["DRV", "HELD", "LEAF"],
        "26 held": (True, True),
        "26 absent": False,
        "29 held": "HELD",
        "29 absent": None,
        "31": ["HELD"],
        "33 held": [],
        "33 built": ["DRV"],
        "41 drv": {"out": "LEAF"},
        "41 held": "error parsing derivation 'HELD': store path 'HELD' is not a valid derivation path",
        "41 absent": "path 'ABSENT' is not valid",
        "50": ["HELD"],
        "104": ["HELD"],
        "105": ["HELD"],
        "106 drv": {"DRV": {"out": "LEAF"}},
        "106 held": "error parsing derivation 'HELD': store path 'HELD' is not a valid derivation path",
    }


async def test_a_bucket_store_s_execute_refuses_what_a_handler_answers(tmp_path: Path) -> None:
    """The store's own `execute`, where pynixd calls it with no handler in front: temporary roots are the
    handler's, and the store refuses them; derivers are the engine's.

    The engine store answers each request alone as the served store does, which a bucket store served as its
    engine store needs."""
    source = f"local?root={tmp_path / 'source'}"
    leaf = await _nix("build", "--store", source, "--impure", "--no-link", "--print-out-paths", "--expr", LEAF)
    drv = await _nix("eval", "--store", source, "--impure", "--raw", "--expr", f"({LEAF}).drvPath")
    built, derivation = StorePath(path=leaf), StorePath(path=drv)
    absent = StorePath(path=f"{Path(leaf).parent}/{'0' * 32}-absent")
    requests: dict[str, WireRequest] = {
        "1": IsValidPathRequest(path=built),
        "11": AddTempRootRequest(path=built),
        "26": QueryPathInfoRequest(path=absent),
        "29 short": QueryPathFromHashPartRequest(path="tooshort"),
        "31 substitute": QueryValidPathsRequest(paths={built, absent}, substitute=1),
        "33": QueryValidDeriversRequest(path=built),
        "41": QueryDerivationOutputMapRequest(path=derivation),
        "50": QueryPathInfosRequest(paths={built, absent}),
        "106 held": QueryDerivationOutputMapBatchRequest(drv_paths={built, derivation}),
    }
    by_target: dict[str, dict[str, object]] = {}
    async with _bucket(tmp_path) as bucket:
        await _nix("copy", "--no-check-sigs", "--from", source, "--to", bucket.uri, leaf, drv)
        store = bucket.server.ctx.local_store
        engine_store = store
        assert isinstance(engine_store, EngineStore)
        for target_name, target in (("served", store), ("engine", engine_store)):
            answers = by_target[target_name] = {}
            for case, request in requests.items():
                try:
                    answer = await target.execute(request)
                except PynixdError as error:
                    answers[case] = re.sub(r"\x1b\[[0-9;]*m", "", str(error))
                else:
                    answers[case] = answer.model_dump(exclude={"logs"})
    answers = by_target["served"]
    prefix = "pynixd: store local runs no Nix daemon, and pynixd has no answer of its own to "
    assert answers["1"] == {"valid": True}, answers
    assert answers["26"] == {"valid": False, "info": None}, answers
    assert answers["41"] == {"items": {"out": Path(leaf).name}}, answers
    assert [info["path"] for info in answers["50"]["infos"]] == [Path(leaf).name], answers  # type: ignore[index]  # a dump
    held_error = str(answers["106 held"])
    assert held_error.startswith("error parsing derivation"), answers
    assert held_error.endswith("is not a valid derivation path"), answers
    assert answers["11"] == f"{prefix}AddTempRootRequest", answers
    assert answers["29 short"] == f"{prefix}QueryPathFromHashPartRequest", answers
    # `LocalStore::queryValidPaths` ignores `substitute` (`local-store.cc:844`): the catalog answers.
    assert answers["31 substitute"] == {"paths": {Path(leaf).name}}, answers
    assert answers["33"] == {"paths": {Path(drv).name}}, answers
    assert by_target["engine"] == answers


async def test_a_bucket_store_marks_the_paths_its_own_reads_name(tmp_path: Path) -> None:
    """pynixd's own reads of a bucket store mark the paths they name, as a client's do, for pynixd's collector.

    `unmarked()` and `mark=False` keep the collector's and the planner's own queries out of the marks."""
    source = f"local?root={tmp_path / 'source'}"
    leaf = await _nix("build", "--store", source, "--impure", "--no-link", "--print-out-paths", "--expr", LEAF)
    built = StorePath(path=leaf)
    async with _bucket(tmp_path) as bucket:
        await _nix("copy", "--no-check-sigs", "--from", source, "--to", bucket.uri, leaf)
        store = bucket.server.ctx.local_store
        db = store.db
        assert db is not None
        marked: list[set[str]] = []
        db.mark_paths = lambda paths, kind="runtime": marked.append({str(path) for path in paths})  # type: ignore[method-assign]  # a recorder
        reads: dict[str, Callable[[], Awaitable[object]]] = {
            "is_valid_path": lambda: store.is_valid_path(built),
            "query_path_info": lambda: store.query_path_info(built),
            "query_valid_paths": lambda: store.query_valid_paths([built]),
            "query_closure": lambda: store.query_closure([built]),
            "query_closure_with_info": lambda: store.query_closure_with_info([built]),
        }
        seen: dict[str, list[set[str]]] = {}
        for name, read in reads.items():
            marked.clear()
            await read()
            seen[name] = list(marked)
            marked.clear()
            with unmarked():
                await read()
            seen[f"{name} unmarked"] = list(marked)
        marked.clear()
        await store.execute(IsValidPathRequest(path=built), mark=False)
        seen["execute mark=False"] = list(marked)
    for name in reads:
        assert seen[name] == [{leaf}], (name, seen)
        assert seen[f"{name} unmarked"] == [], (name, seen)
    assert seen["execute mark=False"] == [], seen
