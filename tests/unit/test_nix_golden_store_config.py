"""Store configurations against Nix's per-store test files in `src/libstore-tests` (nixidae/nixidae#1693).

pynixd's counterpart of a store config is `spec_for`: it opens a store for the URLs it can read
(`store_url.SCHEMES`) and leaves every other URL to the daemon, which then configures the store as Nix does. So a
case passes here when pynixd reads the URL as Nix does, or when it opens no store and the daemon answers. pynixd
never renders a store reference; those halves of a case have no counterpart.
"""

from __future__ import annotations

import io
import os
import stat
from contextlib import asynccontextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Any

import anyio
import anyio.to_thread
import pytest

from nix_daemon_protocol.content_address import ContentAddress as WireContentAddress
from nix_daemon_protocol.nar_hash import NARHash
from nix_daemon_protocol.path_info import UnkeyedValidPathInfo
from nix_daemon_protocol.signature import Signature
from nix_daemon_protocol.store_path import StorePath
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from nix_daemon_protocol.wire_time import Time
from pynixd.config import (
    ExternalUnixStoreSpec,
    HTTPBinaryCacheSpec,
    LocalBinaryCacheSpec,
    LocalStoreSubstituterSpec,
    S3BinaryCacheSpec,
    SSHSubprocessStoreSpec,
)
from pynixd.store.http_binary_cache import HTTPBinaryCacheStore
from pynixd.store_url import SCHEMES, spec_for
from pynixd_store.add import canonicalise
from pynixd_store.create_store import open_local_store
from pynixd_store.engine import StoreEngine
from pynixd_store.local_store_db import LocalStoreDB
from pynixd_store.nar_fs import dump_path, restore_path
from pynixd_store.register import RegistrationError
from pynixd_store.roots import RootError, add_perm_root
from pynixd_store.store_layout import StoreLayout
from tests._conftest.nix_golden import unaccounted

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable

DUMMY = "pynixd has no dummy store: its tests run against real stores in a guest"
HTTPS_SERVER = (
    "needs Nix's HTTPS test server with client certificates; pynixd leaves a URL with TLS parameters to the daemon, "
    "and reads HTTP caches in `tests/functional`"
)
NO_RENDER = "pynixd never renders a store reference: it passes the URL it was given on"
STATE_DIR = "pynixd's local substituter reads only `root`; a URL that sets `state` goes to the daemon"

NOT_PORTED: dict[str, dict[str, str]] = {
    "libstore-tests/dummy-store.cc": {
        **{
            f"DummyStore.{n}": DUMMY
            for n in (
                "storeDir_default",
                "storeDir_absolutePath",
                "storeDir_canonicalized",
                "storeDir_relativePath_rejected",
                "storeDir_empty_rejected",
                "getStateDir_default",
                "realisation_read",
            )
        },
        "DummyStoreJsonTest.from_json": DUMMY,
        "DummyStoreJsonTest.to_json": DUMMY,
    },
    "libstore-tests/http-binary-cache-store.cc": {
        "HttpsBinaryCacheStoreTest.queryPathInfo": HTTPS_SERVER,
        "HttpsBinaryCacheStoreTest.topoSortPathsMissing": (
            "`Store::topoSortPaths` of a path that the cache lacks; pynixd sorts path infos it already holds"
        ),
        "HttpsBinaryCacheStoreMtlsTest.queryPathInfo": HTTPS_SERVER,
        "HttpsBinaryCacheStoreMtlsTest.rejectsWithoutClientCert": HTTPS_SERVER,
        "HttpsBinaryCacheStoreMtlsTest.rejectsWrongClientCert": HTTPS_SERVER,
        "HttpsBinaryCacheStoreMtlsTest.doesNotSendCertOnRedirectToDifferentAuthority": HTTPS_SERVER,
    },
    "libstore-tests/local-fs-store.cc": {
        "LocalFSStoreConfig.getStateDir_default": STATE_DIR,
        "LocalFSStoreConfig.getStateDir_withRoot": STATE_DIR,
    },
    "libstore-tests/local-store.cc": {"LocalStore.constructConfig_to_string": NO_RENDER},
    "libstore-tests/uds-remote-store.cc": {"UDSRemoteStore.constructConfig_to_string": NO_RENDER},
    "libstore-tests/legacy-ssh-store.cc": {},
    "libstore-tests/local-binary-cache-store.cc": {},
    "libstore-tests/local-overlay-store.cc": {},
    "libstore-tests/ssh-store.cc": {},
    "libstore-tests/s3-binary-cache-store.cc": {},
    "libstore-tests/store-open.cc": {},
}

DATA: dict[str, str | None] = {
    f"dummy-store/{stem}.json": DUMMY for stem in ("empty", "one-derivation", "one-flat-file", "one-realisation")
}

HAND_PORTED: dict[str, set[str]] = {source: set() for source in NOT_PORTED}


def ports[F](source: str, *keys: str) -> Callable[[F], F]:
    def mark(test: F) -> F:
        HAND_PORTED[f"libstore-tests/{source}"].update(keys)
        return test

    return mark


@pytest.mark.parametrize("source", NOT_PORTED)
def test_every_case_is_ported_or_has_a_reason(source: str) -> None:
    missing, stale = unaccounted(source, HAND_PORTED[source], NOT_PORTED[source])
    assert missing == []
    assert stale == [], "an entry names no case of the pinned Nix"


# ── URLs pynixd leaves to the daemon ───────────────────────────────────────────────────────────────────────────


@ports("legacy-ssh-store.cc", "LegacySSHStore.storeDir_absolutePath", "LegacySSHStore.storeDir_relativePath_rejected")
@ports("legacy-ssh-store.cc", "LegacySSHStore.constructConfig")
@ports("local-overlay-store.cc", "LocalOverlayStore.constructConfig_rootQueryParam")
@ports("local-overlay-store.cc", "LocalOverlayStore.constructConfig_rootPath")
@ports("local-overlay-store.cc", "LocalOverlayStore.upperLayer_notOverridden")
@ports("local-overlay-store.cc", "LocalOverlayStore.upperLayer_overridden")
@ports("ssh-store.cc", "SSHStore.storeDir_absolutePath", "SSHStore.storeDir_relativePath_rejected")
@ports("ssh-store.cc", "MountedSSHStore.storeDir_absolutePath", "MountedSSHStore.storeDir_relativePath_rejected")
@ports("ssh-store.cc", "MountedSSHStore.constructConfig")
@ports("local-store.cc", "LocalStore.storeDir_absolutePath", "LocalStore.storeDir_relativePath_rejected")
@ports("local-store.cc", "LocalStore.storeDir_empty_rejected")
@ports("local-fs-store.cc", "LocalFSStoreConfig.getStateDir_explicitSetting")
@ports("uds-remote-store.cc", "UDSRemoteStore.storeDir_absolutePath", "UDSRemoteStore.storeDir_relativePath_rejected")
@ports("uds-remote-store.cc", "UDSRemoteStore.constructConfigWithParams")
@ports("uds-remote-store.cc", "UDSRemoteStore.constructConfigWithParamsNoPath")
@ports("store-open.cc", "StoreOpen.resolveStoreConfig_auto_default", "StoreOpen.resolveStoreConfig_auto_withParams")
@ports("http-binary-cache-store.cc", "HttpBinaryCacheStore.storeDir_relativePath_rejected")
@ports("http-binary-cache-store.cc", "HttpBinaryCacheStore.constructConfigWithParams")
@ports("http-binary-cache-store.cc", "HttpBinaryCacheStore.constructConfigWithParamsAndUrlWithParams")
@ports("local-binary-cache-store.cc", "LocalBinaryCacheStore.storeDir_relativePath_rejected")
@ports("s3-binary-cache-store.cc", "S3BinaryCacheStore.storageClassConfiguration")
@pytest.mark.parametrize(
    "url",
    [
        "ssh://localhost?store=/my/store",
        "ssh://localhost?store=my/store",
        "ssh://me@localhost:2222?remote-program=foo%20bar",
        "local-overlay://?root=/foo/bar",
        "/foo/bar?upper-layer=/some/upper",
        "ssh-ng://localhost?store=/my/store",
        "ssh-ng://localhost?store=my/store",
        "mounted-ssh-ng://localhost?store=/my/store",
        "local?store=/my/store",
        "local?store=nix/store",
        "local?store=",
        "local?state=/my/state",
        "unix:///tmp/socket?store=/my/store",
        "unix:///tmp/socket?store=nix/store",
        "unix:///tmp/socket?max-connections=1",
        "daemon?max-connections=1",
        "auto",
        "auto?state=/my/state",
        "https://example.com?store=my/store",
        "https://foo.bar.baz/a/b/?compression=xz",
        "https://foo.bar.baz/a/b?some-param=some-value&compression=xz",
        "file:///foo/bar/baz?store=my/store",
        "s3://test-bucket/?storage-class=GLACIER",
    ],
)
def test_the_daemon_configures_what_pynixd_does_not_read(url: str) -> None:
    """Each case's store as Nix configures it, because pynixd opens none and the daemon parses the URL."""
    assert spec_for(url) is None


# ── URLs pynixd reads ──────────────────────────────────────────────────────────────────────────────────────────


@ports("http-binary-cache-store.cc", "HttpBinaryCacheStore.storeDir_absolutePath")
@ports("local-binary-cache-store.cc", "LocalBinaryCacheStore.storeDir_absolutePath")
@pytest.mark.parametrize("url", ["https://example.com?store=/my/store", "file:///foo/bar/baz?store=/my/store"])
def test_a_cache_takes_the_store_directory_it_names(url: str) -> None:
    spec = spec_for(url)
    assert isinstance(spec, HTTPBinaryCacheSpec | LocalBinaryCacheSpec)
    assert spec.store_dir == "/my/store"


@ports(
    "http-binary-cache-store.cc",
    "HttpBinaryCacheStore.constructConfig",
    "HttpBinaryCacheStore.constructConfigNoTrailingSlash",
)
@pytest.mark.parametrize(
    ("url", "cache_uri"),
    [("http://foo.bar.baz", "http://foo.bar.baz"), ("https://foo.bar.baz/a/b/", "https://foo.bar.baz/a/b")],
)
def test_a_cache_reads_files_under_its_url(url: str, cache_uri: str) -> None:
    """Nix drops a trailing slash from `cacheUri` and joins a file with one; pynixd keeps one at the end."""
    spec = spec_for(url)
    assert isinstance(spec, HTTPBinaryCacheSpec)
    assert HTTPBinaryCacheStore(spec).url + "nix-cache-info" == f"{cache_uri}/nix-cache-info"


@ports("local-binary-cache-store.cc", "LocalBinaryCacheStore.constructConfig")
def test_a_local_cache_reads_its_directory() -> None:
    spec = spec_for("file:///foo/bar/baz")
    assert isinstance(spec, LocalBinaryCacheSpec)
    assert spec.path == Path("/foo/bar/baz")


@ports("local-store.cc", "LocalStore.constructConfig_rootQueryParam", "LocalStore.constructConfig_rootPath")
@pytest.mark.parametrize("url", ["local?root=/foo/bar", "/foo/bar"])
def test_a_local_store_opens_at_its_root(url: str) -> None:
    spec = spec_for(url)
    assert isinstance(spec, LocalStoreSubstituterSpec)
    assert spec.store_path == Path("/foo/bar")


@ports("uds-remote-store.cc", "UDSRemoteStore.constructConfig")
def test_a_unix_store_opens_its_socket() -> None:
    spec = spec_for("unix:///tmp/socket")
    assert isinstance(spec, ExternalUnixStoreSpec)
    assert spec.socket_path == Path("/tmp/socket")


@ports("ssh-store.cc", "SSHStore.constructConfig")
def test_an_ssh_ng_store_reads_its_authority_and_program() -> None:
    """The render halves have no counterpart (`NO_RENDER`)."""
    spec = spec_for("ssh-ng://me@localhost:2222?remote-program=foo%20bar")
    assert isinstance(spec, SSHSubprocessStoreSpec)
    assert (spec.username, spec.host, spec.port) == ("me", "localhost", 2222)
    assert spec.remote_command == ["foo", "bar", "--stdio"]


@ports("s3-binary-cache-store.cc", "S3BinaryCacheStore.constructConfig", "S3BinaryCacheStore.defaultSettings")
@ports("s3-binary-cache-store.cc", "S3BinaryCacheStore.storageClassDefault")
def test_an_s3_cache_takes_nixs_defaults() -> None:
    """`region` us-east-1 and `scheme` https: the URL the cache reads from (`s3-url.cc:111`)."""
    spec = spec_for("s3://test-bucket")
    assert isinstance(spec, S3BinaryCacheSpec)
    assert (spec.bucket, spec.region, spec.scheme, spec.endpoint, spec.profile) == (
        "test-bucket",
        None,
        None,
        None,
        None,
    )
    assert spec.url() == "https://test-bucket.s3.us-east-1.amazonaws.com/"


@ports("s3-binary-cache-store.cc", "S3BinaryCacheStore.constructConfigWithRegion")
@ports("s3-binary-cache-store.cc", "S3BinaryCacheStore.s3StoreConfigPreservesParameters")
@ports("s3-binary-cache-store.cc", "S3BinaryCacheStore.parameterFiltering")
def test_an_s3_cache_reads_its_parameters() -> None:
    spec = spec_for("s3://my-bucket?region=eu-west-1&endpoint=minio.local&want-mass-query=true&priority=10")
    assert isinstance(spec, S3BinaryCacheSpec)
    assert (spec.region, spec.endpoint, spec.want_mass_query, spec.priority) == ("eu-west-1", "minio.local", True, 10)


@ports("s3-binary-cache-store.cc", "S3BinaryCacheStore.s3SchemeRegistration")
def test_s3_is_its_own_scheme() -> None:
    assert SCHEMES["s3"] is not SCHEMES["https"]


# ── Canonicalisation ───────────────────────────────────────────────────────────────────────────────────────────


def assert_canonical(path: Path) -> None:
    """`assertCanonicalPermissions` (`local-store.cc`)."""
    st = os.lstat(path)
    assert st.st_mtime == 1
    mode = stat.S_IMODE(st.st_mode)
    if stat.S_ISREG(st.st_mode):
        assert mode in {0o555, 0o444}
    elif stat.S_ISDIR(st.st_mode):
        assert mode == 0o555
        for child in path.iterdir():
            assert_canonical(child)
    else:
        assert stat.S_ISLNK(st.st_mode)
        assert mode == 0o777


def restored(source: Path, dest: Path) -> Path:
    restore_path(dest, io.BytesIO(b"".join(dump_path(source))).read)
    canonicalise(dest)
    return dest


@ports("local-store.cc", "LocalStoreCanonicalisationTest.flatFitsInMemory", "LocalStoreCanonicalisationTest.simpleNar")
@pytest.mark.parametrize("shape", ["flat", "tree"])
def test_an_added_path_is_canonical(shape: str, tmp_path: Path) -> None:
    """`addToStoreFromDump` restores the NAR and canonicalises it. Nix runs each case under four hash algorithms,
    which choose the address only: pynixd's canonicalisation reads no hash."""
    source = tmp_path / "source"
    if shape == "flat":
        source.write_text("very simple file")
    else:
        (source / "dir").mkdir(parents=True)
        for directory, text in ((source, "test"), (source / "dir", "test 2")):
            (directory / "regular").write_text(text)
            (directory / "executable").write_text(text)
            (directory / "executable").chmod(0o755)
        (source / "symlink").symlink_to("some target")
        (source / "dir" / "symlink").symlink_to("..")
    try:
        assert_canonical(restored(source, tmp_path / "added"))
    finally:
        for at, dirs, _ in os.walk(tmp_path / "added"):
            for d in dirs:
                os.chmod(os.path.join(at, d), 0o755)
        if (tmp_path / "added").is_dir():
            (tmp_path / "added").chmod(0o755)


# ── The path info the store answers, after each write ─────────────────────────────────────────────────────────────
#
# `LocalStorePathInfoCacheTest` (`local-store.cc:236`) holds Nix's in-process cache to its database. pynixd's
# engine reads the database each time, and its cache sits in the store above it (`Store.path_info_cache`), which
# forgets a path when the engine calls `on_change`. Each case holds the engine to the database, as a fresh engine on
# the same store reads it, and holds `on_change` to every write that changed a path.

DUMMY_PATH = "/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-foo"
MISSING = "/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-missing"
SIG1 = Signature("key1:" + "A" * 86 + "==")
SIG2 = Signature("key2:" + "A" * 86 + "==")
ENGINE_CONFIG: dict[str, Any] = {
    name: {"value": value}
    for name, value in {
        "require-sigs": False,
        "trusted-public-keys": [],
        "secret-key-files": [],
        "auto-optimise-store": False,
        "fsync-store-paths": False,
        "fsync-metadata": False,
        "experimental-features": [],
    }.items()
}


async def engine_config() -> dict[str, Any]:
    return ENGINE_CONFIG


@asynccontextmanager
async def engine_at(root: Path, changed: list[str] | None = None) -> AsyncIterator[StoreEngine]:
    """A store engine on the store at *root*; each path it reports changed goes to *changed*."""
    layout = StoreLayout.chroot(root)
    big_lock = await anyio.to_thread.run_sync(open_local_store, layout, {}, "2.34.0")
    sink = changed if changed is not None else []
    try:
        engine = StoreEngine(
            layout, writes=True, read_config=engine_config, on_change=lambda p: sink.append(str(p)), name="test"
        )
        async with await LocalStoreDB.open(layout) as engine.db:
            yield engine
    finally:
        os.close(big_lock)


def make_info(
    path: str, *, references: frozenset[str] = frozenset(), sigs: frozenset[Signature] = frozenset()
) -> ValidPathInfo:
    """`makeInfo` of the fixture: `Hash::dummy`, a NAR size of 1."""
    return ValidPathInfo(
        path=StorePath(path),
        info=UnkeyedValidPathInfo(
            nar_hash=NARHash(hash="0" * 64),
            references={StorePath(r) for r in references},
            registration_time=Time(ts=0),
            nar_size=1,
            ultimate=False,
            sigs=set(sigs),
            ca=WireContentAddress(value=""),
        ),
    )


@ports("local-store.cc", "LocalStorePathInfoCacheTest.rollbackLeavesNoCachedHit")
async def test_a_refused_registration_leaves_the_path_invalid(tmp_path: Path) -> None:
    changed: list[str] = []
    async with engine_at(tmp_path, changed) as engine:
        with pytest.raises(RegistrationError, match="is not valid"):
            await engine.register_valid_paths([make_info(DUMMY_PATH, references=frozenset({MISSING}))])
        async with engine_at(tmp_path) as fresh:
            assert not await fresh.is_valid_path(DUMMY_PATH)
        assert not await engine.is_valid_path(DUMMY_PATH)
        assert await engine.query_path_info(DUMMY_PATH) is None
    assert changed == []


@ports("local-store.cc", "LocalStorePathInfoCacheTest.registrationClearsCachedMiss")
async def test_a_path_another_process_registered_registers_again(tmp_path: Path) -> None:
    changed: list[str] = []
    async with engine_at(tmp_path, changed) as engine:
        assert await engine.query_path_info(DUMMY_PATH) is None
        async with engine_at(tmp_path) as other:
            await other.register_valid_paths([make_info(DUMMY_PATH)])
        await engine.register_valid_paths([make_info(DUMMY_PATH)])
        assert await engine.is_valid_path(DUMMY_PATH)
    assert changed == [DUMMY_PATH]


@ports("local-store.cc", "LocalStorePathInfoCacheTest.cachedInfoMatchesDatabase")
async def test_the_registration_time_is_the_one_the_database_holds(tmp_path: Path) -> None:
    async with engine_at(tmp_path) as engine:
        await engine.register_valid_paths([make_info(DUMMY_PATH)])
        ours = await engine.query_path_info(DUMMY_PATH)
        async with engine_at(tmp_path) as fresh:
            theirs = await fresh.query_path_info(DUMMY_PATH)
    assert ours is not None
    assert theirs is not None
    assert ours.info.registration_time == theirs.info.registration_time
    assert ours.info.registration_time.ts > 0


@ports("local-store.cc", "LocalStorePathInfoCacheTest.signatureUpdatesAreVisible")
async def test_each_signature_write_is_read_back(tmp_path: Path) -> None:
    changed: list[str] = []
    async with engine_at(tmp_path, changed) as engine:

        async def sigs() -> set[Signature]:
            info = await engine.query_path_info(DUMMY_PATH)
            assert info is not None
            return set(info.info.sigs)

        await engine.register_valid_paths([make_info(DUMMY_PATH)])
        assert await sigs() == set()
        await engine.register_valid_paths([make_info(DUMMY_PATH, sigs=frozenset({SIG1}))])
        assert await sigs() == {SIG1}
        await engine.add_signatures(DUMMY_PATH, [SIG2])
        assert await sigs() == {SIG1, SIG2}
    assert changed == [DUMMY_PATH] * 3


@ports("local-store.cc", "LocalStorePathInfoCacheTest.addSignaturesToInvalidPath")
async def test_signing_an_invalid_path_is_refused(tmp_path: Path) -> None:
    """Nix throws `InvalidPath`; Nix before it dereferenced a null pointer (the NIX-DEFECT of `add_signatures`)."""
    changed: list[str] = []
    async with engine_at(tmp_path, changed) as engine:
        with pytest.raises(RegistrationError, match="it is not a valid store path"):
            await engine.add_signatures(DUMMY_PATH, [])
        assert not await engine.is_valid_path(DUMMY_PATH)
    assert changed == []


# ── Permanent roots ────────────────────────────────────────────────────────────────────────────────────────────
#
# `LocalStoreGcRootTest` (`local-store.cc:320`): `addPermRoot` after its temporary root, which is `add_perm_root`.


@ports("local-store.cc", "LocalStoreGcRootTest.addPermRootReplacesRoot")
def test_a_permanent_root_replaces_the_root_it_finds(tmp_path: Path) -> None:
    """Like `result` from `nix-build`, which a second build replaces."""
    gc_root = str(tmp_path / "result")
    bar = "/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-bar"
    add_perm_root(DUMMY_PATH, gc_root, Path("/nix/store"), tmp_path / "state")
    add_perm_root(bar, gc_root, Path("/nix/store"), tmp_path / "state")
    assert os.readlink(gc_root) == bar


@ports("local-store.cc", "LocalStoreGcRootTest.addPermRootKeepsOtherFiles")
def test_a_permanent_root_keeps_a_file_that_is_no_root(tmp_path: Path) -> None:
    gc_root = tmp_path / "result"
    gc_root.write_text("not a root")
    with pytest.raises(RootError, match="already exists"):
        add_perm_root(DUMMY_PATH, str(gc_root), Path("/nix/store"), tmp_path / "state")
    assert gc_root.read_text() == "not a root"
