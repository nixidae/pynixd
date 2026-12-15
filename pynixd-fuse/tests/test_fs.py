"""`StoreFS` mounted over an in-memory source: what a signed path shows, that an unsigned one stays hidden, that a
NAR whose hash does not check gives EIO, and how each failure of the source is retried or answered.

Needs `/dev/fuse` and a setuid `fusermount3`, which a build sandbox lacks.
"""

from __future__ import annotations

import collections
import contextlib
import ctypes
import errno
import hashlib
import json
import os
import stat
import threading
from pathlib import Path
from typing import TYPE_CHECKING, Final

import anyio
import pyfuse3
import pytest

import pynixd_fuse.fs
from pynixd_fuse import mounted
from pynixd_fuse.fs import StoreFS, _Path
from pynixd_fuse.nar_cache import CACHE_BYTES
from pynixd_fuse.negative import Misses
from pynixd_fuse.retry import Retry
from pynixd_fuse.source import STORE_DIR, SourceFault
from pynixd_fuse.tree import Node, parse_listing
from pynixd_store.nar_fs import dump_path
from pynixd_store.nar_info import NarInfo, parse_nar_info
from pynixd_store.signing import PublicKey, SecretKey, sign_path_info
from pynixd_store.utils import nix32_encode

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator, Sequence

pytestmark = [
    pytest.mark.anyio,
    pytest.mark.skipif(not Path("/dev/fuse").exists(), reason="no /dev/fuse"),
]

KEY: Final = SecretKey.generate("test-1")
OTHER_KEY: Final = SecretKey.generate("test-1")
SIGNED: Final = "1" * 32 + "-demo"
FORGED: Final = "2" * 32 + "-forged"
DAMAGED: Final = "3" * 32 + "-damaged"
SECOND: Final = "5" * 32 + "-second"
MISSING: Final = "4" * 32 + "-missing"
FAST: Final = Retry(delay=0.001, rate_limited_delay=0.001)
LISTING: Final = json.dumps(
    {
        "version": 1,
        "root": {
            "type": "directory",
            "entries": {
                "bin": {"type": "directory", "entries": {"demo": {"type": "regular", "executable": True, "size": 5}}},
                "doc": {"type": "regular", "size": 0},
                "empty": {"type": "directory", "entries": {}},
                "lib": {"type": "symlink", "target": "bin"},
            },
        },
    }
).encode()


def _nar(at: Path, contents: bytes = b"hello") -> bytes:
    (at / "bin").mkdir(parents=True)
    (at / "bin" / "demo").write_bytes(contents)
    (at / "bin" / "demo").chmod(0o755)
    (at / "doc").write_bytes(b"")
    (at / "empty").mkdir()
    (at / "lib").symlink_to("bin")
    return b"".join(dump_path(at))


def _narinfo(base_name: str, key: SecretKey, nar: bytes, references: tuple[str, ...] = ()) -> NarInfo:
    text = (
        f"StorePath: {STORE_DIR}/{base_name}\nURL: nar/{base_name}.nar\nCompression: none\n"
        f"NarHash: sha256:{nix32_encode(hashlib.sha256(nar).digest())}\nNarSize: {len(nar)}\n"
        f"References: {' '.join(references)}\n"
    )
    unsigned = parse_nar_info(text, STORE_DIR, "test")
    return parse_nar_info(f"{text}Sig: {sign_path_info(key, unsigned.path_info())}\n", STORE_DIR, "test")


def _transient(status: int | None = 503) -> SourceFault:
    return SourceFault(f"HTTP {status}", transient=True, status=status)


def _permanent() -> SourceFault:
    return SourceFault("HTTP 403", transient=False, status=403)


class Memory:
    """Serves one NAR for every path; DAMAGED's narinfo is signed, and its NAR has one byte flipped.

    `faults[op]` scripts the next calls of *op* (`nar_info`, `listing`, `nar`): each takes the first fault left.
    A NAR fault cuts the stream halfway, as a dropped connection does. `stall`, set, holds every NAR stream
    halfway until it is cleared.
    """

    store_dir = STORE_DIR

    def __init__(self, nar: bytes, second: bytes) -> None:
        self._nar = nar
        self._second = second
        self.infos = {
            SIGNED[:32]: _narinfo(SIGNED, KEY, nar, (SIGNED, SECOND, MISSING)),
            FORGED[:32]: _narinfo(FORGED, OTHER_KEY, nar),
            DAMAGED[:32]: _narinfo(DAMAGED, KEY, nar),
            SECOND[:32]: _narinfo(SECOND, KEY, second),
        }
        self.calls: collections.Counter[str] = collections.Counter()
        self.faults: dict[str, list[Exception]] = collections.defaultdict(list)
        self.stalled = anyio.Event()
        self.stall = False
        self.streamed = anyio.Event()
        """Set when a NAR stream ends."""
        self.failed = anyio.Event()
        """Set when a NAR stream raises its fault."""

    def _take(self, op: str) -> Exception | None:
        self.calls[op] += 1
        return self.faults[op].pop(0) if self.faults[op] else None

    async def nar_info(self, hash_part: str) -> NarInfo | None:
        if fault := self._take("nar_info"):
            raise fault
        return self.infos.get(hash_part)

    async def listing(self, info: NarInfo) -> bytes | None:
        if fault := self._take("listing"):
            raise fault
        return LISTING

    async def nar(self, info: NarInfo) -> AsyncGenerator[bytes]:
        fault = self._take("nar")
        nar = self._second if info.path.name == SECOND else self._nar
        if info.path.name == DAMAGED:
            at = nar.index(b"hello")
            nar = nar[:at] + b"j" + nar[at + 1 :]
        for at in range(0, len(nar), 64):
            await anyio.lowlevel.checkpoint()
            if at >= len(nar) // 2:
                if fault is not None:
                    self.failed.set()
                    raise fault
                if self.stall:
                    self.stalled.set()
                    await anyio.sleep_forever()
            yield nar[at : at + 64]
        self.streamed.set()


@pytest.fixture
def source(tmp_path: Path) -> Memory:
    return Memory(_nar(tmp_path / "tree"), _nar(tmp_path / "second", b"world"))


@pytest.fixture
def cache(tmp_path: Path) -> Path:
    (tmp_path / "cache").mkdir(mode=0o700)
    return tmp_path / "cache"


@contextlib.asynccontextmanager
async def _view(
    at: Path,
    source: Memory,
    cache: Path,
    misses: Misses | None = None,
    cache_bytes: int = CACHE_BYTES,
    *,
    prefetch: bool = False,
) -> AsyncIterator[anyio.Path]:
    """A view that downloads nothing on its own unless asked, so each test counts only what it asks for."""
    at.mkdir(exist_ok=True)
    fs = StoreFS(source, {"test-1": _public(KEY)}, cache, FAST, misses, cache_bytes=cache_bytes, prefetch=prefetch)
    async with fs, mounted(fs, at, ["ro"]):
        yield anyio.Path(at)


@pytest.fixture
async def store(tmp_path: Path, source: Memory, cache: Path) -> AsyncIterator[anyio.Path]:
    async with _view(tmp_path / "mnt", source, cache) as mnt:
        yield mnt


async def _eio(path: anyio.Path) -> None:
    with pytest.raises(OSError) as raised:
        await path.read_bytes()
    assert raised.value.errno == errno.EIO


async def test_signed_path_shows_its_tree(store: anyio.Path, source: Memory) -> None:
    path = store / SIGNED
    assert [p.name async for p in path.iterdir()] == ["bin", "doc", "empty", "lib"]
    demo = await (path / "bin" / "demo").stat()
    assert demo.st_size == 5
    assert demo.st_mode & 0o777 == 0o555
    assert await (path / "lib").is_symlink()
    assert [p.name async for p in store.iterdir()] == []
    assert (source.calls["nar_info"], source.calls["nar"]) == (1, 0)


@pytest.mark.parametrize(
    ("entry", "mode", "size"),
    [
        ("", stat.S_IFDIR | 0o555, 0),
        ("bin", stat.S_IFDIR | 0o555, 0),
        ("empty", stat.S_IFDIR | 0o555, 0),
        ("bin/demo", stat.S_IFREG | 0o555, 5),
        ("doc", stat.S_IFREG | 0o444, 0),
        ("lib", stat.S_IFLNK | 0o777, 3),
    ],
)
async def test_an_entry_shows_what_nix_writes(store: anyio.Path, entry: str, mode: int, size: int) -> None:
    """The NAR's type, executable bit and size; Nix's canonical mtime and owner; no time or link the NAR lacks."""
    st = await (store / SIGNED / entry).lstat()
    assert (st.st_mode, st.st_size) == (mode, size)
    assert (st.st_uid, st.st_gid, st.st_nlink) == (0, 0, 1)
    assert st.st_mtime_ns == st.st_atime_ns == st.st_ctime_ns == 1_000_000_000
    assert await anyio.to_thread.run_sync(lambda: os.listxattr(store / SIGNED / entry, follow_symlinks=False)) == []
    with pytest.raises(OSError) as raised:
        await anyio.to_thread.run_sync(lambda: os.getxattr(store / SIGNED / entry, "user.x", follow_symlinks=False))
    assert raised.value.errno == errno.ENODATA


async def test_a_directory_lists_dot_entries(store: anyio.Path) -> None:
    """`.` and `..` name the directory and its parent, as on any filesystem; the store directory lists only them."""
    path = store / SIGNED
    assert await anyio.to_thread.run_sync(_raw_entries, store) == [(b".", 1), (b"..", 1)]
    top = (await path.stat()).st_ino
    bin_ = (await (path / "bin").stat()).st_ino
    assert (await anyio.to_thread.run_sync(_raw_entries, path))[:2] == [(b".", top), (b"..", 1)]
    assert (await anyio.to_thread.run_sync(_raw_entries, path / "bin"))[:2] == [(b".", bin_), (b"..", top)]


async def test_a_listing_resumes_where_the_reader_stopped(
    tmp_path: Path, source: Memory, cache: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A reader's buffer holds two entries here, so the kernel asks again from each offset; closing the directory
    leaves no listing behind."""
    reply = pyfuse3.readdir_reply
    # Keyed by the token itself, which keeps it alive: a freed token's id can come back.
    taken: collections.Counter[pyfuse3.ReaddirToken] = collections.Counter()

    def two_at_a_time(token: pyfuse3.ReaddirToken, name: bytes, attrs: pyfuse3.EntryAttributes, offset: int) -> bool:
        if taken[token] == 2:
            return False
        taken[token] += 1
        return reply(token, name, attrs, offset)

    monkeypatch.setattr(pyfuse3, "readdir_reply", two_at_a_time)
    at = tmp_path / "mnt"
    at.mkdir()
    fs = _Watched(source, cache)
    async with fs, mounted(fs, at, ["ro"]):
        entries = await anyio.to_thread.run_sync(_raw_entries, anyio.Path(at / SIGNED))
        assert [name for name, _ in entries] == [b".", b"..", b"bin", b"doc", b"empty", b"lib"]
        assert len(taken) == 3
        # The kernel sends the release without waiting for it.
        with anyio.fail_after(10):
            await fs.released.wait()
        assert fs._listings == {}


async def test_statfs_reports_a_read_only_view(store: anyio.Path) -> None:
    await (store / SIGNED).stat()
    st = await anyio.to_thread.run_sync(os.statvfs, store)
    assert st.f_flag & os.ST_RDONLY
    assert (st.f_namemax, st.f_bavail, st.f_ffree) == (255, 0, 0)
    assert st.f_files > 0


async def test_reads_come_from_the_verified_nar(store: anyio.Path, source: Memory) -> None:
    path = store / SIGNED
    assert await (path / "lib").readlink() == anyio.Path("bin")
    async with anyio.create_task_group() as tg:
        for _ in range(8):
            tg.start_soon((path / "bin" / "demo").read_bytes)
    assert await (path / "lib" / "demo").read_bytes() == b"hello"
    assert source.calls["nar"] == 1


async def test_a_damaged_nar_is_eio_for_good(store: anyio.Path, source: Memory) -> None:
    for _ in range(2):
        await _eio(store / DAMAGED / "bin" / "demo")
    assert source.calls["nar"] == 1
    assert await (store / SIGNED / "bin" / "demo").read_bytes() == b"hello"


async def test_unsigned_and_unknown_paths_are_absent(store: anyio.Path) -> None:
    for name in (FORGED, "4" * 32 + "-missing", "not-a-store-path"):
        with pytest.raises(FileNotFoundError) as raised:
            await (store / name).stat()
        assert raised.value.errno == errno.ENOENT


async def test_a_missing_path_is_asked_for_once(store: anyio.Path, source: Memory) -> None:
    missing = store / ("4" * 32 + "-missing")
    for _ in range(3):
        assert not await missing.exists()
    assert not await (store / SIGNED / "nothing").exists()
    assert source.calls["nar_info"] == 2


async def _beside_a_held_lookup(store: anyio.Path, monkeypatch: pytest.MonkeyPatch, other: anyio.Path) -> list[str]:
    """Look up *other* while SIGNED's lookup waits in its listing's parse: the order the two finish in."""
    entered, released = threading.Event(), threading.Event()
    order: list[str] = []

    def held(listing: bytes) -> tuple[Node, ...]:
        entered.set()
        if not released.wait(5):
            order.append("timed out")
        order.append("parsed")
        return parse_listing(listing)

    monkeypatch.setattr(pynixd_fuse.fs, "parse_listing", held)
    async with anyio.create_task_group() as tg:
        tg.start_soon((store / SIGNED).stat)
        await anyio.to_thread.run_sync(entered.wait, 5)
        assert not await other.exists()
        order.append("answered")
        released.set()
    return order


async def test_a_listing_parses_off_the_loop(store: anyio.Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A path with a large listing does not hold other requests while its listing parses."""
    await (store / SECOND).stat()
    assert await _beside_a_held_lookup(store, monkeypatch, store / SECOND / "nothing") == ["answered", "parsed"]


async def test_lookups_in_the_store_directory_run_at_once(store: anyio.Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The kernel sends a second lookup in the store directory while the first waits: `enable_parallel_dirops`."""
    assert await _beside_a_held_lookup(store, monkeypatch, store / "not-a-store-path") == ["answered", "parsed"]


async def test_without_a_ttl_a_missing_path_is_asked_for_each_time(tmp_path: Path, source: Memory, cache: Path) -> None:
    async with _view(tmp_path / "mnt", source, cache, Misses(ttl=0)) as mnt:
        for _ in range(3):
            assert not await (mnt / ("4" * 32 + "-missing")).exists()
    assert source.calls["nar_info"] == 3


async def test_a_lookup_starts_the_download(tmp_path: Path, source: Memory, cache: Path) -> None:
    async with _view(tmp_path / "mnt", source, cache, prefetch=True) as mnt:
        await (mnt / SIGNED).stat()
        with anyio.fail_after(10):
            await source.streamed.wait()
        await anyio.wait_all_tasks_blocked()
        assert source.calls["nar"] == 1
        assert await (mnt / SIGNED / "bin" / "demo").read_bytes() == b"hello"
        assert source.calls["nar"] == 1
        # SIGNED refers to SECOND and MISSING: the view looks up neither on its own.
        assert source.calls["nar_info"] == 1


async def test_a_prefetch_evicts_nothing(tmp_path: Path, source: Memory, cache: Path) -> None:
    one = source.infos[SIGNED[:32]].nar_size
    async with _view(tmp_path / "mnt", source, cache, cache_bytes=one, prefetch=True) as mnt:
        assert await (mnt / SIGNED / "bin" / "demo").read_bytes() == b"hello"
        await (mnt / SECOND).stat()
        await anyio.wait_all_tasks_blocked()
    assert source.calls["nar"] == 1
    (file,) = cache.glob("*.nar")
    assert b"hello" in file.read_bytes()


@pytest.mark.parametrize("fault", [_permanent(), RuntimeError("a bug")], ids=["fault", "bug"])
async def test_a_failed_prefetch_leaves_the_view_serving(
    tmp_path: Path, source: Memory, cache: Path, fault: Exception
) -> None:
    """The view goes on serving and leaves cleanly: leaving waits for every prefetch, so an escaped bug fails here."""
    source.faults["nar"] = [fault]
    async with _view(tmp_path / "mnt", source, cache, prefetch=True) as mnt:
        await (mnt / SIGNED).stat()
        with anyio.fail_after(10):
            await source.failed.wait()
        assert (await (mnt / SIGNED / "bin").stat()).st_mode & stat.S_IFDIR
    assert source.calls["nar"] == 1
    async with _view(tmp_path / "mnt", source, cache) as mnt:
        assert await (mnt / SIGNED / "bin" / "demo").read_bytes() == b"hello"
    assert source.calls["nar"] == 2


async def test_a_new_view_reads_the_cache_without_a_download(tmp_path: Path, source: Memory, cache: Path) -> None:
    for _ in range(2):
        async with _view(tmp_path / "mnt", source, cache) as mnt:
            assert await (mnt / SIGNED / "lib").readlink() == anyio.Path("bin")
            assert await (mnt / SIGNED / "bin" / "demo").read_bytes() == b"hello"
    assert source.calls["nar"] == 1


async def test_a_damaged_cache_file_is_downloaded_again(tmp_path: Path, source: Memory, cache: Path) -> None:
    async with _view(tmp_path / "mnt", source, cache) as mnt:
        assert await (mnt / SIGNED / "bin" / "demo").read_bytes() == b"hello"
    (file,) = cache.glob("*.nar")
    file.chmod(0o644)
    file.write_bytes(file.read_bytes().replace(b"hello", b"jello"))
    async with _view(tmp_path / "mnt", source, cache) as mnt:
        assert await (mnt / SIGNED / "bin" / "demo").read_bytes() == b"hello"
    assert source.calls["nar"] == 2
    assert b"hello" in file.read_bytes()


async def test_a_file_swapped_in_after_the_check_is_not_served(store: anyio.Path, source: Memory, cache: Path) -> None:
    """A file put in a checked NAR's place by name has another identity: the view checks the NAR again."""
    demo = store / SIGNED / "bin" / "demo"
    await (store / SIGNED / "lib").readlink()
    (file,) = cache.glob("*.nar")
    forged = cache / "forged"
    forged.write_bytes(file.read_bytes().replace(b"hello", b"jello"))
    forged.replace(file)
    assert await demo.read_bytes() == b"hello"
    assert source.calls["nar"] == 2


async def test_the_cache_keeps_to_its_budget(tmp_path: Path, source: Memory, cache: Path) -> None:
    one = source.infos[SIGNED[:32]].nar_size
    async with _view(tmp_path / "mnt", source, cache, cache_bytes=one) as mnt:
        assert await (mnt / SIGNED / "bin" / "demo").read_bytes() == b"hello"
        assert await (mnt / SECOND / "bin" / "demo").read_bytes() == b"world"
        assert len(list(cache.glob("*.nar"))) == 1
        assert await (mnt / SIGNED / "bin" / "demo").read_bytes() == b"hello"
    assert source.calls["nar"] == 3


@pytest.mark.parametrize("op", ["nar_info", "listing", "nar"])
@pytest.mark.parametrize("status", [None, 429, 503])
async def test_a_transient_fault_is_retried(store: anyio.Path, source: Memory, op: str, status: int | None) -> None:
    source.faults[op] = [_transient(status), _transient(status)]
    assert await (store / SIGNED / "bin" / "demo").read_bytes() == b"hello"
    assert source.calls[op] == 3


@pytest.mark.parametrize("op", ["nar_info", "listing", "nar"])
async def test_a_permanent_fault_is_eio_at_once_and_asked_again_later(
    store: anyio.Path, source: Memory, op: str
) -> None:
    source.faults[op] = [_permanent()]
    await _eio(store / SIGNED / "bin" / "demo")
    assert source.calls[op] == 1
    assert await (store / SIGNED / "bin" / "demo").read_bytes() == b"hello"
    assert source.calls[op] == 2


@pytest.mark.parametrize("op", ["nar_info", "nar"])
async def test_retries_run_out_as_eio_not_absence(store: anyio.Path, source: Memory, op: str) -> None:
    """A cache that fails is EIO: ENOENT would tell a build the path does not exist."""
    source.faults[op] = [_transient() for _ in range(FAST.attempts)]
    await _eio(store / SIGNED / "bin" / "demo")
    assert source.calls[op] == FAST.attempts
    assert await (store / SIGNED / "bin" / "demo").read_bytes() == b"hello"


async def test_an_unwritable_cache_is_eio(store: anyio.Path, source: Memory, cache: Path) -> None:
    cache.chmod(0o500)
    try:
        await _eio(store / SIGNED / "bin" / "demo")
        assert source.calls["nar"] == 0
    finally:
        cache.chmod(0o700)
    assert await (store / SIGNED / "bin" / "demo").read_bytes() == b"hello"


class _Watched(StoreFS):
    """A view that tells a test when the kernel's `forget` arrives, and when the view drops a path."""

    def __init__(self, source: Memory, cache: Path) -> None:
        super().__init__(source, {"test-1": _public(KEY)}, cache, FAST, prefetch=False)
        self.forgot = anyio.Event()
        self.dropped = anyio.Event()
        self.released = anyio.Event()

    async def releasedir(self, fh: pyfuse3.FileHandleT) -> None:
        await super().releasedir(fh)
        self.released.set()

    async def forget(self, inode_list: Sequence[tuple[pyfuse3.InodeT, int]]) -> None:
        await super().forget(inode_list)
        self.forgot.set()

    def _drop(self, path: _Path) -> None:
        super()._drop(path)
        self.dropped.set()


async def _invalidate(parent: int, name: str) -> None:
    """Make the kernel drop *name*'s entry, and with it the inode, which it then forgets."""
    await anyio.to_thread.run_sync(pyfuse3.invalidate_entry, parent, name.encode(), 0)


async def test_a_forgotten_path_leaves_nothing_behind(tmp_path: Path, source: Memory, cache: Path) -> None:
    at = anyio.Path(tmp_path / "mnt")
    await at.mkdir()
    fs = _Watched(source, cache)
    async with fs, mounted(fs, Path(at), ["ro"]):
        top = (await (at / SIGNED).stat()).st_ino
        bin_ = (await (at / SIGNED / "bin").stat()).st_ino
        assert await (at / SIGNED / "bin" / "demo").read_bytes() == b"hello"
        await anyio.to_thread.run_sync(_raw_entries, at / SIGNED)
        await _invalidate(bin_, "demo")
        for name in ("bin", "doc", "empty", "lib"):
            await _invalidate(top, name)
        await _invalidate(pyfuse3.ROOT_INODE, SIGNED)
        with anyio.fail_after(10):
            await fs.dropped.wait()
        assert (fs._by_name, fs._paths, fs._bases, fs._lookups, fs._nars) == ({}, [], [], {}, {})
        # Asked again, the path comes back under new inodes, and its NAR from the disk cache.
        assert (await (at / SIGNED).stat()).st_ino != top
        assert await (at / SIGNED / "bin" / "demo").read_bytes() == b"hello"
        assert (source.calls["nar_info"], source.calls["nar"]) == (2, 1)


async def test_a_listed_entry_holds_its_path(tmp_path: Path, source: Memory, cache: Path) -> None:
    """Each entry a listing gives the kernel is a lookup: forgetting one of them keeps the rest of the path."""
    at = anyio.Path(tmp_path / "mnt")
    await at.mkdir()
    fs = _Watched(source, cache)
    async with fs, mounted(fs, Path(at), ["ro"]):
        top = (await (at / SIGNED).stat()).st_ino
        await anyio.to_thread.run_sync(_raw_entries, at / SIGNED)
        await _invalidate(top, "doc")
        with anyio.fail_after(10):
            await fs.forgot.wait()
        assert not fs.dropped.is_set()
        assert await (at / SIGNED / "lib").readlink() == anyio.Path("bin")


async def test_unmount_during_a_download_ends_the_reader(tmp_path: Path, source: Memory, cache: Path) -> None:
    """A reader that waits on a download the mount abandons gets an error, not a hang."""
    (tmp_path / "mnt").mkdir()
    source.stall = True
    fs = StoreFS(source, {"test-1": _public(KEY)}, cache, FAST)
    failures: list[int | None] = []

    async def read() -> None:
        try:
            await (anyio.Path(tmp_path / "mnt") / SIGNED / "bin" / "demo").read_bytes()
        except OSError as e:
            failures.append(e.errno)

    with anyio.fail_after(30):
        async with fs, anyio.create_task_group() as tg, mounted(fs, tmp_path / "mnt", ["ro"]):
            tg.start_soon(read)
            await source.stalled.wait()
    assert len(failures) == 1
    assert failures[0] in {errno.ENOTCONN, errno.ECONNABORTED, errno.EIO}
    assert [p.name for p in cache.iterdir()] == []


class _Dirent(ctypes.Structure):
    """glibc's `struct dirent` on a 64-bit Linux."""

    _fields_ = (
        ("d_ino", ctypes.c_uint64),
        ("d_off", ctypes.c_int64),
        ("d_reclen", ctypes.c_ushort),
        ("d_type", ctypes.c_ubyte),
        ("d_name", ctypes.c_char * 256),
    )


_LIBC: Final = ctypes.CDLL(None, use_errno=True)
_LIBC.opendir.restype = ctypes.c_void_p
_LIBC.opendir.argtypes = [ctypes.c_char_p]
_LIBC.readdir.restype = ctypes.POINTER(_Dirent)
_LIBC.readdir.argtypes = [ctypes.c_void_p]
_LIBC.closedir.argtypes = [ctypes.c_void_p]


MAX_ENTRIES: Final = 1000


def _raw_entries(path: anyio.Path) -> list[tuple[bytes, int]]:
    """Each entry `readdir` gives, `.` and `..` included, which `os.scandir` hides. Blocking."""
    handle = _LIBC.opendir(os.fsencode(path))
    if not handle:
        raise OSError(ctypes.get_errno(), str(path))
    try:
        entries = []
        while entry := _LIBC.readdir(handle):
            entries.append((entry.contents.d_name, entry.contents.d_ino))
            # A listing that resumes at the wrong offset never ends.
            if len(entries) > MAX_ENTRIES:
                raise AssertionError(f"{path} lists more than {MAX_ENTRIES} entries: {entries[-4:]}")
        return entries
    finally:
        _LIBC.closedir(handle)


def _public(key: SecretKey) -> PublicKey:
    return PublicKey.parse(key.public_key_string())
