"""`StoreFS` mounted over an in-memory source: what a signed path shows, that an unsigned one stays hidden, and that
a NAR whose hash does not check gives EIO.

Needs `/dev/fuse` and a setuid `fusermount3`, which a build sandbox lacks.
"""

from __future__ import annotations

import errno
import hashlib
import json
from pathlib import Path
from typing import TYPE_CHECKING, Final

import anyio
import pytest

from pynixd_fuse import mounted
from pynixd_fuse.fs import StoreFS
from pynixd_fuse.source import STORE_DIR
from pynixd_store.nar_fs import dump_path
from pynixd_store.nar_info import NarInfo, parse_nar_info
from pynixd_store.signing import PublicKey, SecretKey, sign_path_info
from pynixd_store.utils import nix32_encode

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator

pytestmark = [
    pytest.mark.anyio,
    pytest.mark.skipif(not Path("/dev/fuse").exists(), reason="no /dev/fuse"),
]

KEY: Final = SecretKey.generate("test-1")
OTHER_KEY: Final = SecretKey.generate("test-1")
SIGNED: Final = "1" * 32 + "-demo"
FORGED: Final = "2" * 32 + "-forged"
DAMAGED: Final = "3" * 32 + "-damaged"
LISTING: Final = json.dumps(
    {
        "version": 1,
        "root": {
            "type": "directory",
            "entries": {
                "bin": {"type": "directory", "entries": {"demo": {"type": "regular", "executable": True, "size": 5}}},
                "lib": {"type": "symlink", "target": "bin"},
            },
        },
    }
).encode()


def _nar(at: Path) -> bytes:
    (at / "bin").mkdir(parents=True)
    (at / "bin" / "demo").write_bytes(b"hello")
    (at / "bin" / "demo").chmod(0o755)
    (at / "lib").symlink_to("bin")
    return b"".join(dump_path(at))


def _narinfo(base_name: str, key: SecretKey, nar: bytes) -> NarInfo:
    text = (
        f"StorePath: {STORE_DIR}/{base_name}\nURL: nar/{base_name}.nar\nCompression: none\n"
        f"NarHash: sha256:{nix32_encode(hashlib.sha256(nar).digest())}\nNarSize: {len(nar)}\nReferences: \n"
    )
    unsigned = parse_nar_info(text, STORE_DIR, "test")
    return parse_nar_info(f"{text}Sig: {sign_path_info(key, unsigned.path_info())}\n", STORE_DIR, "test")


class Memory:
    """Serves one NAR for every path; DAMAGED's narinfo is signed, and its NAR has one byte flipped."""

    store_dir = STORE_DIR

    def __init__(self, nar: bytes) -> None:
        self._nar = nar
        self.infos = {
            SIGNED[:32]: _narinfo(SIGNED, KEY, nar),
            FORGED[:32]: _narinfo(FORGED, OTHER_KEY, nar),
            DAMAGED[:32]: _narinfo(DAMAGED, KEY, nar),
        }
        self.fetches = 0
        self.nar_fetches = 0
        self.break_next = False
        """Whether the next NAR stream fails halfway, as a dropped connection does."""

    async def nar_info(self, hash_part: str) -> NarInfo | None:
        self.fetches += 1
        return self.infos.get(hash_part)

    async def listing(self, info: NarInfo) -> bytes | None:
        return LISTING

    async def nar(self, info: NarInfo) -> AsyncGenerator[bytes]:
        self.nar_fetches += 1
        nar = self._nar
        if info.path.name == DAMAGED:
            at = nar.index(b"hello")
            nar = nar[:at] + b"j" + nar[at + 1 :]
        broken, self.break_next = self.break_next, False
        for at in range(0, len(nar), 64):
            await anyio.lowlevel.checkpoint()
            if broken and at >= len(nar) // 2:
                raise ConnectionResetError("the cache went away")
            yield nar[at : at + 64]


@pytest.fixture
def anyio_backend() -> tuple[str, dict[str, bool]]:
    return ("asyncio", {"use_uvloop": True})


@pytest.fixture
def source(tmp_path: Path) -> Memory:
    return Memory(_nar(tmp_path / "tree"))


@pytest.fixture
async def store(tmp_path: Path, source: Memory) -> AsyncIterator[anyio.Path]:
    (tmp_path / "mnt").mkdir()
    (tmp_path / "cache").mkdir()
    fs = StoreFS(source, {"test-1": _public(KEY)}, tmp_path / "cache")
    try:
        async with mounted(fs, tmp_path / "mnt", ["ro"]):
            yield anyio.Path(tmp_path / "mnt")
    finally:
        fs.close()


async def test_signed_path_shows_its_tree(store: anyio.Path, source: Memory) -> None:
    path = store / SIGNED
    assert sorted([p.name async for p in path.iterdir()]) == ["bin", "lib"]
    demo = await (path / "bin" / "demo").stat()
    assert demo.st_size == 5
    assert demo.st_mode & 0o777 == 0o555
    assert await (path / "lib").is_symlink()
    assert [p.name async for p in store.iterdir()] == []
    assert (source.fetches, source.nar_fetches) == (1, 0)


async def test_reads_come_from_the_verified_nar(store: anyio.Path, source: Memory) -> None:
    path = store / SIGNED
    assert await (path / "lib").readlink() == anyio.Path("bin")
    async with anyio.create_task_group() as tg:
        for _ in range(8):
            tg.start_soon((path / "bin" / "demo").read_bytes)
    assert await (path / "lib" / "demo").read_bytes() == b"hello"
    assert source.nar_fetches == 1


async def test_a_damaged_nar_is_eio_and_the_mount_survives(store: anyio.Path, source: Memory) -> None:
    for _ in range(2):
        with pytest.raises(OSError) as raised:
            await (store / DAMAGED / "bin" / "demo").read_bytes()
        assert raised.value.errno == errno.EIO
    assert source.nar_fetches == 1
    assert await (store / SIGNED / "bin" / "demo").read_bytes() == b"hello"


async def test_a_failed_download_is_tried_again(store: anyio.Path, source: Memory) -> None:
    source.break_next = True
    demo = store / SIGNED / "bin" / "demo"
    with pytest.raises(OSError) as raised:
        await demo.read_bytes()
    assert raised.value.errno == errno.EIO
    assert await demo.read_bytes() == b"hello"
    assert source.nar_fetches == 2


async def test_unsigned_and_unknown_paths_are_absent(store: anyio.Path) -> None:
    for name in (FORGED, "4" * 32 + "-missing", "not-a-store-path"):
        with pytest.raises(FileNotFoundError) as raised:
            await (store / name).stat()
        assert raised.value.errno == errno.ENOENT


def _public(key: SecretKey) -> PublicKey:
    return PublicKey.parse(key.public_key_string())
