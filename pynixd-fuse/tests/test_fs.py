"""`StoreFS` mounted over an in-memory source: what a signed path shows, and that an unsigned one stays hidden.

Needs `/dev/fuse` and a setuid `fusermount3`, which a build sandbox lacks.
"""

from __future__ import annotations

import errno
import json
from pathlib import Path
from typing import Final

import anyio
import pytest

from pynixd_fuse import mounted
from pynixd_fuse.fs import StoreFS
from pynixd_fuse.source import STORE_DIR
from pynixd_store.nar_info import NarInfo, parse_nar_info
from pynixd_store.signing import PublicKey, SecretKey, sign_path_info

pytestmark = [
    pytest.mark.anyio,
    pytest.mark.skipif(not Path("/dev/fuse").exists(), reason="no /dev/fuse"),
]

KEY: Final = SecretKey.generate("test-1")
OTHER_KEY: Final = SecretKey.generate("test-1")
SIGNED: Final = "1" * 32 + "-demo"
FORGED: Final = "2" * 32 + "-forged"
LISTING: Final = json.dumps(
    {
        "version": 1,
        "root": {
            "type": "directory",
            "entries": {
                "bin": {
                    "type": "directory",
                    "entries": {"demo": {"type": "regular", "executable": True, "size": 5, "narOffset": 200}},
                },
                "lib": {"type": "symlink", "target": "bin"},
            },
        },
    }
).encode()


def _narinfo(base_name: str, key: SecretKey) -> NarInfo:
    text = (
        f"StorePath: {STORE_DIR}/{base_name}\nURL: nar/{base_name}.nar\nCompression: none\n"
        f"NarHash: sha256:{'0' * 52}\nNarSize: 1000\nReferences: \n"
    )
    unsigned = parse_nar_info(text, STORE_DIR, "test")
    return parse_nar_info(f"{text}Sig: {sign_path_info(key, unsigned.path_info())}\n", STORE_DIR, "test")


class Memory:
    store_dir = STORE_DIR

    def __init__(self) -> None:
        self.infos = {SIGNED[:32]: _narinfo(SIGNED, KEY), FORGED[:32]: _narinfo(FORGED, OTHER_KEY)}
        self.fetches = 0

    async def nar_info(self, hash_part: str) -> NarInfo | None:
        self.fetches += 1
        return self.infos.get(hash_part)

    async def listing(self, info: NarInfo) -> bytes | None:
        return LISTING


@pytest.fixture
def anyio_backend() -> tuple[str, dict[str, bool]]:
    return ("asyncio", {"use_uvloop": True})


async def test_signed_path_shows_its_tree(tmp_path: Path) -> None:
    store = anyio.Path(tmp_path)
    source = Memory()
    async with mounted(StoreFS(source, {"test-1": _public(KEY)}), tmp_path, ["ro"]):
        path = store / SIGNED
        assert sorted([p.name async for p in path.iterdir()]) == ["bin", "lib"]
        demo = await (path / "bin" / "demo").stat()
        assert demo.st_size == 5
        assert demo.st_mode & 0o777 == 0o555
        assert await (path / "lib").is_symlink()
        assert [p.name async for p in store.iterdir()] == []
        assert source.fetches == 1


async def test_unsigned_and_unknown_paths_are_absent(tmp_path: Path) -> None:
    store = anyio.Path(tmp_path)
    async with mounted(StoreFS(Memory(), {"test-1": _public(KEY)}), tmp_path, ["ro"]):
        for name in (FORGED, "3" * 32 + "-missing", "not-a-store-path"):
            with pytest.raises(FileNotFoundError) as raised:
                await (store / name).stat()
            assert raised.value.errno == errno.ENOENT


def _public(key: SecretKey) -> PublicKey:
    return PublicKey.parse(key.public_key_string())
