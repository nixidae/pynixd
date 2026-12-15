"""`Verifier` over NARs `dump_path` writes: what it accepts, and each way a cache can lie about a signed path."""

from __future__ import annotations

import bz2
import dataclasses
import hashlib
import io
import json
import lzma
from typing import TYPE_CHECKING, Final

import pytest
import zstandard

from pynixd_fuse.source import STORE_DIR
from pynixd_fuse.tree import Kind, Node, parse_listing
from pynixd_fuse.verify import NarRefused, Verifier
from pynixd_store.nar_fs import dump_path
from pynixd_store.nar_info import NarInfo, parse_nar_info
from pynixd_store.utils import nix32_encode

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

BASE: Final = "1" * 32 + "-demo"
SINGLE_FILE_OFFSET: Final = 96
"""Counted by hand: the magic, `(`, `type`, `regular`, `contents` and the size, each padded to 8 bytes."""

LISTING: Final = {
    "version": 1,
    "root": {
        "type": "directory",
        "entries": {
            "bin": {"type": "directory", "entries": {"demo": {"type": "regular", "executable": True, "size": 5}}},
            "empty": {"type": "regular", "size": 0},
            "lib": {"type": "symlink", "target": "bin"},
        },
    },
}


def _tree(at: Path) -> bytes:
    (at / "bin").mkdir(parents=True)
    (at / "bin" / "demo").write_bytes(b"hello")
    (at / "bin" / "demo").chmod(0o755)
    (at / "empty").write_bytes(b"")
    (at / "lib").symlink_to("bin")
    return b"".join(dump_path(at))


def _info(nar: bytes, compression: str = "none", *, nar_hash: bytes | None = None, size: int | None = None) -> NarInfo:
    digest = nix32_encode(nar_hash if nar_hash is not None else hashlib.sha256(nar).digest())
    text = (
        f"StorePath: {STORE_DIR}/{BASE}\nURL: nar/x.nar\nCompression: {compression}\n"
        f"NarHash: sha256:{digest}\nNarSize: {len(nar) if size is None else size}\nReferences: \n"
    )
    return parse_nar_info(text, STORE_DIR, "test")


def _verify(info: NarInfo, data: bytes, listing: object = LISTING, piece: int = 7) -> tuple[tuple[Node, ...], bytes]:
    out = io.BytesIO()
    verifier = Verifier(info, out)
    for at in range(0, len(data), piece):
        verifier.feed(data[at : at + piece])
    nodes = verifier.finish(parse_listing(json.dumps(listing).encode()))
    return nodes, out.getvalue()


def _compress(nar: bytes, compression: str) -> bytes:
    match compression:
        case "xz":
            return lzma.compress(nar)
        case "bzip2":
            return bz2.compress(nar)
        case "zstd":
            # Two frames, as Nix's `ZstdMultiFrameCompressionSink` writes a large NAR.
            half = len(nar) // 2
            c = zstandard.ZstdCompressor()
            return c.compress(nar[:half]) + c.compress(nar[half:])
        case _:
            return nar


@pytest.mark.parametrize("compression", ["none", "xz", "bzip2", "zstd"])
def test_accepts_the_signed_nar(tmp_path: Path, compression: str) -> None:
    nar = _tree(tmp_path / "t")
    nodes, written = _verify(_info(nar, compression), _compress(nar, compression))
    assert written == nar
    demo = nodes[2]
    assert (demo.kind, demo.size, demo.executable) == (Kind.REGULAR, 5, True)
    assert demo.nar_offset is not None
    assert nar[demo.nar_offset : demo.nar_offset + 5] == b"hello"
    assert nodes[4] == Node(Kind.SYMLINK, size=3, target=b"bin")


def test_a_single_file_starts_where_nix_says(tmp_path: Path) -> None:
    (tmp_path / "f").write_bytes(b"abc")
    nar = b"".join(dump_path(tmp_path / "f"))
    listing = {"version": 1, "root": {"type": "regular", "size": 3, "narOffset": SINGLE_FILE_OFFSET}}
    nodes, _ = _verify(_info(nar), nar, listing)
    assert nodes[0].nar_offset == SINGLE_FILE_OFFSET


def _flip(data: bytes, at: int) -> bytes:
    return data[:at] + bytes([data[at] ^ 1]) + data[at + 1 :]


@pytest.mark.parametrize(
    "change",
    [
        pytest.param(lambda nar: _flip(nar, nar.index(b"hello")), id="flipped-content-byte"),
        pytest.param(lambda nar: nar[:-8], id="truncated"),
        pytest.param(lambda nar: nar + b"\0" * 8, id="trailing-data"),
    ],
)
def test_refuses_a_nar_that_is_not_the_signed_one(tmp_path: Path, change: Callable[[bytes], bytes]) -> None:
    nar = _tree(tmp_path / "t")
    with pytest.raises(NarRefused):
        _verify(_info(nar), change(nar))


@pytest.mark.parametrize("compression", ["none", "xz", "bzip2", "zstd"])
def test_refuses_output_past_the_signed_size(compression: str) -> None:
    bomb = b"\0" * (64 * 1024 * 1024)
    with pytest.raises(NarRefused, match="past its size"):
        _verify(_info(bomb, compression, size=64), _compress(bomb, compression), piece=1 << 20)


def test_refuses_data_after_the_compressed_stream(tmp_path: Path) -> None:
    nar = _tree(tmp_path / "t")
    with pytest.raises(NarRefused):
        _verify(_info(nar, "xz"), lzma.compress(nar) + b"junk")


def test_refuses_a_compression_it_cannot_read(tmp_path: Path) -> None:
    nar = _tree(tmp_path / "t")
    with pytest.raises(NarRefused, match="lz4"):
        _verify(_info(nar, "lz4"), nar)


def _entry(listing: dict[str, object], *names: str) -> dict[str, object]:
    node = listing["root"]
    for name in names:
        assert isinstance(node, dict)
        node = node["entries"][name]
    assert isinstance(node, dict)
    return node


@pytest.mark.parametrize(
    ("names", "field", "value"),
    [
        (("bin", "demo"), "narOffset", 8),
        (("bin", "demo"), "size", 6),
        (("bin", "demo"), "executable", False),
        (("lib",), "target", "etc"),
    ],
)
def test_refuses_a_listing_that_lies(tmp_path: Path, names: tuple[str, ...], field: str, value: object) -> None:
    nar = _tree(tmp_path / "t")
    listing = json.loads(json.dumps(LISTING))
    _entry(listing, *names)[field] = value
    with pytest.raises(NarRefused, match="listing"):
        _verify(_info(nar), nar, listing)


def test_the_listing_may_leave_out_offsets(tmp_path: Path) -> None:
    nar = _tree(tmp_path / "t")
    nodes, _ = _verify(_info(nar), nar)
    listed = parse_listing(json.dumps(LISTING).encode())
    assert listed[2] == dataclasses.replace(nodes[2], nar_offset=None)
