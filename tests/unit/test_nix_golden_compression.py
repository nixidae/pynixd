"""NAR compression against `src/libutil-tests/compression.cc` (nixidae/nixidae#1693).

`makeDecompressionSink` is `binary_cache.open_codec`, which reads a cache's NAR, and `makeCompressionSink` is
`s3_upload.compressor`, which writes one. pynixd compresses with none, xz and zstd (`NarCompression`); it reads every
name Nix reads except the five only libarchive decodes.
"""

from __future__ import annotations

import bz2
import io
import lzma

import brotli
import lz4.frame
import pytest
import zstandard as zstd

from pynixd.exceptions import CacheFault
from pynixd.store.binary_cache import COMPRESSIONS, NAR_PIECE, open_codec, parse_narinfo
from pynixd.store.s3_upload import compressor
from tests._conftest.nix_golden import unaccounted

SOURCE = "libutil-tests/compression.cc"

PORTED = {
    "compress.noneMethodDoesNothingToTheInput",
    "CompressionDecompressionTest.roundtrip",
    "CompressionDecompressionTest.empty",
    "CompressionDecompressionTest.invalidDecompression",
    "CompressionDecompressionTest.roundtripsWithSourceAndSink",
    "decompress.decompressNoneCompressed",
    "decompress.decompressZstdCompressedParallel",
    "decompress.decompressZstdMultiFrameLargeInput",
    "compress.zstdExactFrameBoundary",
    "makeCompressionSink.noneSinkDoesNothingToInput",
}

NOT_PORTED: dict[str, str] = {}

DATA: dict[str, str | None] = {}

DUMMY = b"slfja;sljfklsa;jfklsjfkl;sdjfkl;sadjfkl;sdjf;lsdfjsadlf"

COMPRESS = {
    "none": lambda data: data,
    "xz": lzma.compress,
    "bzip2": bz2.compress,
    "br": brotli.compress,
    "zstd": lambda data: zstd.ZstdCompressor().compress(data),
    "lzma": lambda data: lzma.compress(data, format=lzma.FORMAT_ALONE),
    "lz4": lz4.frame.compress,
}
"""Every name pynixd reads, compressed by the library that writes it."""

LIBARCHIVE_ONLY = sorted(COMPRESSIONS - COMPRESS.keys() - {"gzip"})


def test_every_case_is_ported_or_has_a_reason() -> None:
    missing, stale = unaccounted(SOURCE, PORTED, NOT_PORTED)
    assert missing == []
    assert stale == [], "an entry names no case of the pinned Nix"


def decompress(compression: str, data: bytes) -> bytes:
    codec = open_codec(compression, io.BufferedReader(io.BytesIO(data)))  # type: ignore[arg-type]  # a BytesIO reads as a file does
    try:
        pieces = []
        while piece := codec.read(NAR_PIECE):
            pieces.append(piece)
        return b"".join(pieces)
    finally:
        codec.close()


def compress_with_pynixd(compression: str, data: bytes) -> bytes:
    sink = compressor(compression)  # type: ignore[arg-type]  # the test passes each name of `NarCompression`
    return sink.compress(data) + sink.flush()


@pytest.mark.parametrize("compression", ["none", "xz", "zstd"])
def test_what_pynixd_compresses_it_reads_back(compression: str) -> None:
    assert decompress(compression, compress_with_pynixd(compression, DUMMY)) == DUMMY
    assert decompress(compression, compress_with_pynixd(compression, b"")) == b""
    if compression != "none":
        assert compress_with_pynixd(compression, b"") != b""


def test_none_leaves_the_input_alone() -> None:
    assert compress_with_pynixd("none", b"this-is-a-test") == b"this-is-a-test"
    assert decompress("none", DUMMY) == DUMMY


@pytest.mark.parametrize("compression", sorted(COMPRESS))
def test_each_compression_reads_back(compression: str) -> None:
    assert decompress(compression, COMPRESS[compression](DUMMY)) == DUMMY
    assert decompress(compression, COMPRESS[compression](b"")) == b""


@pytest.mark.parametrize("compression", sorted(set(COMPRESS) - {"none"}))
def test_invalid_data_is_refused(compression: str) -> None:
    with pytest.raises(Exception):  # noqa: B017, PT011 -- each library raises its own error, as Nix's `CompressionError` covers them all
        decompress(compression, b"this is a string that does not qualify as valid compressed data")


def frames(data: bytes, size: int) -> bytes:
    """`ZstdMultiFrameCompressionSink`: one independent frame for each *size* bytes."""
    return b"".join(zstd.ZstdCompressor().compress(data[i : i + size]) for i in range(0, len(data), size))


def test_zstd_reads_every_frame() -> None:
    assert decompress("zstd", frames(DUMMY, 8)) == DUMMY
    big = bytearray(b"x" * (20 * 1024 * 1024))
    big[::997] = b"y" * len(big[::997])
    assert decompress("zstd", frames(bytes(big), 16 * 1024 * 1024)) == big


def test_pynixd_writes_one_zstd_frame() -> None:
    data = b"z" * (16 * 1024 * 1024)
    compressed = compress_with_pynixd("zstd", data)
    assert zstd.ZstdDecompressor().stream_reader(io.BytesIO(compressed), read_across_frames=False).read() == data


def test_brotli_comes_out_in_pieces() -> None:
    """A small Brotli stream that expands far is read a piece at a time, as `pull` needs."""
    big = b"\0" * (4 * NAR_PIECE)
    codec = open_codec("br", io.BufferedReader(io.BytesIO(brotli.compress(big))))  # type: ignore[arg-type]  # a BytesIO reads as a file does
    sizes = []
    while piece := codec.read(NAR_PIECE):
        sizes.append(len(piece))
    assert sum(sizes) == len(big)
    assert max(sizes) <= NAR_PIECE


def test_a_truncated_brotli_stream_is_refused() -> None:
    with pytest.raises(EOFError):
        decompress("br", brotli.compress(DUMMY * 100)[:-4])


@pytest.mark.parametrize("compression", LIBARCHIVE_ONLY)
def test_a_compression_only_libarchive_reads_is_refused_by_name(compression: str) -> None:
    with pytest.raises(CacheFault, match=compression):
        open_codec(compression, io.BufferedReader(io.BytesIO(b"")))  # type: ignore[arg-type]  # a BytesIO reads as a file does


NARINFO = """StorePath: /nix/store/00000000000000000000000000000001-a
URL: nar/a.nar
NarHash: sha256:0000000000000000000000000000000000000000000000000000
NarSize: 8
References: \n"""
"""As `NarInfo::to_string` writes it (`nar-info.cc:130`): `References: ` with its space, even when empty. Without the
space, Nix reads the next line as the value (`nar-info.cc:47`)."""


@pytest.mark.parametrize(
    ("line", "expected"), [("", "bzip2"), ("Compression: \n", "bzip2"), ("Compression: br\n", "br")]
)
def test_a_narinfo_names_its_compression(line: str, expected: str) -> None:
    info = parse_narinfo(NARINFO + line, None, "/nix/store")
    assert info is not None
    assert info.compression == expected


def test_a_narinfo_with_an_unknown_compression_is_corrupt() -> None:
    """`nar-info.cc:60`: "invalid Compression"."""
    assert parse_narinfo(NARINFO + "Compression: snappy\n", None, "/nix/store") is None
