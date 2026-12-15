"""NAR compression against `src/libutil-tests/compression.cc` (nixidae/nixidae#1693).

`makeDecompressionSink` is `binary_cache.open_codec`, which reads a cache's NAR, and `makeCompressionSink` is
`s3_upload.compressor`, which writes one. pynixd compresses with none, xz and zstd (`NarCompression`); it reads every
name Nix reads except the five only libarchive decodes.
"""

from __future__ import annotations

import bz2
import io
import lzma
import random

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
    "CompressionDecompressionTest.emptyInputDecompressesToEmpty",
    "CompressionDecompressionTest.truncatedInputIsRejected",
    "decompress.brotliWaitsForInputUntilFinish",
    "CompressionDecompressionTest.compressionSource",
}

COROUTINE = (
    "Nix's codecs run as coroutines (`sinkToSource`, `sourceToSink`), which a dropped one unwinds with "
    "`forced_unwind`; pynixd's codecs are plain objects that a dropped reference frees"
)

NOT_PORTED: dict[str, str] = {
    "DecompressionSink.abandonCoroutine": COROUTINE,
    "CompressionSink.abandonedCompressionSource": COROUTINE,
    "CompressionDecompressionTest.failingSink": (
        "a compression sink whose next sink fails as a full disk does; pynixd's compressor (`s3_upload.compressor`) "
        "returns bytes to its caller and writes to no sink"
    ),
}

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


@pytest.mark.parametrize("compression", sorted(COMPRESS))
def test_an_empty_input_is_an_empty_stream(compression: str) -> None:
    """`emptyInputDecompressesToEmpty` (`compression.cc:59`): no bytes at all, not a stream cut before its start."""
    assert decompress(compression, b"") == b""


@pytest.mark.parametrize("compression", sorted(set(COMPRESS) - {"none"}))
def test_a_truncated_stream_is_refused(compression: str) -> None:
    """`truncatedInputIsRejected` (`compression.cc:69`): the first byte, half, all but the last."""
    compressed = COMPRESS[compression](b"hello world")
    for size in (1, len(compressed) // 2, len(compressed) - 1):
        with pytest.raises(EOFError):
            decompress(compression, compressed[:size])


class OneByte:
    """A raw stream that gives one byte for each read, as Nix's case feeds the sink one byte at a time."""

    def __init__(self, data: bytes) -> None:
        self._data = data

    def read(self, size: int = -1, /) -> bytes:
        piece, self._data = self._data[:1], self._data[1:]
        return piece

    def peek(self, size: int = 0, /) -> bytes:
        return self._data[:1]

    def close(self) -> None:
        pass


def test_brotli_waits_for_the_end_of_the_input() -> None:
    """`brotliWaitsForInputUntilFinish` (`compression.cc:92`): each prefix decodes with no error until the input
    ends; a prefix short of the whole stream is refused there, and the whole stream gives the input."""
    compressed = brotli.compress(b"hello world")
    for size in range(1, len(compressed) + 1):
        codec = open_codec("br", OneByte(compressed[:size]))  # type: ignore[arg-type]  # reads as a file does
        if size < len(compressed):
            with pytest.raises(EOFError):
                while codec.read(NAR_PIECE):
                    pass
        else:
            assert codec.read() == b"hello world"


@pytest.mark.parametrize("compression", ["none", "xz", "zstd"])
def test_a_compressor_fed_one_byte_at_a_time_writes_the_stream(compression: str) -> None:
    """`compressionSource` (`compression.cc:172`): 1 MiB of a seeded generator's bytes, one at a time."""
    data = random.Random(13).randbytes(1024 * 1024)
    sink = compressor(compression)  # type: ignore[arg-type]  # the test passes each name of `NarCompression`
    out = b"".join(sink.compress(data[i : i + 1]) for i in range(len(data))) + sink.flush()
    assert out
    assert decompress(compression, out) == data


@pytest.mark.parametrize("read", [0, 1])
@pytest.mark.parametrize("compression", sorted(COMPRESS))
def test_closing_a_codec_closes_the_cache_object(compression: str, read: int) -> None:
    """Not left to the garbage collector: a traceback that holds the codec holds the file open too."""
    raw = io.BufferedReader(io.BytesIO(COMPRESS[compression](DUMMY)))
    codec = open_codec(compression, raw)  # type: ignore[arg-type]  # a BytesIO reads as a file does
    if read:
        codec.read(read)
    codec.close()
    assert raw.closed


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
