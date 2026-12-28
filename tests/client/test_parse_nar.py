"""NAR: pynixd's `restore_path` against Nix's `restorePath`, and `NarDepth` against `copyNAR` (nixidae/nixidae#1709).

A client's `AddToStoreNar` and `AddMultipleToStore` reach `restore_path`, so both sides must accept a stream or both
refuse it, in the same words, and an accepted one must unpack to the same tree and leave the same bytes unread. Each
side's tree is packed again through Nix's `dumpPath` and compared as bytes. The end of the stream compares by verdict:
Nix's words for it are those of the source it reads.

`NarDepth` finds where a NAR from a daemon ends, and does not check it. On every stream Nix accepts, it must find the
end Nix's `copyNAR` finds.
"""

from __future__ import annotations

import re
import struct
import tempfile
from pathlib import Path

import huggorm  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
import pytest
from huggorm.errors import NixError  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
from hypothesis import example, given, strategies as st

from pynixd.nar import nar_size
from pynixd_store.nar_fs import MAX_DEPTH, ArchiveEnded, ArchiveError, restore_path
from tests.client.parsers import ANSI, EXTENDED, STANDARD, Accepted, Refused, every_lane

ENDED = "<end of the stream>"
_NIX_ENDED = "the Source ended"
"""What huggorm's `Source` raises when `read` answers no bytes."""


def _frame(token: bytes) -> bytes:
    return struct.pack("<Q", len(token)) + token + b"\0" * (-len(token) % 8)


def nar_of(tokens: list[bytes]) -> bytes:
    return b"".join(_frame(token) for token in tokens)


_NAMES = [b"a", b"b", b"A", b"B", b"", b".", b"..", b"a/b", b"a\0", b"\xff", b"x" * 255, b"x" * 256, b")", b"("]
"""Names in Nix's order and out of it, each name Nix refuses, the longest name and one byte past it, and a tag."""
_TARGETS = [b"a", b"", b"a\0b", b"/x", b"x" * 4095, b"x" * 4096, b"("]
_TAGS = [
    *(b"(", b")", b"type", b"regular", b"directory", b"symlink", b"entry", b"name", b"node", b"target"),
    *(b"contents", b"executable", b"", b"x" * 32, b"x" * 33, b"nix-archive-1"),
]
"""What a mutation puts in place of a token: every word of the format, the longest tag and one byte past it."""


@st.composite
def _node(draw: st.DrawFn, depth: int = 0) -> list[bytes]:
    kind = draw(st.sampled_from(["regular", "symlink", "directory"] if depth < 3 else ["regular", "symlink"]))
    out = [b"(", b"type", kind.encode()]
    if kind == "regular":
        if draw(st.booleans()):
            out += [b"executable", b""]
        out += [b"contents", draw(st.binary(max_size=20))]
    elif kind == "symlink":
        out += [b"target", draw(st.sampled_from(_TARGETS))]
    else:
        names = draw(st.lists(st.sampled_from(_NAMES), max_size=3))
        if draw(st.booleans()):
            names = sorted(set(names))
        for name in names:
            out += [b"entry", b"(", b"name", name, b"node", *draw(_node(depth + 1)), b")"]
    out.append(b")")
    return out


@st.composite
def nars(draw: st.DrawFn) -> bytes:
    """A NAR with up to two tokens changed, then cut short, one byte changed, or bytes after it."""
    tokens = [b"nix-archive-1", *draw(_node())]
    for _ in range(draw(st.integers(0, 2))):
        at = draw(st.integers(0, len(tokens)))
        edit = draw(st.sampled_from(("insert", "delete", "replace")))
        tokens[at : at + (edit != "insert")] = [] if edit == "delete" else [draw(st.sampled_from(_TAGS))]
    data = nar_of(tokens)
    raw = draw(st.integers(0, 5))
    if raw == 0:
        data = data[: draw(st.integers(0, len(data)))]
    elif raw == 1 and data:
        at = draw(st.integers(0, len(data) - 1))
        data = data[:at] + bytes([draw(st.integers(0, 255))]) + data[at + 1 :]
    elif raw == 2:
        data += draw(st.binary(min_size=1, max_size=9))
    return data


def nested(depth: int) -> bytes:
    """A file below *depth* directories."""
    tokens = [b"nix-archive-1"]
    for _ in range(depth):
        tokens += [b"(", b"type", b"directory", b"entry", b"(", b"name", b"d", b"node"]
    tokens += [b"(", b"type", b"regular", b"contents", b"", b")"]
    tokens += [b")", b")", b")"] * depth
    return nar_of(tokens)


class _Give(huggorm.Source):  # type: ignore[misc]  # huggorm is untyped in the type gate
    def __init__(self, data: bytes) -> None:
        super().__init__()
        self.data = data

    def read(self, n: int) -> bytes:
        # Any attribute of a subclass of the untyped base reads as `Any`.
        out: bytes = self.data[:n]
        self.data = self.data[n:]
        return out


class _Collect(huggorm.Sink):  # type: ignore[misc]  # huggorm is untyped in the type gate
    def __init__(self) -> None:
        super().__init__()
        self.parts: list[bytes] = []

    def write(self, data: bytes) -> None:
        self.parts.append(data)


def _packed(path: Path) -> bytes:
    sink = _Collect()
    huggorm.dump_path(path, sink)
    return b"".join(sink.parts)


type Restored = tuple[bytes, int]
"""The tree, packed by Nix, and how many bytes were left unread."""


def _nix_words(error: NixError) -> str:
    # The words keep the stream's bytes, as pynixd's do; `text_of` gives up on bytes that are not UTF-8.
    words = ANSI.sub("", error.info.msg_bytes().decode(errors="surrogateescape"))
    return ENDED if words == _NIX_ENDED else words


def nix(data: bytes, into: Path) -> Accepted[Restored] | Refused:
    source = _Give(data)
    try:
        huggorm.restore_path(into, source)
    except NixError as error:
        return Refused(_nix_words(error))
    return Accepted((_packed(into), len(source.data)))


def pynixd(data: bytes, into: Path) -> Accepted[Restored] | Refused:
    left = [data]

    def read(n: int) -> bytes:
        out, left[0] = left[0][:n], left[0][n:]
        return out

    try:
        restore_path(into, read)
    except ArchiveEnded:
        return Refused(ENDED)
    except ArchiveError as error:
        return Refused(str(error))
    return Accepted((_packed(into), len(left[0])))


def _with_name(name: bytes) -> bytes:
    file = [b"(", b"type", b"regular", b"contents", b"", b")"]
    return nar_of(
        [b"nix-archive-1", b"(", b"type", b"directory", b"entry", b"(", b"name", name, b"node", *file, b")", b")"]
    )


def _gives_the_reason() -> bool:
    with tempfile.TemporaryDirectory() as tmp:
        refused = nix(_with_name(b""), Path(tmp) / "nix")
    return isinstance(refused, Refused) and refused.why.endswith("cannot be empty")


GIVES_THE_REASON = _gives_the_reason()
"""Whether this lane's Nix says why it refuses a file name, as master and pynixd do (`filename.cc:9`)."""
_REASON = re.compile(r"\A(bad archive: NAR contains invalid file name '.*'): cannot (?:be|contain) [^:]*\Z", re.DOTALL)


def _lane_words(ours: str) -> str:
    return ours if GIVES_THE_REASON else _REASON.sub(r"\1", ours)


def nix_end(data: bytes) -> int | None:
    """Where `copyNAR` ends, or `None` if it refuses *data*."""
    source = _Give(data)
    try:
        huggorm.copy_nar(source, _Collect())
    except NixError:
        return None
    return len(data) - len(source.data)


def compare(data: bytes) -> None:
    with tempfile.TemporaryDirectory() as tmp:
        ours, theirs = pynixd(data, Path(tmp) / "pynixd"), nix(data, Path(tmp) / "nix")
    assert ours == theirs
    if isinstance(ours, Refused) and isinstance(theirs, Refused):
        assert _lane_words(ours.why) == theirs.why
    end = nix_end(data)
    if end is not None:
        assert nar_size(data) == end


@STANDARD
@given(data=nars())
@example(data=b"")  # the end of the stream inside the magic string is no "doesn't look like a Nix archive"
@example(data=nested(MAX_DEPTH - 1))
@example(data=nested(MAX_DEPTH))
@example(data=nar_of([b"nix-archive-1", b"(", b"type", b"symlink", b"target", b"a", b"\xff"]))  # bytes in the words
def test_a_nar_reads_the_same_sample(data: bytes) -> None:
    compare(data)


@every_lane
@pytest.mark.parametrize("name", [b"", b".", b"..", b"a/b", b"a\0", b"/\0"])
def test_an_invalid_name_is_refused_the_same(name: bytes, run: str) -> None:
    compare(_with_name(name))


@pytest.mark.extended
@EXTENDED
@given(data=nars())
def test_a_nar_reads_the_same(data: bytes) -> None:
    compare(data)
