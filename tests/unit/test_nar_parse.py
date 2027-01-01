"""`nar_parse.NarParser`: the NAR grammar with no I/O. nixidae/nixidae#1843.

`restore_path` runs on it, so `test_nar_fs.py`, `test_nix_golden_archive.py` and `tests/client/test_parse_nar.py`
hold its grammar against Nix's. These hold what a caller that feeds it bytes relies on.
"""

from __future__ import annotations

import io
from typing import Final

import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from pynixd.nar import NarDirectory, NarDirectoryEntry, NarNode, NarRegular, NarSymlink, write_nar
from pynixd_store.nar_parse import (
    CHUNK,
    ArchiveEnded,
    ArchiveError,
    Contents,
    Directory,
    End,
    Entry,
    NarEvent,
    NarParser,
    Regular,
    Symlink,
    parse_nar,
)

BIG = bytes(range(256)) * 1024

_NAR = write_nar(
    NarDirectory(
        entries=[
            NarDirectoryEntry("big", NarRegular(BIG, executable=True)),
            NarDirectoryEntry("link", NarSymlink("big")),
            NarDirectoryEntry("sub", NarDirectory(entries=[NarDirectoryEntry("x", NarRegular(b"x"))])),
        ]
    )
)


def _feed(nar: bytes, piece: int) -> tuple[list[NarEvent], int]:
    """The entries of *nar* fed at most *piece* bytes at a time, and the bytes the parser took."""
    parser = NarParser()
    events: list[NarEvent] = []
    taken = 0
    while parser.wanted:
        data = nar[taken : taken + min(piece, parser.wanted)]
        taken += len(data)
        events.extend(parser.feed(data))
    return events, taken


def _merged(events: list[NarEvent]) -> list[NarEvent]:
    """*events* with each file's contents in one piece."""
    out: list[NarEvent] = []
    for event in events:
        if isinstance(event, Contents) and out and isinstance(out[-1], Contents):
            out[-1] = Contents(out[-1].data + event.data)
        else:
            out.append(event)
    return out


@pytest.mark.parametrize("piece", [1, 7, 4096, len(_NAR)])
def test_any_piece_size_gives_the_same_entries(piece: int) -> None:
    events, taken = _feed(_NAR, piece)
    assert taken == len(_NAR)
    assert _merged(events) == [
        Directory(),
        Entry(b"big"),
        Regular(executable=True, size=len(BIG)),
        Contents(BIG),
        End(),
        Entry(b"link"),
        Symlink(b"big"),
        End(),
        Entry(b"sub"),
        Directory(),
        Entry(b"x"),
        Regular(executable=False, size=1),
        Contents(b"x"),
        End(),
        End(),
        End(),
    ]
    assert all(len(e.data) <= CHUNK for e in events if isinstance(e, Contents))


@pytest.mark.parametrize("piece", [1, 7, 4096, len(_NAR)])
def test_a_file_says_where_its_contents_start(piece: int) -> None:
    """A feed carries many words, so the bytes fed so far do not locate a file: `Regular.offset` does. The FUSE
    view serves a file's reads from that offset in the NAR."""
    events, _ = _feed(_NAR, piece)
    merged = _merged(events)
    files = [(event, merged[i + 1]) for i, event in enumerate(merged) if isinstance(event, Regular)]
    assert [regular.size for regular, _ in files] == [len(BIG), 1]
    for regular, contents in files:
        assert isinstance(contents, Contents)
        assert _NAR[regular.offset : regular.offset + regular.size] == contents.data


def test_the_entries_before_an_error_come_first() -> None:
    """Nix reads one word at a time, so an error of the caller's own about an earlier entry, such as a case-hack
    collision, comes before a broken word later in the same feed."""
    nar = write_nar(NarDirectory(entries=[NarDirectoryEntry("a", NarRegular(b"a"))]))
    broken = nar[:-16] + nar[-16:].replace(b")", b"!")
    seen: list[NarEvent] = []
    with pytest.raises(ArchiveError, match="expected tag 'entry' or '\\)', got '!'"):
        seen.extend(parse_nar(io.BytesIO(broken).read))
    assert seen == [Directory(), Entry(b"a"), Regular(executable=False, size=1), Contents(b"a"), End()]


def test_it_takes_no_byte_past_the_end() -> None:
    _events, taken = _feed(_NAR + b"the next record", len(_NAR) + 15)
    assert taken == len(_NAR)


def test_the_end_of_the_stream_inside_the_nar_raises() -> None:
    parser = NarParser()
    parser.feed(_NAR[: parser.wanted])
    with pytest.raises(ArchiveEnded):
        parser.feed(b"")
    assert parser.wanted == 0


def test_it_refuses_more_than_it_wants() -> None:
    parser = NarParser()
    with pytest.raises(ValueError, match=f"takes {parser.wanted} bytes"):
        parser.feed(_NAR[: parser.wanted + 1])


def test_the_first_feed_is_the_shortest_nar() -> None:
    """The magic word, then `(` `type`, a kind and `)`: no valid NAR is shorter, so the first feed takes all of it."""
    shortest = write_nar(NarSymlink("x"))
    assert NarParser().wanted <= len(shortest)
    assert NarParser().wanted > 8


def _deepest() -> NarDirectory:
    """A directory at the deepest depth Nix reads (`narMaxDepth` less one)."""
    node = NarDirectory(entries=[])
    for _ in range(63):
        node = NarDirectory(entries=[NarDirectoryEntry("d", node)])
    return node


_SHAPES: dict[str, NarDirectory | NarRegular | NarSymlink] = {
    "empty file": NarRegular(b""),
    # Each length of padding a file's contents can take.
    **{f"file of {size} bytes": NarRegular(b"x" * size) for size in range(1, 9)},
    "executable": NarRegular(b"#!/bin/sh\n", executable=True),
    "empty executable": NarRegular(b"", executable=True),
    "symlink": NarSymlink("t"),
    "long symlink": NarSymlink("t" * 4095),
    "empty directory": NarDirectory(entries=[]),
    "long name": NarDirectory(entries=[NarDirectoryEntry("n" * 255, NarRegular(b""))]),
    "nested": NarDirectory(
        entries=[NarDirectoryEntry("a", NarDirectory(entries=[NarDirectoryEntry("b", NarDirectory(entries=[]))]))]
    ),
    "large file": NarRegular(bytes(range(256)) * 8192),
    "deepest": _deepest(),
}


@pytest.mark.parametrize("shape", sorted(_SHAPES))
def test_wanted_never_reaches_past_the_end(shape: str) -> None:
    """`wanted` is a lower bound on what the NAR still holds: fed all of it each time, the parser takes the NAR and
    not one byte of the record behind it."""
    nar = write_nar(_SHAPES[shape])
    events, taken = _feed(nar + b"\xff" * 4096, len(nar) + 4096)
    assert taken == len(nar)
    assert isinstance(events[-1], End)


_SMALL_SHAPES: Final = sorted(name for name, node in _SHAPES.items() if len(write_nar(node)) < 2048)


@pytest.mark.parametrize("shape", _SMALL_SHAPES)
def test_no_pause_reaches_past_the_end(shape: str) -> None:
    """The stream pauses at each byte in turn, so every step waits on top with each part of its word held.
    Full feeds and random feeds miss most of these states: a bound 8 too high on the file step alone took 8
    bytes of the next record only when an empty file ends the NAR and the stream pauses before `contents`."""
    nar = write_nar(_SHAPES[shape])
    stream = nar + b"\xff" * 64
    for pause in range(1, len(nar)):
        parser = NarParser()
        taken = 0
        while parser.wanted:
            limit = pause if taken < pause else len(stream)
            data = stream[taken : min(limit, taken + parser.wanted)]
            taken += len(data)
            parser.feed(data)
        assert taken == len(nar), f"paused at {pause}"


def test_a_directory_of_small_files_takes_a_few_feeds_per_file() -> None:
    """One feed per word cost 2.1 s of a 6 s restore of 56k files (nixidae/nixidae#1942); a feed carries many."""
    names = [f"{i:05}" for i in range(1000)]
    nar = write_nar(NarDirectory(entries=[NarDirectoryEntry(name, NarRegular(name.encode())) for name in names]))
    parser = NarParser()
    feeds = taken = 0
    while parser.wanted:
        data = nar[taken : taken + parser.wanted]
        taken += len(data)
        feeds += 1
        parser.feed(data)
    assert taken == len(nar)
    assert feeds <= 3 * len(names)


_names = st.text(alphabet="abz.-_~", min_size=1, max_size=12).filter(lambda name: name not in (".", ".."))
_leaves = st.one_of(
    st.builds(NarRegular, st.binary(max_size=300), st.booleans()),
    st.builds(NarSymlink, st.text(alphabet="ab/.", min_size=1, max_size=40)),
)


def _directory(entries: dict[str, NarNode]) -> NarDirectory:
    return NarDirectory(entries=[NarDirectoryEntry(name, node) for name, node in sorted(entries.items())])


def _directories(children: st.SearchStrategy[NarNode]) -> st.SearchStrategy[NarNode]:
    return st.dictionaries(_names, children, max_size=4).map(_directory)


_trees: st.SearchStrategy[NarNode] = st.recursive(_leaves, _directories, max_leaves=25)


# A busy host draws slowly.
@settings(deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(_trees, st.lists(st.integers(min_value=1, max_value=600), min_size=1, max_size=20), st.binary(min_size=1))
def test_any_feeds_take_the_nar_and_no_more(tree: NarNode, pieces: list[int], record: bytes) -> None:
    """The bound behind `wanted` is hand-kept per step: a step that claims more than a valid NAR holds takes the
    next record's bytes from a shared stream. Feeds of any size up to `wanted`, the NAR then another record."""
    nar = write_nar(tree)
    stream = nar + record
    parser = NarParser()
    events: list[NarEvent] = []
    taken = 0
    turn = 0
    while parser.wanted:
        data = stream[taken : taken + min(pieces[turn % len(pieces)], parser.wanted)]
        turn += 1
        taken += len(data)
        events.extend(parser.feed(data))
    assert taken == len(nar)
    whole, _ = _feed(nar, len(nar))
    assert _merged(events) == _merged(whole)
    for i, event in enumerate(events):
        if isinstance(event, Regular) and event.size:
            contents = _merged(events[i + 1 :])[0]
            assert isinstance(contents, Contents)
            assert nar[event.offset : event.offset + event.size] == contents.data
