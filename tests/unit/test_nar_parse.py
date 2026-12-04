"""`nar_parse.NarParser`: the NAR grammar with no I/O. nixidae/nixidae#1843.

`restore_path` runs on it, so `test_nar_fs.py`, `test_nix_golden_archive.py` and `tests/client/test_parse_nar.py`
hold its grammar against Nix's. These hold what a caller that feeds it bytes relies on.
"""

from __future__ import annotations

import pytest

from pynixd.nar import NarDirectory, NarDirectoryEntry, NarRegular, NarSymlink, write_nar
from pynixd_store.nar_parse import (
    CHUNK,
    ArchiveEnded,
    Contents,
    Directory,
    End,
    Entry,
    NarEvent,
    NarParser,
    Regular,
    Symlink,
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
    with pytest.raises(ValueError, match="takes 8 bytes"):
        parser.feed(_NAR[:9])
