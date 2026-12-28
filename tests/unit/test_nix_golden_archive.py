"""NAR parsing against `src/libutil-tests/archive.cc` (nixidae/nixidae#1693).

`parseDump` is `restore_path`: every NAR pynixd unpacks goes through it. Nix parses with a skipping and a draining
sink; pynixd has one parser, which writes each file, so each case runs once. `nar.py`'s in-memory reader reads
NARs pynixd or a daemon wrote, and has no case here.

Nix raises `EndOfFile` on a truncated NAR; pynixd raises `ArchiveEnded`, "unexpected end of the archive". Both fail
the import.
"""

from __future__ import annotations

import io
from typing import TYPE_CHECKING

import pytest

from pynixd_store.nar_fs import ArchiveEnded, ArchiveError, BadArchive, restore_path
from tests._conftest.nix_golden import unaccounted, unit_test_data

if TYPE_CHECKING:
    from pathlib import Path

SOURCE = "libutil-tests/archive.cc"

PORTED = {
    "InvalidNarTest.throwsErrorMessage",
    "NarTest.oneByteRegularFileParsesWithBothContentModes",
    "NarTest.nonZeroContentPaddingFailsWithBothContentModes",
    "NarTest.truncatedLargeContentsFailsWithBothContentModes",
    "NarTest.truncatedContentPaddingFailsWithBothContentModes",
    "NarTest.trailingBytesRemainUnreadWithBothContentModes",
    # In `test_nar_case_hack.py`, each beside `nix-store` with the same setting.
    "NarCaseHack.roundTrips",
    "NarCaseHack.rejectsInvalidUnhackedNames",
    "NarCaseHack.rejectsCollidingUnhackedNames",
}

NOT_PORTED: dict[str, str] = {}

INVALID = {
    "invalid-tag-instead-of-contents": "bad archive: expected tag 'contents', got 'AAAAAAAA'",
    "nul-character": "bad archive: NAR contains invalid file name 'f",
    "dot": "bad archive: NAR contains invalid file name '.': cannot be '.'",
    "dotdot": "bad archive: NAR contains invalid file name '..': cannot be '..'",
    "slash": "bad archive: NAR contains invalid file name 'x/y': cannot contain '/'",
    "empty": "bad archive: NAR contains invalid file name '': cannot be empty",
    "executable-after-contents": "bad archive: expected tag ')', got 'executable'",
    "name-after-node": "bad archive: expected tag 'name'",
}

DATA: dict[str, str | None] = {
    f"nars/{stem}.nar": None
    for stem in [
        *INVALID,
        "regular-one-byte-zero-padding",
        "regular-one-byte-non-zero-padding",
        "regular-truncated-large-contents",
        "regular-truncated-padding",
    ]
}


def test_every_case_is_ported_or_has_a_reason() -> None:
    missing, stale = unaccounted(SOURCE, PORTED, NOT_PORTED)
    assert missing == []
    assert stale == [], "an entry names no case of the pinned Nix"


def nar(stem: str) -> bytes:
    return (unit_test_data(SOURCE) / "nars" / f"{stem}.nar").read_bytes()


def restore(data: bytes, into: Path) -> int:
    """Unpack *data* below *into*; the bytes `restore_path` read."""
    source = io.BytesIO(data)
    restore_path(into / "out", source.read)
    return source.tell()


@pytest.mark.parametrize(("stem", "message"), sorted(INVALID.items()))
def test_an_invalid_nar_is_refused_with_nix_message(stem: str, message: str, tmp_path: Path) -> None:
    with pytest.raises(BadArchive) as refused:
        restore(nar(stem), tmp_path)
    assert message in str(refused.value)


def test_a_one_byte_file_reads_the_whole_nar(tmp_path: Path) -> None:
    data = nar("regular-one-byte-zero-padding")
    assert restore(data, tmp_path) == len(data)


def test_non_zero_padding_is_refused(tmp_path: Path) -> None:
    with pytest.raises(ArchiveError) as refused:
        restore(nar("regular-one-byte-non-zero-padding"), tmp_path)
    assert str(refused.value) == "non-zero padding"


@pytest.mark.parametrize("stem", ["regular-truncated-large-contents", "regular-truncated-padding"])
def test_a_truncated_nar_is_refused(stem: str, tmp_path: Path) -> None:
    with pytest.raises(ArchiveEnded):
        restore(nar(stem), tmp_path)


def test_bytes_after_the_nar_stay_unread(tmp_path: Path) -> None:
    data = nar("regular-one-byte-zero-padding")
    assert restore(data + b"sentinel", tmp_path) == len(data)
