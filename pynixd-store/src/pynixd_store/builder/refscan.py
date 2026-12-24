"""``scanForReferences`` (``path-references.cc:48``): which candidate store paths a path's NAR names."""

from __future__ import annotations

from typing import TYPE_CHECKING

from .. import native
from ..nar_fs import MAX_DEPTH, archive_settings, dump_path
from ..utils import NIX32_CHARS

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator
    from pathlib import Path

    from nix_daemon_protocol.store_path import StorePath

HASH_LEN = 32
"""``StorePath::HashLen``."""

_MARKS = bytes(ord("1") if chr(b) in NIX32_CHARS else ord("0") for b in range(256))
"""Maps each nix32 byte to ``1`` and every other byte to ``0``."""
_FULL = b"1" * HASH_LEN


def runs(data: bytes) -> Iterator[bytes]:
    """Each run of at least :data:`HASH_LEN` nix32 bytes in *data*.

    Not a ``[nix32]{32,}`` regex: that restarts at every offset of a shorter run,
    and source code is full of those (50 MB/s on a Chromium tree, against about
    a GB/s for this translate and find).
    """
    marks = data.translate(_MARKS)
    start = marks.find(_FULL)
    while start != -1:
        end = marks.find(b"0", start + HASH_LEN)
        if end == -1:
            end = len(marks)
        yield data[start:end]
        start = marks.find(_FULL, end)


class RefScanner:
    """``RefScanSink`` (``references.cc:41``): every window of :data:`HASH_LEN` nix32 characters is a candidate.

    Nix tests each offset; only a run of nix32 characters can hold a hash, so this
    finds the runs first. A hash split across two pieces is found through the tail
    each piece keeps.
    """

    def __init__(self, hashes: Iterable[str]) -> None:
        self._wanted = {h.encode() for h in hashes}
        self.seen: set[str] = set()
        self._tail = b""

    def feed(self, data: bytes) -> None:
        if not self._wanted:
            return
        buf = self._tail + data
        for text in runs(buf):
            for i in range(len(text) - HASH_LEN + 1):
                window = text[i : i + HASH_LEN]
                if window in self._wanted:
                    self._wanted.discard(window)
                    self.seen.add(window.decode())
        self._tail = buf[-(HASH_LEN - 1) :]


def scan_for_references(path: Path, candidates: Iterable[StorePath], *, threads: int = 1) -> set[StorePath]:
    """The store paths of *candidates* whose hash part occurs in the NAR of *path*.

    With the extension, its files are scanned on up to *threads* threads, off the GIL: 150 s of a Domicile build in
    Python (nixidae/nixidae#2153). Blocking: call it from a worker thread.
    """
    by_hash = {c.hash_part(): c for c in candidates}
    if (built := native.module) is not None and not archive_settings.use_case_hack:
        found: list[bytes] = built.scan_references(path, [h.encode() for h in by_hash], threads, MAX_DEPTH)
        return {by_hash[h.decode()] for h in found}
    scanner = RefScanner(by_hash)
    for piece in dump_path(path):
        scanner.feed(piece)
    return {by_hash[h] for h in scanner.seen}
