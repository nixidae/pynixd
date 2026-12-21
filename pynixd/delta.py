"""What both ends of a delta transfer share: the manifest stream's limits and reader (``docs/design/delta-transfer.md``)."""

from __future__ import annotations

import io
from typing import TYPE_CHECKING, Final

import anyio
import anyio.to_thread

from pynixd_store.errors import PynixdError
from pynixd_store.manifest import ManifestError, decode

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Generator

    from pynixd_store.manifest import Manifest

    from .wire import FramedReader

MAX_MANIFEST_BYTES: Final = 1 << 30
"""The longest manifest a peer reads: 16 million files at the 66 bytes a file measured (nixidae/nixidae#1976)."""

MAX_ITEMS: Final = 1 << 24
"""The most items a peer decodes: the same 16 million files."""


class DeltaError(PynixdError):
    """A peer broke the exchange: a manifest that does not decode, or contents other than what was asked."""


async def read_manifest(frames: FramedReader) -> Manifest:
    """The manifest the peer framed, decoded on a worker thread; refuses one over :data:`MAX_MANIFEST_BYTES`."""
    data = bytearray()
    while chunk := await frames.next_chunk():
        data += chunk
        if len(data) > MAX_MANIFEST_BYTES:
            raise DeltaError(f"a manifest over {MAX_MANIFEST_BYTES} bytes")

    def decoded() -> Manifest:
        stream = io.BytesIO(data)
        found = decode(stream.read, max_items=MAX_ITEMS)
        if stream.tell() != len(data):
            raise ManifestError(f"{len(data) - stream.tell()} bytes after the manifest")
        return found

    return await anyio.to_thread.run_sync(decoded)


async def on_a_thread(pieces: Generator[bytes]) -> AsyncGenerator[bytes]:
    """Each piece of *pieces* read on a worker thread, as :func:`dump_tree <pynixd_store.content.dump_tree>` does."""
    try:
        while (piece := await anyio.to_thread.run_sync(next, pieces, None)) is not None:
            yield piece
    finally:
        pieces.close()
