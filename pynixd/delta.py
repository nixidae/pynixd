"""What both ends of a delta transfer share: the framed streams of manifests and positions, with their limits
(``docs/design/delta-transfer.md``). Each is coded on a worker thread: a path can hold millions of files."""

from __future__ import annotations

import contextlib
import io
import struct
from dataclasses import dataclass
from typing import TYPE_CHECKING, Final

import anyio
import anyio.to_thread

from nix_daemon_protocol.exceptions import DaemonProtocolError
from pynixd_store.errors import PynixdError
from pynixd_store.manifest import ManifestError, decode

from .exceptions import error_text, leaves
from .wire import send_framed

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Generator, Iterator

    from pynixd_store.manifest import Manifest

    from .wire import FramedReader, NixWriter

MAX_MANIFEST_BYTES: Final = 1 << 30
"""The longest manifest a peer reads: 16 million files at the 66 bytes a file measured (nixidae/nixidae#1976)."""

MAX_ITEMS: Final = 1 << 24
"""The most items a peer decodes: the same 16 million files."""

POSITION_SIZE: Final = 8


@dataclass(frozen=True, slots=True)
class DeltaSent:
    """What one path's delta moved."""

    files: int
    """The bytes of the files that crossed, as the receiver writes them."""
    wire: int
    """The payload bytes of the manifest and the files on the link: under zstd, the compressed bytes."""


class DeltaError(PynixdError):
    """A delta transfer failed: a peer broke the exchange, refused it, or went away. A copy sends the path as a NAR
    instead."""


_BROKEN: Final = (
    PynixdError,
    DaemonProtocolError,
    OSError,
    EOFError,
    ValueError,
    anyio.BrokenResourceError,
    anyio.EndOfStream,
)
"""What a delta exchange raises when the peer, the connection or the files fail. ``ValueError`` holds
:class:`~pynixd_store.manifest.ManifestError`. Not ``anyio.ClosedResourceError``: pynixd closed that stream itself."""


@contextlib.contextmanager
def failing_as_delta(what: str) -> Iterator[None]:
    """Raise a failure of the exchange in the block as :class:`DeltaError`, with *what* in front of its text.

    Cancellation and a bug outside :data:`_BROKEN` pass through unchanged, so a fallback never hides them.
    """
    try:
        yield
    except DeltaError:
        raise
    except Exception as error:
        if not all(isinstance(leaf, _BROKEN) for leaf in leaves(error)):
            raise
        raise DeltaError(f"{what}: {error_text(error)}") from error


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


MAX_POSITIONS_BYTES: Final = POSITION_SIZE * MAX_ITEMS
"""The longest list of positions a peer reads: one for each item a manifest may hold."""


def _pack(positions: list[int]) -> bytes:
    return struct.pack(f"<{len(positions)}Q", *positions)


async def send_positions(dst: NixWriter, positions: list[int]) -> None:
    """*positions* as one framed stream of little-endian 64-bit integers, packed on a worker thread.

    A list in a wire model is coded on the loop: 500 000 positions took 62 ms there (nixidae/nixidae#1976).
    """
    data = memoryview(await anyio.to_thread.run_sync(_pack, positions))
    offset = 0

    async def read(n: int) -> bytes:
        nonlocal offset
        piece = data[offset : offset + n]
        offset += len(piece)
        return bytes(piece)

    await send_framed(read, dst)


async def read_positions(frames: FramedReader) -> list[int]:
    """The positions a peer framed, unpacked on a worker thread; refuses more than :data:`MAX_POSITIONS_BYTES`."""
    data = bytearray()
    while chunk := await frames.next_chunk():
        data += chunk
        if len(data) > MAX_POSITIONS_BYTES:
            raise DeltaError(f"over {MAX_ITEMS} positions")
    if len(data) % POSITION_SIZE:
        raise DeltaError(f"positions of {len(data)} bytes, not a multiple of {POSITION_SIZE}")

    def unpacked() -> list[int]:
        return list(struct.unpack(f"<{len(data) // POSITION_SIZE}Q", data))

    return await anyio.to_thread.run_sync(unpacked)


async def on_a_thread(pieces: Generator[bytes]) -> AsyncGenerator[bytes]:
    """Each piece of *pieces* read on a worker thread, as :func:`dump_tree <pynixd_store.content.dump_tree>` does."""
    try:
        while (piece := await anyio.to_thread.run_sync(next, pieces, None)) is not None:
            yield piece
    finally:
        pieces.close()
