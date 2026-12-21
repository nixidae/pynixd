"""QueryManifest and ReadFiles: a peer reads a path as its manifest, then the files it lacks
(``docs/design/delta-transfer.md``).

The pull, on one connection:

1. :class:`QueryManifestRequest`. The source holds the path for the session, as ``AddTempRoot`` does, and answers its
   log lines and ``STDERR_LAST``, then the manifest (:func:`pynixd_store.manifest.encode`) as one framed stream.
2. The peer stages the path from its ``.links``.
3. :class:`ReadFilesRequest` with the position in the manifest's items of one regular file for each digest the peer
   lacks. The source answers ``STDERR_LAST``, then the contents of those files in the order given, as one framed
   stream. The peer sends no ReadFiles when it lacks no file.

An error after ``STDERR_LAST`` ends the session, as in NarFromPath: the stream has no place for it.
"""

from __future__ import annotations

from typing import ClassVar

from nix_daemon_protocol.store_path import StorePath  # noqa: TC001
from nix_daemon_protocol.wire_message import WireField
from nix_daemon_protocol.wire_ops import WireRequest, WireResponse

from .add_delta import DeltaCodec  # noqa: TC001


class DeltaSourceRequest(WireRequest):
    """An operation that only a store which gives deltas serves (:attr:`Store.gives_deltas
    <pynixd.store.base.Store.gives_deltas>`): pynixd names it in the handshake only then."""

    is_extension: ClassVar[bool] = True


class QueryManifestResponse(WireResponse):
    """``STDERR_LAST``: the framed manifest follows."""


class QueryManifestRequest(DeltaSourceRequest):
    """The manifest of *path*, which the source then holds for the session. Administrators only."""

    op: ClassVar[int] = 117
    response_type = QueryManifestResponse
    path: StorePath
    codec: DeltaCodec


class ReadFilesResponse(WireResponse):
    """``STDERR_LAST``: the framed contents follow."""


class ReadFilesRequest(DeltaSourceRequest):
    """The contents of the regular files at *positions* in the manifest of *path*. Administrators only."""

    op: ClassVar[int] = 118
    response_type = ReadFilesResponse
    path: StorePath
    codec: DeltaCodec
    positions: list[int] = WireField(default_factory=list)
