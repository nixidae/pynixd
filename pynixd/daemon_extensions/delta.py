"""The delta ops: a path moves as its manifest, then only the files the receiving store lacks
(``docs/design/delta-transfer.md``).

Each direction has two ops on one connection. The first asks what to move and holds what the second needs for the
rest of the session; the second moves the files. The pool closes the connection after, so nothing held reaches
another client.

**Push**, to a store that takes deltas:

1. :class:`QueryDeltaMissingRequest`, then the manifest (:func:`pynixd_store.manifest.encode`) as one framed stream.
   The receiver holds the path for the session, links each file its ``.links`` holds into a stage the session owns,
   and answers :class:`QueryDeltaMissingResponse`, then the positions of the files it lacks as one framed stream.
2. :class:`AddDeltaFilesRequest`, then the contents of those files in the order of the answer, as one framed stream.
   The receiver writes them into the stage and adds the path. A failure before the stream ends closes the session,
   so the sender stops sending.

**Pull**, from a store that gives deltas:

1. :class:`QueryDeltaManifestRequest`. The source holds the path for the session and answers ``STDERR_LAST``, then
   the manifest as one framed stream.
2. :class:`ReadDeltaFilesRequest`, then the positions of the files the puller lacks as one framed stream. The source
   answers ``STDERR_LAST``, then their contents as one framed stream. An error after ``STDERR_LAST`` ends the session.

A position is the index of a regular file in the manifest's items, and positions rise strictly. A source maps them
with a scan alone. Positions travel as little-endian 64-bit integers in a framed stream, coded on a worker thread: in a
wire model's list, 500 000 of them took 62 ms of the event loop. Administrators only, in both directions.
"""

from __future__ import annotations

from enum import IntEnum
from typing import Annotated, ClassVar, Final

from nix_daemon_protocol.store_path import StorePath  # noqa: TC001
from nix_daemon_protocol.valid_path_info import ValidPathInfo  # noqa: TC001
from nix_daemon_protocol.wire_integer import BOOL
from nix_daemon_protocol.wire_ops import WireRequest, WireResponse


class DeltaCodec(IntEnum):
    """How the framed streams of a delta are encoded. A peer refuses a value it does not know."""

    NONE = 0
    ZSTD = 1
    """The manifest and the files as zstd frames of one piece each (:mod:`pynixd.delta_codec`). A requester names it
    only to a peer that names :data:`DELTA_ZSTD_FEATURE`."""


DELTA_ZSTD_FEATURE: Final = "pynixd-delta-zstd"
"""The handshake name of a pynixd that reads and writes :attr:`DeltaCodec.ZSTD`. An older peer refuses the value."""


class DeltaSinkRequest(WireRequest):
    """An op that only a store which takes deltas serves (:attr:`Store.takes_deltas
    <pynixd.store.base.Store.takes_deltas>`): pynixd names it in the handshake only then."""

    is_extension: ClassVar[bool] = True


class DeltaSourceRequest(WireRequest):
    """An op that only a store which gives deltas serves (:attr:`Store.gives_deltas
    <pynixd.store.base.Store.gives_deltas>`): pynixd names it in the handshake only then."""

    is_extension: ClassVar[bool] = True


class QueryDeltaMissingResponse(WireResponse):
    """*valid*: the receiver holds the path, and wants no file. Else the framed positions of the files it lacks
    follow, which :class:`AddDeltaFilesRequest` sends."""

    valid: Annotated[bool, BOOL]


class QueryDeltaMissingRequest(DeltaSinkRequest):
    """Which files of *info*'s path the receiver lacks; the framed manifest follows."""

    op: ClassVar[int] = 116
    response_type = QueryDeltaMissingResponse
    info: ValidPathInfo
    codec: DeltaCodec


class AddDeltaFilesResponse(WireResponse):
    """The path is valid in the receiver."""


class AddDeltaFilesRequest(DeltaSinkRequest):
    """Add *path* from the stage :class:`QueryDeltaMissingRequest` opened; the framed contents follow."""

    op: ClassVar[int] = 117
    response_type = AddDeltaFilesResponse
    path: StorePath
    dont_check_sigs: Annotated[bool, BOOL]
    codec: DeltaCodec


class QueryDeltaManifestResponse(WireResponse):
    """``STDERR_LAST``: the framed manifest follows."""


class QueryDeltaManifestRequest(DeltaSourceRequest):
    """The manifest of *path*, which the source then holds for the session."""

    op: ClassVar[int] = 118
    response_type = QueryDeltaManifestResponse
    path: StorePath
    codec: DeltaCodec


class ReadDeltaFilesResponse(WireResponse):
    """``STDERR_LAST``: the framed contents follow."""


class ReadDeltaFilesRequest(DeltaSourceRequest):
    """The contents of the regular files of *path* at the positions that follow, framed."""

    op: ClassVar[int] = 119
    response_type = ReadDeltaFilesResponse
    path: StorePath
    codec: DeltaCodec
