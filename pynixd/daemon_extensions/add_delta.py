"""AddDelta operation: a path as its manifest, then the files the receiver lacks (``docs/design/delta-transfer.md``).

The exchange, after the request's fields:

1. The sender writes the manifest (:func:`pynixd_store.manifest.encode`) as one framed stream.
2. The receiver answers :class:`AddDeltaWanted`: its log lines, ``STDERR_LAST``, then the indexes of the digests it
   lacks, in :meth:`Manifest.digests <pynixd_store.manifest.Manifest.digests>` order. An error here ends the
   operation, and the sender sends no more.
3. The sender writes the contents of each wanted digest, in the order of the answer, as one framed stream.
4. The receiver answers :class:`AddDeltaResponse` as any operation does.
"""

from __future__ import annotations

from enum import IntEnum
from typing import Annotated, ClassVar

from nix_daemon_protocol.valid_path_info import ValidPathInfo  # noqa: TC001
from nix_daemon_protocol.wire_integer import BOOL
from nix_daemon_protocol.wire_message import WireField
from nix_daemon_protocol.wire_ops import WireRequest, WireResponse


class DeltaCodec(IntEnum):
    """How the two framed streams of a delta are encoded. A receiver refuses a value it does not know."""

    NONE = 0


class DeltaSinkRequest(WireRequest):
    """An operation that only a store which takes deltas serves (:attr:`Store.takes_deltas
    <pynixd.store.base.Store.takes_deltas>`): pynixd names it in the handshake only then."""

    is_extension: ClassVar[bool] = True


class AddDeltaWanted(WireResponse):
    """The receiver's answer to the manifest: the indexes of the digests it lacks."""

    indexes: list[int] = WireField(default_factory=list)


class AddDeltaResponse(WireResponse):
    """The path is valid in the receiver."""


class AddDeltaRequest(DeltaSinkRequest):
    """Add *info*'s path from a manifest and the files the receiver lacks. Administrators only."""

    op: ClassVar[int] = 116
    response_type = AddDeltaResponse
    info: ValidPathInfo
    dont_check_sigs: Annotated[bool, BOOL]
    codec: DeltaCodec
