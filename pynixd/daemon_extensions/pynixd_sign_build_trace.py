"""PynixdSignBuildTrace operation — WireRequest/WireResponse types."""

from __future__ import annotations

from typing import ClassVar

from nix_daemon_protocol.wire_ops import WireRequest, WireResponse


class PynixdSignBuildTraceResponse(WireResponse):
    """How many entries of the build trace got each verdict. Each entry is in one count."""

    signed: int = 0
    """In a dry run: would be signed."""
    already_signed: int = 0
    path_gone: int = 0
    """The store has no such output any more."""
    unvouched: int = 0
    """pynixd does not answer for the output: a plugin of a build rule made it."""
    path_not_signed: int = 0
    """The output has no signature of a key of this store."""
    unproven: int = 0
    """The output has one, and the derivation does not name the output itself, and the request does not ask for it."""
    changed: int = 0
    """Deleted, or recorded with another output, during the run."""


class PynixdSignBuildTraceRequest(WireRequest):
    """Sign the entries of the build trace that the store has already, with its ``secret-key-files``.

    Only an entry whose output path has a signature of one of these keys. Admin-only: the operator vouches for the entries.
    """

    op: ClassVar[int] = 122
    is_extension: ClassVar[bool] = True
    response_type = PynixdSignBuildTraceResponse

    unproven: bool = False
    """Also the entries whose derivation does not name the output: the operator knows who recorded them."""
    unproven_after: int = 0
    """With :attr:`unproven`: only those with a higher id. A later entry has a higher id, so 0 means all of them."""
    dry_run: bool = False
