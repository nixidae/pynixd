"""Exceptions raised while decoding the daemon wire protocol."""


class DaemonProtocolError(Exception):
    """A daemon response contained a protocol-level error."""


class UnsupportedProtocolVersion(DaemonProtocolError):
    """A request is unavailable in the negotiated daemon protocol version."""


class SerialisationError(DaemonProtocolError):
    """:exc:`SerialisationError` (``serialise.hh``): bytes that are no valid encoding, such as non-zero padding."""


def check_padding(padding: bytes) -> None:
    """``readPadding`` (``serialise.cc:577``)."""
    if padding.count(0) != len(padding):
        raise SerialisationError("non-zero padding")


def check_length(length: int, limit: int | None) -> None:
    """``readString(source, max)`` (``serialise.cc:607``): a string longer than *limit* is refused before its bytes are read.

    ``None`` is no limit, which is every string but a store path's (:meth:`StorePath.max_wire_length`).
    """
    if limit is not None and length > limit:
        raise SerialisationError("string is too long")
