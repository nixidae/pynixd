"""Exceptions raised while decoding the daemon wire protocol."""


class DaemonProtocolError(Exception):
    """A daemon response contained a protocol-level error."""


class UnsupportedProtocolVersion(DaemonProtocolError):
    """A request is unavailable in the negotiated daemon protocol version."""


class SerialisationError(DaemonProtocolError):
    """`SerialisationError` (`serialise.hh`): bytes that are no valid encoding, such as non-zero padding."""


def check_padding(padding: bytes) -> None:
    """`readPadding` (`serialise.cc:577`)."""
    if padding.count(0) != len(padding):
        raise SerialisationError("non-zero padding")
