"""The version and feature exchange that opens a daemon connection.

These are ``WorkerProto::BasicClientConnection::handshake`` and
``BasicServerConnection::handshake`` (``worker-protocol-connection.cc:162``,
``:194``). The floor of pynixd (:data:`MINIMUM_PROTOCOL`) is the caller's check, after
the exchange, so these halves stay Nix's and Nix's golden data tests them
(``tests/unit/test_nix_golden_worker_protocol.py``).
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Final

from . import wire

if TYPE_CHECKING:
    from collections.abc import Set

UINT_MAX: Final[int] = 0xFFFFFFFF
OLDEST_DAEMON: Final[int] = wire.proto(1, 10)


async def read_int(reader: wire.NixReader) -> int:
    """``readInt`` (``serialise.hh:612``): a 64-bit word that must fit an ``unsigned int``."""
    value = await reader.read_uint64()
    if value > UINT_MAX:
        raise ValueError(f"serialised integer {value} is too large for type 'unsigned int'")
    return value


def version_from_wire(value: int) -> int:
    """``Version::Number::fromWire`` (``worker-protocol.hh:90``) keeps the low 16 bits."""
    return value & 0xFFFF


async def client_handshake(
    reader: wire.NixReader, writer: wire.NixWriter, local: int, features: Set[str]
) -> tuple[int, frozenset[str]]:
    """The negotiated version, and every feature the daemon named."""
    writer.write_uint64(wire.WORKER_MAGIC_1)
    writer.write_uint64(local)
    await writer.drain()

    if await read_int(reader) != wire.WORKER_MAGIC_2:
        raise ValueError("nix-daemon protocol mismatch from")
    daemon = version_from_wire(await read_int(reader))
    if daemon >> 8 != wire.PROTOCOL_VERSION >> 8:
        raise ValueError("Nix daemon protocol version not supported")
    if daemon < OLDEST_DAEMON:
        raise ValueError("the Nix daemon version is too old")
    version = min(daemon, local)

    if version < wire.FEATURE_EXCHANGE_PROTOCOL:
        return version, frozenset()
    writer.write_string_set(features)
    await writer.drain()
    return version, frozenset(await reader.read_string_set())


async def server_handshake(
    reader: wire.NixReader, writer: wire.NixWriter, local: int, features: Set[str]
) -> tuple[int, frozenset[str]]:
    """The negotiated version, and every feature the client named."""
    if await read_int(reader) != wire.WORKER_MAGIC_1:
        raise ValueError("protocol mismatch")
    writer.write_uint64(wire.WORKER_MAGIC_2)
    writer.write_uint64(local)
    await writer.drain()
    version = min(version_from_wire(await read_int(reader)), local)

    if version < wire.FEATURE_EXCHANGE_PROTOCOL:
        return version, frozenset()
    peer = frozenset(await reader.read_string_set())
    writer.write_string_set(features)
    await writer.drain()
    return version, peer
