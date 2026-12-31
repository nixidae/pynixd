"""pynixd-specific construction helpers for protocol codec contexts."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from nix_daemon_protocol.context import ReadContext as ProtocolReadContext, WriteContext as ProtocolWriteContext

from ..exceptions import BackendError
from .auth import Role

if TYPE_CHECKING:
    from nix_daemon_protocol.context import LogSink

    from ..connection import Connection
    from ..proxy import DaemonProxy


@dataclass(frozen=True)
class RequestContext:
    """Daemon execution state passed to pynixd operation handlers."""

    proxy: DaemonProxy
    role: Role
    version: int
    username: str


class ReadContext(ProtocolReadContext):
    """Protocol read context with pynixd connection convenience constructors.

    **Each constructor takes the negotiated feature set of its own peer.**
    A proxy has two of them, and they are not the same set: the client
    handshake gives :attr:`proxy.standard_features` and each backend handshake
    gives :attr:`conn.standard_features`. A field with :obj:`needs_features` reads the
    set of the side it is going to or coming from, so a context built from
    the wrong one puts the shape of one peer on the wire of the other.
    Issue #14.
    """

    @classmethod
    def from_request(cls, ctx: RequestContext) -> ReadContext:
        return cls(
            reader=ctx.proxy.r,
            version=ctx.version,
            error_factory=BackendError,
            features=ctx.proxy.standard_features,
        )

    @classmethod
    def from_conn(
        cls,
        conn: Connection,
        sink: LogSink | None = None,
        buffer_logs: bool = False,
        raise_on_error: bool = True,
    ) -> ReadContext:
        # Kept with no one asking, a substituting call's progress grew pynixd
        # by 5 GiB on sg1 (nixidae/nixidae#1349, #1383). An error is kept always.
        return cls(
            reader=conn.r,
            version=conn.version,
            log_sink=sink,
            buffer_logs=buffer_logs,
            raise_on_error=raise_on_error,
            error_factory=BackendError,
            features=conn.standard_features,
            on_beat=conn.note_beat,
        )


class WriteContext(ProtocolWriteContext):
    """Protocol write context with pynixd connection convenience constructors.

    See :class:`ReadContext` for why each constructor takes its own peer's set.
    """

    @classmethod
    def from_request(cls, ctx: RequestContext) -> WriteContext:
        return cls(writer=ctx.proxy.w, version=ctx.version, features=ctx.proxy.standard_features)

    @classmethod
    def from_conn(cls, conn: Connection, traceparent: str = "") -> WriteContext:
        return cls(writer=conn.w, version=conn.version, features=conn.standard_features, traceparent=traceparent)

    @classmethod
    def from_proxy(cls, proxy: DaemonProxy) -> WriteContext:
        return cls(writer=proxy.w, version=proxy.version, features=proxy.standard_features)
