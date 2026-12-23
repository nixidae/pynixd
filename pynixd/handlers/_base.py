"""Handler base class and registry for server-side operation dispatch."""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, ClassVar

from nix_daemon_protocol.exceptions import DaemonProtocolError

from ..exceptions import ClosingError

if TYPE_CHECKING:
    from nix_daemon_protocol.context import ReadContext
    from nix_daemon_protocol.wire_message import WireModel

    from ..serde.context import RequestContext

HANDLER_REGISTRY: dict[int, type[Handler]] = {}


class Handler(ABC):
    """Base class for operation handlers.

    Subclasses self-register in :data:`HANDLER_REGISTRY` via
    ``__init_subclass__`` when they define ``op`` in their own class body.
    """

    op: ClassVar[int]

    def __init_subclass__(cls, **kwargs: object) -> None:
        super().__init_subclass__(**kwargs)
        if "op" in cls.__dict__:
            HANDLER_REGISTRY[cls.op] = cls

    @abstractmethod
    async def handle(self, ctx: RequestContext) -> object | None:
        """Handle this operation from a client.

        Must consume the request body from ``ctx``, process it, and
        return a response, or ``None`` when it wrote the answer itself. The
        session goes on after both.
        """
        ...


async def read_request[T: WireModel](request: type[T], ctx: ReadContext) -> T:
    """A client's request, read as Nix reads it: before ``startWork``.

    Nix parses each value while it reads the request, so a value it refuses closes the session
    (``daemon.cc:1218``), and the rest of the request, a NAR for AddToStoreNar, stays unread. pynixd closes it too,
    or it would read the rest as the next operation. nixidae/nixidae#1005.
    """
    try:
        return await request.from_reader(ctx)
    except (ValueError, DaemonProtocolError) as exc:
        raise ClosingError(str(exc)) from exc
