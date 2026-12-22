"""The client session an operation runs for, as a context variable (``docs/design/store-architecture.md``, P5).

The front enters the session of its client around each operation. A task that the operation starts with
:meth:`start_soon` copies the context and keeps the session, which is right for a child of the operation. Work that
outlives the operation, or that serves more than one client, runs in a :class:`SharedGroup`, whose :meth:`spawn` takes the
session as a required argument: the type checker finds every site that must choose one.
"""

from __future__ import annotations

import contextlib
from contextvars import ContextVar
from dataclasses import dataclass
from typing import TYPE_CHECKING

from pynixd_store.background import Background, task_name

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterator

    import anyio

    from .connection import ClientConn
    from .service import StoreService


@dataclass(eq=False)
class Session:
    """One client's session. Identity, not value: a session keys subscriptions and watcher lists."""

    client: ClientConn | None = None
    """The client's connection, or ``None`` for work that serves no client."""
    serves: Callable[[], StoreService] | None = None
    """What the client's front serves, read when asked: a client may connect before the local store is up."""

    @property
    def service(self) -> StoreService | None:
        """What a BuildDerivation with no queue builds for; ``None`` when no front serves the session."""
        return self.serves() if self.serves is not None else None


NO_SESSION = Session()
"""The session of work that serves no client: a background loop, a shared import, a probe."""

_CURRENT: ContextVar[Session] = ContextVar("pynixd_session", default=NO_SESSION)


def current() -> Session:
    """The session the running operation serves, else :data:`NO_SESSION`."""
    return _CURRENT.get()


@contextlib.contextmanager
def entered(session: Session) -> Iterator[None]:
    """Run the body under *session*, and restore the session before it on exit."""
    token = _CURRENT.set(session)
    try:
        yield
    finally:
        _CURRENT.reset(token)


def detached() -> contextlib.AbstractContextManager[None]:
    """Run the body under :data:`NO_SESSION`: pynixd's own lookup inside an operation, which the client neither sees nor
    configures."""
    return entered(NO_SESSION)


def serving(client: ClientConn | None) -> contextlib.AbstractContextManager[None]:
    """Run the body for *client*: the running session when it is *client*'s, else a session of *client* alone,
    or :data:`NO_SESSION` for ``None``.

    The one place outside the front that makes a session: a goal that clients share acts for one watcher. The
    session carries the client and nothing else. Step 6 of ``docs/design/store-architecture.md`` replaces it with the
    build's snapshot.
    """
    if client is current().client:
        return contextlib.nullcontext()
    return entered(Session(client=client)) if client is not None else detached()


async def _in_session(session: Session, fn: Callable[..., Awaitable[object]], *args: object) -> None:
    with entered(session):
        await fn(*args)


class SharedGroup:
    """A :class:`Background` whose tasks each run under the session that :meth:`spawn` names."""

    def __init__(self, owner: str) -> None:
        self._background = Background(owner)

    def running(self) -> contextlib.AbstractAsyncContextManager[None]:
        """:meth:`Background.running`."""
        return self._background.running()

    @property
    def open(self) -> bool:
        """:attr:`Background.open`."""
        return self._background.open

    def spawn(self, fn: Callable[..., Awaitable[object]], *args: object, session: Session) -> anyio.CancelScope:
        """:meth:`Background.spawn`, with *fn* under *session* instead of the caller's."""
        return self._background.spawn(_in_session, session, fn, *args, name=task_name(fn))

    async def aclose(self) -> None:
        """:meth:`Background.aclose`."""
        await self._background.aclose()
