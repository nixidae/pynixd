"""Shared exceptions for pynixd."""

from __future__ import annotations

from typing import TYPE_CHECKING

from nix_daemon_protocol.exceptions import DaemonProtocolError
from pynixd_store.errors import BucketFault, BucketObjectGone, PynixdError as PynixdError

if TYPE_CHECKING:
    from collections.abc import Iterator


def leaves(ex: BaseException) -> Iterator[BaseException]:
    """*ex* itself, or every exception a group of groups holds.

    A task group raises a group around the failure of its task, so a handler
    that matches a class sees the group and not the class. Issue #889.
    """
    if isinstance(ex, BaseExceptionGroup):
        for inner in ex.exceptions:
            yield from leaves(inner)
    else:
        yield ex


def error_text(ex: BaseException) -> str:
    """The text that :data:`STDERR_ERROR` carries for *ex*.

    **A client prints this text after the word "error:", so it must read as
    one.** This was ``repr(ex)``, which gave the client
    ``error: BackendError("Cannot build '\\x1b[35;1m/nix/store/...")`` -- the
    name of a Python class, a quoted string, and every escape of the message
    doubled. Nix writes the message alone.

    A :class:`PynixdError` carries a message that pynixd wrote for a reader, and a
    :class:`DaemonProtocolError` carries the message of a daemon behind pynixd. Both
    are the whole text. Any other exception is a fault of pynixd, and the name
    of the class is the part that says so.

    **A task group carries the failure of its task, and the group itself says
    nothing.** The client read ``error: ExceptionGroup: unhandled errors in a
    TaskGroup (1 sub-exception)`` and never learned the reason. ``ca:signatures``
    reads the reason, which is "cannot add path '...' because it lacks a
    signature by a trusted key".
    """
    return "\n".join(
        str(leaf) if isinstance(leaf, PynixdError | DaemonProtocolError) else f"{type(leaf).__name__}: {leaf}"
        for leaf in leaves(ex)
    )


def error_traces(ex: BaseException) -> tuple[str, ...]:
    """The trace lines that :data:`STDERR_ERROR` carries for *ex*: those of one :class:`PynixdError`, else none."""
    found = list(leaves(ex))
    if len(found) == 1 and isinstance(found[0], PynixdError):
        return found[0].traces
    return ()


class NarGone(BucketObjectGone):
    """A narinfo names a NAR the cache no longer serves: Nix's ``SubstituteGone``.

    *status* is the HTTP status: a 404 says the object is gone, a 403 may be about the credentials.
    """

    def __init__(self, message: str, status: int | None = None) -> None:
        super().__init__(message)
        self.status = status


class CacheFault(BucketFault):
    """A binary cache file that exists but could not be read: a transport error, a bad status, a bad body.

    *status* is the HTTP status of a refusal, ``None`` when no answer came.
    """

    def __init__(self, message: str, status: int | None = None) -> None:
        super().__init__(message)
        self.status = status

    @property
    def transient(self) -> bool:
        """Whether asking again later can succeed: no answer, a server error, or a request to slow down."""
        return self.status is None or self.status >= 500 or self.status in (408, 429)


class UpstreamsUnanswered(PynixdError):
    """No upstream cache gave a path, and some did not answer: whether one holds it is not known."""


class PathGone(PynixdError):
    """A path the caller planned with that is no longer valid: another delete took it first."""


class CacheUnopened(CacheFault):
    """A binary cache whose ``nix-cache-info`` could not be read, so ``BinaryCacheStore::init`` throws (``binary-cache-store.cc:48``)."""


class StoreDirMismatch(PynixdError):
    """A binary cache whose ``nix-cache-info`` names another store directory than the store's (``binary-cache-store.cc:58``)."""


class InfrastructureError(PynixdError):
    """Transport/connection failure (SSH down, EOF, timeout)."""


class StoreUnreachable(InfrastructureError, ConnectionError):
    """A new connection to the store failed, so no request reached it.

    A :exc:`ConnectionError` too, so each ``except OSError`` around a pool still catches it. A build does not count
    it as an attempt on the store: it waits for the store, up to :attr:`StoreSpecBase.unreachable_wait`.
    nixidae/nixidae#1901.
    """


class BuilderGone(InfrastructureError):
    """A build on a store was silent, and the store took no new session: the build goes to another store."""


class BuildLost(InfrastructureError):
    """A store takes new sessions, and lost the build that this one waits for, or its answer.

    A failed attempt as any other: the build may go back to the store, for one that nobody else can do
    (``docs/design/liveness.md``, parts A and B).
    """


class StoreRefuses(InfrastructureError):
    """The store cannot build this derivation, and no retry there changes that: the build goes to another store."""


class BackendError(PynixdError):
    """Raised when the backend sends STDERR_ERROR.

    The client has not received it: :meth:`DaemonProxy.op_loop <pynixd.proxy.DaemonProxy.op_loop>` sends it.
    """


class NoDaemonError(PynixdError):
    """A request that only a Nix daemon answers, on a store with no daemon (:attr:`LocalSocketStoreSpec.daemon`)."""

    def __init__(self, store_id: str, what: str) -> None:
        super().__init__(f"pynixd: store {store_id} runs no Nix daemon, and pynixd has no answer of its own to {what}")


class StoreClosed(PynixdError):
    """A request to a store pynixd manages, while its database is not open: pynixd starts, stops, or refused it."""

    def __init__(self, store_id: str, what: str) -> None:
        super().__init__(
            f"pynixd: store {store_id} is not open, so it does not answer {what}:"
            " pynixd starts or stops, or its log says why it refused the store database"
        )


class ClosingError(PynixdError):
    """An error that ends the session after the client reads it.

    ``processConnection`` in ``src/libstore/daemon.cc`` closes the connection
    when an operation throws before ``startWork``, since the arguments may be
    unread. An operation that refuses a client there raises this.
    """


class ResponseBroken(PynixdError):
    """A streamed response that failed after ``STDERR_LAST``: the session ends at once, with nothing more written.

    The client reads the stream, so an error written there would read as stream bytes, and the client would wait for
    the rest of a frame its length never sent. A close shows it the end of the stream at once.
    """


class DelegationLoopError(PynixdError):
    """A delegated build that this instance already delegated to another store.

    The build came back around. Joining the queued build would wait on itself,
    so the request fails at once, and the delegating instance tries another
    store.
    """

    def __init__(self, drv_path: str, store_id: str) -> None:
        """Name the derivation and the store it is delegated to."""
        super().__init__(f"delegation loop: {drv_path} is already delegated from here to {store_id}")


class OpNotImplementedError(PynixdError):
    """Raised when an operation is not implemented for a specific executor (e.g. DB)."""


class GCNotPermittedError(PynixdError):
    """Raised when a delete is asked of a store whose operator did not permit it.

    The collector plans freely, as a dry-run deletes nothing, but EXECUTE stays refused until the operator sets
    :attr:`gc_allow_execute`. A refused delete must not read as success.
    """
