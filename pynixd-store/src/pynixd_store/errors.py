"""The base of every pynixd error."""

from __future__ import annotations

from typing import Self

from .hintfmt import magenta


class PynixdError(Exception):
    """Base for all pynixd errors.

    :attr:`traces` are Nix's ``addTrace`` lines, outermost first. The daemon sends
    them with the error, and the client prints each above the message.
    """

    traces: tuple[str, ...] = ()

    def with_trace(self, hint: str) -> Self:
        """``addTrace``: *hint* goes in front of the traces already there."""
        self.traces = (hint, *self.traces)
        return self


class NoFiles(PynixdError):
    """A store holds no files on this machine, such as one over a bucket: what needs them has to go another way."""


class CollectedElsewhere(PynixdError):
    """A collection was asked of a store that another process collects (:attr:`StoreEngine.gc_elsewhere`)."""

    def __init__(self, store: str) -> None:
        super().__init__(
            f"pynixd deletes no garbage from the store '{magenta(store)}' ('{magenta('gc_elsewhere')}'): "
            "another process collects it"
        )


class CollectionsWait(PynixdError):
    """A collection that deletes was asked of a store whose roots are not all known yet (:attr:`StoreEngine.gc_waits_for`)."""

    def __init__(self, store: str, waits_for: str) -> None:
        super().__init__(f"pynixd deletes no garbage from the store '{magenta(store)}' yet: it waits for {waits_for}")


class NotARegularFile(PynixdError):
    """A read of a file met another kind of store object (Nix's ``NotARegularFile``)."""

    def __init__(self, path: object) -> None:
        super().__init__(f"'{magenta(path)}' is not a regular file")


class BucketFault(PynixdError):
    """A bucket refused a request, did not answer, or lost an object (:class:`bucket_content.NarBucket`)."""


class ForeignBucket(PynixdError):
    """A bucket store's catalog and bucket do not belong together: the bucket's id object is gone or names another."""


class BucketObjectGone(BucketFault):
    """The bucket answered that an object is not there: an answer about the object, not a fault of the bucket."""


class BucketObjectDamaged(BucketFault):
    """The bucket served an object whose bytes do not decode: an answer about the object, not a fault of the bucket."""
