"""Whether a local store's storage may change.

Who answers a store is its class: an :class:`EngineStore` that pynixd manages answers every operation, and a relay
(:class:`LocalStore`) sends each one to its daemon. What stays a mode is the storage, which ``read_only`` and
``immutable`` name. nixidae/nixidae#1318.
"""

from __future__ import annotations

from enum import StrEnum

__all__ = ["Storage"]


class Storage(StrEnum):
    """Whether the store's storage may change."""

    LIVE = "live"
    READ_ONLY = "read-only"
    """Nothing changes the store; another process may (``local?read-only=true``)."""
    IMMUTABLE = "immutable"
    """Read-only, and no process changes the storage: a read-only medium or a snapshot."""

    @property
    def read_only(self) -> bool:
        return self is not Storage.LIVE

    @classmethod
    def of(cls, *, read_only: bool, immutable: bool) -> Storage:
        """The storage the two flags name; :exc:`ValueError` for ``immutable`` without ``read_only``."""
        if immutable and not read_only:
            raise ValueError("immutable needs read_only: storage that cannot change takes no write")
        return cls.IMMUTABLE if immutable else cls.READ_ONLY if read_only else cls.LIVE
