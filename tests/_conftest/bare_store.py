"""An instance of a store class with no `__init__` run, for a test that asks only what the class is."""

from __future__ import annotations

from typing import TYPE_CHECKING, cast

if TYPE_CHECKING:
    from pynixd.store.base import Store


def bare[S: Store](cls: type[S], **attrs: object) -> S:
    """An instance of a throwaway subclass of *cls*, with *attrs* set on it.

    The subclass clears the abstract methods, so a test stubs only what it calls. `isinstance` answers as it does for
    *cls*, which is what an ability test asks.
    """
    sub = cast("type[S]", type(f"Bare{cls.__name__}", (cls,), {}))
    setattr(sub, "__abstractmethods__", frozenset())  # noqa: B010 -- typeshed's `type` lacks the attribute
    store = object.__new__(sub)
    vars(store).update(attrs)
    return store
