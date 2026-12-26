"""Which store paths a request names: the access marks a local store records (:meth:`LocalStoreDB.mark_paths`).

And which of them an answer tells a client of (:func:`told_paths`).
"""

from __future__ import annotations

import functools
import types
from enum import Enum
from typing import TYPE_CHECKING, Any, Union, get_args, get_origin

from pydantic import BaseModel

from nix_daemon_protocol.is_valid_path import IsValidPathRequest, IsValidPathResponse
from nix_daemon_protocol.query_path_info import QueryPathInfoRequest, QueryPathInfoResponse
from nix_daemon_protocol.query_path_infos import QueryPathInfosRequest, QueryPathInfosResponse
from nix_daemon_protocol.query_valid_paths import QueryValidPathsRequest, QueryValidPathsResponse

from ..daemon_extensions.query_closure import QueryClosureRequest, QueryClosureResponse
from ..daemon_extensions.query_closure_with_info import QueryClosureWithInfoRequest, QueryClosureWithInfoResponse
from ..serde import StorePath

if TYPE_CHECKING:
    from nix_daemon_protocol.wire_ops import WireRequest, WireResponse

_SCALAR_ANNOTATIONS = (str, bytes, int, float, bool)
"""Annotations whose values never pass the :func:`isinstance` below.

A field keeps its scan unless its annotation is one of these, an enum, a
non-:class:`StorePath` model, or a dict: the runtime only unwraps a :class:`StorePath`
and a flat container of them, so anything else contributes nothing.
Everything uncertain -- :class:`Any`, a missing annotation, a union, a container,
a custom class -- keeps its scan, and a new operation that carries a
:class:`StorePath` is still counted on the day it is added.
"""


def _may_hold_paths(annotation: Any) -> bool:
    """Whether a value of *annotation* could pass the scan in :func:`referenced_paths`."""
    if annotation is None or annotation is Any:
        return True
    if annotation is StorePath:
        return True
    if isinstance(annotation, type):
        if issubclass(annotation, StorePath):
            return True
        if issubclass(annotation, (list, set, frozenset, tuple)):
            return True
        # Certain non-carriers: scalars, enums, nested models, anything else
        # the runtime `isinstance` cannot match.
        return not issubclass(annotation, (*_SCALAR_ANNOTATIONS, Enum, BaseModel, dict))
    origin = get_origin(annotation)
    if origin in (list, set, frozenset, tuple):
        return True
    if origin is dict:
        # The runtime only unwraps a `StorePath` and a flat container of
        # them; a mapping is never scanned, so its paths stay uncounted
        # either way.
        return False
    if origin is Union or origin is types.UnionType:
        return any(_may_hold_paths(arg) for arg in get_args(annotation) if arg is not type(None))
    return True


@functools.lru_cache(maxsize=256)
def _path_field_names(cls: type) -> tuple[str, ...]:
    """The fields of *cls* that can name a store path, resolved once.

    A build sends an operation for every derivation of its closure, and the
    scan below runs for each one. The declaration does not change between
    operations, so the field selection is per class and the values per
    operation.
    """
    try:
        fields = cls.model_fields
    except AttributeError:
        return ()
    return tuple(name for name, field in fields.items() if _may_hold_paths(field.annotation))


def referenced_paths(request: object) -> set[str]:
    """Every store path that a request names in its own fields.

    The fields are the declaration, so this reads the model rather than a
    list of operations that somebody has to keep current. A new operation
    that carries a :class:`StorePath` is counted on the day it is added.

    Only the fields of the request itself. A nested model, such as the
    :class:`BasicDerivation` of a build, names the paths that the build will
    *produce*, and a path that does not exist yet was referenced by nothing.
    """
    if not isinstance(request, BaseModel):
        return set()
    names = _path_field_names(type(request))  # type: ignore[arg-type]  # zuban-bug: zuban checks type[BaseModel] against Hashable through BaseModel's __eq__-derived __hash__ = None; mypy accepts the class object
    if not names:
        return set()
    found: set[str] = set()
    for name in names:
        value = getattr(request, name, None)
        if isinstance(value, StorePath):
            found.add(str(value))
        elif isinstance(value, (set, frozenset, list, tuple)):
            found.update(str(item) for item in value if isinstance(item, StorePath))
    found.discard("")
    return found


TELLS_OF_PATHS = (
    IsValidPathRequest,
    QueryPathInfoRequest,
    QueryPathInfosRequest,
    QueryValidPathsRequest,
    QueryClosureRequest,
    QueryClosureWithInfoRequest,
)
"""The requests a client sends before it copies paths. It sends no ``AddTempRoot`` with them."""


def told_paths(request: WireRequest, response: WireResponse) -> set[str]:
    """The paths of *request*, one of :data:`TELLS_OF_PATHS`, that *response* names as valid."""
    match response:
        case IsValidPathResponse() | QueryPathInfoResponse():
            return referenced_paths(request) if response.valid else set()
        case QueryValidPathsResponse() | QueryClosureResponse():
            return {str(path) for path in response.paths}
        case QueryPathInfosResponse() | QueryClosureWithInfoResponse():
            return {str(info.path) for info in response.infos}
        case _:
            return set()
