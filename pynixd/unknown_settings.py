"""Which keys of a raw configuration no model reads.

pydantic's ``extra="forbid"`` cannot do this for a store: :class:`~pynixd.config.PressureSettings` is also a setting
outside the stores, a model that forbids cannot be told to allow, and a missing required key hides the misspelt one.
"""

from __future__ import annotations

from types import UnionType
from typing import TYPE_CHECKING, Annotated, Any, ClassVar, Final, Literal, Union, get_args, get_origin

from pydantic import BaseModel

if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping

    from pydantic.fields import FieldInfo

type Location = tuple[str | int, ...]

_TAGS: Final = ("type", "kind")
"""The fields that tell the members of a union apart: a store's ``type``, a derivation plugin's ``kind``."""


class SettingsNotes(BaseModel):
    """A settings model with fields or keys that need more than a yes or no."""

    internal_fields: ClassVar[frozenset[str]] = frozenset()
    """Fields that pynixd fills in itself: in a configuration they are unknown."""
    removed_settings: ClassVar[frozenset[str]] = frozenset()
    """Keys the model refuses itself, with a reason: they are left for it to see."""


def _members(annotation: Any) -> Iterator[Any]:  # noqa: ANN401 -- a type annotation is any object
    """*annotation* without :data:`~typing.Annotated`, a union as each of its members."""
    origin = get_origin(annotation)
    if origin is Annotated:
        yield from _members(get_args(annotation)[0])
    elif origin in (Union, UnionType):
        for member in get_args(annotation):
            yield from _members(member)
    else:
        yield annotation


def _takes(model: type[BaseModel], data: Mapping[Any, object]) -> bool:
    """Whether *model* can be the one that *data* describes: no tag, or the model's own."""
    for tag in _TAGS:
        field = model.model_fields.get(tag)
        if field is not None and get_origin(field.annotation) is Literal and tag in data:
            return data[tag] in get_args(field.annotation)
    return True


def _settings(model: type[BaseModel]) -> dict[str, FieldInfo | None]:
    """The fields of *model* by each name a configuration may give them; ``None`` for a key the model refuses itself."""
    names: dict[str, FieldInfo | None] = dict(model.model_fields)
    names.update({field.alias: field for field in model.model_fields.values() if field.alias is not None})
    if issubclass(model, SettingsNotes):
        names = {name: field for name, field in names.items() if name not in model.internal_fields}
        names.update(dict.fromkeys(model.removed_settings))
    return names


def _described(members: list[Any], data: Mapping[Any, object]) -> list[type[BaseModel]]:
    """The models among *members* that *data* can describe: by its tag, then by the settings it has to have.

    ``LocalSocketStoreSpec.bucket`` takes one of two caches with no tag, and only one of them needs a ``path``.
    """
    models = [m for m in members if isinstance(m, type) and issubclass(m, BaseModel) and _takes(m, data)]
    complete = [m for m in models if all(name in data for name, field in m.model_fields.items() if field.is_required())]
    return complete or models


def split_unknown(data: object, annotation: Any, at: Location = ()) -> tuple[object, list[Location]]:  # noqa: ANN401 -- a type annotation is any object
    """*data* without the keys that *annotation* has no field for, and where each of them is.

    A value of the wrong shape, or with a tag no model has, stays as it is: pydantic then says what is wrong. Where
    more than one model fits, a key is unknown when none of them has it.
    """
    members = list(_members(annotation))
    unknown: list[Location] = []
    if isinstance(data, dict):
        models = _described(members, data)
        mappings = [m for m in members if get_origin(m) is dict]
        if not models and not mappings:
            return data, unknown
        settings = {name: field for m in models for name, field in _settings(m).items()} if models else None
        known: dict[object, object] = {}
        for key, value in data.items():
            if settings is None:
                inner = get_args(mappings[0])[1]
            elif key in settings:
                field = settings[key]
                inner = None if field is None else field.annotation
            else:
                unknown.append((*at, key))
                continue
            known[key], below = split_unknown(value, inner, (*at, key))
            unknown += below
        return known, unknown
    if isinstance(data, list):
        items = [m for m in members if get_origin(m) in (list, set, tuple, frozenset)]
        if not items:
            return data, unknown
        kept: list[object] = []
        for index, value in enumerate(data):
            item, below = split_unknown(value, get_args(items[0])[0], (*at, index))
            kept.append(item)
            unknown += below
        return kept, unknown
    return data, unknown


def dotted(at: Location) -> str:
    """*at* as the documentation writes a setting: ``stores.local.gc_max_age``."""
    return ".".join(str(part) for part in at)
