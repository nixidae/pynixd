"""A reference of a pydantic settings model, read from the code.

nixidae/nixidae#1997. ``settings`` renders each field of a model, and of every
model under it, from the string after the field::

    ```{settings} pynixd.config:PynixdSettings
    :internal: settings
    ```

One section for each model, titled with the path of its fields in the
configuration file: ``stores.<name>``. A field with no string fails the build.

``facts`` and ``answer`` do the same for what a rule gets and gives back (``docs/rules.md``). Their readers write
Nix, so they name the types of JSON.
"""

from __future__ import annotations

import ast
import enum
import importlib
import inspect
import json
import re
import textwrap
import types
from collections import deque
from dataclasses import dataclass, field
from pathlib import PurePath
from typing import TYPE_CHECKING, Any, ClassVar, Literal, Union, get_args, get_origin

from docutils.parsers.rst import directives
from pydantic import JsonValue
from sphinx.util.docutils import SphinxDirective

if TYPE_CHECKING:
    from collections.abc import Iterator

    from docutils.nodes import Node
    from pydantic import BaseModel
    from pydantic.fields import FieldInfo
    from sphinx.application import Sphinx

# The names that pick a member of a union: the section's title says them.
DISCRIMINATORS: tuple[str, ...] = ("type", "kind")


@dataclass(frozen=True, slots=True)
class Words:
    """What differs between a reference of settings and one of a rule."""

    label: str
    """Before the name of each link target."""
    more: str
    """Before the links to the sections of a field."""
    json: bool = False
    """Name the types of JSON, and not Python's."""
    defaults: bool = True


SETTINGS = Words("setting", "Settings")
FACTS = Words("fact", "See", json=True, defaults=False)
ANSWER = Words("answer", "See", json=True)


@dataclass(frozen=True, slots=True)
class Written:
    """What the source says of one field."""

    annotation: str
    doc: str | None


@dataclass(slots=True)
class Section:
    """One model at one path of the configuration file."""

    path: str
    model: type[BaseModel]
    # A model whose fields another section has.
    base: type[BaseModel] | None = None
    name: str = field(default="")


def is_model(value: object) -> bool:
    return isinstance(value, type) and hasattr(value, "model_fields")


def written_fields(model: type[BaseModel]) -> dict[str, Written]:
    """The annotation and the string of each field, the subclass before its bases."""
    found: dict[str, Written] = {}
    for cls in model.__mro__:
        if not is_model(cls) or cls.__module__.startswith("pydantic"):
            continue
        body = ast.parse(textwrap.dedent(inspect.getsource(cls))).body[0]
        if not isinstance(body, ast.ClassDef):
            raise TypeError(f"{cls} is no class in its source")
        for statement, after in zip(body.body, [*body.body[1:], None], strict=True):
            if not (isinstance(statement, ast.AnnAssign) and isinstance(statement.target, ast.Name)):
                continue
            doc = None
            if isinstance(after, ast.Expr) and isinstance(after.value, ast.Constant):
                doc = inspect.cleandoc(str(after.value.value))
            name = statement.target.id
            earlier = found.get(name)
            if earlier is None:
                found[name] = Written(_annotation(statement.annotation), doc)
            elif earlier.doc is None:
                found[name] = Written(earlier.annotation, doc)
    return found


def _annotation(node: ast.expr) -> str:
    """The type as the source writes it, without the metadata of ``Annotated``."""
    if isinstance(node, ast.Subscript) and ast.unparse(node.value) == "Annotated" and isinstance(node.slice, ast.Tuple):
        return ast.unparse(node.slice.elts[0])
    return ast.unparse(node)


def nested(annotation: Any) -> Iterator[tuple[str, type[BaseModel]]]:  # An annotation is any object.
    """Each model in a type, with what its path adds: ``.<name>`` for a mapping, ``[]`` for a list."""
    if is_model(annotation):
        yield "", annotation
        return
    suffix = {dict: ".<name>", list: "[]"}.get(get_origin(annotation), "")
    for argument in get_args(annotation):
        for inner, model in nested(argument):
            yield suffix + inner, model


def shared_base(models: list[type[BaseModel]]) -> type[BaseModel] | None:
    """The model that all of *models* extend."""
    for cls in models[0].__mro__:
        if is_model(cls) and not cls.__module__.startswith("pydantic") and all(issubclass(m, cls) for m in models):
            return cls
    return None


def discriminator(model: type[BaseModel]) -> str | None:
    """``type = "ssh"``, for a member of a union."""
    for name in DISCRIMINATORS:
        info = model.model_fields.get(name)
        if info is not None and get_origin(info.annotation) is Literal:
            return f"{name} = {json.dumps(get_args(info.annotation)[0])}"
    return None


def default_text(info: FieldInfo) -> str:
    """The default as JSON, or nothing for a default that is itself settings."""
    if info.is_required():
        return "required"
    value = info.get_default(call_default_factory=True)
    if is_model(type(value)):
        return ""
    if isinstance(value, set | frozenset):
        value = sorted(value)
    return f"default ``{json.dumps(value, default=_plain)}``"


def _plain(value: object) -> object:
    if isinstance(value, enum.Enum):
        return value.value
    if isinstance(value, PurePath):
        return str(value)
    raise TypeError(f"{value!r} has no JSON form")


_JSON: dict[object, tuple[str, str]] = {
    str: ("string", "strings"),
    bool: ("boolean", "booleans"),
    int: ("whole number", "whole numbers"),
    float: ("number", "numbers"),
    type(None): ("``null``", "``null``"),
    JsonValue: ("any value", "any values"),
}


def json_kind(annotation: Any, *, many: bool = False) -> str:  # An annotation is any object.
    """The type in the words of JSON: ``string or null``."""
    if annotation in _JSON:
        return _JSON[annotation][many]
    origin, arguments = get_origin(annotation), get_args(annotation)
    if origin is Literal:
        return " or ".join(f"``{json.dumps(each)}``" for each in arguments)
    if origin is list:
        return f"list{'s' if many else ''} of {json_kind(arguments[0], many=True)}"
    if origin is dict:
        return f"attribute set{'s' if many else ''} of {json_kind(arguments[1], many=True)}"
    if is_model(annotation):
        return "attribute sets" if many else "attribute set"
    if origin in (types.UnionType, Union):
        return " or ".join(json_kind(each, many=many) for each in arguments)
    raise TypeError(f"no word for the type {annotation!r}")


def label(words: Words, path: str, extra: str = "") -> str:
    return f"{words.label}-" + re.sub(r"[^a-z0-9]+", "-", f"{path} {extra}".lower()).strip("-")


def link(text: str, target: str) -> str:
    """A reference; ``<name>`` in its text must not read as the target."""
    return f":ref:`{text.replace('<', chr(92) + '<')} <{target}>`"


def sections(
    root: type[BaseModel], internal: frozenset[str], foreign: frozenset[str], words: Words = SETTINGS
) -> Iterator[str]:
    """The Markdown of *root* and of each model under it, nearest first."""
    queue = deque([Section("", root)])
    seen: dict[type[BaseModel], str] = {root: ""}
    while queue:
        section = queue.popleft()
        lines: list[str] = []
        fields = written_fields(section.model)
        own = inspect.get_annotations(section.model)
        for name, info in section.model.model_fields.items():
            if name in internal or (name in DISCRIMINATORS and get_origin(info.annotation) is Literal):
                continue
            written = fields[name]
            if section.base is not None and name in section.base.model_fields and name not in own:
                continue
            path = f"{section.path}.{name}" if section.path else name
            inner = [found for found in nested(info.annotation) if found[1].__name__ not in foreign]
            where = _enqueue(path, inner, queue, seen, words)
            if written.doc is None:
                raise ValueError(f"{section.model.__name__}.{name} has no string after it")
            if words.json:
                kind = json_kind(info.annotation)
            else:
                kind = f"``{written.annotation}``" if not inner else _shape(info.annotation)
            default = default_text(info) if words.defaults else ""
            experiment = any(type(mark).__name__ == "Experiment" for mark in info.metadata)
            facts = ", ".join(filter(None, [kind, default, "*experiment*" if experiment else ""]))
            doc = written.doc + (f"\n\n{words.more}: {where}." if where else "")
            lines += [f"``{name}`` ({facts})", textwrap.indent(doc, "    "), ""]
        if section.path:
            yield f"({label(words, section.path, section.name)})=\n## `{section.path}`" + (
                f", `{section.name}`" if section.name else ""
            )
            about = inspect.cleandoc(section.model.__doc__ or "")
            yield f"````{{eval-rst}}\n{about}\n````"
        if lines:
            yield "````{eval-rst}\n" + "\n".join(lines) + "\n````"


def _shape(annotation: Any) -> str:  # An annotation is any object.
    path = next(nested(annotation))[0]
    return {"": "object", ".<name>": "objects by name", "[]": "list of objects"}.get(path, "objects")


def _enqueue(
    path: str,
    inner: list[tuple[str, type[BaseModel]]],
    queue: deque[Section],
    seen: dict[type[BaseModel], str],
    words: Words,
) -> str:
    """Queue the models of one field that have no section, and link to the section of each."""
    if not inner:
        return ""
    models = [model for _, model in inner]
    at = path + inner[0][0]
    base = shared_base(models) if len(models) > 1 else None
    links = []
    if base is not None and base not in seen:
        seen[base] = label(words, at)
        queue.append(Section(at, base))
    if base is not None:
        links.append(link(at, seen[base]))
    for model in models:
        name = discriminator(model) or "" if len(models) > 1 else ""
        if model not in seen:
            seen[model] = label(words, at, name)
            queue.append(Section(at, model, base, name))
        links.append(link(name or at, seen[model]))
    return ", ".join(links)


class SettingsDirective(SphinxDirective):
    """The fields of ``module:Model``, and of every model under it."""

    required_arguments = 1
    words: ClassVar[Words] = SETTINGS
    option_spec: ClassVar[dict[str, object]] = {
        # Fields that the program sets, and no configuration.
        "internal": directives.unchanged,
        # Models that another program documents: they get no section.
        "foreign": directives.unchanged,
    }

    def run(self) -> list[Node]:
        name, _, model = self.arguments[0].partition(":")
        module = importlib.import_module(name)
        for source in (module.__file__, __file__):
            if source is not None:
                self.env.note_dependency(source)
        internal, foreign = (frozenset(self.options.get(name, "").split()) for name in ("internal", "foreign"))
        text = "\n\n".join(sections(getattr(module, model), internal, foreign, self.words))
        return self.parse_text_to_nodes(text, allow_section_headings=True)


class FactsDirective(SettingsDirective):
    """What a rule gets, from its model."""

    words = FACTS


class AnswerDirective(SettingsDirective):
    """What a rule may answer, from its model."""

    words = ANSWER


def setup(app: Sphinx) -> dict[str, object]:  # The metadata Sphinx reads: bools and strings.
    app.add_directive("settings", SettingsDirective)
    app.add_directive("facts", FactsDirective)
    app.add_directive("answer", AnswerDirective)
    return {"parallel_read_safe": True, "parallel_write_safe": True}
