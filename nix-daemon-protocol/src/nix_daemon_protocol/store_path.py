"""A Nix store path: one class, holding the base name.

**Nix holds the base name and nothing else.**
``src/libstore/include/nix/store/path.hh``::

    class StorePath
    {
        std::string baseName;

The store directory is not part of the value. It belongs to the store, at
``StoreDirConfig::storeDir``, and ``printStorePath`` is what puts it in front.

This module used to hold a second, different :class:`StorePath`: a :class:`WireScalar`, so
a :class:`str`, holding the whole path -- while :mod:`pynixd_store.store_path` held the one
below. The two were not ``==``, did not hash alike, and a dict keyed by one
never answered the other. Issue #3 holds the measurement. There is one class
now, and :mod:`pynixd_store.store_path` re-exports it.

It is not a :class:`str`. Measured before the change: no call site depended on
the :class:`str`-ness. Every str method called on a store path in the repository was
in ``tests/functional``, and all of them were on ``stdout.strip()`` from a
subprocess. A :class:`str` subclass also makes the wrong thing easy -- ``path[:10]``
slices text that means nothing -- and it hides the question this class exists
to answer, which is which form a path is in.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import TYPE_CHECKING, Any, Self

from pydantic_core import core_schema

from .hintfmt import magenta
from .store_dir import store_dir, store_prefix
from .wire_scalar import WireScalar

if TYPE_CHECKING:
    from .context import ReadContext

MAX_NAME_LEN = 211
"""``StorePath::MaxPathLen``."""
HASH_LEN = 32
NIX32_CHARS = frozenset("0123456789abcdfghijklmnpqrsvwxyz")
_ANSI = re.compile(r"\x1b\[[0-9;]*m")


def check_name(name: str) -> None:
    """``checkName`` (``path.cc:12``), with Nix's messages: :exc:`ValueError` for a name Nix refuses.

    Nix counts the length in bytes. A non-ASCII character is illegal, and Nix names its first byte alone, which is no
    text; pynixd names the whole character.
    """
    if not name:
        raise ValueError("name must not be empty")
    if len(name.encode()) > MAX_NAME_LEN:
        raise ValueError(f"name '{magenta(name)}' must be no longer than {magenta(MAX_NAME_LEN)} characters")
    if name in {".", ".."}:
        raise ValueError(f"name '{magenta(name)}' is not valid")
    for dots in (".", ".."):
        if name.startswith(dots + "-"):
            raise ValueError(
                f"name '{magenta(name)}' is not valid: first dash-separated component must not be '{magenta(dots)}'"
            )
    for char in name:
        if not (char.isascii() and (char.isalnum() or char in "+-._?=")):
            raise ValueError(f"name '{magenta(name)}' contains illegal character '{magenta(char)}'")


def check_base(base: str) -> None:
    """``StorePath::StorePath`` (``path.cc:49``): :exc:`ValueError` for a base name that is no store path.

    Nix master's order and words (NixOS/nix#16580, after Nix 2.35): the hash's characters before the ``-`` after it,
    and "store path basename". Lengths in bytes, as C++ counts them.

    NIX-DEFECT (#23): Nix 2.34's ``StorePath::StorePath`` (``path.cc:45``) checks no ``-`` after the hash: ``name()``
    (``path.hh:70``) starts one byte later, whatever that byte is, so ``<hash>0-x`` names ``-x``. pynixd refuses it on
    every version, as Nix 2.35 does.
    """
    # Bytes that are no UTF-8 arrive as surrogates, and are refused below as Nix refuses the bytes.
    raw = base.encode(errors="surrogateescape")
    if len(raw) < HASH_LEN + 1:
        raise ValueError(f"'{magenta(base)}' is too short to be a valid store path basename")
    for char in raw[:HASH_LEN].decode(errors="replace"):
        if char not in NIX32_CHARS:
            raise ValueError(
                f"store path basename '{magenta(base)}' contains illegal base-32 character '{magenta(char)}'"
            )
    if raw[HASH_LEN : HASH_LEN + 1] != b"-":
        raise ValueError(f"'{magenta(base)}' can't name a store path because the hash part is not followed by a '-'")
    try:
        check_name(base[HASH_LEN + 1 :])
    except ValueError as error:
        # `checkPathName` (`path.cc:40`) quotes the inner message uncoloured.
        raise ValueError(f"path '{magenta(base)}' is not a valid store path: {_ANSI.sub('', str(error))}") from None


def canon_path(path: str) -> str:
    """``canonPath`` (``file-system.cc:96``) of a path it need not resolve: no ``.``, ``..``, doubled or trailing ``/``.

    Not :func:`os.path.normpath`: it keeps a leading ``//``, and Nix does not. :exc:`ValueError` in Nix's words for a
    path that is empty or relative.
    """
    if not path:
        raise ValueError("cannot canonicalise an empty path")
    if not path.startswith("/"):
        # `PathFmt` (`fmt.hh:114`): double quotes, inside the colour.
        raise ValueError(f"not an absolute path: {magenta(chr(34) + path + chr(34))}")
    parts: list[str] = []
    for part in path.split("/"):
        if part == "..":
            if parts:
                parts.pop()
        elif part not in {"", "."}:
            parts.append(part)
    return "/" + "/".join(parts)


class StorePath:
    """A Nix store path, held as its base name.

    The store directory is stripped on construction and put back by
    :meth:`__str__`, so a value never carries it twice and never carries it in one
    place and not another.
    """

    __slots__ = ("_path", "extrainfo")

    _path: str
    extrainfo: Any

    def __init__(self, path: str | StorePath = "", extrainfo: Any = None) -> None:
        if isinstance(path, StorePath):
            self._path = path._path
            self.extrainfo = extrainfo or path.extrainfo
        else:
            self._path = self._strip_prefix(str(path))
            self.extrainfo = extrainfo

    @staticmethod
    def _strip_prefix(path: str) -> str:
        """Remove the store directory, and refuse a path of another store.

        The refusal is the point. This kept an absolute path of another store
        whole, and :meth:`__str__` then put the store directory in front of it a
        second time. The result named no file, and nothing reported the
        mistake. Issue nixidae/nixidae#212 holds the measurement.
        """
        prefix = store_prefix()
        if path.startswith(prefix):
            return path[len(prefix) :]
        if path.startswith("/"):
            raise ValueError(f"{path!r} is not a path of the store at {store_dir()!r}")
        return path

    @classmethod
    def in_store(cls, path: str, directory: str) -> Self:
        """*path* of the store at *directory*, as ``StoreDirConfig::parseStorePath`` (``store-dir-config.cc:9``).

        Like Nix, it takes a spelling ``canonPath`` cleans (``/nix/store//x-foo/``) and refuses a base name
        ``StorePath::StorePath`` refuses. A binary cache may serve another store directory than pynixd's
        (``?store=``), and its narinfo names its paths in that directory.
        """
        if not path:
            raise ValueError("empty path is not a valid store path")
        canonical = canon_path(path)
        parent, _, base = canonical.rpartition("/")
        if (parent or "/") != canon_path(directory):
            raise ValueError(f"path {magenta(chr(34) + canonical + chr(34))} is not in the Nix store")
        check_base(base)
        return cls(base)

    @classmethod
    def canonical_in_store(cls, path: str, directory: str) -> Self:
        """*path* of the store at *directory*, as ``StoreDirConfig::parseStorePathCanonical`` (``store-dir-config.cc:34``).

        Only the spelling ``printStorePath`` writes: the store directory, one ``/``, a base name :func:`check_base` takes.
        ``/nix/store//x-foo`` and ``/nix/store/../x-foo`` are refused, where :meth:`in_store` cleans them first. Both
        refusals name the whole path, as Nix master does; Nix 2.35 named the text after the store directory in the
        second one (Lillecarl/nix#444).
        """
        if not path.startswith(directory) or path[len(directory) : len(directory) + 1] != "/":
            raise ValueError(f"path '{magenta(path)}' is not in the Nix store")
        base = path[len(directory) + 1 :]
        check_base(base)
        return cls(base)

    # ── the wire ───────────────────────────────────────────────────

    @classmethod
    def unchecked(cls, value: str) -> Self:
        """A path pynixd built itself: the base name or the whole path, not parsed."""
        return cls(value)

    @classmethod
    def from_wire(cls, value: str, ctx: ReadContext) -> Self:  # noqa: ARG003 -- the store directory is still a global
        """A path off the daemon wire, as ``CommonProto::Serialise<StorePath>::read`` (``common-protocol.cc:30``) reads it:
        ``parseStorePathCanonical``.

        :exc:`ValueError` in Nix's words for anything else. A client names paths here, and pynixd names files after
        them. An absent path (``std::optional<StorePath>``) is the empty string, which the optional reader answers
        before this. Nix before 2.37 read with ``parseStorePath``, which cleans ``/nix/store/x/../y-foo`` to a path;
        every Nix writes ``printStorePath``, so a client never sends a spelling only the old reader takes.

        The reader of the string caps it first (:meth:`max_wire_length`).
        """
        return cls.canonical_in_store(value, store_dir())

    @classmethod
    def max_wire_length(cls) -> int:
        """``maxCanonicalStorePathLen`` (``store-dir-config.hh:51``): the store directory, ``/``, the longest base name.

        ``CommonProto::Serialise<StorePath>::read`` reads no longer string: it refuses one ("string is too long")
        before its bytes are read, so a client cannot make the daemon take a store path of any length. Nix 2.35
        read the string whole.
        """
        return len(store_dir().encode()) + 1 + HASH_LEN + 1 + MAX_NAME_LEN

    @classmethod
    async def read_wire(cls, ctx: ReadContext) -> Self:
        """``CommonProto::Serialise<StorePath>::read``: the string, capped, then :meth:`from_wire`."""
        return cls.from_wire(await ctx.reader.read_string(str, cls.max_wire_length()), ctx)

    def to_wire(self) -> str:
        """The whole path, which is what the daemon wire carries.

        ``CommonProto::Serialise<StorePath>::write`` of Nix calls
        ``store.printStorePath``, and that is this. narinfo's ``References:``
        calls ``to_string()`` instead, which is :attr:`name` below -- a different
        codec, not a differently annotated field.
        """
        return str(self)

    def to_json_value(self) -> str:
        """What JSON carries: the base name.

        ``adl_serializer<nix::StorePath>::to_json``, ``src/libstore/path.cc:95``
        of Nix, writes ``storePath.to_string()``, and ``from_json`` builds one
        straight back from that string. So a :class:`Realisation`, which travels as
        JSON, carries ``abc-foo`` where the binary wire carries
        ``/nix/store/abc-foo``.

        **This is the whole of issue #4 in one pair of methods.** One value,
        two codecs, and the form belongs to the codec rather than to the
        value or to the field that holds it.
        """
        return self.name

    @classmethod
    def __get_pydantic_core_schema__(cls, _source: Any, _handler: Any) -> core_schema.CoreSchema:
        """Read either form, write the JSON one.

        The instance arm comes first so a :class:`StorePath` passes through; a string
        goes to the constructor, which takes the base name or the whole path,
        and checks neither: pynixd builds these values itself. The wire's
        reader is :meth:`from_wire`.
        """
        return core_schema.union_schema(
            [
                core_schema.is_instance_schema(cls),
                core_schema.no_info_after_validator_function(
                    cls.unchecked,
                    core_schema.str_schema(),
                ),
            ],
            serialization=core_schema.plain_serializer_function_ser_schema(cls.to_json_value),
        )

    # ── accessors ──────────────────────────────────────────────────

    @property
    def path(self) -> str:
        """The whole path. The spelling most of pynixd already uses."""
        return str(self)

    def base(self) -> str:
        """The base name, without the store directory."""
        return self._path

    @property
    def name(self) -> str:
        """The base name: what Nix's ``to_string()`` answers."""
        return Path(self._path).name

    def hash_part(self) -> str:
        """The 32-character hash in front of the name."""
        return self.name.split("-", 1)[0]

    def base_name(self) -> str:
        """The readable part, after the hash."""
        parts = self.name.split("-", 1)
        return parts[1] if len(parts) > 1 else ""

    def is_derivation(self) -> bool:
        return self._path.endswith(".drv")

    def to_path(self) -> Path:
        """The whole path, as a :class:`pathlib.Path`."""
        return Path(str(self))

    def with_store_prefix(self) -> StorePath:
        """Return self: :meth:`__str__` already puts the store directory first."""
        return self

    # ── str-adjacent helpers, on the base name ─────────────────────

    def endswith(self, suffix: str) -> bool:
        return self._path.endswith(suffix)

    def startswith(self, prefix: str) -> bool:
        return self._path.startswith(prefix)

    # ── dunders ────────────────────────────────────────────────────

    def __str__(self) -> str:
        if not self._path:
            return ""
        return store_prefix() + self._path

    def __repr__(self) -> str:
        inner = repr(self._path)
        if self.extrainfo:
            return f"StorePath({inner}, info={self.extrainfo!r})"
        return f"StorePath({inner})"

    def __eq__(self, other: object) -> bool:
        """Only another :class:`StorePath`.

        Not a :class:`str`. A path and its text are different things, and the whole
        reason this class exists is that there is more than one text for one
        path. ``str(path) == text`` says which text was meant.

        :attr:`extrainfo` is a debugging note and is not part of the value, so two
        paths that differ only there are equal and hash alike.
        """
        if isinstance(other, StorePath):
            return self._path == other._path
        return NotImplemented

    def __hash__(self) -> int:
        return hash(self._path)

    def __bool__(self) -> bool:
        return bool(self._path)

    def __len__(self) -> int:
        return len(self._path)

    def __lt__(self, other: object) -> bool:
        if isinstance(other, StorePath):
            return self._path < other._path
        return NotImplemented

    def __le__(self, other: object) -> bool:
        if isinstance(other, StorePath):
            return self._path <= other._path
        return NotImplemented

    def __json__(self) -> str:
        return str(self)


class StoreBaseName(WireScalar):
    """A store path spelled as its base name, ``StorePath::to_string``, where the wire carries no store directory.

    Read as ``StorePath{readString(...)}`` reads it (``daemon.cc:1065``): :exc:`ValueError` in Nix's words for a base name
    that is no store path.
    """

    @classmethod
    def from_wire(cls, value: str, ctx: ReadContext) -> Self:  # noqa: ARG003 -- a base name names no store directory
        """``StorePath::StorePath(std::string_view)``: :func:`check_base`."""
        check_base(value)
        return cls(value)
