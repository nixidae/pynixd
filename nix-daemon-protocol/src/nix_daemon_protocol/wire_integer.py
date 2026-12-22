"""Domain-specific unsigned integer values used on the daemon wire."""

from __future__ import annotations

from dataclasses import dataclass
from enum import IntEnum
from typing import Any, ClassVar, Self

from pydantic_core import core_schema

from .exceptions import DaemonProtocolError, SerialisationError
from .hintfmt import magenta


@dataclass(frozen=True)
class NixNum:
    """The C++ type that ``readNum<T>`` (``serialise.hh:568``) reads a wire number into.

    Every number is 64 bits on the wire, and Nix refuses one that does not fit *T*. :attr:`type_name` is
    ``typeid(T).name()``, which the refusal names.
    """

    type_name: str
    largest: int

    def check(self, number: int) -> int:
        """*number*, or :exc:`SerialisationError` in Nix's words when it does not fit."""
        if number > self.largest:
            raise SerialisationError(
                f"serialised integer {magenta(number)} is too large for type '{magenta(self.type_name)}'"
            )
        return number


UINT64 = NixNum("m", (1 << 64) - 1)
TIME_T = NixNum("l", (1 << 63) - 1)
BOOL = NixNum("b", 1)
"""``conn.from >> b`` for a ``bool b``, which is ``readNum<bool>``. Not every flag: ``readInt`` reads an ``unsigned int``."""
UINT8 = NixNum("h", (1 << 8) - 1)
UNSIGNED = NixNum("j", (1 << 32) - 1)
"""``unsigned int``, which ``readInt`` reads."""


def strict_bool(number: int) -> bool:
    """A flag read as ``readNum<bool>`` reads it."""
    return bool(BOOL.check(number))


class WireIntEnum(IntEnum):
    """An enum that Nix reads as ``readNum<T>``. Both codecs read it with :meth:`from_wire_number`, so a refusal comes from
    the reader, where Nix's comes from. A subclass says what a number no member has becomes."""

    _nix_num: ClassVar[NixNum]
    """What ``readNum`` reads the number into."""

    @classmethod
    def from_wire_number(cls, number: int) -> Self:
        """The member *number* reads as."""
        raise NotImplementedError


class ClampedWireEnum(WireIntEnum):
    """An enum that Nix reads as ``readNum<T>`` and then clamps to its largest member.

    ``class Verbosity(ClampedWireEnum, nix_num=UNSIGNED)`` is ``verbosityFromIntClamped(readInt(...))``.
    """

    def __init_subclass__(cls, *, nix_num: NixNum, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        cls._nix_num = nix_num

    @classmethod
    def from_wire_number(cls, number: int) -> Self:
        """The member *number* names, or the largest member for a larger number that fits :attr:`_nix_num`."""
        return cls(min(cls._nix_num.check(number), max(cls)))


class WireEnum(WireIntEnum):
    """An enum that Nix reads as ``readNum<T>`` and then a ``switch``, which refuses a number no member has.

    A subclass names both: ``class BuildMode(WireEnum, nix_num=UINT8, invalid="Invalid build mode")``.
    """

    _invalid: ClassVar[str]
    """What the ``default:`` arm of the ``switch`` throws."""

    def __init_subclass__(cls, *, nix_num: NixNum, invalid: str, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        cls._nix_num = nix_num
        cls._invalid = invalid

    @classmethod
    def from_wire_number(cls, number: int) -> Self:
        """The member *number* names, refused as Nix's reader refuses it."""
        checked = cls._nix_num.check(number)
        try:
            return cls(checked)
        except ValueError:
            raise DaemonProtocolError(cls._invalid) from None


class WireUInt64(int):
    """A typed Nix daemon ``uint64`` with Pydantic boundary support."""

    NIX_NUM: ClassVar[NixNum] = UINT64
    """What Nix reads this number into."""

    @classmethod
    def from_wire_number(cls, number: int) -> Self:
        """A number off the wire, refused as Nix refuses it when it does not fit :attr:`NIX_NUM`."""
        return cls(cls.NIX_NUM.check(number))

    def __new__(cls, value: int = 0) -> Self:
        return super().__new__(cls, value)

    @classmethod
    def __get_pydantic_core_schema__(
        cls,
        _source_type: Any,
        _handler: Any,
    ) -> core_schema.CoreSchema:
        """Validate and serialize as a bounded JSON integer."""
        return core_schema.no_info_after_validator_function(
            cls,  # type: ignore[arg-type]  # zuban-bug: zuban reads type[Self] as not Callable[[Any], Any]; mypy accepts the class as a callable
            core_schema.int_schema(ge=0, le=(1 << 64) - 1),
            serialization=core_schema.plain_serializer_function_ser_schema(
                int,
                return_schema=core_schema.int_schema(),
            ),
        )
