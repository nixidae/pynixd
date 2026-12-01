"""Domain-specific unsigned integer values used on the daemon wire."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, ClassVar, Self

from pydantic_core import core_schema

from .exceptions import SerialisationError
from .hintfmt import magenta


@dataclass(frozen=True)
class NixNum:
    """The C++ type that `readNum<T>` (`serialise.hh:568`) reads a wire number into.

    Every number is 64 bits on the wire, and Nix refuses one that does not fit *T*. `type_name` is
    `typeid(T).name()`, which the refusal names.
    """

    type_name: str
    largest: int

    def check(self, number: int) -> int:
        """*number*, or `SerialisationError` in Nix's words when it does not fit."""
        if number > self.largest:
            raise SerialisationError(
                f"serialised integer {magenta(number)} is too large for type '{magenta(self.type_name)}'"
            )
        return number


UINT64 = NixNum("m", (1 << 64) - 1)
TIME_T = NixNum("l", (1 << 63) - 1)
BOOL = NixNum("b", 1)
"""`conn.from >> b` for a `bool b`, which is `readNum<bool>`. Not every flag: `readInt` reads an `unsigned int`."""


def strict_bool(number: int) -> bool:
    """A flag read as `readNum<bool>` reads it."""
    return bool(BOOL.check(number))


class WireUInt64(int):
    """A typed Nix daemon ``uint64`` with Pydantic boundary support."""

    NIX_NUM: ClassVar[NixNum] = UINT64
    """What Nix reads this number into."""

    @classmethod
    def from_wire_number(cls, number: int) -> Self:
        """A number off the wire, refused as Nix refuses it when it does not fit `NIX_NUM`."""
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
