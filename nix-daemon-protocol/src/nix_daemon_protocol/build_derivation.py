"""BuildDerivation operation — WireRequest/WireResponse types."""

from __future__ import annotations

from typing import TYPE_CHECKING, ClassVar, Self

from .basic_derivation import BasicDerivation
from .build_result import BuildMode, BuildResult
from .hintfmt import magenta
from .logging import deserialization_scope
from .store_path import StorePath
from .wire_ops import WireRequest, WireResponse

if TYPE_CHECKING:
    from .context import ReadContext

DRV_EXTENSION = ".drv"


def derivation_name(drv_path: StorePath) -> str:
    """`BasicDerivation::nameFromPath` (`derivations.cc:1001`): the name of a `.drv` path, without the extension."""
    if not drv_path.is_derivation():
        # `StorePath::requireDerivation` (`path.cc:73`).
        raise ValueError(f"store path '{magenta(drv_path.name)}' is not a valid derivation path")
    return drv_path.base_name().removesuffix(DRV_EXTENSION)


class BuildDerivationResponse(WireResponse):
    """BuildDerivation response — a BuildResult wrapped in the response body."""

    result: BuildResult


class BuildDerivationRequest(WireRequest):
    """BuildDerivation request — wire format after the op code.

    Wire fields (in order):
      drv_path:   length-prefixed StorePath string
      derivation: BasicDerivation struct
      build_mode: BuildMode
    """

    op: ClassVar[int] = 36
    response_type = BuildDerivationResponse
    forward: ClassVar[bool] = False

    drv_path: StorePath
    derivation: BasicDerivation
    build_mode: BuildMode

    @classmethod
    async def from_reader(cls, ctx: ReadContext) -> Self:
        """`daemon.cc:584`: the path names the derivation before a byte of it is read."""
        with deserialization_scope(ctx, cls):
            drv_path = StorePath.from_wire(await ctx.reader.read_string(), ctx)
            derivation = await BasicDerivation.read(ctx, derivation_name(drv_path))
            build_mode = BuildMode.from_wire_number(await ctx.reader.read_uint64())
            return cls(drv_path=drv_path, derivation=derivation, build_mode=build_mode)
