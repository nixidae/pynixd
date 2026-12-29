"""BuildWithTerms: a ``BuildDerivation`` that also says what its builder must give it (``docs/design/build-terms.md``)."""

from __future__ import annotations

from typing import TYPE_CHECKING, ClassVar, Self

from nix_daemon_protocol.build_derivation import BuildDerivationRequest
from nix_daemon_protocol.logging import deserialization_scope

if TYPE_CHECKING:
    from nix_daemon_protocol.context import ReadContext

MOST_TERMS_BYTES = 1 << 20


class BuildWithTermsRequest(BuildDerivationRequest):
    """Build with *terms*, or not at all. Administrators only.

    An operation of its own, so a daemon that does not know it answers an error. A setting that it does not know would
    cost one warning, and the build would run without its terms.
    """

    op: ClassVar[int] = 120
    is_extension: ClassVar[bool] = True

    terms: str
    """The JSON text of :class:`~pynixd.terms.Terms`, the last field on the wire."""

    @classmethod
    async def from_reader(cls, ctx: ReadContext) -> Self:
        base = await BuildDerivationRequest.from_reader(ctx)
        with deserialization_scope(ctx, cls):
            terms = await ctx.reader.read_string(str, MOST_TERMS_BYTES)
        return cls(drv_path=base.drv_path, derivation=base.derivation, build_mode=base.build_mode, terms=terms)
