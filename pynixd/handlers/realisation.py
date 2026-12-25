"""Handlers for RegisterDrvOutput (op 42) and QueryRealisation (op 43): the build-trace key as Nix 2.34 reads it.

Without ``realisation-with-path-not-hash``, the key is one string, ``<hash>!<output>``, and RegisterDrvOutput carries the
whole realisation as one JSON string (``common-protocol.cc:56`` of 2.34). Nix reads both after ``startWork``
(``daemon.cc:958``, ``:972``), with ``DrvOutput::parse`` and the ``Realisation`` JSON reader. pynixd reads them with ports of
those (:mod:`pynixd_store.build_trace`), so it refuses what Nix refuses, in Nix's words, and keys the build trace as Nix's
database keys it: the hash in base16 with its algorithm. With the feature, the request reads as fields.
"""

from __future__ import annotations

from functools import partial
from typing import TYPE_CHECKING, ClassVar

import anyio.to_thread

from nix_daemon_protocol.constants import FEATURE_REALISATION_WITH_PATH
from nix_daemon_protocol.drv_output import DrvOutput
from nix_daemon_protocol.query_realisation import QueryRealisationRequest
from nix_daemon_protocol.realisation import Realisation
from nix_daemon_protocol.register_drv_output import RegisterDrvOutputRequest
from nix_daemon_protocol.signature import Signature
from nix_daemon_protocol.store_path import StorePath
from pynixd_store.build_trace import JSONError, parse_build_trace_entry, parse_drv_output
from pynixd_store.hintfmt import magenta
from pynixd_store.signing import (
    hash_keyed_realisation_fingerprint,
    key_settings,
    public_keys,
    realisation_fingerprint,
    verified,
)

from ..exceptions import ClosingError, PynixdError
from ..serde.auth import Role
from ..session import current
from ._base import Handler, read_request

if TYPE_CHECKING:
    from collections.abc import Collection, Mapping

    from nix_daemon_protocol.wire_ops import WireRequest

    from ..serde.context import RequestContext
    from ..trust import TrustPolicy


async def _execute(ctx: RequestContext, request: WireRequest) -> object | None:
    response: object | None = await ctx.proxy.execute(request)
    return response


async def _read_text(ctx: RequestContext) -> str:
    # Nix reads bytes; a byte that is no UTF-8 stays a surrogate, which the JSON reader refuses as nlohmann does.
    return (await ctx.proxy.read_context.reader.read_bytes()).decode(errors="surrogateescape")


def _trusted(
    policy: TrustPolicy, overrides: Mapping[str, str], fingerprint: str, signatures: Collection[Signature]
) -> bool:
    keys = public_keys(*key_settings(policy.trusted_public_keys, policy.secret_key_files, overrides))
    return verified(fingerprint.encode(), signatures, keys)


async def _refuse_unsigned(
    ctx: RequestContext, fingerprint: str, out_path: StorePath, signatures: Collection[Signature]
) -> None:
    """``LocalStore::registerDrvOutput`` with ``CheckSigs`` (``local-store.cc:671`` of 2.36), for an untrusted client.

    NIX-DEVIATION (#27): Nix 2.34 and 2.35 record what any client sends (``daemon.cc:958`` of 2.34), so one user
    names the output that another user's build of the same derivation then takes. pynixd checks on each of them.
    Nix 2.36 checks a trusted client too; here such a client may record an unsigned entry, as it may add an unsigned
    path. To reverse it, show an untrusted client that must record entries and can have no key.
    """
    if ctx.role >= Role.ADMIN:
        return
    policy = await ctx.proxy.local_store.trust_policy()
    # Without the feature the store refuses the operation itself, in Nix's words.
    if not policy.require_sigs or "ca-derivations" not in policy.experimental_features:
        return
    client = current().client
    overrides = client.options.overrides if client is not None and client.options is not None else {}
    try:
        trusted = await anyio.to_thread.run_sync(partial(_trusted, policy, overrides, fingerprint, signatures))
    except ValueError as error:
        raise PynixdError(str(error)) from error
    if not trusted:
        raise PynixdError(
            f"cannot register realisation '{magenta(out_path.name)}' because it lacks a signature by a trusted key"
        )


class RegisterDrvOutputHandler(Handler):
    """Server handler for RegisterDrvOutput. An untrusted client's entry needs a trusted signature."""

    op: ClassVar[int] = 42

    async def handle(self, ctx: RequestContext) -> object | None:
        """Read the realisation as Nix 2.34 reads it; the store records it."""
        read_context = ctx.proxy.read_context
        if FEATURE_REALISATION_WITH_PATH in read_context.features:
            request = await read_request(RegisterDrvOutputRequest, read_context)
            keyed, unkeyed = request.keyed_drv_output, request.unkeyed_realisation
            if keyed is None or unkeyed is None:
                raise ClosingError("the realisation has no id or no body")
            fingerprint = realisation_fingerprint(keyed.drv_path.name, keyed.output_name, unkeyed.out_path.name)
            await _refuse_unsigned(ctx, fingerprint, unkeyed.out_path, unkeyed.signatures)
            return await _execute(ctx, request)
        try:
            entry = parse_build_trace_entry(await _read_text(ctx))
        except JSONError as error:
            # What nlohmann throws is no `nix::Error`: `processConnection` sends it and closes (`daemon.cc:1119`).
            raise ClosingError(str(error)) from error
        except ValueError as error:
            raise PynixdError(str(error)) from error
        realisation = Realisation(
            id=DrvOutput(entry.key.to_string()),
            out_path=StorePath(entry.value.out_path.base()),
            signatures=[Signature(s) for s in sorted(entry.value.signatures)],
        )
        out_path = StorePath(entry.value.out_path.base())
        fingerprint = hash_keyed_realisation_fingerprint(
            realisation.id.drv_hash, realisation.id.output_name, out_path.name
        )
        await _refuse_unsigned(ctx, fingerprint, out_path, realisation.signatures)
        return await _execute(ctx, RegisterDrvOutputRequest(realisation=realisation))


class QueryRealisationHandler(Handler):
    """Server handler for QueryRealisation. Nix allows it to every client, ``daemon.cc:972`` of 2.34."""

    op: ClassVar[int] = 43

    async def handle(self, ctx: RequestContext) -> object | None:
        """Read the key as Nix 2.34 reads it; the store answers."""
        read_context = ctx.proxy.read_context
        if FEATURE_REALISATION_WITH_PATH in read_context.features:
            return await _execute(ctx, await read_request(QueryRealisationRequest, read_context))
        try:
            key = parse_drv_output(await _read_text(ctx))
        except ValueError as error:
            raise PynixdError(str(error)) from error
        return await _execute(ctx, QueryRealisationRequest(drv_output=DrvOutput(key.to_string())))
