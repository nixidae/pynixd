"""Handlers for BuildDerivation (op 36), and for BuildWithTerms (op 120), which administrators alone may send."""

from __future__ import annotations

import functools
from typing import TYPE_CHECKING, ClassVar

import anyio
import structlog

from nix_daemon_protocol.derivation_env import off_loop, text_size
from nix_daemon_protocol.logs import LogNext
from pynixd_store.store_path import StorePath

from ..build_beat import beating
from ..build_result import already_valid, failure, result_succeeded
from ..daemon_extensions import BuildWithTermsRequest
from ..exceptions import ClosingError, DelegationLoopError, PynixdError
from ..goals.resolution import _nix_drv_name, canonical_derivation, unparse_basic_derivation
from ..limits import BUILDS_AGAIN, outlasts
from ..serde import BuildDerivationRequest, BuildDerivationResponse, BuildMode, BuildResultStatus
from ..serde.auth import Role
from ..serde.context import ReadContext
from ..staging import InputsUnavailable
from ..store.engine_store import EngineStore
from ..store.sandbox_builder import input_rejected
from ..system_features import terms_of
from ..terms import TermsError
from ._base import Handler, read_request

if TYPE_CHECKING:
    from nix_daemon_protocol.wire_ops import WireResponse

    from ..build_queue import QueuedBuild
    from ..scheduler import Scheduler
    from ..serde import BuildResult, SetOptionsRequest
    from ..serde.context import RequestContext

logger = structlog.get_logger(__name__)


class _SessionError(PynixdError):
    """An error the client reads in place of an answer; the session goes on."""


async def _hold_realised(ctx: RequestContext, response: BuildDerivationResponse) -> None:
    """Hold the outputs whose paths only the build's end names."""
    realised = (response.result.realised_outputs() or {}).values()
    await ctx.proxy.hold({str(StorePath(str(r.out_path)).with_store_prefix()) for r in realised if r.out_path})


async def _brought_here(
    scheduler: Scheduler, build: QueuedBuild | None, response: BuildDerivationResponse
) -> BuildDerivationResponse:
    """*response*, once the outputs are here: *build* may have left them on its builder before this client joined it.

    The client's roots hold the outputs already: a build that leaves them there names each one before it starts.
    """
    if build is None or not build.held_outputs or not result_succeeded(response.result):
        return response
    outputs = set(build.request.derivation.output_paths().values())
    try:
        await scheduler.bring_here(str(build.request.drv_path), build.held_outputs, outputs)
    except InputsUnavailable as e:
        return BuildDerivationResponse(result=failure(str(e), BuildResultStatus.TRANSIENT_FAILURE))
    return response


async def _already_valid(ctx: RequestContext, request: BuildDerivationRequest) -> BuildResult | None:
    """The answer to *request* when the local store has each output, or ``None`` when it needs a build."""
    outputs = request.derivation.output_paths()
    paths = set(outputs.values())
    if request.build_mode != BuildMode.NORMAL or not paths or StorePath("") in paths:
        return None
    if not paths <= await ctx.proxy.local_store.query_valid_paths(paths):
        return None
    return already_valid(outputs)


class BuildDerivationHandler(Handler):
    """Server handler for BuildDerivation — scheduler or fallback to daemon."""

    op: ClassVar[int] = 36

    async def handle(self, ctx: RequestContext) -> WireResponse | None:
        """Decode BuildDerivation request, enqueue via scheduler or fallback to daemon, return result."""
        logger.debug("received_op")

        return await self._build(ctx, await read_request(BuildDerivationRequest, ReadContext.from_request(ctx)))

    async def _build(self, ctx: RequestContext, request: BuildDerivationRequest) -> WireResponse | None:
        """:meth:`_answer`, with the beat of ``docs/design/liveness.md``, part A, while it works."""
        try:
            return await beating(ctx.proxy.client, functools.partial(self._answer, ctx, request))
        except _SessionError as error:
            # Here, after the last beat: the error ends the log stream.
            await ctx.proxy.send_error(str(error))
            return None

    async def _answer(self, ctx: RequestContext, self_req: BuildDerivationRequest) -> BuildDerivationResponse:
        if ctx.role < Role.ADMIN:
            # Before Nix's own checks, so a refused derivation is never written. The path is the client's word,
            # and only names the derivation in the refusal.
            refused = ctx.proxy.goal_engine.role_refusal(str(self_req.drv_path), self_req.derivation)
            if refused is not None:
                rejected = input_rejected(refused)
                return rejected.model_copy(
                    update={"result": rejected.result.for_the_wire(ctx.proxy.standard_features)},
                )
            outputs = self_req.derivation.outputs.values()
            if not (outputs and all(output.is_ca for output in outputs)):
                # `daemon.cc:634`, after `startWork`, so the session goes on.
                raise _SessionError("you are not privileged to build input-addressed derivations")
            # `daemon.cc:642-653`: the client's path is not evidence, so Nix
            # writes the derivation and builds the path that it gets.
            try:
                canonical = canonical_derivation(self_req.derivation, _nix_drv_name(self_req.drv_path))
            except ValueError as exc:
                # `drv.type()` runs after `startWork`, so the session goes on.
                raise _SessionError(str(exc)) from exc
            self_req = self_req.model_copy(update={"derivation": canonical})
            name = f"{_nix_drv_name(self_req.drv_path)}.drv"
            text = await off_loop(text_size(canonical.env), lambda: unparse_basic_derivation(canonical))
            references = {str(path) for path in self_req.derivation.input_srcs}
            drv_path = await ctx.proxy.local_store.add_text_to_store(
                name, text, references, root=ctx.proxy.add_temp_root
            )
            self_req = self_req.model_copy(update={"drv_path": StorePath(path=drv_path)})

        # A build hook has one connection per build: it holds the inputs it copied here, and then the outputs.
        derivation = self_req.derivation
        outputs_known = {str(path) for path in derivation.output_paths().values() if path != StorePath("")}
        await ctx.proxy.hold({str(self_req.drv_path), *map(str, derivation.input_srcs), *outputs_known})

        engine = ctx.proxy.goal_engine
        refused = engine.sandbox_refusal(str(self_req.drv_path), derivation) or engine.unsandboxed_refusal(
            str(self_req.drv_path), derivation
        )
        if refused is not None:
            # Both answers from here: no builder gets the derivation. Nix looks for the outputs before it refuses. The
            # refusal is not `INPUT_REJECTED`, which is final: the pynixd that asks may have no such setting.
            answer_here = await _already_valid(ctx, self_req) or failure(refused)
            return BuildDerivationResponse(result=answer_here.for_the_wire(ctx.proxy.standard_features))

        if not ctx.proxy.use_scheduler_for_builds:
            if isinstance(self_req, BuildWithTermsRequest) and not isinstance(ctx.proxy.local_store, EngineStore):
                refused = "pynixd: this instance gives each build to a Nix daemon, which knows no terms of a build"
                return BuildDerivationResponse(result=failure(refused).for_the_wire(ctx.proxy.standard_features))
            logger.debug("handle_local_mode_fallback")
            result: BuildDerivationResponse = await ctx.proxy.local_store.execute(self_req)

            await _hold_realised(ctx, result)
            if result.result.status == 0:
                logger.debug("responded_op")
            return result.model_copy(
                update={"result": result.result.for_the_wire(ctx.proxy.standard_features)},
            )

        if ctx.proxy.scheduler is None:
            raise RuntimeError("BuildDerivation requires a configured scheduler")

        # The client's options reach the builder, as the build hook's SetOptions
        # does (`remote-store.cc:129`): `max-silent-time` and `timeout` apply.
        options = ctx.proxy.client.options if ctx.proxy.client is not None else None
        delegated = ctx.proxy.client is not None and ctx.proxy.client.delegated
        response = None
        while response is None:
            response = await self._build_once(ctx, ctx.proxy.scheduler, self_req, options, delegated=delegated)
        return response

    async def _build_once(
        self,
        ctx: RequestContext,
        scheduler: Scheduler,
        self_req: BuildDerivationRequest,
        options: SetOptionsRequest | None,
        *,
        delegated: bool,
    ) -> BuildDerivationResponse | None:
        """Queue the build, or join the one that is there, and wait for its end. ``None``: a time limit of another client
        ended it, and not this one's, so this client builds it again (:func:`~pynixd.limits.outlasts`)."""
        try:
            build_id, answer = await scheduler.build_derivation(
                self_req,
                options=options,
                delegated=delegated,
                askers=() if ctx.proxy.client is None else (ctx.proxy.client,),
                service=ctx.proxy.service,
            )
        except DelegationLoopError as exc:
            # A `BackendError` on the delegating side, which retries elsewhere.
            raise _SessionError(str(exc)) from exc
        # No wait since the enqueue. Outputs that are held already stay so until this client has them here; a build that
        # did not end yet sees that this client needs them.
        build = scheduler.queue.by_id.get(build_id)
        claim = None if build is None else scheduler.queue.claim_held(build)
        subscribed = False
        try:
            if ctx.proxy.client is not None:
                subscribed = await scheduler.queue.subscribe(build_id, ctx.proxy.client)
            logger.info(
                "build_derivation_enqueued",
                build_id=build_id,
                drv_path=self_req.drv_path,
                required_count=len(self_req.derivation.input_srcs),
            )
            ended = await answer.wait()
            if build is not None and outlasts(options, build.options, ended.result):
                logger.info("build_again_within_own_limits", build_id=build_id, error=str(ended.result.error_msg))
                if ctx.proxy.client is not None:
                    if subscribed:
                        await scheduler.queue.log_sent(build_id, ctx.proxy.client)
                    await ctx.proxy.client.send(LogNext(text=BUILDS_AGAIN))
                return None
            response = await _brought_here(scheduler, build, ended)
            await _hold_realised(ctx, response)
            if subscribed and ctx.proxy.client is not None:
                await scheduler.queue.log_sent(build_id, ctx.proxy.client)
            logger.debug("responded_op")
            # **The backend and this client negotiate their features apart.**
            # A backend that offers `realisation-with-path-not-hash` fills one
            # `builtOutputs` field of the result and leaves the other at
            # `None`, and this client reads whichever its own set names.
            # `for_the_wire` fills the one it will read. Issue #14.
            return response.model_copy(
                update={"result": response.result.for_the_wire(ctx.proxy.standard_features)},
            )
        finally:
            # Shielded: a hung-up client cancels this, and the release is what
            # ends a build nobody else wants. Issue #91.
            with anyio.CancelScope(shield=True):
                if subscribed and ctx.proxy.client is not None:
                    await scheduler.queue.unsubscribe(build_id, ctx.proxy.client)
                await scheduler.queue.release_standalone(build_id)
                if claim is not None:
                    await scheduler.queue.holds.release(claim)
                # The request answered and this client left the stream: a finished
                # build nobody else streams can go, log buffer and all.
                await scheduler.queue.prune()


class BuildWithTermsHandler(BuildDerivationHandler):
    """Server handler for BuildWithTerms: the build of op 36, with what its builder must give it."""

    op: ClassVar[int] = 120

    async def handle(self, ctx: RequestContext) -> WireResponse | None:
        if ctx.role < Role.ADMIN:
            # Not only a name that is missing in the handshake: that stops nobody.
            raise ClosingError(f"Operation '{BuildWithTermsRequest.name}' requires administrative privileges.")
        request = await read_request(BuildWithTermsRequest, ReadContext.from_request(ctx))
        try:
            terms_of(request)
        except TermsError as error:
            return BuildDerivationResponse(result=failure(str(error)).for_the_wire(ctx.proxy.standard_features))
        return await self._build(ctx, request)
