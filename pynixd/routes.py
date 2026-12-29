"""A client's rule that sends single builds to a pool: docs/design/build-routes.md.

Core knows no language. A plugin (``provisioning.route_plugin``) opens the text of a rule and gives back an :data:`Ask`,
which answers the facts of one derivation with JSON data. Here is the rest: what the facts and the answer hold, how long
a rule may take, and one answer for each derivation of a request.
"""

from __future__ import annotations

import enum
import math
import time
from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from typing import TYPE_CHECKING

import anyio
import structlog
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from nix_daemon_protocol.basic_derivation import structured_attrs

from .command_options import PynixdOption
from .exceptions import error_text

if TYPE_CHECKING:
    from collections.abc import Set

    from pynixd_store.store_path import StorePath

    from .serde import BasicDerivation

log = structlog.get_logger(__name__)

RULE_LIMIT = 5.0
"""Seconds a rule may take to open, for each answer, and to close. A measured answer takes under a millisecond."""


@dataclass(frozen=True, slots=True)
class DrvFacts:
    """What a rule sees of a derivation. The fields' names are the rule's, so they are Nix's and not Python's."""

    path: str
    name: str
    pname: str
    """The attribute, else the name without its version."""
    system: str
    features: list[str]
    attrs: list[str]
    """The names of the attributes. pynixd keeps the values of few structured ones, so it gives none."""
    fixedOutput: bool  # noqa: N815 -- the rule's name
    preferLocal: bool  # noqa: N815 -- the rule's name
    expectedSeconds: float | None  # noqa: N815 -- the rule's name
    """From the builds before; ``None`` with no history."""


type Ask = Callable[[DrvFacts], Awaitable[object]]
"""The answer to one derivation, as JSON data. Raises for a rule that fails; its text goes to the client."""
type OpenRule = Callable[[str], AbstractAsyncContextManager[Ask]]
"""Opens the text of a rule. It must end soon when it is cancelled. Leaving it closes the rule."""


class PoolRoute(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    name: str
    share: bool = True
    """Whether other builds may use the machine too."""
    timeout: float | None = Field(default=None, gt=0, allow_inf_nan=False)
    """Seconds the client waits for a machine, all waits for the build together. ``None``: until it leaves."""


class Route(BaseModel):
    """A rule's answer. An unknown key fails the build, so a spelling mistake does not build it here without a word."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    pool: PoolRoute | None = None


NO_ROUTE = Route()


class RouteError(ValueError):
    """A rule that gives no usable answer; the text is for the client."""


class RouteResult(enum.StrEnum):
    """The ``result`` label of ``pynixd_routes_total``."""

    NONE = "none"
    POOL = "pool"
    RESTS = "rests"
    TIMEOUT = "timeout"
    FAILED = "failed"


def facts_of(
    drv_path: StorePath,
    derivation: BasicDerivation,
    *,
    features: Set[str],
    fixed_output: bool,
    expected_seconds: float | None,
) -> DrvFacts:
    structured = structured_attrs(derivation.env)
    name = drv_path.base_name().removesuffix(".drv")
    pname = derivation.env.get("pname") if structured is None else structured.get("pname")
    return DrvFacts(
        path=str(drv_path),
        name=name,
        pname=pname if isinstance(pname, str) and pname else package_of(name),
        system=derivation.platform,
        features=sorted(features),
        attrs=sorted(derivation.env) if structured is None else list(structured.names),
        fixedOutput=fixed_output,
        preferLocal=derivation.build_local,
        expectedSeconds=expected_seconds,
    )


def package_of(name: str) -> str:
    """``builtins.parseDrvName``'s name: up to the first dash that no letter follows (``names.cc``)."""
    for i, char in enumerate(name[:-1]):
        if char == "-" and not name[i + 1].isalpha():
            return name[:i]
    return name


def read_route(answer: object) -> Route:
    """*answer* as a :class:`Route`; raises :exc:`RouteError` that names each wrong key."""
    try:
        return Route.model_validate(answer)
    except ValidationError as error:
        wrong = "; ".join(
            f"{'.'.join(str(part) for part in one['loc']) or 'the answer'}: {one['msg']}" for one in error.errors()
        )
        raise RouteError(f"the rule gave no route: {wrong}") from None


class RequestRule:
    """The rule of one request: open from the first derivation it must build until its builds are released.

    :meth:`run` owns the open rule, in a task of its own, since a rule must close in the task that opened it.
    """

    def __init__(self, open_rule: OpenRule, text: str) -> None:
        self._open_rule = open_rule
        self._text = text
        self._ask: Ask | None = None
        self._settled = anyio.Event()
        """Set once the rule is open, or never will be."""
        self._end = anyio.Event()
        self._broken: str | None = None
        """Why the rule answers nothing more: it did not open, or it took too long once."""
        self._turn = anyio.Lock()
        self._answers: dict[str, Route | RouteError] = {}

    async def run(self) -> None:
        """Hold the rule open until :meth:`close`. Shielded: only :meth:`close` and the limits end it."""
        opened = time.monotonic()
        with anyio.CancelScope(shield=True, deadline=anyio.current_time() + RULE_LIMIT) as scope:
            try:
                async with self._open_rule(self._text) as ask:
                    scope.deadline = math.inf
                    log.info("route_rule_opened", seconds=round(time.monotonic() - opened, 3))
                    self._ask = ask
                    self._settled.set()
                    await self._end.wait()
                    scope.deadline = anyio.current_time() + RULE_LIMIT
            except Exception as error:
                if self._end.is_set():
                    log.warning("route_rule_close_failed", exc_info=True)
                self._broken = error_text(error)
            finally:
                self._ask = None
                self._settled.set()
        if scope.cancelled_caught:
            if self._end.is_set():
                log.warning("route_rule_stuck", limit=RULE_LIMIT)
            self._broken = _too_long()

    def close(self) -> None:
        self._end.set()

    async def route(self, facts: DrvFacts) -> Route:
        """The rule's answer for one derivation, the same one for each output of it; raises :exc:`RouteError`."""
        await self._settled.wait()
        async with self._turn:
            answer = self._answers.get(facts.path)
            if answer is None:
                answer = self._answers[facts.path] = await self._answer(facts)
        if isinstance(answer, RouteError):
            raise answer
        return answer

    async def _answer(self, facts: DrvFacts) -> Route | RouteError:
        if self._ask is None or self._broken is not None:
            return RouteError(self._broken or "the rule is closed")
        try:
            with anyio.fail_after(RULE_LIMIT):
                return read_route(await self._ask(facts))
        except TimeoutError:
            # For the request, not for this derivation alone: a request of 1000 would wait 5 s for each.
            self._broken = _too_long()
            return RouteError(self._broken)
        except RouteError as error:
            return error
        except Exception as error:
            return RouteError(error_text(error))


def _too_long() -> str:
    return f"the rule in {PynixdOption.ROUTE} took longer than {RULE_LIMIT:.0f} s"
