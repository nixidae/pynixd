"""Rules, of the host and of a client, that say where single builds run: docs/design/build-routes.md and docs/design/rules.md.

Core knows no language. A plugin (:class:`RulePlugin`, ``rules.plugin``) opens the text of a rule and gives back an
:data:`Ask`, which answers the facts of one derivation with JSON data. Here is the rest: what the facts and the answer hold, how long
a rule may take, and one answer for each derivation of a request.
"""

from __future__ import annotations

import enum
import math
import time
from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, Protocol, Self, runtime_checkable

import anyio
import structlog
from pydantic import BaseModel, ConfigDict, Field, JsonValue, ValidationError, field_validator, model_validator

from nix_daemon_protocol.basic_derivation import structured_attrs
from nix_daemon_protocol.build_result import BuildMode
from pynixd_store.builder.plugin import SHARED_TREE, SavedTree, tree_name

from .command_options import PynixdOption, said_yes
from .exceptions import error_text
from .limits import Limit, SetLimit, terms_from
from .reach import Reach, RouteSource
from .system_features import derivation_features
from .terms import LEAST_MEMORY, Terms

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from pynixd_store.drv_parser import Derivation
    from pynixd_store.instance_state import BuildHistory
    from pynixd_store.store_path import StorePath

    from .serde import BasicDerivation

log = structlog.get_logger(__name__)

RULE_LIMIT = 5.0
"""Seconds a rule may take to open, for each answer, and to close. A measured answer takes under a millisecond."""


class _Facts(BaseModel):
    """Facts for a rule. The fields' names are the rule's, so they are Nix's and not Python's.

    The string after a field is its entry in ``docs/rules.md``, for the people who write rules.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)


class InputFacts(_Facts):
    """A derivation that this one builds with."""

    name: str
    """Such as ``clang-21.1.2``, with the version. The ``.drv`` of the derivation does not say the ``pname`` of its inputs."""
    path: str
    """Its ``.drv`` file."""


class MemoryFacts(_Facts):
    """How much memory the build needs: *base*, and *perCore* for each core that it gets."""

    base: int
    """Bytes that the build needs with any number of cores."""
    perCore: int  # noqa: N815 -- the rule's name
    """Bytes more for each core."""


class DrvFacts(_Facts):
    """The derivation. pynixd asks before its inputs are built, so nothing here depends on them."""

    name: str
    """Such as ``chromium-unwrapped-151.0``."""
    pname: str
    """Such as ``chromium-unwrapped``. When the derivation has no ``pname``, the name without its version."""
    path: str
    """The ``.drv`` file."""
    system: str
    """Such as ``aarch64-linux``."""
    builder: str
    """The program that runs the build. In nixpkgs that is nearly always ``bash``."""
    features: list[str]
    """What the derivation asks of a machine: its ``requiredSystemFeatures``, such as ``kvm``, and ``ca-derivations`` for one
    whose output path comes from its content."""
    outputs: dict[str, str | None]
    """The path of each output by its name. ``null`` when nobody knows the path before the build."""
    inputs: list[InputFacts]
    """The derivations that it names as inputs, by name. Not the inputs of these."""
    attrs: list[str]
    """The *names* of its attributes, and not the values: pynixd does not keep them all."""
    fixedOutput: bool  # noqa: N815 -- the rule's name
    """The derivation gives the hash of its output, as a download does."""
    preferLocal: bool  # noqa: N815 -- the rule's name
    """Its ``preferLocalBuild``."""
    expectedSeconds: float | None  # noqa: N815 -- the rule's name
    """How long the build runs, from the builds before. ``null`` when pynixd never saw one."""
    expectedMemory: MemoryFacts | None  # noqa: N815 -- the rule's name
    """How much memory the build needs, from the builds before. ``null`` when pynixd never measured one."""
    mode: Literal["build", "check", "repair"] | None
    """``check`` for ``--rebuild``, ``repair`` for ``--repair``. ``null`` in a dry run and in the plan before a build: the client
    does not say there what it wants."""


class ClientFacts(_Facts):
    """Who waits for the build. pynixd checked each of these itself; what a client only says of itself is not here."""

    transport: str = "unknown"
    """How the client is connected: ``unix`` on this machine, ``ssh``, or ``reverse`` for a controller that this pynixd dialled."""
    user: str | None = None
    """The user on this machine, from the kernel. ``null`` over SSH: the user name there is what the client says."""
    sshKey: str | None = None  # noqa: N815 -- the rule's name
    """The fingerprint of the key that the client logged in with, such as ``SHA256:1mCX…``, as ``ssh-keygen -l`` prints it. ``null``
    for a client that did not come over SSH."""


class Facts(_Facts):
    """The arguments that a rule can name, by their names. A plugin may add its own, such as NEL's ``lib``."""

    drv: DrvFacts
    """The derivation that must be built."""
    client: ClientFacts = ClientFacts()
    """Who waits for the build."""
    labels: dict[str, JsonValue] = Field(default_factory=dict)
    """What the rules before this one said about the derivation, in their answer's ``labels``. The rules of the host come before the one of the client.
    Ask with ``labels ? NAME``, as a derivation that no rule marked has none."""


type Ask = Callable[[Facts], Awaitable[object]]
"""The answer to one derivation, as JSON data. Raises for a rule that fails; its text goes to the client."""


@runtime_checkable
class RulePlugin(Protocol):
    """A language of rules. ``rules.plugin.factory`` names the class."""

    options_model: ClassVar[type[BaseModel]]
    """The settings in ``rules.plugin.options``."""

    def __init__(self, options: Any) -> None:  # Any: an instance of the plugin's own `options_model`
        """Raises for options that it cannot use: pynixd does not start."""
        ...

    def open(self, text: str) -> AbstractAsyncContextManager[Ask]:
        """Open the rule *text*. It must end soon when it is cancelled. Leaving it closes the rule."""
        ...


@dataclass(frozen=True, slots=True)
class Rule:
    source: str
    """Where it comes from, in the words of a message: the option's name, or the file."""
    text: str
    owner: RouteSource = RouteSource.CLIENT


def client_rule(options: Mapping[PynixdOption, str]) -> Rule | None:
    """The rule among a session's *options*; raises :exc:`RouteError` when it is there under both names."""
    given = [name for name in (PynixdOption.RULE, PynixdOption.ROUTE) if name in options]
    if len(given) > 1:
        raise RouteError(f"the session sends '{given[0]}' and '{given[1]}', two names of one option: send one")
    return Rule(given[0], options[given[0]]) if given else None


@dataclass(frozen=True, slots=True)
class RulesOfRequest:
    """The rules that a request asks about each of its builds."""

    host: tuple[Rule, ...] = ()
    client: Rule | None = None
    host_places: bool = True
    """Whether the rules of the host may name a pool, besides that they may refuse a build. Not when the client's options
    say where its builds run."""
    asked_for: ClientFacts = field(default_factory=ClientFacts)
    """The client that waits for the builds."""

    @property
    def in_order(self) -> tuple[Rule, ...]:
        """The last one that names a place decides."""
        return self.host if self.client is None else (*self.host, self.client)


def rules_of(
    host: tuple[Rule, ...], options: Sequence[Mapping[PynixdOption, str]], *, builders: bool, enabled: bool = True
) -> RulesOfRequest:
    """What the sessions with *options* ask: the rules of the *host*, and the first rule that one of them sent.

    *builders*: whether one of them sent Nix's option ``builders``. *enabled*: whether the rules of the host count when no
    session says so (``rules.enabled``). Raises :exc:`RouteError` for options that contradict each other or say nothing.
    """
    client = next((rule for rule in map(client_rule, options) if rule is not None), None)
    said = next((one[PynixdOption.HOST_RULES] for one in options if PynixdOption.HOST_RULES in one), None)
    try:
        wanted = enabled if said is None else said_yes(PynixdOption.HOST_RULES, said)
        # By its value: `pynixd-pool-only false` names no place.
        named = builders or any(
            one.get(PynixdOption.POOL) or said_yes(PynixdOption.POOL_ONLY, one.get(PynixdOption.POOL_ONLY, "false"))
            for one in options
        )
    except ValueError as error:
        raise RouteError(str(error)) from None
    return RulesOfRequest(host if wanted else (), client, host_places=not named)


class PoolRoute(BaseModel):
    """The build runs on a machine of this pool. pynixd rents one when none is up."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    name: str
    """The ``name`` of a pool in ``provisioning.pools``. A pool that does not exist, or cannot build for the ``system`` and the
    ``features`` of the derivation, fails the build."""
    next: list[str] = Field(default_factory=list)
    """More pools, the first choice first, for when ``name`` has no machine to give: its ``max_instances`` are all at work, or its
    provider has none. A machine that is up takes the build, whichever of the pools it belongs to. ``share`` and ``timeout`` count
    for all of them. Each one must be able to build the derivation."""
    only: bool = True
    """Whether the build runs on the pool and nowhere else. With ``false`` it may also run on this host and on each builder that
    it could use without the rule. A pool then starts a machine when all of them are busy for its ``pressure_wait``, or when
    none of them can build the derivation. Not for a derivation with ``preferLocal`` that one of them can build."""
    share: bool = True
    """Whether other builds may use the machine too. ``false`` waits for a machine with nothing else on it."""
    timeout: float | None = Field(default=None, gt=0, allow_inf_nan=False)
    """The seconds that the client waits for a machine, all waits for this build together; then the build fails. ``null``: until
    the client leaves. It is no limit for the build itself. Not with ``only = false``: such a build waits for no machine alone."""

    @model_validator(mode="after")
    def _waits_for_a_machine(self) -> Self:
        if self.timeout is not None and not self.only:
            raise ValueError("'timeout' is the wait for a machine, and with 'only = false' the build may run elsewhere")
        return self


MOST_OF_A_LIMIT: Final = 2**31 - 1
"""``SetOptions`` carries ``cores`` and ``max-silent-time`` in 32 bits."""


class Limits(BaseModel):
    """How much the build may take. Each counts for this build alone. All but ``memory`` are settings of Nix, and win over what the client's options say.
    When several rules set one, the last of them counts. Another client that started the same build before keeps its own."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    cores: int | None = Field(default=None, ge=0, le=MOST_OF_A_LIMIT)
    """Nix's ``cores``: what the build reads as ``NIX_BUILD_CORES``. ``0`` is all cores of the machine. The build gets fewer when
    pynixd knows from the builds before that the memory is too small for them, and no more than a store's ``build_cores``. A build that does not look at the variable takes what it wants."""
    timeout: int | None = Field(default=None, ge=0, le=MOST_OF_A_LIMIT)
    """Nix's ``timeout``: the seconds that the build may run, then it fails. ``0`` is no limit. The time before the build starts
    does not count, and a build that pynixd starts again has all of it again."""
    maxSilent: int | None = Field(default=None, ge=0, le=MOST_OF_A_LIMIT)  # noqa: N815 -- the rule's name, as nixpkgs' `meta.maxSilent`
    """Nix's ``max-silent-time``: the seconds that the build may write nothing to its log, then it fails. ``0`` is no limit."""
    memory: int | None = Field(default=None, ge=LEAST_MEMORY, le=2**63 - 1)
    """The most bytes of memory that all processes of the build have together, from 64 MiB. No setting of Nix. A build that needs
    more is ended and built again with half of the cores, down to one; then it fails. It gets no more than without the key.
    Only pynixd's own sandbox on Linux can hold a build to it. The build runs on such a builder, or fails."""

    def given(self) -> dict[Limit, int]:
        return {Limit(name): value for name, value in self.model_dump(exclude_none=True).items()}


class TreeRoute(BaseModel):
    """Which saved tree the build uses, of those with its ``impureCacheKey``. When several rules set a key, the last of them counts, for each key by itself."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    to: str | None = None
    """The name of the tree: the build starts from it, and saves its own as it. Without it, ``main``, the tree that all builds share. 1 to 64
    letters, digits, ``.``, ``_`` and ``-``, with a letter or a digit first."""
    seed: str | None = None
    """The name of the tree to start from while ``to`` has none. Without it, ``main``. When ``seed`` has none either, it is ``main`` too."""
    empty: bool | None = None
    """With ``true`` the build starts from nothing, and saves its tree as ``to``."""

    @field_validator("to", "seed")
    @classmethod
    def _is_a_name(cls, name: str | None) -> str | None:
        return None if name is None else tree_name(name)

    def over(self, before: SavedTree) -> SavedTree:
        """*before*, with what is set here in its place."""
        return SavedTree(
            before.to if self.to is None else self.to,
            before.seed if self.seed is None else self.seed,
            before.empty if self.empty is None else self.empty,
        )


NOTHING_OF_A_TREE: Final = TreeRoute()


class SandboxRoute(BaseModel):
    """What the build finds in its sandbox that its derivation does not ask for."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    plugins: list[str] | None = None
    """Derivation plugins for this build, by the feature that each one serves: ``impure-cache``, or ``extra-NAME`` for one of the
    kind ``extra``. When several rules set them, the last list counts. One that the derivation requires itself changes nothing. A plugin can change the output, and the path of the output does not say so. With
    ``rules.sign_plugin_outputs = false``, pynixd does not sign the outputs, and gives them to no hook and no cache. The build runs on a builder that has the plugin in ``derivation_plugins``, in pynixd's own
    sandbox on the host, or fails. It gets one plugin at most, together with that of its derivation, and any number of the kind ``extra``
    beside it."""
    tree: TreeRoute | None = None
    """Which saved tree the plugin ``impure-cache`` gives the build. Without it all builds with one ``impureCacheKey`` share one. A build without the plugin
    fails, and so does one that no builder with a ``bucket`` for its trees can take."""


class Route(BaseModel):
    """A rule's answer. The string after a field is its entry in ``docs/rules.md``.

    An unknown key fails the build, so a spelling mistake does not build it here without a word.
    """

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    pool: PoolRoute | None = None
    """The build runs on a rented machine."""
    builders: list[str] | None = Field(default=None, min_length=1)
    """The build runs on these builders and nowhere else: names in the setting ``stores``, and ``local`` for this host. Unlike with
    Nix's option ``--builders``, this host counts only when you name it. A builder that dials in, or that a client brought, has
    no name here. Another name fails the build, and so do builders of which none can build the derivation. One that is down is waited for, up to its ``unreachable_wait``."""
    limits: Limits | None = None
    """How many cores, how much time and how much memory the build may take."""
    sandbox: SandboxRoute | None = None
    """What the build finds in its sandbox."""
    labels: dict[str, JsonValue] | None = None
    """Names with any value, for the rules that come after this one: they get them as the argument ``labels``. pynixd does nothing else with them, and the build does not see them. Of two
    rules that give the same name, the later one counts. The rule of each trusted client can read them, so they are no place for a secret."""

    @model_validator(mode="after")
    def _one_place(self) -> Self:
        if self.pool is not None and self.builders is not None:
            raise ValueError("'pool' and 'builders' are two places, and a build has one")
        return self

    @property
    def names_a_place(self) -> bool:
        return self.pool is not None or self.builders is not None


@dataclass(frozen=True, slots=True)
class SetPlugins:
    names: tuple[str, ...]
    """Those that the derivation does not require itself."""
    rule: str
    owner: RouteSource
    unsigned: bool = False

    def words(self) -> str:
        each = " and ".join(f"'{name}'" for name in self.names)
        return f"the plugin{'s' if len(self.names) > 1 else ''} {each}"


@dataclass(frozen=True, slots=True)
class SetTree:
    tree: SavedTree
    rule: str
    """The last one that said something about the tree."""
    owner: RouteSource


@dataclass(frozen=True, slots=True)
class Ruling:
    """What all rules together say about one build."""

    place: Reach | None = None
    """``None`` leaves the place to the client's options and to pynixd."""
    limits: Mapping[Limit, SetLimit] = field(default_factory=dict)
    plugins: SetPlugins | None = None
    tree: SetTree | None = None

    @property
    def terms(self) -> Terms:
        """What the builder must give the build beside its derivation."""
        tree = SHARED_TREE if self.tree is None else self.tree.tree
        if self.plugins is None:
            return terms_from(self.limits, tree=tree)
        return terms_from(self.limits, self.plugins.names, unsigned=self.plugins.unsigned, tree=tree)

    @property
    def owners(self) -> set[RouteSource]:
        """Whose rules said something that counts."""
        others = {
            None if self.place is None else self.place.source,
            None if self.plugins is None else self.plugins.owner,
            None if self.tree is None else self.tree.owner,
        }
        return {owner for owner in others if owner is not None} | {limit.owner for limit in self.limits.values()}


NO_ROUTE = Route()


class RouteError(ValueError):
    """A rule that gives no usable answer; the text is for the client."""


class RuleFailure(RouteError):
    """What went wrong with *rule*; its text names the rule, and how a client goes on without one of the host."""

    def __init__(self, rule: Rule, said: str) -> None:
        self.rule = rule
        self.said = said
        if rule.owner is RouteSource.HOST:
            self.said += f"\nThis is a rule of the host. '--option {PynixdOption.HOST_RULES} false' leaves it out."
        super().__init__(f"'{rule.source}': {self.said}")


class RouteResult(enum.StrEnum):
    """The ``result`` label of ``pynixd_routes_total``."""

    NONE = "none"
    POOL = "pool"
    BUILDERS = "builders"
    LIMITS = "limits"
    SANDBOX = "sandbox"
    RESTS = "rests"
    TIMEOUT = "timeout"
    FAILED = "failed"


type Mode = Literal["build", "check", "repair"]

MODES: Final[dict[BuildMode, Mode]] = {BuildMode.NORMAL: "build", BuildMode.CHECK: "check", BuildMode.REPAIR: "repair"}


def facts_of(
    drv_path: StorePath,
    parsed: Derivation,
    derivation: BasicDerivation,
    *,
    history: BuildHistory | None = None,
    mode: BuildMode | None = None,
) -> DrvFacts:
    """The facts of *parsed*. *derivation* is its :func:`~pynixd_store.drv_parser.outline`."""
    structured = structured_attrs(derivation.env)
    name = name_of(drv_path)
    pname = derivation.env.get("pname") if structured is None else structured.get("pname")
    memory = None if history is None else history.memory
    inputs = sorted((name_of(path), str(path)) for path in {*parsed.input_drvs, *parsed.dynamic_input_drvs})
    return DrvFacts(
        path=str(drv_path),
        name=name,
        pname=pname if isinstance(pname, str) and pname else package_of(name),
        system=derivation.platform,
        builder=derivation.builder,
        features=sorted(derivation_features(derivation)),
        outputs={each.output_name: each.path or None for each in parsed.outputs},
        inputs=[InputFacts(name=each, path=path) for each, path in inputs],
        attrs=sorted(derivation.env) if structured is None else list(structured.names),
        fixedOutput=parsed.is_fixed_output,
        preferLocal=derivation.build_local,
        expectedSeconds=None if history is None or history.build_ms is None else history.build_ms / 1000,
        expectedMemory=None
        if memory is None
        else MemoryFacts(base=math.ceil(memory.base_bytes), perCore=math.ceil(memory.per_core_bytes)),
        mode=None if mode is None else MODES[mode],
    )


def name_of(drv_path: StorePath) -> str:
    return drv_path.base_name().removesuffix(".drv")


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
            f"{'.'.join(str(part) for part in one['loc']) or 'the answer'}: {one['msg'].removeprefix('Value error, ')}"
            for one in error.errors()
        )
        raise RouteError(f"the rule gave no route: {wrong}") from None


class RequestRule:
    """One rule of one request: open from the first derivation it must build until its builds are released.

    :meth:`run` owns the open rule, in a task of its own, since a rule must close in the task that opened it.
    """

    def __init__(self, plugin: RulePlugin, rule: Rule) -> None:
        self._plugin = plugin
        self._rule = rule
        self._ask: Ask | None = None
        self._settled = anyio.Event()
        """Set once the rule is open, or never will be."""
        self._end = anyio.Event()
        self._broken: str | None = None
        """Why the rule answers nothing more: it did not open, or it took too long once."""
        self._turn = anyio.Lock()
        self._answers: dict[tuple[str, str | None], Route | RouteError] = {}
        """By the path and the mode: one request can check a derivation, and build it for another."""

    async def run(self) -> None:
        """Hold the rule open until :meth:`close`. Shielded: only :meth:`close` and the limits end it."""
        opened = time.monotonic()
        with anyio.CancelScope(shield=True, deadline=anyio.current_time() + RULE_LIMIT) as scope:
            try:
                async with self._plugin.open(self._rule.text) as ask:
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

    async def route(self, facts: Facts) -> Route:
        """The rule's answer for one derivation, the same one for each output of it; raises :exc:`RouteError`."""
        await self._settled.wait()
        async with self._turn:
            key = (facts.drv.path, facts.drv.mode)
            answer = self._answers.get(key)
            if answer is None:
                answer = self._answers[key] = await self._answer(facts)
        if isinstance(answer, RouteError):
            raise answer
        return answer

    async def _answer(self, facts: Facts) -> Route | RouteError:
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
    return f"the rule took longer than {RULE_LIMIT:.0f} s"
