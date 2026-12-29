"""What is built of a content-addressed closure, found by reading alone (``docs/design/answers-of-a-built-closure.md``).

``deepQueryPartialDerivationOutput`` (``outputs-query.cc``) of Nix's client: since Nix 2.35 a realisation is kept under the
resolved derivation, so to find the output of a derivation, the outputs of its inputs come first.
"""

from __future__ import annotations

from collections import defaultdict, deque
from dataclasses import dataclass, field
from enum import Enum, StrEnum
from typing import TYPE_CHECKING, NamedTuple

import anyio
import anyio.lowlevel

from nix_daemon_protocol.build_result import DUMMY_DRV_HASH
from nix_daemon_protocol.derivation_env import off_loop, text_size
from pynixd_store.store_path import StorePath

from ..serde import DrvOutput
from ..session import detached
from ..store.base import unmarked
from .resolution import resolve_derivation, resolved_drv_path

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Collection, Mapping

    from nix_daemon_protocol.signature import Signature
    from pynixd_store.drv_parser import ChildMapNode, Derivation

    from ..store.base import Store
    from .results import DynamicPathMap

__all__ = ["BuiltOutput", "BuiltOutputs", "Under"]


class Under(StrEnum):
    """Where the path of an output was found."""

    NAMED = "named"
    """The derivation names it: an input-addressed or a fixed output."""
    RESOLVED = "resolved"
    ORIGINAL = "original"
    """The derivation's own path: a substituter gave the realisation, or the client cannot resolve the derivation."""


@dataclass(frozen=True, slots=True)
class BuiltOutput:
    path: StorePath
    under: Under
    signatures: tuple[Signature, ...] = ()


class _None(Enum):
    UNKNOWN = "unknown"
    """No realisation. A derivation above it does not resolve, and the client asks under that one's own path."""
    IMPURE = "impure"
    """As :attr:`UNKNOWN`, and a row under its own path does not count either: each build makes a new output."""
    BROKEN = "broken"
    """A ``.drv`` that the client reads is missing. It stops there, so nothing above has an answer."""


type _Answer = BuiltOutput | _None


class _Key(NamedTuple):
    drv: str
    output: str


@dataclass(eq=False, slots=True)
class _Node:
    """A derivation with an output that it does not name."""

    path: str
    drv: Derivation
    asked: set[str] = field(default_factory=set)
    inputs: DynamicPathMap = field(default_factory=dict)
    lacks: int = 0
    unknown: list[_Key] = field(default_factory=list)
    """The inputs with no realisation. With one, the derivation does not resolve."""
    broken: bool = False
    ask_under: StorePath | None = None


class _Use(NamedTuple):
    """An output that *node* waits for, and its place in :func:`resolve_derivation`'s map."""

    node: _Node
    place: tuple[StorePath | str, ...]
    produced: ChildMapNode | None
    """The output is a ``.drv``, of which the node uses these outputs."""


@dataclass(slots=True)
class _Memory:
    answers: dict[_Key, _Answer] = field(default_factory=dict)
    leaned_on: set[_Key] = field(default_factory=set)
    """The unknown inputs of a derivation that has an answer under its original path."""


class BuiltOutputs:
    """The outputs that one request knows to be built, and those it looked for in vain.

    *hold* roots a path for the client (:attr:`GoalEngine.hold <pynixd.goals.engine.GoalEngine.hold>`).
    """

    def __init__(self, store: Store, hold: Callable[[Collection[StorePath]], Awaitable[None]] | None = None) -> None:
        self._store = store
        self._hold = hold
        self._memory = _Memory()
        self._rooted: set[str] = set()
        """The produced ``.drv`` files that are held for the client and valid."""
        self._walking = anyio.Lock()

    async def find(
        self, drv_path: StorePath, names: Collection[str], parsed: Derivation | None = None
    ) -> dict[str, BuiltOutput] | None:
        """Each output of *names*, or ``None`` when one is not known to be built. Its path may be gone from the store.

        "Not built" is remembered too: goals ask from the top down, and each would walk to the bottom again. What a build of
        this request makes wrong, :meth:`note` drops, or the goal finds the output in the early cut-off.

        *parsed* is the derivation at *drv_path*, from a caller that has it: a large one takes 0.6 s to parse
        (nixidae/nixidae#2319).
        """
        keys = {name: _Key(str(drv_path), name) for name in names}
        answers = self._memory.answers
        if any(key not in answers for key in keys.values()):
            async with self._walking:
                memory = self._memory
                answers = memory.answers
                await _Walk(
                    self._store, self._hold, memory, self._rooted, {} if parsed is None else {str(drv_path): parsed}
                ).run(list(keys.values()))
        found: dict[str, BuiltOutput] = {}
        for name, key in keys.items():
            answer = answers[key]
            if answer is _None.UNKNOWN:
                # The derivation resolves, and has a row under its own path alone. The client that asks for it gets the
                # path in this answer, as from Nix's daemon (`checkPathValidity`); one that asks for a derivation above
                # it finds nothing, so an input is never answered from here.
                answer = await ask(self._store, drv_path, name, Under.ORIGINAL) or _None.UNKNOWN
            if not isinstance(answer, BuiltOutput):
                return None
            found[name] = answer
        return found

    def note(self, drv_path: StorePath, outputs: Mapping[str, StorePath]) -> None:
        """A goal ended with *outputs*: drop what they make wrong.

        An output with another path than the remembered one voids what was resolved with that. So does the first path of an
        input that made a derivation unresolvable, when that one was answered under its original path. A walk that runs
        now ends with the old memory.
        """
        for name, path in outputs.items():
            key = _Key(str(drv_path), name)
            answer = self._memory.answers.get(key)
            if key in self._memory.leaned_on or (isinstance(answer, BuiltOutput) and str(answer.path) != str(path)):
                self._memory = _Memory()
                return
        if any(str(path).endswith(".drv") for path in outputs.values()):
            self.a_drv_came()

    def a_drv_came(self) -> None:
        """A ``.drv`` is there that was missing: an answer that failed for one is asked again."""
        kept: dict[_Key, _Answer] = {
            key: answer for key, answer in self._memory.answers.items() if answer is not _None.BROKEN
        }
        if len(kept) < len(self._memory.answers):
            self._memory = _Memory(kept, self._memory.leaned_on)


async def ask(store: Store, drv_path: StorePath, name: str, under: Under) -> BuiltOutput | None:
    """The realisation that *store* keeps under *drv_path*."""
    with detached():
        found = await store.find_realisation(DrvOutput(f"{DUMMY_DRV_HASH}!{name}"), drv_path, by_path=True)
    if found is None or found.out_path is None:
        return None
    return BuiltOutput(StorePath(str(found.out_path)), under, tuple(found.signatures))


class _Walk:
    """In rounds: read the derivations asked for, resolve the ones whose inputs have an answer, ask for their outputs."""

    def __init__(
        self,
        store: Store,
        hold: Callable[[Collection[StorePath]], Awaitable[None]] | None,
        memory: _Memory,
        rooted: set[str],
        drvs: dict[str, Derivation | None],
    ) -> None:
        self._store = store
        self._hold = hold
        self._answers = memory.answers
        self._leaned_on = memory.leaned_on
        self._rooted = rooted
        self._nodes: dict[str, _Node] = {}
        self._drvs = drvs
        self._produced: list[tuple[_Use, StorePath]] = []
        """A ``.drv`` that a build made and the derivation that uses its outputs, before the ``.drv`` is rooted."""
        self._settled: deque[tuple[_Use, _Key, _Answer]] = deque()
        """Answers on their way up. A list and not a call: a chain of 2,000 is deeper than Python's stack."""
        self._uses: defaultdict[_Key, list[_Use]] = defaultdict(list)
        self._asked: list[_Key] = []
        self._ready: list[_Node] = []

    async def run(self, keys: Collection[_Key]) -> None:
        self._asked = [key for key in keys if key not in self._answers]
        while self._asked or self._ready or self._produced:
            await self._root_the_produced()
            asked, self._asked = self._asked, []
            new = {key.drv for key in asked if key.drv not in self._drvs}
            self._drvs |= await self._store.read_derivations(new)
            for key in asked:
                self._begin(key)
            self._pass_on()
            ready, self._ready = self._ready, []
            for node in ready:
                await self._resolve(node)
            await self._look_up(ready)
            self._pass_on()
        # Only rows that lead in a circle are left: a produced `.drv` that uses itself. The client would never end.
        for key in (*keys, *self._uses):
            self._answers.setdefault(key, _None.BROKEN)

    async def _root_the_produced(self) -> None:
        """The client reads a produced ``.drv`` too, after this request, and nothing refers to it.

        So root it, then ask whether it is valid: a collection between the two would take it (nixidae/nixidae#1636).
        """
        produced, self._produced = self._produced, []
        new = {str(path): path for _, path in produced if str(path) not in self._rooted}
        if new and self._hold is not None:
            await self._hold(list(new.values()))
        async with anyio.create_task_group() as tasks:
            for path in new.values():
                tasks.start_soon(self._note_valid, path)
        for use, path in produced:
            if use.produced is not None and str(path) in self._rooted:
                self._use_tree(use.node, str(path), use.place, use.produced)
            else:
                self._break(use.node)
            self._give(use.node)
        self._pass_on()

    async def _note_valid(self, path: StorePath) -> None:
        with unmarked(), detached():
            if await self._store.is_valid_path(path):
                self._rooted.add(str(path))

    def _begin(self, key: _Key) -> None:
        drv = self._drvs[key.drv]
        named = None if drv is None else drv.output_paths().get(key.output)
        if drv is None or named is None:
            self._settle(key, _None.BROKEN)
        elif drv.is_impure:
            self._settle(key, _None.IMPURE)
        elif named.base():
            self._settle(key, BuiltOutput(named, Under.NAMED))
        elif (node := self._nodes.get(key.drv)) is None:
            self._open(_Node(key.drv, drv, {key.output}))
        elif node.broken:
            self._settle(key, _None.BROKEN)
        else:
            node.asked.add(key.output)
            if not node.lacks:
                self._ready.append(node)

    def _open(self, node: _Node) -> None:
        self._nodes[node.path] = node
        node.lacks = 1  # until each input is asked for
        if node.drv.should_resolve(ca_derivations=True):
            for path, names in node.drv.input_drvs.items():
                for name in names:
                    self._use(_Key(str(path), name), _Use(node, (path, name), None))
            for path, tree in node.drv.dynamic_input_drvs.items():
                self._use_tree(node, str(path), (path,), tree)
        self._give(node)

    def _use_tree(self, node: _Node, drv: str, chain: tuple[StorePath | str, ...], tree: ChildMapNode) -> None:
        for name in tree.outputs:
            self._use(_Key(drv, name), _Use(node, (*chain, name), None))
        for name, child in tree.children.items():
            self._use(_Key(drv, name), _Use(node, (*chain, name), child))

    def _use(self, key: _Key, use: _Use) -> None:
        use.node.lacks += 1
        if (answer := self._answers.get(key)) is not None:
            self._settled.append((use, key, answer))
            return
        if key not in self._uses:
            self._asked.append(key)
        self._uses[key].append(use)

    def _pass_on(self) -> None:
        while self._settled:
            self._take(*self._settled.popleft())

    def _take(self, use: _Use, key: _Key, answer: _Answer) -> None:
        if isinstance(answer, BuiltOutput):
            use.node.inputs[use.place] = answer.path
            if use.produced is not None:
                self._produced.append((use, answer.path))  # it is given when the `.drv` is rooted
                return
        elif answer is _None.BROKEN:
            self._break(use.node)
        else:
            use.node.unknown.append(key)
        self._give(use.node)

    def _give(self, node: _Node) -> None:
        node.lacks -= 1
        if not node.lacks and not node.broken:
            self._ready.append(node)

    def _break(self, node: _Node) -> None:
        if node.broken:
            return
        node.broken = True
        asked, node.asked = node.asked, set()
        for name in asked:
            self._settle(_Key(node.path, name), _None.BROKEN)

    def _settle(self, key: _Key, answer: _Answer) -> None:
        self._answers[key] = answer
        self._settled += [(use, key, answer) for use in self._uses.pop(key, ())]

    async def _resolve(self, node: _Node) -> None:
        if node.ask_under is not None:
            return
        original = StorePath(node.path)
        node.ask_under = original
        if not node.unknown and node.drv.should_resolve(ca_derivations=True):
            node.ask_under = await off_loop(
                text_size(node.drv.env),
                lambda: resolved_drv_path(resolve_derivation(node.drv, original, node.inputs), original),
            )
        await anyio.lowlevel.checkpoint()

    async def _look_up(self, nodes: list[_Node]) -> None:
        """Ask for the realisations of *nodes* at once: the store puts what is asked at the same time in one query."""
        async with anyio.create_task_group() as tasks:
            for node in nodes:
                asked, node.asked = node.asked, set()
                for name in asked:
                    tasks.start_soon(self._look_up_one, node, name)

    async def _look_up_one(self, node: _Node, name: str) -> None:
        path = node.ask_under
        if path is None:
            raise RuntimeError(f"{node.path} was not resolved")
        found = await ask(self._store, path, name, Under.ORIGINAL if node.unknown else Under.RESOLVED)
        if found is not None:
            self._leaned_on.update(node.unknown)
        self._settle(_Key(node.path, name), found or _None.UNKNOWN)
