"""The rules of the shared pool store as a model that tries each order of events. ``docs/design/shared-pool-store.md``, "Why no lock is needed".

Two paths: *REF*, and *TOP* that refers to it. Machines add them, others sweep, collect and list. Each request to the bucket lands at any
time after it was sent, also after its machine died or gave up. Each transaction of the catalog is one event. A claim is never too young.

The model has what ``SharedPoolStore`` does, one event for each of its requests. Change both together.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final, NamedTuple

if TYPE_CHECKING:
    from collections.abc import Iterator

REF: Final = 0
TOP: Final = 1
PATHS: Final = (REF, TOP)
OLD: Final = "Z"
"""The object of an add that ended before the model starts."""


@dataclass(frozen=True, slots=True)
class Rules:
    """The rules of the page. A test switches one off and expects a fault."""

    foreign_key: bool = True
    """No registration without the reference."""
    referrers: bool = True
    """No collection of a path that another refers to."""
    mark: bool = True
    """A delete marks the row, so that no registration finds it."""
    condition: bool = True
    """A narinfo goes only where none is."""
    version: bool = True
    """A delete of a narinfo names the version that was read."""
    listing: bool = True
    own_name: bool = True
    """A registration finds the row by the name of its own object."""
    read_first: bool = True
    """After a refused narinfo: read it, then ask for the row. Not the reverse."""


@dataclass(frozen=True, slots=True)
class Case:
    machines: tuple[tuple[int, ...], ...]
    """What each machine adds, in order."""
    collectors: tuple[int, ...] = (1,)
    """How many paths each collector may take."""
    deaths: int = 1
    unanswered: int = 0
    """How many requests get no answer in time, and are sent again or given up."""
    start: str = "empty"
    """``empty``; ``both`` paths there; ``ref`` there; ``late``: *REF* there, and an old narinfo of *TOP*."""


class Row(NamedTuple):
    name: str
    marked: bool = False


class Sent(NamedTuple):
    """A request that has not landed."""

    kind: str
    path: int
    name: str
    by: int
    copy: int
    """The second time that one request goes out."""


class State(NamedTuple):
    valid: tuple[bool, ...]
    rows: tuple[Row | None, ...]
    objects: frozenset[tuple[int, str]]
    narinfos: tuple[str | None, ...]
    """The object that each path's narinfo names."""
    net: frozenset[Sent]
    at: tuple[tuple[Any, ...], ...]  # Any: a step has the fields that it needs.
    """The next step of each machine and collector."""
    deaths: int = 0
    unanswered: int = 0


DONE: Final = ("done",)
DEAD: Final = ("dead",)


def _put[T](of: tuple[T, ...], at: int, value: T) -> tuple[T, ...]:
    return (*of[:at], value, *of[at + 1 :])


def first_state(case: Case) -> State:
    old = Row(OLD)
    there: tuple[bool, bool]
    narinfos: tuple[str | None, str | None]
    match case.start:
        case "empty":
            there, narinfos = (False, False), (None, None)
        case "both":
            there, narinfos = (True, True), (OLD, OLD)
        case "ref":
            there, narinfos = (True, False), (OLD, None)
        case "late":
            there, narinfos = (True, False), (OLD, OLD)
        case _:
            raise ValueError(case.start)
    return State(
        valid=there,
        rows=tuple(old if one else None for one in there),
        objects=frozenset((path, OLD) for path in PATHS if there[path]),
        narinfos=narinfos,
        net=frozenset(),
        at=(*(("add", todo[0]) for todo in case.machines), *(("collect", count) for count in case.collectors)),
    )


class Model:
    def __init__(self, case: Case, rules: Rules) -> None:
        self.case = case
        self.rules = rules

    def next_states(self, state: State) -> Iterator[State]:
        for sent in state.net:
            yield self._land(state, sent)
        for who, step in enumerate(state.at):
            if step in (DONE, DEAD):
                continue
            if state.deaths < self.case.deaths:
                yield state._replace(at=_put(state.at, who, DEAD), deaths=state.deaths + 1)
            if step[0] == "wait":
                yield from self._give_up(state, who, step)
            elif who < len(self.case.machines):
                yield from self._add(state, who, step)
            else:
                yield from self._collect(state, who, step)

    def _land(self, state: State, sent: Sent) -> State:
        """A request reaches the bucket. Its machine goes on, if it still waits for this one."""
        path, name = sent.path, sent.name
        objects, narinfos, taken = state.objects, state.narinfos, True
        match sent.kind:
            case "put object":
                objects |= {(path, name)}
            case "delete object":
                objects -= {(path, name)}
            case "put narinfo" if self.rules.condition and narinfos[path] is not None:
                taken = False
            case "put narinfo":
                narinfos = _put(narinfos, path, name)
            case "delete narinfo" if narinfos[path] == name or not self.rules.version:
                narinfos = _put(narinfos, path, None)
        at = state.at
        if at[sent.by][:2] == ("wait", sent):
            following = at[sent.by][2]
            at = _put(at, sent.by, following if taken else ("refused", path))
        return state._replace(objects=objects, narinfos=narinfos, net=state.net - {sent}, at=at)

    def _send(self, state: State, who: int, kind: str, path: int, name: str, following: Any, copy: int = 0) -> State:
        sent = Sent(kind, path, name, who, copy)
        return state._replace(net=state.net | {sent}, at=_put(state.at, who, ("wait", sent, following)))

    def _give_up(self, state: State, who: int, step: tuple[Any, ...]) -> Iterator[State]:
        _, sent, following = step
        if state.unanswered >= self.case.unanswered or sent.copy or who >= len(self.case.machines):
            return
        state = state._replace(unanswered=state.unanswered + 1)
        if sent.kind == "put narinfo":
            yield self._send(state, who, sent.kind, sent.path, sent.name, following, copy=1)
        if sent.kind in ("put narinfo", "put object"):
            yield state._replace(at=_put(state.at, who, ("fail", sent.path)))

    def _after_add(self, who: int, path: int) -> tuple[Any, ...]:
        todo = self.case.machines[who]
        following = todo.index(path) + 1
        return ("add", todo[following]) if following < len(todo) else DONE

    def _add(self, state: State, who: int, step: tuple[Any, ...]) -> Iterator[State]:
        kind, path = step[0], step[1]
        me = "ABC"[who]
        row, narinfo = state.rows[path], state.narinfos[path]

        def go(to: tuple[Any, ...], **changed: Any) -> State:  # Any: fields of State
            return state._replace(at=_put(state.at, who, to), **changed)

        match kind:
            case "add" if row is None:
                yield go(("upload", path), rows=_put(state.rows, path, Row(me)))
            case "add" if state.valid[path]:
                yield go(self._after_add(who, path))
            case "add" if row is not None:
                yield go(DONE)
                marked = _put(state.rows, path, Row(row.name, self.rules.mark))
                yield go(("clean narinfo", path, row.name, step), rows=marked)
            case "upload":
                yield self._send(state, who, "put object", path, me, ("publish", path))
            case "publish":
                yield self._send(state, who, "put narinfo", path, me, ("register", path))
            case "refused" if self.rules.read_first:
                if narinfo is None:
                    yield go(("publish", path))
                elif narinfo == me:
                    yield go(("register", path))
                else:
                    yield go(("replace", path, narinfo))
            case "refused":
                yield go(("read late", path) if row == Row(me) else ("fail", path))
            case "replace":
                if row == Row(me):
                    yield self._send(state, who, "delete narinfo", path, step[2], ("publish", path))
                else:
                    yield go(("fail", path))
            case "read late":
                if narinfo is None:
                    yield go(("publish", path))
                elif narinfo == me:
                    yield go(("register", path))
                else:
                    yield self._send(state, who, "delete narinfo", path, narinfo, ("publish", path))
            case "register":
                own = row == Row(me) if self.rules.own_name else row is not None
                whole = path == REF or state.valid[REF] or not self.rules.foreign_key
                if own and whole and not state.valid[path]:
                    yield go(self._after_add(who, path), valid=_put(state.valid, path, True))
                else:
                    yield go(("fail", path))
            case "fail":
                yield self._send(state, who, "delete narinfo", path, me, ("fail object", path))
            case "fail object":
                yield self._send(state, who, "delete object", path, me, ("fail row", path))
            case "fail row":
                gone = row == Row(me) and not state.valid[path]
                yield go(DONE, rows=_put(state.rows, path, None) if gone else state.rows)
            case _:
                yield from self._clean(state, who, step)

    def _collect(self, state: State, who: int, step: tuple[Any, ...]) -> Iterator[State]:
        if step[0] != "collect":
            yield from self._clean(state, who, step)
            return
        yield state._replace(at=_put(state.at, who, DONE))
        if not step[1]:
            return
        following = ("collect", step[1] - 1)
        for path in PATHS:
            row = state.rows[path]
            needed = path == REF and state.valid[TOP] and self.rules.referrers
            if row is not None and not (state.valid[path] and needed):
                yield state._replace(
                    valid=_put(state.valid, path, False),
                    rows=_put(state.rows, path, Row(row.name, self.rules.mark)),
                    at=_put(state.at, who, ("clean narinfo", path, row.name, following)),
                )
            stray = state.narinfos[path]
            if stray is not None and row is None:
                yield self._send(state, who, "delete narinfo", path, stray, following)
        for path, name in state.objects:
            if state.rows[path] != Row(name):
                yield self._send(state, who, "delete object", path, name, following)

    def _clean(self, state: State, who: int, step: tuple[Any, ...]) -> Iterator[State]:
        """The clean-up of a name whose row is marked: narinfo, object, row."""
        kind, path, name, following = step
        match kind:
            case "clean narinfo":
                object_next = ("clean object", path, name, following)
                there = state.narinfos[path]
                if there == name or (there is not None and not self.rules.version):
                    yield self._send(state, who, "delete narinfo", path, name, object_next)
                else:
                    yield state._replace(at=_put(state.at, who, object_next))
            case "clean object":
                yield self._send(state, who, "delete object", path, name, ("clean row", path, name, following))
            case "clean row":
                gone = state.rows[path] == Row(name, self.rules.mark) and (self.rules.mark or not state.valid[path])
                rows = _put(state.rows, path, None) if gone else state.rows
                yield state._replace(rows=rows, at=_put(state.at, who, following))

    def faults(self, state: State) -> set[str]:
        """What is not consistent once every machine ended, no request is on its way, and a sweep and a listing ran."""
        rows, objects, narinfos = list(state.rows), set(state.objects), list(state.narinfos)
        for path in PATHS:
            row = rows[path]
            if row is not None and not state.valid[path]:
                if narinfos[path] == row.name:
                    narinfos[path] = None
                objects.discard((path, row.name))
                rows[path] = None
        if self.rules.listing:
            for path in PATHS:
                row = rows[path]
                objects -= {(p, name) for p, name in objects if p == path and (row is None or row.name != name)}
                if row is None:
                    narinfos[path] = None
        found: set[str] = set()
        for path in PATHS:
            row, narinfo = rows[path], narinfos[path]
            if state.valid[path]:
                if row is None:
                    found.add("valid without a row")
                    continue
                if row.marked:
                    found.add("valid with a marked row")
                if (path, row.name) not in objects:
                    found.add("valid without its object")
                if narinfo != row.name:
                    found.add("valid without its narinfo")
            if narinfo is not None and (path, narinfo) not in objects:
                found.add("a narinfo without its object")
        if narinfos[TOP] is not None and narinfos[REF] is None:
            found.add("a narinfo without that of its reference")
        if state.valid[TOP] and not state.valid[REF]:
            found.add("valid without its reference")
        return found


def explore(case: Case, rules: Rules | None = None) -> tuple[int, set[str]]:
    """Every state that *case* can reach, counted, and the faults; it stops at the first end that has one."""
    model = Model(case, rules or Rules())
    first = first_state(case)
    seen = {first}
    todo = deque([first])
    while todo:
        state = todo.popleft()
        for following in model.next_states(state):
            if following not in seen:
                seen.add(following)
                todo.append(following)
        if not state.net and all(step in (DONE, DEAD) for step in state.at) and (found := model.faults(state)):
            return len(seen), found
    return len(seen), set()
