"""The limits that a rule sets for one build: docs/design/rules.md."""

from __future__ import annotations

import enum
import re
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Final

from pynixd_store.builder.cgroup import size_words
from pynixd_store.builder.plugin import SHARED_TREE

from .reach import RouteSource
from .terms import Terms

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

    from pynixd_store.builder.plugin import SavedTree


class Limit(enum.StrEnum):
    """The keys below ``limits`` in a rule's answer."""

    CORES = "cores"
    TIMEOUT = "timeout"
    MAX_SILENT = "maxSilent"
    MEMORY = "memory"


@dataclass(frozen=True, slots=True)
class SetLimit:
    value: int
    rule: str
    """The rule that set it: a file of the host, or a client's option."""
    owner: RouteSource


def terms_from(
    limits: Mapping[Limit, SetLimit],
    plugins: tuple[str, ...] = (),
    *,
    unsigned: bool = False,
    tree: SavedTree = SHARED_TREE,
) -> Terms:
    """What of *limits* the builder has to know as a term, as Nix has no setting for it (:mod:`pynixd.terms`), and the
    *plugins* that a rule adds, with *unsigned* for their outputs, and the *tree* that it names."""
    memory = limits.get(Limit.MEMORY)
    return Terms(
        memory=None if memory is None else memory.value,
        plugins=plugins,
        unsigned=unsigned,
        tree=None if tree == SHARED_TREE else tree,
    )


def _shown(key: Limit, value: int) -> str:
    return size_words(value) if key is Limit.MEMORY else str(value)


def limit_words(limits: Mapping[Limit, SetLimit]) -> list[str]:
    """One phrase for each rule that set any of *limits*, such as ``'pynixd-rule' sets cores = 4, timeout = 60``."""
    return [words for words, _ in plan_words([("", limits)])]


def plan_words(builds: Iterable[tuple[str, Mapping[Limit, SetLimit]]]) -> list[tuple[str, list[str]]]:
    """:func:`limit_words` for the *builds* of a plan, each phrase with the names of its builds.

    One phrase for each rule and what it sets, with a range where the values differ: a rule that computes a limit has
    another value for each build.
    """
    found: dict[tuple[str, tuple[Limit, ...]], tuple[list[list[int]], list[str]]] = {}
    for name, limits in builds:
        for rule in dict.fromkeys(limits[key].rule for key in Limit if key in limits):
            keys = tuple(key for key in Limit if key in limits and limits[key].rule == rule)
            values, names = found.setdefault((rule, keys), ([], []))
            values.append([limits[key].value for key in keys])
            names.append(name)
    said = []
    for (rule, keys), (values, names) in found.items():
        columns = zip(keys, zip(*values, strict=True), strict=True)
        parts = [
            f"{key} = {_shown(key, min(column))}"
            + (f" to {_shown(key, max(column))}" if min(column) < max(column) else "")
            for key, column in columns
        ]
        said.append((f"'{rule}' sets {', '.join(parts)}", names))
    return said


_TIMED_OUT: Final = re.compile(r"timed out after (\d+) seconds( of silence)?")
"""Nix's words (``derivation-building-goal.cc``), and those of pynixd's sandbox, which say which limit it was."""

_AT_THE_MEMORY_LIMIT: Final = re.compile(r"\nReason: (?:\x1b\[[0-9;]*m)*ended by the memory limit of (.+?), on ")
""":func:`~pynixd_store.builder.local.memory_limit_message`, of this host or of a builder."""


def what_ended(
    message: str, limits: Mapping[Limit, SetLimit], *, timed_out: bool = True, of_another: bool = False
) -> str | None:
    """The rule among *limits* that ended a build which failed with *message*, or ``None`` when it was no rule.

    *timed_out*: Nix says that a time ended it. The message of another failure holds lines of the build's log, which can
    say that something timed out too.

    *of_another*: the limits are of the client that started the build, and not of the one that reads this.
    """
    if timed_out and (ended := _TIMED_OUT.search(message)) is not None:
        ways = [Limit.MAX_SILENT] if ended[2] else [Limit.TIMEOUT, Limit.MAX_SILENT]
    elif (ended := _AT_THE_MEMORY_LIMIT.search(message)) is not None:
        ways = [Limit.MEMORY]
    else:
        return None
    found = {key: limits[key] for key in ways if key in limits and _shown(key, limits[key].value) == ended[1]}
    if of_another:
        found = {
            key: replace(limit, rule="a rule of another client") if limit.owner is RouteSource.CLIENT else limit
            for key, limit in found.items()
        }
    return "; ".join(limit_words(found)).replace("'a rule of another client'", "a rule of another client") or None
