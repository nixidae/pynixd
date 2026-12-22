"""The roots of a store as an operator reads them: each with a label, a group and an age.

The storage report (:meth:`LocalStoreDB.query_roots_report`) closes each root
over references and counts what it keeps. Roots that share their paths with
each other each keep little alone, so the report counts per group too: 216
system generations held 56 GB together, and 30 MB each (nixidae/nixidae#2019).
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from fnmatch import fnmatchcase
from pathlib import Path
from typing import TYPE_CHECKING

from .liveness import on_host, walk_runtime_paths, walk_stable, walk_temp_roots_grouped

if TYPE_CHECKING:
    from collections.abc import Collection

RUNNING_SYSTEM = "running system"
SYSTEM_GENERATIONS = "system generations"
RESULT_LINKS = "result links"
DIRENV = "direnv"
OTHER_LINKS = "other links"
TEMPORARY_ROOTS = "temporary roots"
PROCESSES = "processes"

_GENERATION = re.compile(r"(?P<profile>.+)-\d+-link")
_RESULT = re.compile(r"result(-.*)?")


@dataclass(frozen=True, slots=True)
class LabeledRoot:
    """A pointer to store paths, and the paths it names directly."""

    label: str
    group: str
    """The roots that go together: a profile's generations, the ``result`` links."""
    seeds: frozenset[str]
    since: int | None = None
    """When the root appeared, in seconds since the epoch; ``None`` when nothing says."""


def link_group(name: str) -> str:
    """The group of the link *name*, a path under the state directory or an absolute one.

    A profile outside the state directory (``~/.local/state/nix/profiles``) is a group as one inside it is.
    """
    path = Path(name)
    if path.parent == Path("/run") and path.name in {"current-system", "booted-system"}:
        return RUNNING_SYSTEM
    if generation := _GENERATION.fullmatch(name):
        profile = generation["profile"]
        if profile in {"profiles/system", "/nix/var/nix/profiles/system"}:
            return SYSTEM_GENERATIONS
        return f"profile {profile}"
    if ".direnv" in path.parts:
        return DIRENV
    if _RESULT.fullmatch(path.name):
        return RESULT_LINKS
    return OTHER_LINKS


def _link_since(link: Path, state_dir: Path, host_root: Path | None) -> int | None:
    """When *link* was made: a link has no content to change, so its mtime says it."""
    try:
        return int(os.lstat(link if link.is_relative_to(state_dir) else on_host(link, host_root)).st_mtime)
    except OSError:
        return None


def label_roots(
    state_dir: Path, store_dir: str, proc_dir: Path | None = None, *, host_root: Path | None
) -> list[LabeledRoot]:
    """Every root with its name: stable links, temporary roots files, and the processes as one.

    A link labels by kind and path: under the state directory when it lies
    there, else the absolute path, as the intermediate of an indirect root
    can live anywhere. A temporary roots file labels by its name, which
    starts with its owner's pid. Reads ``/proc``: call it in a thread.
    """
    roots: list[LabeledRoot] = []
    for link, (target, kind) in walk_stable(state_dir, store_dir, host_root=host_root).items():
        path = Path(link)
        name = str(path.relative_to(state_dir)) if path.is_relative_to(state_dir) else link
        roots.append(
            LabeledRoot(
                f"{kind}:{name}", link_group(name), frozenset({target}), _link_since(path, state_dir, host_root)
            )
        )
    prefix = store_dir + "/"
    grouped, _reaped = walk_temp_roots_grouped(state_dir)
    for name, seeds in grouped.items():
        kept = frozenset(seed for seed in seeds if seed.startswith(prefix))
        if kept:
            roots.append(LabeledRoot(f"temproot:{name}", TEMPORARY_ROOTS, kept))
    running = walk_runtime_paths(store_dir, proc_dir)
    if running:
        roots.append(LabeledRoot("proc", PROCESSES, frozenset(running)))
    return roots


def matches(root: LabeledRoot, globs: Collection[str], older_than: int | None, now: float) -> bool:
    """Whether a what-if takes *root* away: one of *globs* names it, and it is older than *older_than* seconds.

    A glob matches the whole label or the whole path in it, and its ``*``
    crosses ``/``. Without globs, age alone decides. A root of unknown age is
    not old. With neither rule, nothing matches.
    """
    if not globs and older_than is None:
        return False
    if globs:
        name = root.label.partition(":")[2]
        if not any(fnmatchcase(root.label, glob) or fnmatchcase(name, glob) for glob in globs):
            return False
    return older_than is None or (root.since is not None and now - root.since > older_than)
