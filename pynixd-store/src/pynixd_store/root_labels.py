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
from types import MappingProxyType
from typing import TYPE_CHECKING

from .liveness import on_host, walk_runtime_paths, walk_stable, walk_temp_roots_grouped
from .processes import boot_time, by_session, read_process

if TYPE_CHECKING:
    from collections.abc import Collection, Mapping

    from .processes import Process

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
    detail: str = ""
    """Who holds it, for a root that is no link."""


@dataclass(frozen=True, slots=True)
class Holder:
    """Who a temporary roots file belongs to."""

    detail: str
    since: int | None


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


def _process_roots(store_dir: str, proc_dir: Path, booted: int) -> list[LabeledRoot]:
    """A root per session of processes, named by its unit and its oldest process."""
    named = walk_runtime_paths(store_dir, proc_dir)
    roots: list[LabeledRoot] = []
    if kernel := named.pop(None, None):
        roots.append(LabeledRoot("proc:kernel", PROCESSES, frozenset(kernel), detail="/proc/sys/kernel"))
    known: list[Process] = []
    unread: set[str] = set()
    for pid, paths in named.items():
        process = None if pid is None else read_process(proc_dir, pid, booted)
        if process is None:
            # It ended since the walk read its paths, or its status cannot be read: its paths still count.
            unread |= paths
        else:
            known.append(process)
    for group in by_session(known):
        oldest = group[0]
        seeds = frozenset[str]().union(*(named[process.pid] for process in group))
        more = f" (and {len(group) - 1} more)" if len(group) > 1 else ""
        unit = f"{oldest.unit}:" if oldest.unit else ""
        roots.append(
            LabeledRoot(f"proc:{unit}{oldest.pid}", PROCESSES, seeds, oldest.since or None, oldest.command + more)
        )
    if unread:
        roots.append(
            LabeledRoot("proc:other", PROCESSES, frozenset(unread), detail="processes with no readable status")
        )
    return roots


def _holder_of(name: str, proc_dir: Path, booted: int) -> Holder:
    """The process whose pid starts the temporary roots file *name* (``<pid>``, or pynixd's ``<pid>-pynixd-<n>``)."""
    process = read_process(proc_dir, int(name.partition("-")[0]), booted)
    return Holder("", None) if process is None else Holder(process.command, process.since or None)


def label_roots(
    state_dir: Path,
    store_dir: str,
    proc_dir: Path | None = None,
    *,
    host_root: Path | None,
    holders: Mapping[str, Holder] = MappingProxyType({}),
) -> list[LabeledRoot]:
    """Every root with its name: stable links, temporary roots files, and the processes by session.

    A link labels by kind and path: under the state directory when it lies
    there, else the absolute path, as the intermediate of an indirect root
    can live anywhere. A temporary roots file labels by its name, which
    starts with its owner's pid; *holders* says who a file of this process
    belongs to, because one pynixd serves many clients. Reads ``/proc``:
    call it in a thread.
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
    proc = proc_dir if proc_dir is not None else Path("/proc")
    booted = boot_time(proc)
    prefix = store_dir + "/"
    grouped, _reaped = walk_temp_roots_grouped(state_dir)
    for name, seeds in grouped.items():
        kept = frozenset(seed for seed in seeds if seed.startswith(prefix))
        if kept:
            holder = holders.get(name) or _holder_of(name, proc, booted)
            roots.append(LabeledRoot(f"temproot:{name}", TEMPORARY_ROOTS, kept, holder.since, holder.detail))
    return roots + _process_roots(store_dir, proc, booted)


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
