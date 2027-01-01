"""A cgroup per build, below pynixd's own when that one is delegated to it (nixidae/nixidae#1187).

cgroup v2 lets no cgroup that holds a process enable a controller for its children, so pynixd first moves
its own processes into a ``pynixd`` leaf, as Nix's daemon moves itself into ``nix-daemon`` (``daemon.cc:266``).
The helper joins the build's cgroup itself (``child.py``), before it forks the builder.

A cgroup counts against its siblings alone, so builds below pynixd's own share the weight of its unit or its pod.
:func:`place_below` puts them below another cgroup, which the machine's administrator gave a weight (nixidae/nixidae#2324).
"""

from __future__ import annotations

import contextlib
import errno
import fcntl
import functools
import itertools
import math
import os
import secrets
import socket
import time
from dataclasses import replace
from pathlib import Path
from typing import TYPE_CHECKING

import anyio
import anyio.to_thread
import structlog

from .usage import BuildUsage, UsageSample, UsageSource

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator

ROOT = Path("/sys/fs/cgroup")
LEAF = "pynixd"
#: systemd's cgroup for the control processes of a unit with ``Delegate=yes`` (``SPECIAL_CONTROL_CGROUP``).
CONTROL = ".control"
BUILDS = "builds"
"""The cgroup of every build of the delegation, beside :data:`LEAF`: one limit there holds all of them."""
CONTROLLERS = ("cpu", "memory", "io")
#: ``cpu.idle`` (Linux 5.15) makes the group SCHED_IDLE; ``cpu.weight`` 1 is the floor where it is absent.
#: ``io.weight`` is 10, not 1: under ``io.cost``, builds at 1 held the disk so long that the 99th percentile of another
#: program's fsync was 67-84 ms, against 1.6 ms at 10, and the builds were no faster.
LOWEST = (("cpu.weight", "1"), ("cpu.idle", "1"), ("io.weight", "default 10"))
REMOVE_TRIES = 100
REMOVE_PAUSE = 0.01
"""Seconds between two tries of ``rmdir``: the kernel keeps a cgroup busy until each killed process is gone."""
SETTLE_SECONDS = 2.0
"""How long :func:`_base` keeps moving processes into the leaf. The functional suite's workers fork at once at its start,
and a fixed ten tries with no pause lose that race: every build of the process then runs without a cgroup."""
SETTLE_PAUSE = 0.005
STOP_SEEN_SECONDS = 0.1
"""How long :func:`stopped_service` looks after each failed build."""
STOP_SEEN_PAUSE = 0.005

_log = structlog.get_logger(__name__)
_serial = itertools.count()


PLACED_PREFIX = "pynixd-"
"""The start of the name of each cgroup that :func:`place_below` makes. It removes no other one."""

_placed: Path | None = None
_lock: int | None = None
"""The open directory of :data:`_placed`, locked for the life of this process."""
_had_others = False
"""Whether the parent of :data:`_placed` had a process of its own when the newest build started."""

GUEST = Path(ROOT, "build")
"""The build's cgroup in the build VM. ``nix/krun/init.c`` makes it and gives it to the build's uid."""


def own_cgroup(proc_self_cgroup: str) -> str | None:
    """The v2 path in ``/proc/self/cgroup``: the line ``0::<path>``."""
    for line in proc_self_cgroup.splitlines():
        if line.startswith("0::"):
            return line[3:]
    return None


def delegation(proc_self_cgroup: str) -> Path | None:
    """The cgroup this process's builds go below: its own, or the parent of the ``pynixd`` leaf it moved into.

    Under systemd that is the unit's cgroup. In a container with its own cgroup namespace it is :data:`ROOT`.
    """
    path = own_cgroup(proc_self_cgroup)
    if path is None:
        return None
    own = ROOT / path.lstrip("/")
    # A second pynixd process in the same delegation, such as a test's, finds itself in the leaf already. A
    # hand-over's successor starts in `.control`, where systemd runs a delegated unit's `ExecReload=`.
    return own.parent if own.name in (LEAF, CONTROL) else own


def quota_cores(cpu_max_texts: list[str]) -> int | None:
    """The cores the tightest of these ``cpu.max`` quotas allows, rounded up; ``None`` when none sets one."""
    limits = []
    for text in cpu_max_texts:
        quota, _, period = text.strip().partition(" ")
        if quota and quota != "max" and period:
            limits.append(math.ceil(int(quota) / int(period)))
    return min(limits, default=None)


@functools.cache
def default_cores() -> int:
    """The cores a build gets when ``cores`` is 0. It reads files: :func:`instance.preload` calls it first, in a thread.

    NIX-DEVIATION (#27): ``getDefaultCores`` (``globals.cc:183``) takes the ``cpu.max`` quota of the daemon's own cgroup
    (``getMaxCPU``, ``current-process.cc:27``), else every core of the host. pynixd moves itself into a ``pynixd`` leaf
    that has no quota, and a pod's limit sits on an ancestor, so pynixd takes the tightest quota of its cgroup and
    every ancestor, and the CPU affinity besides. With the host's cores, a pod's build runs ``make -j<host cores>``
    and runs out of memory (nixidae/nixidae#1558). Read once per process: a limit that changes needs a restart.
    """
    cores = os.process_cpu_count() or 1
    try:
        path = own_cgroup(Path("/proc/self/cgroup").read_text())
    except OSError:
        return cores
    limit = None if path is None else cgroup_cores(ROOT, path)
    return cores if limit is None else max(1, min(cores, limit))


def cgroup_cores(root: Path, path: str) -> int | None:
    """The cores that the ``cpu.max`` of cgroup *path* under *root*, and of each ancestor, allow; ``None`` for no quota."""
    texts = []
    directory = root / path.lstrip("/")
    for candidate in (directory, *directory.parents):
        if not candidate.is_relative_to(root):
            break
        with contextlib.suppress(OSError):
            texts.append((candidate / "cpu.max").read_text())
    return quota_cores(texts)


def _never_swap(own: Path, leaf: Path) -> None:
    """Keep the memory of pynixd itself, in *leaf*, out of swap.

    A full collection of Python's memory reads the whole heap, and holds the interpreter lock for all of it. Measured with
    340 MB that the kernel had swapped out: 2.2 s, against 0.12 s. On dynhetz it stopped pynixd for up to 7.9 s
    (nixidae/nixidae#2169).

    Not below a limit of memory. A pynixd that outgrows one then swaps, where it would else be killed (``memory.max``) or
    throttled until it stands still (``memory.high``).
    """
    swap = leaf / "memory.swap.max"
    try:
        if swap.exists():
            # The leaf stays for the next pynixd of a hand-over, and a limit can have come since.
            swap.write_text("max" if _memory_limited(own) else "0")
    except OSError as e:
        _log.warning("pynixd_may_be_swapped", cgroup=str(leaf), error=str(e))


def _memory_limited(path: Path) -> bool:
    """Whether the cgroup *path* or an ancestor has a limit of memory, or can have one that pynixd does not see.

    The root of a machine has no file for a limit. A :data:`ROOT` with one is the root of a container, and the limit of
    its pod or its service is above, out of sight.
    """
    for level in (path, *path.parents):
        for name in ("memory.max", "memory.high"):
            with contextlib.suppress(FileNotFoundError):
                if (level / name).read_text().strip() != "max" or level == ROOT:
                    return True
        if level == ROOT:
            break
    return False


@functools.cache
def _base() -> Path | None:
    """The delegated cgroup that build cgroups go below, made ready once per process; ``None`` when there is none."""
    try:
        own = delegation(Path("/proc/self/cgroup").read_text())
    except OSError:
        return None
    if own is None:
        return None
    if not all(os.access(own / name, os.W_OK) for name in ("cgroup.procs", "cgroup.subtree_control")):
        return None
    try:
        available = (own / "cgroup.controllers").read_text().split()
        if "memory" not in available:
            _log.info("build_cgroups_off", cgroup=str(own), reason="no memory controller", available=available)
            return None
        leaf = own / LEAF
        leaf.mkdir(exist_ok=True)
        enable = " ".join(f"+{name}" for name in CONTROLLERS if name in available)
        # A process that forks while the others move lands in *own*, and the write below then fails with EBUSY.
        # `_make` runs in a worker thread, so the pause blocks no event loop.
        deadline = time.monotonic() + SETTLE_SECONDS
        while time.monotonic() < deadline:
            # This process first: a successor in `.control` is not among *own*'s processes.
            for pid in (str(os.getpid()), *(own / "cgroup.procs").read_text().split()):
                with contextlib.suppress(ProcessLookupError):
                    (leaf / "cgroup.procs").write_text(pid)
            try:
                (own / "cgroup.subtree_control").write_text(enable)
            except OSError as e:
                if e.errno != errno.EBUSY:
                    raise
                time.sleep(SETTLE_PAUSE)
                continue
            _never_swap(own, leaf)
            return own
    except OSError as e:
        _log.warning("build_cgroups_off", cgroup=str(own), error=str(e))
        return None
    _log.warning("build_cgroups_off", cgroup=str(own), reason="processes kept arriving")
    return None


class CgroupParentError(Exception):
    """Builds cannot run below the cgroup that the settings name."""


def place_below(parent: Path) -> Path:
    """Put every build of this process below a new cgroup in *parent*, in place of pynixd's own. Blocking.

    *parent* is a cgroup that systemd delegates and that holds no process itself. pynixd stays where it is. It has to see
    the cgroups of the whole machine: the kernel moves a process only for one who may write their common ancestor.
    The directory of the new cgroup stays locked, so the next pynixd knows which one a killed process left.
    """
    global _placed, _lock  # noqa: PLW0603 -- one per process, as `_base`
    if _placed is not None and _placed.parent == parent and _placed.is_dir():
        return _placed
    try:
        available = (parent / "cgroup.controllers").read_text().split()
    except OSError as e:
        raise CgroupParentError(f"pynixd can read no cgroup at '{parent}': {e.strerror}") from e
    if missing := [name for name in CONTROLLERS if name not in available]:
        raise CgroupParentError(f"the cgroup '{parent}' does not have the controllers {', '.join(missing)}")
    enable = " ".join(f"+{name}" for name in CONTROLLERS)
    path = parent / f"{PLACED_PREFIX}{socket.gethostname()}-{secrets.token_hex(4)}"
    try:
        with _locked(parent):
            (parent / "cgroup.subtree_control").write_text(enable)
            _remove_left(parent)
            path.mkdir()
            lock = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        (path / "cgroup.subtree_control").write_text(enable)
    except OSError as e:
        why = "it holds processes itself" if e.errno == errno.EBUSY else str(e)
        raise CgroupParentError(f"builds cannot run below the cgroup '{parent}': {why}") from e
    if _lock is not None:
        os.close(_lock)
    _placed, _lock = path, lock
    _log.info("builds_placed", cgroup=str(path))
    return path


@contextlib.contextmanager
def _locked(directory: Path) -> Iterator[None]:
    """Another pynixd that starts now would take a cgroup for a left one before its owner locks it."""
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        os.close(fd)


def _remove_left(parent: Path) -> None:
    """End and remove what each pynixd that is gone left in *parent*."""
    for path in parent.glob(f"{PLACED_PREFIX}*/"):
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            continue
        finally:
            os.close(fd)
        (path / "cgroup.kill").write_text("1")
        for _ in range(REMOVE_TRIES):
            if _remove_tree(path):
                _log.info("left_builds_removed", cgroup=str(path))
                break
            time.sleep(REMOVE_PAUSE)
        else:
            _log.warning("build_cgroup_left", cgroup=str(path))


def placed() -> Path | None:
    """The cgroup that :func:`place_below` made; ``None`` while builds go below pynixd's own."""
    return _placed


def _has_others(parent: Path) -> bool:
    """Whether a process that no pynixd put there runs below *parent*, as the one of a systemd service does."""
    for path in parent.iterdir():
        if path.is_dir() and not path.name.startswith(PLACED_PREFIX):
            # ENODEV too: the cgroup can go between the open and the read.
            with contextlib.suppress(OSError):
                if fields((path / "cgroup.events").read_text()).get("populated"):
                    return True
    return False


def stopped_service() -> Path | None:
    """The cgroup that :func:`place_below` took, when the service that owned it stopped, else ``None``. Blocking.

    systemd ends the processes of a service in no order, its own among them, and then removes the cgroups. In 25 stops
    the service's process was gone at most 5 ms after the end of a build was seen, so this looks for
    :data:`STOP_SEEN_SECONDS`. Nothing tells of it: the cgroup goes away with its files.
    """
    if _placed is None:
        return None
    parent = _placed.parent
    deadline = time.monotonic() + STOP_SEEN_SECONDS
    while True:
        try:
            if not _placed.is_dir() or (_had_others and not _has_others(parent)):
                return parent
        except FileNotFoundError:
            return parent
        if time.monotonic() >= deadline:
            return None
        time.sleep(STOP_SEEN_PAUSE)


def daemon(builds: Path) -> Path:
    """The cgroup that holds pynixd itself, for *builds*. Below pynixd's own cgroup, it holds the builds too."""
    if _placed is None:
        return builds.parent
    return delegation(Path("/proc/self/cgroup").read_text()) or builds.parent


def builds() -> Path | None:
    """The parent of every build cgroup, made once per process; ``None`` where builds get no cgroup."""
    return _own_builds() if _placed is None else _placed


@functools.cache
def _own_builds() -> Path | None:
    base = _base()
    if base is None:
        return None
    path = base / BUILDS
    try:
        path.mkdir(exist_ok=True)
        available = (path / "cgroup.controllers").read_text().split()
        enable = " ".join(f"+{name}" for name in CONTROLLERS if name in available)
        (path / "cgroup.subtree_control").write_text(enable)
    except OSError as e:
        _log.warning("build_cgroups_off", cgroup=str(path), error=str(e))
        return None
    # The least CPU and I/O beside pynixd's own leaf. A kernel or a delegation without a file builds at the rest.
    for name, value in LOWEST:
        with contextlib.suppress(OSError):
            (path / name).write_text(value)
    return path


@functools.cache
def _own_limits_memory() -> bool:
    try:
        own = delegation(Path("/proc/self/cgroup").read_text())
        return (
            own is not None
            and all(os.access(own / name, os.W_OK) for name in ("cgroup.procs", "cgroup.subtree_control"))
            and "memory" in (own / "cgroup.controllers").read_text().split()
        )
    except OSError:
        return False


def limits_memory() -> bool:
    """Whether a build here can get a memory limit of its own. Unlike :func:`builds` it moves no process.

    It reads files the first time: :func:`instance.preload` calls it in a thread.
    """
    return _placed is not None or _own_limits_memory()


class MemoryLimitError(Exception):
    """A build cannot get its memory limit here, so it does not start."""


def _limit_memory(path: Path, most_bytes: int) -> None:
    """Hold the cgroup *path* to *most_bytes*, swap included: with swap, a build at its limit gets slow and does not end."""
    try:
        (path / "memory.max").write_text(str(most_bytes))
        # A kernel without swap has no such file, and answers EACCES to one who would make it.
        if (swap := path / "memory.swap.max").exists():
            swap.write_text("0")
    except OSError as e:
        raise MemoryLimitError(f"cannot write the memory limit of the build in '{path}': {e.strerror}") from e


def _make(most_bytes: int | None = None) -> Path | None:
    global _had_others  # noqa: PLW0603 -- one per process, as `_placed`
    parent = builds()
    if parent is None:
        return None
    path = parent / f"build-{os.getpid()}-{next(_serial)}"
    try:
        if _placed is not None:
            # At each build: a pynixd may start before the service's process, and another process there may end for good.
            _had_others = _has_others(_placed.parent)
        path.mkdir()
    except OSError as e:
        _log.warning("build_cgroup_failed", cgroup=str(path), error=str(e))
        return None
    # NIX-DEVIATION (#27): Nix sets no `memory.oom.group` on its `nix-build-uid-*` cgroup
    # (`linux-derivation-builder.cc:449`), so the OOM killer takes one process of a build. A `configure` whose test
    # program it took then builds on with the feature off, and the output is valid and wrong. pynixd ends the whole
    # build. To reverse this, show that no build system reads a killed child as an answer.
    with contextlib.suppress(OSError):
        (path / "memory.oom.group").write_text("1")
    if most_bytes is not None:
        try:
            _limit_memory(path, most_bytes)
        except MemoryLimitError:
            path.rmdir()
            raise
    return path


def size_words(count: int) -> str:
    """*count* bytes in the largest unit that holds it exactly, such as ``16 GiB``."""
    for unit, size in (("GiB", 2**30), ("MiB", 2**20), ("KiB", 2**10)):
        if count and count % size == 0:
            return f"{count // size} {unit}"
    return f"{count} bytes"


def fields(text: str) -> dict[str, int]:
    """``key value`` lines, as ``cpu.stat`` holds them."""
    return {key: int(value) for key, value in (line.split() for line in text.splitlines() if line)}


def io_bytes(io_stat: str) -> tuple[int, int]:
    """The bytes read and written, summed over the devices of ``io.stat``."""
    read = written = 0
    for line in io_stat.splitlines():
        for word in line.split()[1:]:
            key, _, value = word.partition("=")
            if key == "rbytes":
                read += int(value)
            elif key == "wbytes":
                written += int(value)
    return read, written


def stall_us(pressure: str) -> int:
    """The ``total=`` of the ``some`` line: microseconds in which at least one task waited."""
    for line in pressure.splitlines():
        kind, *words = line.split()
        if kind == "some":
            return next(int(word[6:]) for word in words if word.startswith("total="))
    raise ValueError(f"no 'some' line in {pressure!r}")


def _stall(path: Path) -> int | None:
    """``None`` without PSI: the kernel has no ``CONFIG_PSI``, or boots with ``psi=0``."""
    try:
        return stall_us(path.read_text())
    except OSError:
        return None


def _io(path: Path) -> tuple[int, int]:
    # No io controller, no `io.stat`: the build is then counted as reading nothing from a disk.
    io_stat = path / "io.stat"
    return io_bytes(io_stat.read_text()) if io_stat.exists() else (0, 0)


def sample(path: Path, at_ms: int) -> UsageSample:
    io_read, io_written = _io(path)
    return UsageSample(
        at_ms=at_ms,
        cpu_us=fields((path / "cpu.stat").read_text())["usage_usec"],
        memory_bytes=int((path / "memory.current").read_text()),
        io_read_bytes=io_read,
        io_write_bytes=io_written,
    )


async def sample_every(path: Path, seconds: float, into: list[UsageSample], *, in_thread: bool = True) -> None:
    """Append a :func:`sample` of *path* to *into* every *seconds*, until cancelled.

    ``in_thread=False`` reads on the loop: a process that ran ``unshare(CLONE_NEWPID)`` gets
    EINVAL from ``clone(CLONE_THREAD)``, so the helper can start no thread.
    """
    started = time.monotonic()
    while True:
        await anyio.sleep(seconds)
        at_ms = round((time.monotonic() - started) * 1000)
        taken = (
            await anyio.to_thread.run_sync(_sample_populated, path, at_ms)
            if in_thread
            else _sample_populated(path, at_ms)
        )
        if taken is not None:
            into.append(taken)


def _sample_populated(path: Path, at_ms: int) -> UsageSample | None:
    """A :func:`sample`, or ``None`` while the cgroup holds no process: before the helper joins and after the build ends."""
    try:
        if "populated 1" not in (path / "cgroup.events").read_text():
            return None
        return sample(path, at_ms)
    except OSError as e:
        if not gone(e):
            raise
        return None


def gone(error: OSError) -> bool:
    """Whether *error* says that the cgroup went away, before the open or after it: systemd removes those of a service
    that stopped."""
    return error.errno in (errno.ENOENT, errno.ENODEV)


def read(path: Path) -> BuildUsage:
    cpu = fields((path / "cpu.stat").read_text())
    io_read, io_written = _io(path)
    return BuildUsage(
        source=UsageSource.CGROUP,
        cpu_user_us=cpu["user_usec"],
        cpu_system_us=cpu["system_usec"],
        peak_memory_bytes=int((path / "memory.peak").read_text()),
        io_read_bytes=io_read,
        io_write_bytes=io_written,
        cpu_stall_us=_stall(path / "cpu.pressure"),
        memory_stall_us=_stall(path / "memory.pressure"),
        io_stall_us=_stall(path / "io.pressure"),
        oom_kills=fields((path / "memory.events").read_text()).get("oom_kill", 0),
        own_limit_hits=fields((path / "memory.events.local").read_text()).get("oom", 0),
    )


def since(before: BuildUsage, after: BuildUsage) -> BuildUsage:
    """What a cgroup used between two reads: the growth of each counter. The peak is the cgroup's own, which a
    reader cannot reset."""

    def grew(old: int | None, new: int | None) -> int | None:
        return None if old is None or new is None else new - old

    return replace(
        after,
        cpu_user_us=after.cpu_user_us - before.cpu_user_us,
        cpu_system_us=after.cpu_system_us - before.cpu_system_us,
        io_read_bytes=after.io_read_bytes - before.io_read_bytes,
        io_write_bytes=after.io_write_bytes - before.io_write_bytes,
        cpu_stall_us=grew(before.cpu_stall_us, after.cpu_stall_us),
        memory_stall_us=grew(before.memory_stall_us, after.memory_stall_us),
        io_stall_us=grew(before.io_stall_us, after.io_stall_us),
        oom_kills=after.oom_kills - before.oom_kills,
        own_limit_hits=after.own_limit_hits - before.own_limit_hits,
    )


def _remove_tree(path: Path) -> bool:
    """Remove the cgroup at *path* and those below it, which a ``uid-range`` build may make; ``False`` while the kernel
    keeps one busy. ``rmdir`` refuses a cgroup that has children. Blocking."""
    for below, _directories, _files in os.walk(path, topdown=False):
        try:
            os.rmdir(below)
        except FileNotFoundError:
            continue
        except OSError as e:
            if e.errno != errno.EBUSY:
                raise
            return False
    return True


async def _remove(path: Path) -> None:
    with contextlib.suppress(FileNotFoundError):
        (path / "cgroup.kill").write_text("1")
    for _ in range(REMOVE_TRIES):
        if await anyio.to_thread.run_sync(_remove_tree, path):
            return
        await anyio.sleep(REMOVE_PAUSE)
    _log.warning("build_cgroup_left", cgroup=str(path))


@contextlib.asynccontextmanager
async def build_cgroup(most_bytes: int | None = None) -> AsyncIterator[Path | None]:
    """A new cgroup for one build, or ``None``; on exit every process in it is killed and the cgroup removed.

    *most_bytes* is the memory limit of the build. Raises :exc:`MemoryLimitError` when the cgroup cannot hold it to that.
    """
    path = await anyio.to_thread.run_sync(_make, most_bytes)
    try:
        yield path
    finally:
        if path is not None:
            with anyio.CancelScope(shield=True), anyio.move_on_after(REMOVE_TRIES * REMOVE_PAUSE * 2):
                await _remove(path)
