"""``registerOutputs`` (``unix/build/derivation-builder.cc:1069``) for input-addressed and content-addressed outputs.

The builder wrote each output at its scratch path, inside the chroot or on the host: the path it
will have when the derivation names one, else :func:`fallback_path`. Without the chroot, an output that is
valid already builds at :func:`fallback_path_of` its path instead. An output whose path differs from its
scratch path has hashes rewritten.
"""

from __future__ import annotations

import base64
import errno
import os
import re
import resource
import stat
import time
from collections import deque
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

import anyio
import anyio.to_thread

from nix_daemon_protocol.build_resources import OutputTimes, StepUsage
from nix_daemon_protocol.build_result import BuildResultStatus
from nix_daemon_protocol.content_address import ContentAddress as WireContentAddress
from nix_daemon_protocol.derivation_output import OutputKind
from nix_daemon_protocol.nar_hash import NARHash
from nix_daemon_protocol.path_info import UnkeyedValidPathInfo
from nix_daemon_protocol.store_path import StorePath
from nix_daemon_protocol.valid_path_info import ValidPathInfo
from nix_daemon_protocol.wire_time import Time

from .. import native
from ..add import (
    AddError,
    InvalidOwnership,
    PathLock,
    TempDir,
    _nar_hash,
    canonicalise,
    content_hash,
    delete_path,
    git_hash,
    release_locks,
)
from ..content_address import (
    ContentAddress,
    Method,
    content_addressed_path,
    fixed_output_address,
    make_store_path,
    output_method,
    parse_any_sha256,
    store_path_name,
)
from ..drv_hash import output_path_name
from ..hintfmt import magenta
from ..nar_fs import copy_path, dump_path, restore_path
from ..utils import nix32_encode
from .env import builder_attrs, hash_placeholder, is_store_path
from .readahead import reading_ahead
from .refscan import scan_for_references

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Collection, Iterable, Iterator, Mapping
    from pathlib import Path

    from nix_daemon_protocol.basic_derivation import BasicDerivation
    from nix_daemon_protocol.derivation_output import DerivationOutput

    from ..store_layout import StoreLayout


@dataclass
class BuildFailure(Exception):
    """A ``BuildError``: the status the ``BuildResult`` carries, and Nix's message."""

    status: BuildResultStatus
    message: str

    def __str__(self) -> str:
        return self.message


class PlainError(Exception):
    """A plain ``Error`` out of a build, which ``Store::buildDerivation`` answers as ``MISC_FAILURE`` with its
    rendered text (``entry-points.cc:89``)."""


def ms_since(started: float) -> int:
    """Whole milliseconds since *started*, a :func:`time.monotonic` reading."""
    return int((time.monotonic() - started) * 1000)


@contextmanager
def measured(usage: StepUsage) -> Iterator[None]:
    """Add the process's CPU time and disk reads over the block to *usage* (nixidae/nixidae#2186)."""
    before = resource.getrusage(resource.RUSAGE_SELF)
    try:
        yield
    finally:
        after = resource.getrusage(resource.RUSAGE_SELF)
        usage.user_ms += int((after.ru_utime - before.ru_utime) * 1000)
        usage.system_ms += int((after.ru_stime - before.ru_stime) * 1000)
        usage.read_blocks += after.ru_inblock - before.ru_inblock


@dataclass(frozen=True)
class Scanned:
    path: StorePath
    references: frozenset[StorePath]
    mode: int


def _quoted(path: Path) -> str:
    """``PathFmt``: a path in double quotes."""
    return magenta(f'"{path}"')


def _output_path_name(drv_name: str, output: str) -> str:
    """``outputPathName``."""
    return drv_name if output == "out" else f"{drv_name}-{output}"


def fallback_path(drv_path: StorePath, output: str, drv_name: str, store_dir: str) -> StorePath:
    """``makeFallbackPath(outputName)`` (``derivation-builder.cc:1708``): where an output with no known path builds."""
    kind = f"rewrite:{drv_path.name}:name:{output}"
    return StorePath(make_store_path(kind, "sha256", bytes(32), _output_path_name(drv_name, output), store_dir))


def fallback_path_of(drv_path: StorePath, path: StorePath, store_dir: str) -> StorePath:
    """``makeFallbackPath(path)`` (``derivation-builder.cc:1722``): where a valid output builds without the chroot."""
    kind = f"rewrite:{drv_path.name}:{path.name}"
    return StorePath(make_store_path(kind, "sha256", bytes(32), path.base_name(), store_dir))


def random_path(output: str, drv_name: str) -> StorePath:
    """``StorePath::random(outputPathName(...))``: the known path of an impure output (``derivation-building-goal.cc:383``)."""
    return StorePath(f"{nix32_encode(os.urandom(20))}-{_output_path_name(drv_name, output)}")


def known_paths(drv: BasicDerivation, realised: Mapping[str, StorePath], drv_name: str) -> dict[str, StorePath]:
    """The path of each output known before the build; an output with none is absent."""
    if any(o.kind is OutputKind.IMPURE for o in drv.outputs.values()):
        return {name: random_path(name, drv_name) for name in drv.outputs}
    known: dict[str, StorePath] = {}
    for name, output in drv.outputs.items():
        if name in realised:
            known[name] = realised[name]
        elif output.path:
            known[name] = StorePath(output.path)
    return known


def output_locks(drv_path: StorePath, drv: BasicDerivation, layout: StoreLayout) -> list[Path]:
    """What a build of *drv* locks before it touches the store, as every Nix on the store does.

    ``acquireResources`` (``derivation-building-goal.cc:447``): the output's path, or ``<drv>.<output>`` for one the
    derivation gives no path. The lock also covers ``<drv>.chroot``, which each build of *drv* deletes and makes.
    In path order, so two builds that share outputs never wait for each other.
    """
    real = layout.real_path(drv_path)
    return sorted(
        layout.real_path(output.path) if output.path else real.with_name(f"{real.name}.{name}")
        for name, output in drv.outputs.items()
    )


def scratch_paths(
    drv_path: StorePath,
    drv: BasicDerivation,
    known: Mapping[str, StorePath],
    present: Collection[StorePath],
    *,
    chroot: bool,
    store_dir: str,
) -> dict[str, StorePath]:
    """Where each output builds. ``derivation-builder.cc:417``: the sandbox builds a known path in place. Without
    it, a *present* path builds at its fallback path, and the builder sees the fallback's hash for its own."""
    drv_name = drv_path.base_name().removesuffix(".drv")
    scratch: dict[str, StorePath] = {}
    for name in drv.outputs:
        if (own := known.get(name)) is None:
            scratch[name] = fallback_path(drv_path, name, drv_name, store_dir)
        elif not chroot and own in present:
            scratch[name] = fallback_path_of(drv_path, own, store_dir)
        else:
            scratch[name] = own
    return scratch


def output_rewrites(scratch: Mapping[str, StorePath], redirected: Mapping[StorePath, StorePath]) -> dict[str, str]:
    """``inputRewrites`` (``derivation-builder.cc:435``): each output builds at its scratch path."""
    return {hash_placeholder(name): str(path) for name, path in scratch.items()} | {
        path.hash_part(): fallback.hash_part() for path, fallback in redirected.items()
    }


def _sri(algo: str, digest: bytes) -> str:
    return f"{algo}-{base64.b64encode(digest).decode()}"


def _check_way(drv_path: StorePath, chroot_root: Path, path: StorePath) -> None:
    """Refuse an output below a symlink in the chroot.

    A builder that owns the chroot's root, or its build VM's kernel, can put a link in place of a directory above the
    store. The output would then be a path of the host. The builder has ended, so nothing changes after this look.
    Without a chroot the way is the host's own.
    """
    if chroot_root == chroot_root.parent:
        return
    at = chroot_root
    for part in str(path).strip("/").split("/")[:-1]:
        at /= part
        if at.is_symlink():
            raise BuildFailure(
                BuildResultStatus.OUTPUT_REJECTED,
                f"the build of '{magenta(drv_path)}' replaced the directory {_quoted(at)} with a symlink; "
                "rejecting its outputs",
            )


def _scan(
    drv_path: StorePath,
    name: str,
    path: StorePath,
    actual: Path,
    referenceable: set[StorePath],
    *,
    discard: bool,
    build_uids: tuple[int, int] | None = None,
    seen: set[tuple[int, int]] | None = None,
    times: OutputTimes,
) -> Scanned:
    try:
        st = os.lstat(actual)
    except FileNotFoundError:
        raise BuildFailure(
            BuildResultStatus.OUTPUT_REJECTED,
            f"builder for '{magenta(drv_path)}' failed to produce output path for output "
            f"'{magenta(name)}' at {_quoted(actual)}",
        ) from None
    # `registerOutputs` (`derivation-builder.cc:1153`): an output the build user does not own is suspicious too.
    # The output itself is the first uid's, and a file in it may be any of the build's (`:1169`).
    if (not stat.S_ISLNK(st.st_mode) and st.st_mode & (stat.S_IWGRP | stat.S_IWOTH)) or (
        build_uids is not None and st.st_uid != build_uids[0]
    ):
        raise BuildFailure(
            BuildResultStatus.OUTPUT_REJECTED,
            f"suspicious ownership or permission on {_quoted(actual)} for output "
            f"'{magenta(name)}'; rejecting this build output",
        )
    started = time.monotonic()
    try:
        with measured(times.canonicalise_cpu):
            canonicalise(actual, uid_range=build_uids, seen=seen)
    except InvalidOwnership as e:
        raise BuildFailure(
            BuildResultStatus.OUTPUT_REJECTED, f"invalid ownership on file {_quoted(Path(e.path))}"
        ) from None
    times.canonicalise_ms += ms_since(started)
    started = time.monotonic()
    with measured(times.refscan_cpu):
        references = (
            frozenset() if discard else frozenset(scan_for_references(actual, referenceable, threads=times.threads))
        )
    times.refscan_ms += ms_since(started)
    return Scanned(path, references, st.st_mode)


def _sorted(drv_path: StorePath, scanned: Mapping[str, Scanned]) -> list[str]:
    """``topoSort`` over the references between outputs, dependencies first."""
    by_path = {s.path: name for name, s in scanned.items()}
    done: list[str] = []
    state: dict[str, bool] = {}

    def visit(name: str, parent: str) -> None:
        if state.get(name) is False:
            raise BuildFailure(
                BuildResultStatus.OUTPUT_REJECTED,
                f"cycle detected in build of '{magenta(drv_path)}' in the references of output "
                f"'{magenta(name)}' from output '{magenta(parent)}'",
            )
        if name in state:
            return
        state[name] = False
        for ref in sorted(scanned[name].references):
            other = by_path.get(ref)
            if other is not None and other != name:
                visit(other, name)
        state[name] = True
        done.append(name)

    for name in sorted(scanned):
        visit(name, name)
    return done


@dataclass
class Collected:
    """What ``registerOutputs`` holds before ``checkOutputs``: each output in the store and described.

    *early* are the content-addressed outputs, which Nix registers before it
    checks them, so a fixed output with the wrong hash stays valid under its
    real one. *placements* are what :func:`place_outputs` moves into the store, with *copies* the directories some of them
    are in. *locks*, which :func:`place_outputs` takes, guard paths that are not the derivation's own: hold them until
    *early* is registered, then :func:`release_locks`. *actual* is where each output is in check mode.
    """

    infos: dict[str, ValidPathInfo]
    early: list[ValidPathInfo]
    failure: BuildFailure | None
    placements: list[Placement] = field(default_factory=list)
    copies: list[TempDir] = field(default_factory=list)
    locks: list[PathLock] = field(default_factory=list)
    actual: dict[str, Path] = field(default_factory=dict)
    times: OutputTimes = field(default_factory=OutputTimes)


@dataclass(frozen=True)
class Placement:
    """One output made at *actual*, which goes to *dest*, the real path of *path*.

    *scratch* is the path the build made it at. *locked*: *path* is neither *scratch* nor the output's known path,
    so another build may make it too (``derivation-builder.cc:1506``). *fixed* is a fixed output's check, which does not
    wait for that lock: a build with the right hash may hold it.
    """

    path: StorePath
    scratch: StorePath
    actual: Path
    dest: Path
    locked: bool
    fixed: _Fixed | None


@dataclass(frozen=True)
class _Fixed:
    wanted: ContentAddress
    got: ContentAddress
    path: StorePath
    references: frozenset[StorePath]


@dataclass(frozen=True)
class _Addressed:
    got: ContentAddress
    path: StorePath
    references: frozenset[StorePath]


def collect_outputs(
    drv_path: StorePath,
    outputs: Mapping[str, DerivationOutput],
    *,
    scratch: Mapping[str, StorePath],
    known: Mapping[str, StorePath],
    drv_name: str,
    chroot_root: Path,
    real_store_dir: Path,
    store_dir: str,
    input_paths: set[StorePath],
    valid: set[StorePath],
    discard: set[str],
    check: bool = False,
    repair: bool = False,
    build_uids: tuple[int, int] | None = None,
    fresh: bool = False,
    positions: bool = True,
    times: OutputTimes | None = None,
) -> Collected:
    """Each output the build made at its *scratch* path, described, with where it goes; nothing moves or registers yet.

    *known* holds only the outputs whose path is known before the build.
    An output whose *known* path is in *valid* is not looked at, as Nix does outside check mode
    (``AlreadyRegistered``, ``derivation-builder.cc:1131``); a reference to its scratch path moves to its path.
    With *check*, every output stays where the build made it, to be compared (``derivation-builder.cc:1530``).
    With *repair*, an output replaces its valid path (``replaceValidPath``, ``:1529``).
    An output in *discard* is not scanned (``unsafeDiscardReferences``). Blocking: call it from a worker thread. It
    takes no lock and asks the store nothing, so no wait of its thread outlives a cancel: :func:`place_outputs` does both,
    on the event loop (nixidae/nixidae#1903). *build_uids* are the first and last of the build user's ids, whose files alone an output may hold.
    With *fresh*, a fixed or impure output is copied before it is hashed: outside a PID namespace, a process
    of the builder may still hold one of its files open for writing (``moveOutputToTempDir``, ``derivation-builder.cc:1419``).
    *positions* is :attr:`StoreEngine.hashes_self_reference_positions`. *times* gathers how long each step took.
    """
    referenceable = input_paths | set(scratch.values())
    # One for every output, as Nix's: an output may hard-link a file of another (`derivation-builder.cc:1076`).
    seen: set[tuple[int, int]] = set()
    times = OutputTimes() if times is None else times
    times.threads = native.threads()
    looked_at = {name: path for name, path in scratch.items() if known.get(name) not in valid}
    for path in looked_at.values():
        _check_way(drv_path, chroot_root, path)
    with reading_ahead([chroot_root / str(path).lstrip("/") for path in looked_at.values()]):
        scanned = {
            name: _scan(
                drv_path,
                name,
                path,
                chroot_root / str(path).lstrip("/"),
                referenceable,
                discard=name in discard,
                build_uids=build_uids,
                seen=seen,
                times=times,
            )
            for name, path in looked_at.items()
        }
    infos: dict[str, ValidPathInfo] = {}
    actuals: dict[str, Path] = {}
    fixed: dict[str, _Fixed] = {}
    addressed: dict[str, ContentAddress] = {}
    # `outputRewrites`: the final path of each output done so far, by its scratch path.
    final: dict[StorePath, StorePath] = {scratch[name]: known[name] for name in scratch if name not in scanned}
    placements: list[Placement] = []
    copies: list[TempDir] = []
    try:
        for name in _sorted(drv_path, scanned):
            output, s = outputs[name], scanned[name]
            output_path = StorePath(output.path) if output.path else None
            actual = chroot_root / str(s.path).lstrip("/")
            path, references = s.path, s.references
            started = time.monotonic()
            if fresh and output.kind in (OutputKind.CA_FIXED, OutputKind.IMPURE):
                copy = TempDir.create(real_store_dir)
                copies.append(copy)
                copy_path(actual, copy.path / "x")
                delete_path(actual)
                actual = copy.path / "x"
                canonicalise(actual)
            if output.method:
                a = _content_addressed(
                    name,
                    drv_name,
                    output,
                    s,
                    actual,
                    store_dir,
                    real_store_dir,
                    final,
                    discard=name in discard,
                    positions=positions,
                )
                path, references, addressed[name] = a.path, a.references, a.got
                if output.kind is OutputKind.CA_FIXED:
                    wanted = fixed_output_address(output.method, output.hash_digest)
                    fixed[name] = _Fixed(wanted, a.got, a.path, a.references)
            else:
                if output_path is None:
                    raise ValueError(f"the input-addressed output '{name}' of '{drv_path}' has no path")
                path, references = _input_addressed(
                    output_path, s, actual, real_store_dir, final, discard=name in discard
                )
            final[s.path] = path
            dest = real_store_dir / path.name
            times.rewrite_ms += ms_since(started)
            started = time.monotonic()
            with measured(times.nar_hash_cpu):
                nar_hash, nar_size = _nar_hash(actual)
            times.nar_hash_ms += ms_since(started)
            actuals[name] = actual
            if not check:
                placements.append(
                    Placement(
                        path=path,
                        scratch=s.path,
                        actual=actual,
                        dest=dest,
                        # `derivation-builder.cc:1506`: only a content-addressed output away from its known path is
                        # locked.
                        locked=path not in (s.path, output_path),
                        fixed=fixed.get(name),
                    )
                )
            infos[name] = ValidPathInfo(
                path=path,
                info=UnkeyedValidPathInfo(
                    deriver=drv_path,
                    nar_hash=NARHash(hash=nar_hash.hex()),
                    references=set(references),
                    registration_time=Time(ts=0),
                    nar_size=nar_size,
                    ultimate=True,
                    sigs=set(),
                    ca=WireContentAddress(addressed[name].render() if name in addressed else ""),
                ),
            )
    except BaseException:
        _remove(copies)
        raise
    if check:
        # A check compares what is at *actual*, which is never a copy: a copy is made only outside check mode.
        _remove(copies)
        copies = []
    failure = next((e for name in sorted(fixed) if (e := _check(drv_path, fixed[name])) is not None), None)
    return Collected(
        infos,
        [infos[name] for name in addressed],
        failure,
        placements=placements,
        copies=copies,
        actual=actuals if check else {},
        times=times,
    )


def _remove(copies: Iterable[TempDir]) -> None:
    for copy in copies:
        copy.remove()


async def place_outputs(
    drv_path: StorePath,
    collected: Collected,
    *,
    repair: bool,
    is_valid: Callable[[StorePath], Awaitable[bool]],
) -> None:
    """Lock each of *collected*'s placements that needs it, then move it into the store (``derivation-builder.cc:1506``).

    On the event loop, in the build's own task: a wait for another build's lock and the ask of *is_valid* stay
    cancellable, and a cancel releases every lock taken here. Only the file work runs in a thread. A worker thread
    that held a lock while it waited on the loop kept it for ever once its build was cancelled (nixidae/nixidae#1903).
    A mismatched fixed output whose path another build holds raises its :exc:`BuildFailure`.

    Every lock stays held until *collected* is registered, so all are taken first, in path order: two builds that make
    the same outputs never wait for each other. Nix holds one at a time, as it registers each output by itself
    (``derivation-builder.cc:1600``).
    """
    try:
        # `derivation-builder.cc:1510`: a floating output waits for a build of the same path.
        for dest in sorted(p.dest for p in collected.placements if p.locked and p.fixed is None):
            lock = PathLock(dest)
            await lock.acquire_async()
            collected.locks.append(lock)
        for placement in collected.placements:
            if placement.locked and placement.fixed is not None:
                lock = PathLock(placement.dest)
                if not await anyio.to_thread.run_sync(lock.try_acquire):
                    await anyio.to_thread.run_sync(delete_path, placement.actual)
                    raise _check(drv_path, placement.fixed) or RuntimeError(
                        f"'{drv_path}' made '{placement.path}' at another build's lock"
                    )
                collected.locks.append(lock)
            replace = repair and placement.actual != placement.dest
            valid = not replace and placement.path != placement.scratch and await is_valid(placement.path)
            started = time.monotonic()
            await anyio.to_thread.run_sync(_place, placement, replace, valid)
            collected.times.place_ms += ms_since(started)
    except BaseException:
        with anyio.CancelScope(shield=True):
            await release_locks(collected.locks, delete=True)
        collected.locks.clear()
        raise
    finally:
        with anyio.CancelScope(shield=True):
            await anyio.to_thread.run_sync(_remove, collected.copies)


def _place(placement: Placement, replace: bool, valid: bool) -> None:
    actual, dest = placement.actual, placement.dest
    if replace:
        # NIX-DEFECT (#23): `replaceValidPath` (`derivation-builder.cc:269`) moves the old path to
        # `makeTempPath(storePath, ".old")`, a path inside itself, so a repair that rebuilds an existing
        # output fails with a rename error. pynixd deletes the old path and moves the new one in, as
        # Nix means to; Lillecarl/nix#404.
        delete_path(dest)
        _move(actual, dest)
        canonicalise(dest)
    elif valid:
        delete_path(actual)
    elif actual != dest:
        delete_path(dest)
        _move(actual, dest)
        canonicalise(dest)


def _input_addressed(
    path: StorePath,
    s: Scanned,
    actual: Path,
    real_store_dir: Path,
    final: Mapping[StorePath, StorePath],
    *,
    discard: bool,
) -> tuple[StorePath, frozenset[StorePath]]:
    """The input-addressed case of ``registerOutputs`` (``derivation-builder.cc:1393``): *path*, and what it refers to.

    The scratch hash of this output and of each one done so far moves to its final hash in one pass.
    """
    moves = {**final, s.path: path}
    moved = {
        old.hash_part(): new.hash_part()
        for old, new in moves.items()
        if old != new and (discard or old in s.references)
    }
    if moved:
        _rewrite(actual, moved)
    return path, frozenset(moves.get(ref, ref) for ref in s.references)


def _content_addressed(
    name: str,
    drv_name: str,
    output: DerivationOutput,
    s: Scanned,
    actual: Path,
    store_dir: str,
    real_store_dir: Path,
    final: Mapping[StorePath, StorePath],
    *,
    discard: bool,
    positions: bool,
) -> _Addressed:
    """``newInfoFromCA`` (``unix/build/derivation-builder.cc:1341``): the path the content has.

    The final hash of each output in *final* goes in first, as ``rewriteOutput(outputRewrites)`` puts it.
    Nix rewrites the whole tree whenever a hash moves; a hash the scan did not find is not in the
    tree, so pynixd rewrites only for a found one, or for an output it did not scan.
    """
    method, algo = output_method(output.method)
    if method in (Method.FLAT, Method.TEXT) and (not stat.S_ISREG(s.mode) or s.mode & stat.S_IXUSR):
        raise BuildFailure(
            BuildResultStatus.OUTPUT_REJECTED,
            f"output path {_quoted(actual)} should be a non-executable regular file since recursive "
            "hashing is not enabled (one of outputHashMode={flat,text} is true)",
        )
    moved = {
        old.hash_part(): new.hash_part()
        for old, new in final.items()
        if old != new and (discard or old in s.references)
    }
    if moved:
        _rewrite(actual, moved)
    old_hash_part = s.path.hash_part()
    if method is Method.GIT:
        # `git::dumpHash` takes no modulo: the scratch hash part stays in what it hashes.
        try:
            digest = git_hash(actual, algo)[1]
        except AddError as e:
            raise PlainError(str(e)) from e
    else:
        digest = content_hash(ContentAddress(method, algo, b""), actual, old_hash_part, dump_path, positions=positions)
    got = ContentAddress(method, algo, digest)
    self_reference = s.path in s.references
    others = frozenset(final.get(ref, ref) for ref in s.references if ref != s.path)
    try:
        path = StorePath(
            content_addressed_path(
                got,
                _output_path_name(drv_name, name),
                [str(ref) for ref in others],
                store_dir,
                self_reference=self_reference,
            )
        )
    except ValueError as e:
        # `ContentAddressWithReferences::fromParts` and `makeFixedOutputPath` throw a plain `Error`.
        raise PlainError(str(e)) from e
    if path != s.path and (self_reference or discard):
        _rewrite(actual, {old_hash_part: path.hash_part()})
    return _Addressed(got, path, others | {path} if self_reference else others)


def compare_outputs(
    drv_path: StorePath,
    infos: Mapping[str, ValidPathInfo],
    registered: Mapping[StorePath, ValidPathInfo | None],
    real_store_dir: Path,
    *,
    known: Mapping[str, StorePath],
    rebuilt: Mapping[str, Path] | None = None,
) -> tuple[BuildFailure | None, list[ValidPathInfo], tuple[StorePath, Path] | None]:
    """``registerOutputs`` in check mode (``derivation-builder.cc:1546``): each rebuilt output against the valid one.

    *known* is each output's path before the build, the realised one for a floating output. Answers the first
    difference, the valid infos to mark :attr:`~UnkeyedValidPathInfo.ultimate`, which a check verified, and the output that moved. With
    *rebuilt*, where each output is, a differing one moves to ``<path>.check`` (``keep-failed`` or ``diff-hook``), and
    the third value is its path and that real path. Blocking.
    """
    verified: list[ValidPathInfo] = []
    for name, info in infos.items():
        # NIX-DEFECT (#23): `derivation-builder.cc:1546` compares only when the rebuilt path is valid. A floating
        # output's path is its contents' hash, so a rebuild that differs lands at a new path, nothing is compared,
        # and the check passes. pynixd compares with the realised output; Lillecarl/nix#403.
        path = known.get(name) or info.path
        old = registered.get(path)
        if old is None:
            continue
        if parse_any_sha256(str(old.info.nar_hash)) != parse_any_sha256(str(info.info.nar_hash)):
            real = real_store_dir / path.name
            if rebuilt is not None:
                kept = real.with_name(real.name + ".check")
                delete_path(kept)
                _move(rebuilt[name], kept)
                return (
                    BuildFailure(
                        BuildResultStatus.NOT_DETERMINISTIC,
                        f"derivation '{magenta(drv_path)}' may not be deterministic: output "
                        f"{_quoted(real)} differs from {_quoted(kept)}",
                    ),
                    verified,
                    (path, kept),
                )
            return (
                BuildFailure(
                    BuildResultStatus.NOT_DETERMINISTIC,
                    f"derivation '{magenta(drv_path)}' may not be deterministic: output {_quoted(real)} differs",
                ),
                verified,
                None,
            )
        if not old.info.ultimate:
            old.info.ultimate = True
            verified.append(old)
    return None, verified, None


def _check(drv_path: StorePath, f: _Fixed) -> BuildFailure | None:
    """``checkCAFixedOutput`` (``build/derivation-check.cc:10``)."""
    if f.got.digest != f.wanted.digest:
        return BuildFailure(
            BuildResultStatus.HASH_MISMATCH,
            f"hash mismatch in fixed-output derivation '{magenta(drv_path)}':\n"
            f"  specified: {magenta(_sri(f.wanted.algo, f.wanted.digest))}\n"
            f"     got:    {magenta(_sri(f.got.algo, f.got.digest))}",
        )
    if f.references:
        return BuildFailure(
            BuildResultStatus.HASH_MISMATCH,
            f"fixed-output derivations must not reference store paths: '{magenta(drv_path)}' references "
            f"{magenta(len(f.references))} distinct paths, e.g. '{magenta(min(f.references))}'",
        )
    return None


@dataclass(frozen=True)
class OutputChecks:
    """``DerivationOptions::OutputChecks``: each word is a store path or an output name."""

    ignore_self_refs: bool = False
    max_size: int | None = None
    max_closure_size: int | None = None
    allowed_references: frozenset[str] | None = None
    allowed_requisites: frozenset[str] | None = None
    disallowed_references: frozenset[str] = field(default_factory=frozenset)
    disallowed_requisites: frozenset[str] = field(default_factory=frozenset)


_REF_LISTS = ("allowedReferences", "allowedRequisites", "disallowedReferences", "disallowedRequisites")
_SIZES = ("maxSize", "maxClosureSize")


def _words(value: Any) -> frozenset[str]:
    """``getStringList``; anything else is an error Nix throws, which the daemon reports."""
    if not isinstance(value, list) or not all(isinstance(word, str) for word in value):
        raise ValueError("a list that is not a list of strings")
    return frozenset(value)


def _size(value: Any) -> int:
    """``get<uint64_t>``: a negative number would wrap, and a non-number throws."""
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError("a size that is not a non-negative integer")
    return value


def output_checks(env: Mapping[str, str]) -> OutputChecks | dict[str, OutputChecks]:
    """``DerivationOptions::outputChecks`` (``derivation-options.cc:214``).

    Without structured attrs, one set for every output that ignores a
    self-reference in the recursive checks. With them, one set per output
    name. :exc:`ValueError` names what pynixd refuses.
    """
    if "__json" not in env:
        lists = {name: frozenset(env[name].split()) if name in env else None for name in _REF_LISTS}
        return OutputChecks(
            ignore_self_refs=True,
            allowed_references=lists["allowedReferences"],
            allowed_requisites=lists["allowedRequisites"],
            disallowed_references=lists["disallowedReferences"] or frozenset(),
            disallowed_requisites=lists["disallowedRequisites"] or frozenset(),
        )
    raw = builder_attrs(env).get("outputChecks")
    if raw is None:
        return {}
    if not isinstance(raw, dict) or not all(isinstance(value, dict) for value in raw.values()):
        raise ValueError("outputChecks that is not an object of objects")
    checks: dict[str, OutputChecks] = {}
    for output, value in raw.items():
        sizes = {name: _size(value[name]) if name in value else None for name in _SIZES}
        lists = {name: _words(value[name]) if name in value else None for name in _REF_LISTS}
        checks[output] = OutputChecks(
            max_size=sizes["maxSize"],
            max_closure_size=sizes["maxClosureSize"],
            allowed_references=lists["allowedReferences"],
            allowed_requisites=lists["allowedRequisites"],
            disallowed_references=lists["disallowedReferences"] or frozenset(),
            disallowed_requisites=lists["disallowedRequisites"] or frozenset(),
        )
    return checks


def discarded_references(env: Mapping[str, str]) -> set[str]:
    """The outputs ``unsafeDiscardReferences`` names true (``derivation-options.cc:277``); structured attrs only."""
    if "__json" not in env:
        return set()
    raw = builder_attrs(env).get("unsafeDiscardReferences")
    if raw is None:
        return set()
    if not isinstance(raw, dict) or not all(isinstance(value, bool) for value in raw.values()):
        raise ValueError("unsafeDiscardReferences that is not an object of Booleans")
    return {name for name, value in raw.items() if value}


async def check_outputs(
    drv_path: StorePath,
    checks: OutputChecks | Mapping[str, OutputChecks],
    infos: Mapping[str, ValidPathInfo],
    *,
    store_dir: str,
    path_info: Callable[[StorePath], Awaitable[ValidPathInfo | None]],
    submitted: tuple[str, Mapping[str, DerivationOutput]] | None = None,
) -> BuildFailure | None:
    """``checkOutputs`` (``build/derivation-check.cc:82``) after the fixed-output check.

    Op 36 carries no input derivations, so no placeholder resolves: an exact
    store path names a path, and any other word names an output.
    *path_info* asks the store on the event loop. *submitted*, the
    derivation's name and outputs, makes *infos* what a builder-rpc-v0 builder
    submitted: each is checked first for its name and its address (``:93``).
    """
    by_path = {info.path: info for info in infos.values()}

    async def closure(start: StorePath) -> tuple[set[StorePath], int]:
        done: set[StorePath] = set()
        size = 0
        left = deque([start])
        while left:
            path = left.popleft()
            if path in done:
                continue
            done.add(path)
            info = by_path.get(path) or await path_info(path)
            if info is None:
                raise RuntimeError(f"path '{path}' is not valid")
            size += info.info.nar_size
            left.extend(info.info.references)
        return done, size

    def spec(output: str, words: Iterable[str]) -> set[StorePath] | BuildFailure:
        paths: set[StorePath] = set()
        # `DrvRef` orders a store path before an output name.
        for word in sorted(words, key=lambda w: (not is_store_path(w, store_dir), w)):
            if is_store_path(word, store_dir):
                paths.add(StorePath(word))
            elif word in infos:
                paths.add(infos[word].path)
            else:
                return BuildFailure(
                    BuildResultStatus.OUTPUT_REJECTED,
                    f"derivation '{magenta(drv_path)}' output check for '{magenta(output)}' contains output name "
                    f"'{magenta(word)}', but this is not a valid output of this derivation. "
                    f"(Valid outputs are [{magenta(', '.join(sorted(infos)))}].)",
                )
        return paths

    async def apply(name: str, info: ValidPathInfo, c: OutputChecks) -> BuildFailure | None:
        path = info.path
        if c.max_size is not None and info.info.nar_size > c.max_size:
            return BuildFailure(
                BuildResultStatus.OUTPUT_REJECTED,
                f"path '{magenta(path)}' is too large at {magenta(info.info.nar_size)} bytes; "
                f"limit is {magenta(c.max_size)} bytes",
            )
        if c.max_closure_size is not None and (size := (await closure(path))[1]) > c.max_closure_size:
            return BuildFailure(
                BuildResultStatus.OUTPUT_REJECTED,
                f"closure of path '{magenta(path)}' is too large at {magenta(size)} bytes; "
                f"limit is {magenta(c.max_closure_size)} bytes",
            )
        # An absent allow-list allows everything; an empty disallow-list is skipped.
        lists = (
            (c.allowed_references, True, False),
            (c.allowed_requisites, True, True),
            (c.disallowed_references or None, False, False),
            (c.disallowed_requisites or None, False, True),
        )
        for words, allowed, recursive in lists:
            if words is None:
                continue
            refs = spec(name, words)
            if isinstance(refs, BuildFailure):
                return refs
            if recursive:
                used = (await closure(path))[0]
                if c.ignore_self_refs:
                    used.discard(path)
            else:
                used = set(info.info.references)
            bad = {p for p in used if (p not in refs) == allowed}
            if bad:
                listing = "".join(f"\n  {p}" for p in sorted(bad, key=lambda p: p.name))
                return BuildFailure(
                    BuildResultStatus.OUTPUT_REJECTED,
                    f"output '{magenta(path)}' is not allowed to refer to the following paths:{magenta(listing)}",
                )
        return None

    for name in sorted(infos):
        if submitted is not None and (failure := _submitted(drv_path, *submitted, name, infos)) is not None:
            return failure
        c = checks if isinstance(checks, OutputChecks) else checks.get(name)
        if c is not None and (failure := await apply(name, infos[name], c)) is not None:
            return failure
    return None


def _submitted(
    drv_path: StorePath,
    drv_name: str,
    declared: Mapping[str, DerivationOutput],
    name: str,
    infos: Mapping[str, ValidPathInfo],
) -> BuildFailure | None:
    """The head of the loop of ``checkOutputs`` (``derivation-check.cc:93``) and ``checkCAOutput`` (``:12``).

    NIX-DEFECT (#23): ``checkCAOutput`` compares only the hash of a fixed output (``derivation-check.cc:26``), so a
    path made with another method and the same digest passes and is realised away from the fixed path. It asserts
    that the path has an address (``:25``), which a submitted path need not have, and the unknown-output error lists
    the submitted outputs as the valid ones (``:102``). pynixd checks the method, refuses a path with no address as
    the floating case does, and lists the derivation's outputs. Lillecarl/nix#416.
    """
    info = infos[name]
    output = declared.get(name)
    if output is None:
        return BuildFailure(
            BuildResultStatus.OUTPUT_REJECTED,
            f"builder for '{magenta(drv_path)}' submitted unknown output '{magenta(name)}' "
            f"(Valid outputs are [{magenta(', '.join(sorted(declared)))}])",
        )
    expected, actual = output_path_name(drv_name, name), store_path_name(str(info.path))
    if actual != expected:
        return BuildFailure(
            BuildResultStatus.OUTPUT_REJECTED,
            f"derivation '{magenta(drv_path)}' output '{magenta(name)}' (at '{magenta(info.path)}') was named "
            f"'{magenta(actual)}', expected '{magenta(expected)}'",
        )
    if output.kind not in (OutputKind.CA_FIXED, OutputKind.CA_FLOATING):
        return None
    where = f"output '{magenta(name)}' (at '{magenta(info.path)}')"
    if not info.info.ca.value:
        kind = "fixed-output" if output.kind is OutputKind.CA_FIXED else "floating content-addressing"
        return BuildFailure(
            BuildResultStatus.OUTPUT_REJECTED,
            f"{kind} derivation '{magenta(drv_path)}' {where} was not content-addressed",
        )
    got = ContentAddress.parse(info.info.ca.value)
    if output.kind is OutputKind.CA_FIXED:
        wanted = fixed_output_address(output.method, output.hash_digest)
        references = frozenset(info.info.references)
        if (failure := _check(drv_path, _Fixed(wanted, got, info.path, references))) is not None:
            return failure
        method, algo = wanted.method, wanted.algo
    else:
        method, algo = output_method(output.method)
    if got.method is not method:
        return BuildFailure(
            BuildResultStatus.OUTPUT_REJECTED,
            f"content-addressing derivation '{magenta(drv_path)}' {where} was hashed with method "
            f"'{magenta(got.method.render())}', expected '{magenta(method.render())}'",
        )
    if got.algo != algo:
        return BuildFailure(
            BuildResultStatus.OUTPUT_REJECTED,
            f"content-addressing derivation '{magenta(drv_path)}' {where} was hashed with algorithm "
            f"'{magenta(got.algo)}', expected '{magenta(algo)}'",
        )
    return None


def _move(actual: Path, dest: Path) -> None:
    """Move a canonicalised output into the store.

    A directory's rename to another parent rewrites its ``..``, which needs write
    permission on it: :func:`canonicalise` left it 0555. The daemon moves it as root,
    which this check never stops; pynixd builds as its own user, so the caller
    canonicalises again after.
    """
    st = os.lstat(actual)
    if stat.S_ISDIR(st.st_mode):
        os.chmod(actual, stat.S_IMODE(st.st_mode) | stat.S_IWUSR)
    try:
        os.rename(actual, dest)
    except OSError as e:
        if e.errno != errno.EXDEV:
            raise
        # `moveFile` (`file-system.cc`): a copy beside *dest*, renamed into place, then the source goes. A build
        # pod's runner writes its outputs to a store on another mount than the controller's.
        tmp = TempDir.create(dest.parent)
        try:
            copy_path(actual, tmp.path / "x")
            os.rename(tmp.path / "x", dest)
        finally:
            tmp.remove()
        delete_path(actual)


def _rewrite(actual: Path, rewrites: Mapping[str, str]) -> None:
    """``rewriteOutput``: each key becomes its value throughout the tree, by a NAR round trip staged beside *actual*,
    which may be on another mount than the store: a build pod's runner store."""
    tmp = TempDir.create(actual.parent)
    try:
        staged = tmp.path / "x"
        encoded = {old.encode(): new.encode() for old, new in rewrites.items()}
        restore_path(staged, _Reader(_rewritten(dump_path(actual), encoded)))
        delete_path(actual)
        os.rename(staged, actual)
        canonicalise(actual)
    finally:
        tmp.remove()


def _rewritten(pieces: Iterable[bytes], rewrites: Mapping[bytes, bytes]) -> Iterator[bytes]:
    """``RewritingSink``: keeps the longest key's length less one byte back, so a match across two pieces is found."""
    if not rewrites:
        yield from pieces
        return
    pattern = re.compile(b"|".join(re.escape(old) for old in rewrites))
    keep = max(map(len, rewrites)) - 1
    prev = b""
    for piece in pieces:
        s = pattern.sub(lambda m: rewrites[m.group()], prev + piece)
        prev = s[len(s) - keep :] if len(s) > keep else s
        yield s[: len(s) - len(prev)]
    yield prev


class _Reader:
    """The sync ``read`` that :func:`restore_path` takes, over an iterator of pieces."""

    def __init__(self, pieces: Iterable[bytes]) -> None:
        self._pieces = iter(pieces)
        self._buffer = memoryview(b"")

    def __call__(self, n: int) -> bytes:
        while not self._buffer:
            piece = next(self._pieces, None)
            if piece is None:
                return b""
            self._buffer = memoryview(piece)
        out = bytes(self._buffer[:n])
        self._buffer = self._buffer[n:]
        return out
