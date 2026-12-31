"""The trees of :mod:`~pynixd_store.builder.impure_cache` in a bucket: restored before a build, saved after one that passed.

``docs/design/cache-in-a-bucket.md``. The bucket holds, for each key::

    trees/<system>/<key>/head.json                 the generation that counts, and the one before it
    trees/<system>/<key>/<generation>/0000 ...     its packs, each written once
    trees/<system>/<key>/named/<name>/...          the same for a tree with a name (``docs/design/named-trees.md``)

``tree.json`` beside a tree on this machine says that a build may go on with the tree, what the bucket had for its name when the tree was put
here, and whether a build passed in it that the bucket does not have. The caller holds the lock of the directory. No failure of the bucket fails a build: it gets the tree that is here, or an
empty one, and its log says why.

This module knows no S3. :class:`Bucket` gives it small objects and signed links, and ``tree_worker.py`` moves the content.
"""

from __future__ import annotations

import contextlib
import ctypes
import functools
import json
import os
import re
import secrets
import shutil
import sys
import time
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, Literal, Protocol
from urllib.parse import quote

import anyio
import anyio.to_thread
import msgspec
import structlog
from anyio.streams.buffered import BufferedByteReceiveStream

from ..store_layout import DEFAULT_STORE_DIR
from . import cgroup as build_cgroup
from .clone_mount import own_thread
from .plugin import MAIN_TREE, PluginError

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
    from contextlib import AbstractAsyncContextManager

    from anyio.abc import Process

    from .plugin import PluginBuild
    from .tree_worker import Job

log = structlog.get_logger(__name__)

FORMAT: Final = 1
OLDEST_SECONDS: Final = 12 * 86400
"""An older head counts as none. The bucket's rule deletes each object 14 days after its write, so no restore meets half a tree."""
LIMIT_SECONDS: Final = 120.0
"""What a restore or a save may take. The build waits for it."""
PAUSE_SECONDS: Final = 600.0
"""How long this machine leaves out what failed. A restore and a save of a tree each have a pause of their own: a first request that came
before the machine had its role must not cost the save, and a tree with a fault of its own must not cost the others theirs."""
DELETE_SECONDS: Final = 15.0
HEAD_SECONDS: Final = 10.0
"""What a build that starts from nothing waits for the bucket: it needs the answer only if it fails."""
FUTURE_SECONDS: Final = 86400
"""How far ahead the clock of another machine may be."""
END_SECONDS: Final = 10.0
LINK_SECONDS: Final = 600
MOST_WAITING: Final = 8
"""How many workers there are at least: on a small machine most of them wait for the network."""
_ANSWER_BYTES: Final = 1 << 16
FILLING: Final = ".filling-"
DELETING: Final = ".deleting-"
_GENERATION: Final = r"^[0-9a-f]{16}$"


class TreeFault(Exception):
    """The bucket or a worker failed. *gone*: an object that the head names is not there."""

    def __init__(self, message: str, *, gone: bool = False) -> None:
        super().__init__(message)
        self.gone = gone


class Objects(Protocol):
    """A bucket that is open for one restore or save. Each method raises :exc:`TreeFault`."""

    async def read(self, name: str) -> bytes | None:
        """The object *name*, or ``None`` when there is none."""
        ...

    async def write(self, name: str, content: bytes) -> None: ...

    async def delete_below(self, prefix: str) -> None: ...

    async def links(self, method: Literal["GET", "PUT"], names: Sequence[str], seconds: int) -> list[str]:
        """A signed link for each of *names*, good for *seconds*."""
        ...


class Bucket(Protocol):
    @property
    def name(self) -> str: ...

    def open(self) -> AbstractAsyncContextManager[Objects]:
        """Asks for the credentials, each time: a machine's first try right after its boot can fail."""
        ...


class Head(msgspec.Struct, frozen=True, forbid_unknown_fields=False):
    """``head.json``. A machine that somebody took over can write it, so each field has a shape."""

    format: int
    generation: str = msgspec.field(default="")
    previous: str | None = None
    saved: float = 0
    packs: int = 0
    files: int = 0
    bytes: int = 0
    packed: int = 0


class Mark(msgspec.Struct, frozen=True):
    """``tree.json``. A tree without one was never finished, and any tree of the bucket takes its place."""

    generation: str | None = None
    """What the bucket had for the name of this tree when the tree was put here. ``None``: nothing, as for one that started from
    another name. The tree here counts for as long as the bucket still has that."""
    unsaved: bool = False
    """A build passed in the tree, and the bucket does not have it."""
    system: str = ""
    """The system of the builds that worked in the tree. The directory does not say it, and two systems can share a key. Empty in the
    mark of an older pynixd."""


# Made here: the first use of a type compiles it, which reads files on the event loop.
_HEAD: Final = msgspec.json.Decoder(Head)
_MARK: Final = msgspec.json.Decoder(Mark)


class Outcome(StrEnum):
    DONE = "done"
    NONE = "none"
    """The bucket has no tree of the key."""
    HERE = "here"
    """The tree on this machine is the right one."""
    FAILED = "failed"


@dataclass(frozen=True, slots=True)
class Programs:
    """What the workers run, as paths in the store."""

    curl: str
    zstd: str
    tar: str

    @classmethod
    def found(cls, search: str | None = None) -> Programs:
        """From ``PATH``. A worker sees the store and nothing else of the machine, so a program outside it is no use."""
        paths: list[str] = []
        for name in ("curl", "zstd", "tar"):
            path = None if (at := shutil.which(name, path=search)) is None else os.path.realpath(at)
            if path is None or not path.startswith(f"{DEFAULT_STORE_DIR}/"):
                raise PluginError(
                    f"a bucket for the trees of impure-cache needs '{name}' from {DEFAULT_STORE_DIR} in PATH"
                )
            paths.append(path)
        return cls(*paths)


type Observe = Callable[[str, Outcome, float, int], None]
"""``restore`` or ``save``, how it ended, the seconds, and the bytes that moved."""


def _observe_nothing(what: str, outcome: Outcome, seconds: float, moved: int) -> None:
    del what, outcome, seconds, moved


@dataclass(slots=True)
class TreeBucket:
    """The bucket as one plugin sees it, with the pauses after failures."""

    bucket: Bucket
    programs: Programs
    observe: Observe = _observe_nothing
    now: Callable[[], float] = time.time
    _quiet_until: dict[tuple[str, str], float] = field(default_factory=dict, init=False)
    """By ``restore`` or ``save``, and the :func:`tree_directory` of the tree."""

    @contextlib.asynccontextmanager
    async def restored(self, cache_root: Path, key: str, build: PluginBuild) -> AsyncIterator[None]:
        """The directory of the tree that *build* names has the best tree there is for it, or an empty one, when this enters.

        What it put aside is deleted while the build runs. The rest waits for the collector.
        """
        here = cache_root / tree_directory(key, build.tree.to)
        aside = await anyio.to_thread.run_sync(_left_over, cache_root, limiter=own_thread())
        async with contextlib.AsyncExitStack() as start:
            if build.tree.empty:
                await start.enter_async_context(self._from_nothing(here, key, build, aside))
            else:
                await self._start(cache_root, key, build, aside)
            await anyio.to_thread.run_sync(_make_tree, here, limiter=own_thread())
            async with _deleting(aside):
                yield

    @contextlib.asynccontextmanager
    async def _from_nothing(self, here: Path, key: str, build: PluginBuild, aside: list[Path]) -> AsyncIterator[None]:
        """*here* is gone while this lasts. It comes back unless the builder worked: nothing else may have a tree that is not saved,
        and a tree of a few seconds must not stand before a whole one."""
        replaces = await self._mark_now(key, build)
        # A name that the next build of this directory cleans up, and no other one.
        old = here.with_name(f"{FILLING}{here.name}-{secrets.token_hex(4)}")

        def end() -> None:
            lasting = build.lasting
            passed, failed = (False, False) if lasting is None else (lasting.passed, lasting.failed)
            if not (passed or (failed and _has_files(here))):
                _put_aside(here, aside)
                old.rename(here)
                return
            _put_aside(old, aside)
            if failed and replaces is not None:
                # Else the next build of the name gets the tree back that this one was to replace.
                write_mark(here, replaces)

        with anyio.CancelScope(shield=True):
            await anyio.to_thread.run_sync(here.rename, old, limiter=own_thread())
        try:
            await build.say(f"pynixd: {_of(key, build.tree.to)} starts from nothing, as a rule says")
            yield
        finally:
            with anyio.CancelScope(shield=True):
                try:
                    await anyio.to_thread.run_sync(end, limiter=own_thread())
                except OSError as e:
                    # A full disk, most likely. The build has its result.
                    log.warning("tree_mark_failed", key=key, tree=build.tree.to, error=str(e))

    async def _start(self, cache_root: Path, key: str, build: PluginBuild, aside: list[Path]) -> None:
        """Put the best tree there is into the directory of *build*, or leave the one that is there."""
        to = build.tree.to
        here = cache_root / tree_directory(key, to)
        mark = await anyio.to_thread.run_sync(_mark_for, here, build, limiter=own_thread())
        if mark is not None and mark.unsaved:
            self.observe("restore", Outcome.HERE, 0, 0)
            await build.say(
                f"pynixd: restore of {_of(key, to)}: a build passed in the one on this machine, and the bucket does not have it"
            )
            return
        until = anyio.current_time() + LIMIT_SECONDS
        for name in dict.fromkeys((to, build.tree.seed, MAIN_TREE)):
            if anyio.current_time() >= until:
                return
            take = functools.partial(self._restore, cache_root, key, name, build, aside)
            outcome = await self._try("restore", key, name, build, take, until)
            if outcome in {Outcome.DONE, Outcome.HERE}:
                return
            if outcome is Outcome.FAILED and name == to and mark is not None:
                # Nobody knows whether the bucket has a better one. This one has the work of the same name.
                return

    async def _mark_now(self, key: str, build: PluginBuild) -> Mark | None:
        """The mark for a tree that takes the place of what the bucket has now for the name of *build*. ``None``: the bucket does not say."""
        try:
            with anyio.fail_after(HEAD_SECONDS):
                async with self.bucket.open() as objects:
                    head = await self._head(objects, _place(build, key, build.tree.to))
        except Exception:
            log.warning("tree_head_unknown", key=key, tree=build.tree.to, exc_info=True)
            return None
        return Mark(None if head is None else head.generation, system=build.drv.platform)

    async def save(self, cache_root: Path, key: str, build: PluginBuild) -> None:
        """Put the tree in which a build passed into the bucket."""
        here = cache_root / tree_directory(key, build.tree.to)
        # Also in the pause: the tree has more than the bucket's, so no restore may take its place. And also when the client left now.
        with anyio.CancelScope(shield=True):
            try:
                await anyio.to_thread.run_sync(_mark_unsaved, here, build, limiter=own_thread())
            except OSError as e:
                # A full disk, most likely. The outputs are registered, so the build passed.
                log.warning("tree_mark_failed", key=key, tree=build.tree.to, error=str(e))
        put = functools.partial(self._save, cache_root, key, build)
        await self._try("save", key, build.tree.to, build, put, anyio.current_time() + LIMIT_SECONDS)

    async def _try(
        self, what: str, key: str, tree: str, build: PluginBuild, do: Callable[[], Awaitable[_Done]], until: float
    ) -> Outcome:
        name = f"pynixd: {what} of {_of(key, tree)}"
        place = (what, tree_directory(key, tree))
        if (wait := self._quiet_until.get(place, 0) - time.monotonic()) > 0:
            await build.say(f"{name}: left out, as it failed before. The next try is in {wait:.0f} s")
            return Outcome.FAILED
        started = time.monotonic()
        # An earlier name used the time up. That says nothing about this one.
        hurried = until - anyio.current_time() < LIMIT_SECONDS * 0.9
        late = False
        done = _Done(Outcome.FAILED, "")
        try:
            with anyio.CancelScope(deadline=until) as scope:
                done = await do()
            if late := scope.cancelled_caught:
                done = _Done(Outcome.FAILED, f"it took more than {LIMIT_SECONDS:.0f} s")
        except (TreeFault, OSError) as e:
            done = _Done(Outcome.FAILED, str(e))
        except Exception as e:
            # The build is worth more than its cache, whatever is wrong here.
            log.exception(f"tree_{what}_broken", key=key, tree=tree)
            done = _Done(Outcome.FAILED, repr(e))
        seconds = time.monotonic() - started
        self.observe(what, done.outcome, seconds, done.moved)
        if done.outcome is Outcome.FAILED:
            if not (late and hurried):
                self._quiet_until[place] = time.monotonic() + PAUSE_SECONDS
            log.warning(
                f"tree_{what}_failed",
                key=key,
                tree=tree,
                drv=str(build.drv_path),
                reason=done.words,
                seconds=round(seconds, 1),
            )
            await build.say(f"{name} failed, and the build goes on without it: {done.words}")
        else:
            log.info(
                f"tree_{what}",
                key=key,
                tree=tree,
                outcome=str(done.outcome),
                seconds=round(seconds, 1),
                bytes=done.moved,
            )
            await build.say(f"{name}: {done.words}, in {seconds:.1f} s")
        return done.outcome

    async def _restore(self, cache_root: Path, key: str, name: str, build: PluginBuild, aside: list[Path]) -> _Done:
        """Put the tree *name* of the bucket into the directory of *build*, which can have another name."""
        async with self.bucket.open() as objects:
            try:
                return await self._take(objects, cache_root, key, name, build, aside)
            except TreeFault as e:
                if not e.gone:
                    raise
            # Two saves of another machine since the head was read delete what it names.
            return await self._take(objects, cache_root, key, name, build, aside)

    async def _take(
        self, objects: Objects, cache_root: Path, key: str, name: str, build: PluginBuild, aside: list[Path]
    ) -> _Done:
        head = await self._head(objects, _place(build, key, name))
        if name == build.tree.to:
            here = cache_root / tree_directory(key, name)
            mark = await anyio.to_thread.run_sync(_mark_for, here, build, limiter=own_thread())
            if mark is not None and mark.generation == (None if head is None else head.generation):
                if head is not None:
                    return _Done(Outcome.HERE, "the one on this machine is the bucket's")
                return _Done(Outcome.HERE, "the bucket has none, and a build worked in the one on this machine")
        if head is None:
            return _Done(Outcome.NONE, "the bucket has none")
        steps = await self._fill(objects, cache_root, key, name, head, build, aside)
        saved = time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime(head.saved))
        return _Done(Outcome.DONE, f"from {saved}, {_amount(head)} ({steps})", head.packed)

    async def _head(self, objects: Objects, place: str) -> Head | None:
        content = await objects.read(f"{place}/head.json")
        if content is None:
            return None
        try:
            head = _HEAD.decode(content)
        except (msgspec.MsgspecError, UnicodeDecodeError) as e:
            raise TreeFault(f"the head of the tree is not one: {e}") from e
        if head.format != FORMAT:
            return None
        generations = [head.generation, *([] if head.previous is None else [head.previous])]
        if any(re.fullmatch(_GENERATION, name) is None for name in generations) or not 0 < head.packs <= 100_000:
            raise TreeFault("the head of the tree names what no pynixd writes")
        if min(head.files, head.bytes, head.packed) < 0 or not 0 <= head.saved < self.now() + FUTURE_SECONDS:
            raise TreeFault("the head of the tree has numbers that no pynixd writes")
        return None if self.now() - head.saved > OLDEST_SECONDS else head

    async def _fill(  # noqa: PLR0913 -- what `_take` got, and the head
        self, objects: Objects, cache_root: Path, key: str, name: str, head: Head, build: PluginBuild, aside: list[Path]
    ) -> str:
        """Put the tree of *head*, which is that of *name*, in place, and say where the time went."""
        directory = tree_directory(key, build.tree.to)
        links = await objects.links("GET", _packs(_place(build, key, name), head.generation, head.packs), LINK_SECONDS)
        free = (await anyio.to_thread.run_sync(shutil.disk_usage, cache_root, limiter=own_thread())).free
        if head.bytes > free:
            raise TreeFault(f"it has {_amount(head)}, and the disk has {free / 1e9:.1f} GB left")
        async with _filling(cache_root, directory, aside) as filling:
            await (tree := anyio.Path(filling / "tree")).mkdir(mode=0o755)
            async with _worker(self.programs, "restore", Path(tree), filling / "scratch", build, links) as worker:
                got = await worker.answer()
            if (got["files"], got["bytes"]) != (head.files, head.bytes):
                raise TreeFault(
                    f"it has {got['files']} files and {got['bytes']} bytes, and the head says {_amount(head)}"
                )
            await anyio.to_thread.run_sync(lambda: shutil.rmtree(filling / "scratch"), limiter=own_thread())
            flushing = time.monotonic()
            if build.synced:
                await anyio.to_thread.run_sync(_sync_disk, filling, abandon_on_cancel=True, limiter=own_thread())
            flushed = time.monotonic() - flushing
            mark = Mark(head.generation if name == build.tree.to else None, system=build.drv.platform)
            await anyio.to_thread.run_sync(write_mark, filling, mark, limiter=own_thread())
            place = functools.partial(_put_in_place, cache_root / directory, filling, aside)
            # A cancel between the two renames would leave no tree.
            with anyio.CancelScope(shield=True):
                await anyio.to_thread.run_sync(place, limiter=own_thread())
        return _steps(got, flushed)

    async def _save(self, cache_root: Path, key: str, build: PluginBuild) -> _Done:
        to = build.tree.to
        here = cache_root / tree_directory(key, to)
        aside: list[Path] = []
        async with self.bucket.open() as objects, _filling(cache_root, here.name, aside) as filling:
            name = MAIN_TREE if await self._is_first(objects, key, build) else to
            place = _place(build, key, name)
            generation = secrets.token_hex(8)
            async with _worker(self.programs, "save", here / "tree", filling / "scratch", build, []) as worker:
                size = await worker.answer()
                await worker.tell(
                    links=await objects.links("PUT", _packs(place, generation, size["packs"]), LINK_SECONDS)
                )
                packed = (await worker.answer())["packed"]
            before = await self._head_or_none(objects, place)
            head = Head(
                FORMAT,
                generation,
                None if before is None else before.generation,
                self.now(),
                **{name: size[name] for name in ("packs", "files", "bytes")},
                packed=packed,
            )
            await objects.write(f"{place}/head.json", msgspec.json.encode(head))
            mark = Mark(generation if name == to else None, system=build.drv.platform)
            await anyio.to_thread.run_sync(write_mark, here, mark, limiter=own_thread())
            if before is not None and before.previous is not None:
                # The tree is saved. The bucket's rule takes what this leaves.
                try:
                    with anyio.fail_after(DELETE_SECONDS):
                        await objects.delete_below(f"{place}/{before.previous}/")
                except (TreeFault, TimeoutError) as e:
                    log.warning("tree_generation_left", key=key, generation=before.previous, reason=repr(e))
        as_main = "" if name == to else f", as {_of(key, name)}, which all names start from, as there was none"
        return _Done(Outcome.DONE, f"{_amount(head)}{as_main}", packed)

    async def _is_first(self, objects: Objects, key: str, build: PluginBuild) -> bool:
        """The bucket says that no name from which *build* can start has a tree. Its tree then serves all of them best."""
        tree = build.tree
        if tree.to == MAIN_TREE or tree.empty:
            return False
        try:
            for name in dict.fromkeys((tree.to, tree.seed, MAIN_TREE)):
                if await self._head(objects, _place(build, key, name)) is not None:
                    return False
        except TreeFault:
            return False
        return True

    async def _head_or_none(self, objects: Objects, place: str) -> Head | None:
        """A broken head goes with the save that replaces it."""
        try:
            return await self._head(objects, place)
        except TreeFault:
            return None


@dataclass(frozen=True, slots=True)
class _Done:
    outcome: Outcome
    words: str
    moved: int = 0


def _of(key: str, name: str) -> str:
    return f"the tree '{key}'" if name == MAIN_TREE else f"the tree '{name}' of '{key}'"


def tree_directory(key: str, name: str) -> str:
    """The directory, below the cache's root, of the tree *name* of *key*. No key has an ``@``."""
    return key if name == MAIN_TREE else f"{key}@{name}"


def _place(build: PluginBuild, key: str, name: str) -> str:
    """Where the tree *name* is in the bucket. A key need not name the system, and machines of two systems can share a bucket."""
    place = f"trees/{quote(build.drv.platform, safe='')}/{key}"
    return place if name == MAIN_TREE else f"{place}/named/{name}"


def _packs(place: str, generation: str, count: int) -> list[str]:
    return [f"{place}/{generation}/{at:04d}" for at in range(count)]


def _steps(got: dict[str, Any], flushed: float) -> str:  # Any: the worker's answer
    """Where the time of a restore went, for the build's log: a slow one has no other witness on a machine that ends."""
    steps = got["steps"]
    return (
        f"directories {steps['directories']:.1f} s, packs {steps['packs']:.1f} s with half of them in "
        f"{got['middle_pack']:.1f} s and the slowest in {got['slowest_pack']:.1f} s, {got['again']} asked for again, "
        f"directory times {steps['directory_times']:.1f} s, count {steps['count']:.1f} s, flush {flushed:.1f} s"
    )


def _amount(head: Head) -> str:
    return f"{head.files} files, {head.bytes / 1e9:.1f} GB, packed {head.packed / 1e9:.1f} GB"


def read_mark(here: Path) -> Mark | None:
    """What the mark of the tree in *here* says, or ``None`` for a tree that nobody finished."""
    try:
        return _MARK.decode((here / "tree.json").read_bytes())
    except (OSError, msgspec.MsgspecError):
        return None


def _mark_for(here: Path, build: PluginBuild) -> Mark | None:
    """:func:`read_mark`, when the tree is one of the system of *build*."""
    mark = read_mark(here)
    return mark if mark is None or mark.system in {"", build.drv.platform} else None


def _mark_unsaved(here: Path, build: PluginBuild) -> None:
    mark = _mark_for(here, build)
    write_mark(here, Mark(None if mark is None else mark.generation, unsaved=True, system=build.drv.platform))


def write_mark(here: Path, mark: Mark) -> None:
    new = here / "tree.json.new"
    new.write_bytes(msgspec.json.encode(mark))
    new.rename(here / "tree.json")


def forget_mark(here: Path) -> None:
    (here / "tree.json").unlink(missing_ok=True)


def _left_over(cache_root: Path) -> list[Path]:
    """What no build uses any more. A machine that lives a day has no collector. Two processes that delete one tree do no harm."""
    return [path for path in cache_root.iterdir() if path.name.startswith(DELETING)]


def _has_files(here: Path) -> bool:
    try:
        with os.scandir(here / "tree") as entries:
            return any(entries)
    except FileNotFoundError:
        return False


def _make_tree(here: Path) -> None:
    (here / "tree").mkdir(mode=0o755, parents=True, exist_ok=True)


def _put_in_place(here: Path, filling: Path, aside: list[Path]) -> None:
    """The mark is in *filling* already, so the second rename gives the tree and its mark at once."""
    _put_aside(here, aside)
    filling.rename(here)


def _put_aside(what: Path, aside: list[Path]) -> None:
    """Give *what* the name that the collector takes, and note it in *aside*."""
    doomed = what.with_name(f"{DELETING}{secrets.token_hex(8)}")
    with contextlib.suppress(FileNotFoundError):  # the key has no tree here yet
        what.rename(doomed)
        aside.append(doomed)


def _sync_disk(directory: Path) -> None:
    """Each file of the disk at once: one ``fsync`` for each of a million files takes minutes."""
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        if ctypes.CDLL(None, use_errno=True).syncfs(fd) != 0:
            raise OSError(ctypes.get_errno(), "syncfs")
    finally:
        os.close(fd)


def filling_directory(name: str) -> str | None:
    """The :func:`tree_directory` that the directory *name* is being filled for, or ``None``."""
    return name.removeprefix(FILLING).rpartition("-")[0] if name.startswith(FILLING) else None


@contextlib.asynccontextmanager
async def _filling(cache_root: Path, directory: str, aside: list[Path]) -> AsyncIterator[Path]:
    """A new directory with a ``scratch`` for the workers. What is still there at the end is put *aside*."""

    def make() -> Path:
        for left in cache_root.iterdir():  # of a pynixd that was killed: this one has the lock of the directory
            if filling_directory(left.name) == directory:
                _put_aside(left, aside)
        filling = cache_root / f"{FILLING}{directory}-{secrets.token_hex(4)}"
        (filling / "scratch").mkdir(mode=0o700, parents=True)
        return filling

    def end() -> None:
        if (filling / "tree").exists():
            _put_aside(filling, aside)
        else:
            shutil.rmtree(filling, ignore_errors=True)

    filling = await anyio.to_thread.run_sync(make, limiter=own_thread())
    try:
        yield filling
    finally:
        with anyio.CancelScope(shield=True):
            await anyio.to_thread.run_sync(end, limiter=own_thread())


class _Worker:
    def __init__(self, process: Process) -> None:
        if process.stdin is None or process.stdout is None:
            raise TreeFault("the worker has no pipes")
        self._to = process.stdin
        self._from = BufferedByteReceiveStream(process.stdout)

    async def tell(self, **said: object) -> None:
        # Its answer says why it ended.
        with contextlib.suppress(anyio.BrokenResourceError, anyio.ClosedResourceError):
            await self._to.send(json.dumps(said).encode() + b"\n")

    async def answer(self) -> dict[str, Any]:  # Any: the lines of `tree_worker`, numbers and one text
        try:
            said: dict[str, Any] = json.loads(await self._from.receive_until(b"\n", _ANSWER_BYTES))
        except (anyio.IncompleteRead, anyio.DelimiterNotFound) as e:
            raise TreeFault("the worker ended without an answer") from e
        if (error := said.get("error")) is not None:
            raise TreeFault(error, gone=said["gone"])
        return said

    async def ended(self) -> None:
        """The first process of the namespace holds the pipe, and each worker dies before it does."""
        with contextlib.suppress(anyio.EndOfStream, anyio.BrokenResourceError, anyio.ClosedResourceError):
            while True:
                await self._from.receive()


@contextlib.asynccontextmanager
async def _worker(
    programs: Programs,
    what: Literal["save", "restore"],
    tree: Path,
    scratch: Path,
    build: PluginBuild,
    links: list[str],
) -> AsyncIterator[_Worker]:
    """``tree_worker.py`` on *tree*. When this ends, no process of it is left."""
    async with build_cgroup.build_cgroup() as cgroup:
        job: Job = {
            "what": what,
            "tree": str(tree),
            "scratch": str(scratch),
            "store": str(DEFAULT_STORE_DIR),
            "curl": programs.curl,
            "zstd": programs.zstd,
            "tar": programs.tar,
            "cgroup": None if cgroup is None else str(cgroup),
            "ca_file": build.ca_file,
            "workers": max(MOST_WAITING, build_cgroup.default_cores()),
            "links": links,
        }
        argv = [sys.executable, "-I", "-m", "pynixd_store.builder.tree_worker"]
        process = await anyio.open_process(argv, stderr=None)
        try:
            worker = _Worker(process)
            await worker.tell(**job)
            yield worker
        finally:
            with anyio.CancelScope(shield=True), anyio.move_on_after(END_SECONDS):
                with contextlib.suppress(ProcessLookupError):
                    process.kill()
                await worker.ended()
                await process.wait()
                await process.aclose()


_DELETE: Final = """
import os, shutil, sys
if sys.argv[1]:
    open(sys.argv[1] + "/cgroup.procs", "w").write(str(os.getpid()))
for tree in sys.argv[2:]:
    shutil.rmtree(tree, ignore_errors=True)
"""


@contextlib.asynccontextmanager
async def _deleting(trees: list[Path]) -> AsyncIterator[None]:
    """Delete *trees* in a process beside the build, for as long as this lasts. The next build or the collector has the rest."""
    if not trees:
        yield
        return
    async with build_cgroup.build_cgroup() as cgroup:
        argv = [sys.executable, "-I", "-S", "-c", _DELETE, "" if cgroup is None else str(cgroup), *map(str, trees)]
        try:
            process = await anyio.open_process(argv, stdin=None, stdout=None, stderr=None)
        except OSError as e:
            log.warning("tree_delete_failed", error=str(e))
            yield
            return
        try:
            yield
        finally:
            with anyio.CancelScope(shield=True), anyio.move_on_after(END_SECONDS):
                with contextlib.suppress(ProcessLookupError):
                    process.kill()
                await process.wait()
