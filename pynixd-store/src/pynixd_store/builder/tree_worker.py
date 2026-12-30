"""The process that packs a build tree into a bucket, or fills one from it: the hands of ``tree_bucket.py``.

It reads one job from its standard input and answers in lines of JSON on its standard output. It runs as root in namespaces of its
own that hold the tree, a scratch directory, the store read-only, and nothing else: a pack comes from a machine that somebody may
have taken over, and a link in it can lead anywhere. It keeps the four capabilities that ``tar`` needs for owners and modes.

A tree is packed as tars, each compressed with zstd. The first one holds each directory. It is unpacked before the others, so that
each file finds its place, and once more after them, as a new file changes the time of its directory.
"""

from __future__ import annotations

import ctypes
import json
import multiprocessing
import os
import platform
import select
import signal
import stat
import subprocess
import sys
import time
from concurrent.futures import FIRST_EXCEPTION, ProcessPoolExecutor, ThreadPoolExecutor, wait
from itertools import pairwise
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, Literal, TypedDict

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Sequence

PACK_BYTES: Final = 128 << 20
PACK_FILES: Final = 8000
MOST_PACKS: Final = 1000
"""About how many packs a tree makes: a bigger tree gets bigger packs. A file that is larger than a pack has its own."""
MOST_OBJECT_BYTES: Final = 5 * 10**9
"""What one ``PUT`` takes. A larger object needs an upload in parts."""
ATTEMPTS: Final = 3
STALLED_BYTES_PER_SECOND: Final = 1000
"""``curl`` ends below this rate. It is a dead connection and not a slow one: 192 workers share one network card and one disk, and a
healthy one of them can be far below 1 MB/s."""
STALLED_SECONDS: Final = 15
MOST_SCANNERS: Final = 96
LEVELS: Final = 4
"""How deep the scan goes one level at a time. Each directory below is one task."""

_MS_NOSUID: Final = 2
_MS_NODEV: Final = 4
_MS_BIND: Final = 4096
_MS_REC: Final = 16384
_MS_PRIVATE: Final = 1 << 18
_MNT_DETACH: Final = 2
_MOUNT_SETATTR: Final = 442
_MOUNT_ATTR_RDONLY: Final = 1
_MOUNT_ATTR_NOSUID: Final = 2
_MOUNT_ATTR_NODEV: Final = 4
_AT_FDCWD: Final = -100
_AT_RECURSIVE: Final = 0x8000
_PIVOT_ROOT: Final = {"x86_64": 155, "aarch64": 41}
_PR_SET_PDEATHSIG: Final = 1
_PR_CAPBSET_DROP: Final = 24
_PR_SET_NO_NEW_PRIVS: Final = 38
_CAPSET: Final = {"x86_64": 126, "aarch64": 91}
_CAPABILITY_VERSION_3: Final = 0x20080522
_KEPT_CAPABILITIES: Final = (0, 1, 3, 4)
"""``CAP_CHOWN``, ``CAP_DAC_OVERRIDE``, ``CAP_FOWNER`` and ``CAP_FSETID``. Without ``CAP_MKNOD`` a pack makes no device."""
_LAST_CAPABILITY: Final = 63

TREE: Final = "/tree"
SCRATCH: Final = "/scratch"
CERTIFICATES: Final = "/etc/ssl/certs/ca-certificates.crt"

_libc = ctypes.CDLL(None, use_errno=True)


class Job(TypedDict):
    """What pynixd writes on the first line."""

    what: Literal["save", "restore"]
    tree: str
    scratch: str
    store: str
    """The host's store, with the programs."""
    curl: str
    zstd: str
    tar: str
    cgroup: str | None
    ca_file: str | None
    workers: int
    links: list[str]
    """Where each pack comes from. Empty for a save, which hears of them once it said how many packs there are."""


class WorkerError(Exception):
    """What the last line says. *gone*: the bucket has no such object."""

    def __init__(self, message: str, *, gone: bool = False) -> None:
        super().__init__(message)
        self.gone = gone


def _check(result: int, what: str) -> None:
    if result == -1:
        raise WorkerError(f"{what}: {os.strerror(ctypes.get_errno())}")


def _mount(source: str | None, target: str, kind: str | None, flags: int) -> None:
    encoded = [None if text is None else os.fsencode(text) for text in (source, target, kind)]
    _check(_libc.mount(encoded[0], encoded[1], encoded[2], flags, None), f"mounting {target}")


def _bind(source: str, target: str, *, read_only: bool) -> None:
    """*source* with all that is mounted below it: a user namespace may not leave a mount out, as it would show what is under it."""
    os.makedirs(target, exist_ok=True)
    _mount(source, target, None, _MS_BIND | _MS_REC)
    flags = _MOUNT_ATTR_NOSUID | _MOUNT_ATTR_NODEV | (_MOUNT_ATTR_RDONLY if read_only else 0)
    attributes = (ctypes.c_uint64 * 4)(flags, 0, 0, 0)
    size = ctypes.sizeof(attributes)
    _check(
        _libc.syscall(_MOUNT_SETATTR, _AT_FDCWD, os.fsencode(target), _AT_RECURSIVE, attributes, size),
        f"closing {target}",
    )


def enter(job: Job) -> None:
    """Leave the machine: only the tree, the scratch directory, the store and what a name lookup needs stay."""
    _mount(None, "/", None, _MS_PRIVATE | _MS_REC)
    files = {name: _read(name) for name in ("/etc/resolv.conf", "/etc/hosts", "/etc/nsswitch.conf")}
    if job["ca_file"] is not None:
        files[CERTIFICATES] = _read(job["ca_file"])
    root = job["scratch"] + "/root"
    os.mkdir(root)
    _mount("none", root, "tmpfs", _MS_NOSUID | _MS_NODEV)
    _bind(job["store"], root + job["store"], read_only=True)
    _bind(job["tree"], root + TREE, read_only=job["what"] == "save")
    _bind(job["scratch"], root + SCRATCH, read_only=False)
    for name, content in files.items():
        if content is not None:
            Path(root + name).parent.mkdir(parents=True, exist_ok=True)
            Path(root + name).write_bytes(content)
    # The locks of `multiprocessing` are files there. A program needs `/dev/null`, and a bind of the host's one is the way without
    # the right to make a device.
    os.makedirs(root + "/dev/shm")
    Path(root + "/dev/null").touch()
    _mount("/dev/null", root + "/dev/null", None, _MS_BIND)
    os.mkdir(root + "/old")
    os.chdir(root)
    _check(_libc.syscall(_PIVOT_ROOT[platform.machine()], b".", b"old"), "pivot_root")
    os.chdir("/")
    _check(_libc.umount2(b"/old", _MNT_DETACH), "leaving the machine's root")
    os.rmdir("/old")


def _read(name: str) -> bytes | None:
    try:
        return Path(name).read_bytes()
    except OSError:
        return None


def drop_capabilities() -> None:
    for capability in range(_LAST_CAPABILITY + 1):
        if capability not in _KEPT_CAPABILITIES:
            # EINVAL: the kernel knows no capability of this number.
            _libc.prctl(_PR_CAPBSET_DROP, capability, 0, 0, 0)
    kept = sum(1 << capability for capability in _KEPT_CAPABILITIES)
    header = (ctypes.c_uint32 * 2)(_CAPABILITY_VERSION_3, 0)
    sets = (ctypes.c_uint32 * 6)(kept, kept, 0, 0, 0, 0)
    _check(_libc.syscall(_CAPSET[platform.machine()], header, sets), "dropping capabilities")
    _check(_libc.prctl(_PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0), "no_new_privs")


class Found:
    """What a part of a tree holds. The names are bytes below the tree, as the kernel gives them."""

    def __init__(self) -> None:
        self.directories: list[bytes] = []
        self.files: list[tuple[bytes, int]] = []
        """Files and links, each with its size. A link has the size 0."""
        self.left: list[bytes] = []
        """The directories that a scan of one level did not look into."""

    def add(self, other: Found) -> None:
        self.directories += other.directories
        self.files += other.files


def _look(tree: bytes, here: bytes, deep: bool) -> Found:
    """What *here* holds, and with *deep* also what is below. Sockets, pipes and devices are left out."""
    found = Found()
    pending = [here]
    while pending:
        directory = pending.pop()
        with os.scandir(os.path.join(tree, directory)) as entries:
            for entry in entries:
                name = os.path.join(directory, entry.name)
                status = entry.stat(follow_symlinks=False)
                if stat.S_ISDIR(status.st_mode):
                    found.directories.append(name)
                    (pending if deep else found.left).append(name)
                elif stat.S_ISREG(status.st_mode):
                    found.files.append((name, status.st_size))
                elif stat.S_ISLNK(status.st_mode):
                    found.files.append((name, 0))
    return found


def _count(tree: bytes, here: bytes, deep: bool) -> tuple[int, int, list[bytes]]:
    found = _look(tree, here, deep)
    return len(found.files), sum(size for _name, size in found.files), found.left


def scan[T](
    tree: str, workers: int, look: Callable[[bytes, bytes, bool], T], left: Callable[[T], list[bytes]]
) -> list[T]:
    """*look* at each directory of *tree*, in processes: one thread needs a minute for a Chromium tree."""
    parts: list[T] = []
    level = [b""]
    # `fork`: the interpreter and its modules may be outside the store, and this process cannot see them any more.
    workers = min(workers, MOST_SCANNERS)
    with ProcessPoolExecutor(workers, mp_context=multiprocessing.get_context("fork")) as pool:
        for depth in range(LEVELS + 1):
            deep = depth == LEVELS
            step = list(
                pool.map(look, *_repeat(os.fsencode(tree), level, deep), chunksize=max(1, len(level) // (workers * 8)))
            )
            parts += step
            level = [name for part in step for name in left(part)]
            if not level:
                break
    return parts


def _repeat(tree: bytes, level: Sequence[bytes], deep: bool) -> tuple[list[bytes], Sequence[bytes], list[bool]]:
    return [tree] * len(level), level, [deep] * len(level)


def cut(files: Iterable[tuple[bytes, int]], *, most_bytes: int, most_files: int) -> list[list[bytes]]:
    """*files* in order of their names, in packs. The one with the most bytes comes first, so that it does not end last."""
    packs: list[tuple[int, list[bytes]]] = []
    now: list[bytes] = []
    size = 0
    for name, length in sorted(files):
        if length >= most_bytes:
            packs.append((length, [name]))
            continue
        if now and (size + length > most_bytes or len(now) >= most_files):
            packs.append((size, now))
            now, size = [], 0
        now.append(name)
        size += length
    if now:
        packs.append((size, now))
    packs.sort(key=lambda pack: -pack[0])
    return [names for _size, names in packs]


def _pipe(*commands: Sequence[str], given: bytes = b"", out: Path | None = None) -> None:
    """Run *commands*, each one's output into the next, *given* into the first, and the last one's into *out*.

    Each one has to end well: what follows a broken download still ends well with the part that came.
    """
    running: list[subprocess.Popen[bytes]] = []
    errors = [os.memfd_create("stderr") for _ in commands]
    try:
        source: Any = subprocess.PIPE  # Any: what `Popen` takes for a stream has no public type
        for at, command in enumerate(commands):
            last = at == len(commands) - 1
            sink: Any = subprocess.PIPE if not last else subprocess.DEVNULL if out is None else out.open("wb")
            try:
                process = subprocess.Popen(command, stdin=source, stdout=sink, stderr=errors[at], env={"LC_ALL": "C"})
            finally:
                if last and out is not None:
                    sink.close()
                if at > 0:
                    source.close()
            running.append(process)
            source = process.stdout
        first = running[0].stdin
        if first is not None:
            try:
                first.write(given)
                first.close()
            except BrokenPipeError:
                pass  # its exit status says why it ended
        for process in running:
            process.wait()
    except BaseException:
        for process in running:
            process.kill()
            process.wait()
        raise
    finally:
        said = [_said(fd) for fd in errors]
    # Each one that failed: the cause can be at either end, and the others fail for want of a neighbour.
    failed = [
        f"{os.path.basename(command[0])}: {text or f'exit status {process.returncode}'}"
        for command, process, text in zip(commands, running, said, strict=True)
        if process.returncode
    ]
    if failed:
        raise WorkerError("; ".join(failed), gone=any("error: 404" in text for text in said))


def _said(fd: int) -> str:
    try:
        return os.pread(fd, 2000, 0).decode(errors="replace").strip()
    finally:
        os.close(fd)


def _retried(do: Callable[[], None]) -> int:
    """*do*, again after a failure, and how often it failed. Not by `curl --retry`: it would write a part of the pack into the pipe
    twice."""
    for attempt in range(1, ATTEMPTS + 1):
        try:
            do()
        except WorkerError as e:
            if e.gone or attempt == ATTEMPTS:
                raise
            time.sleep(attempt / 2)
        else:
            return attempt - 1
    raise AssertionError("unreachable")


class Tools:
    def __init__(self, job: Job) -> None:
        self.curl = [
            *(
                job["curl"],
                "-q",
                "--silent",
                "--show-error",
                "--fail",
                "--proto",
                "=https,http",
                "--connect-timeout",
                "10",
            ),
            *("--speed-limit", str(STALLED_BYTES_PER_SECOND), "--speed-time", str(STALLED_SECONDS), "--config", "-"),
            *(() if job["ca_file"] is None else ("--cacert", CERTIFICATES)),
        ]
        self.zstd = [job["zstd"], "-q", "-T1"]
        # The names come from a list with NUL between them. Without `--no-recursion` a directory brings all that is in it.
        self.pack = [
            *(job["tar"], "--create", "--file=-", "--format=posix", "--pax-option=delete=atime,delete=ctime"),
            *("--numeric-owner", "--no-recursion", f"--directory={TREE}", "--null", "--files-from=-"),
        ]
        # Not with `--delay-directory-restore`: GNU tar 1.35 then looks through all earlier directories for each one. 80,000 of them
        # take 16 s in place of 0.7 s. The second unpack of the directories sets their times and modes for good.
        self.unpack = [
            *(job["tar"], "--extract", "--file=-", "--preserve-permissions", "--same-owner", "--numeric-owner"),
            f"--directory={TREE}",
        ]

    def send(self, link: str, names: Sequence[bytes], scratch: Path) -> int:
        """One pack, through a file: S3 wants the length before the content."""
        try:
            _pipe(self.pack, [*self.zstd, "-3"], given=b"".join(b"./%s\0" % name for name in names), out=scratch)
            size = scratch.stat().st_size
            if size > MOST_OBJECT_BYTES:
                raise WorkerError(f"a pack has {size} bytes, and one object takes {MOST_OBJECT_BYTES}")
            _retried(lambda: _pipe([*self.curl, "--upload-file", str(scratch)], given=_as_config(link)))
            return size
        finally:
            scratch.unlink(missing_ok=True)

    def fetch(self, link: str) -> tuple[float, int]:
        """Unpack one pack. The seconds it took, and how often it was asked for again."""
        started = time.monotonic()
        again = _retried(lambda: _pipe(self.curl, [*self.zstd, "-dc"], self.unpack, given=_as_config(link)))
        return time.monotonic() - started, again


def _as_config(link: str) -> bytes:
    """The link on standard input: each user of the machine can read the arguments of a process."""
    if any(c in link for c in '"\\\n\r'):
        raise WorkerError("a link with a character that no signed link has")
    return f'url = "{link}"\n'.encode()


def in_threads[T](workers: int, jobs: Iterable[Callable[[], T]]) -> list[T]:
    """Each of *jobs*, *workers* at a time. The first failure ends the wait: what runs still dies with this process."""
    pool = ThreadPoolExecutor(workers)
    futures = [pool.submit(job) for job in jobs]
    done, _running = wait(futures, return_when=FIRST_EXCEPTION)
    for future in done:
        if (error := future.exception()) is not None:
            raise error
    pool.shutdown()
    return [future.result() for future in futures]


def answer(**said: object) -> None:
    print(json.dumps(said), flush=True)


def save(job: Job) -> None:
    found = Found()
    for part in scan(TREE, job["workers"], _look, lambda part: part.left):
        found.add(part)
    size = sum(length for _name, length in found.files)
    if large := next((name for name, length in found.files if length > MOST_OBJECT_BYTES), None):
        raise WorkerError(f"'{os.fsdecode(large)}' is larger than {MOST_OBJECT_BYTES} bytes")
    packs = [
        [b"", *found.directories],
        *cut(
            found.files,
            most_bytes=max(PACK_BYTES, size // MOST_PACKS),
            most_files=max(PACK_FILES, len(found.files) // MOST_PACKS),
        ),
    ]
    answer(packs=len(packs), files=len(found.files), bytes=size)
    links = json.loads(sys.stdin.readline())["links"]
    tools = Tools(job)
    jobs = [
        lambda link=link, names=names, at=at: tools.send(link, names, Path(f"{SCRATCH}/{at:04d}"))
        for at, (link, names) in enumerate(zip(links, packs, strict=True))
    ]
    answer(packed=sum(in_threads(job["workers"], jobs)))


def restore(job: Job) -> None:
    tools = Tools(job)
    directories, *rest = job["links"]
    kept = Path(SCRATCH, "directories")
    at = [time.monotonic()]
    again = _retried(lambda: _pipe(tools.curl, given=_as_config(directories), out=kept))
    place = ([*tools.zstd, "-dc", str(kept)], tools.unpack)
    _pipe(*place)
    at.append(time.monotonic())
    packs = sorted(in_threads(job["workers"], [lambda link=link: tools.fetch(link) for link in rest])) or [(0.0, 0)]
    at.append(time.monotonic())
    _pipe(*place)
    kept.unlink()
    at.append(time.monotonic())
    counts = scan(TREE, job["workers"], _count, lambda part: part[2])
    at.append(time.monotonic())
    answer(
        files=sum(part[0] for part in counts),
        bytes=sum(part[1] for part in counts),
        steps=dict(
            zip(("directories", "packs", "directory_times", "count"), (b - a for a, b in pairwise(at)), strict=True)
        ),
        middle_pack=packs[len(packs) // 2][0],
        slowest_pack=packs[-1][0],
        again=again + sum(tries for _seconds, tries in packs),
    )


def _namespaces(job: Job) -> None:
    if job["cgroup"] is not None:
        Path(job["cgroup"], "cgroup.procs").write_text(str(os.getpid()))
    uid, gid = os.geteuid(), os.getegid()
    flags = os.CLONE_NEWNS | os.CLONE_NEWPID | os.CLONE_NEWIPC | os.CLONE_NEWUTS
    if uid == 0:
        os.unshare(flags)
        return
    os.unshare(flags | os.CLONE_NEWUSER)
    Path("/proc/self/uid_map").write_text(f"0 {uid} 1")
    Path("/proc/self/setgroups").write_text("deny")
    Path("/proc/self/gid_map").write_text(f"0 {gid} 1")


def _die_with_parent() -> None:
    _check(_libc.prctl(_PR_SET_PDEATHSIG, signal.SIGKILL, 0, 0, 0), "the signal at the parent's end")


def main() -> None:
    parent = os.getppid()
    try:
        _die_with_parent()
        if os.getppid() != parent:
            return
        job: Job = json.loads(sys.stdin.readline())
        _namespaces(job)
        # The child is the first process of its namespace: each program that it started ends with it.
        alive, held = os.pipe()
        pid = os.fork()
        if pid != 0:
            os._exit(os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]) & 0xFF)
        _die_with_parent()
        # A parent that died before that line sends no signal, and it has no number in this namespace. It held the pipe.
        os.close(held)
        if select.select([alive], [], [], 0)[0]:
            os._exit(1)
        os.umask(0o022)
        enter(job)
        drop_capabilities()
        (save if job["what"] == "save" else restore)(job)
    except (WorkerError, OSError) as e:
        answer(error=str(e), gone=isinstance(e, WorkerError) and e.gone)
        sys.stdout.flush()
        os._exit(1)
    os._exit(0)


if __name__ == "__main__":
    main()
