"""``pynixd_native.NarUnpack`` does what ``nar_fs.restore_path`` behind ``HashingReader`` does (nixidae/nixidae#2478).

The hash of a NAR covers the stream and not the files, so nothing at run time notices an unpacker that puts a wrong byte
into a file, or a wrong name into ``.links``. These tests read the files back.
"""

from __future__ import annotations

import errno
import hashlib
import io
import os
import random
import stat
import struct
import sys
import threading
import time
from typing import TYPE_CHECKING, Any, NamedTuple

import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from pynixd_store import native, optimise
from pynixd_store.add import unpack_nar
from pynixd_store.nar_fs import INLINE_LINK_LIMIT, MAX_DEPTH, InlineLinks, dump_path
from tests._conftest.file_limit import largest_file
from tests._conftest.rust import BACKENDS, NEEDS_RUST

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path


def _word(data: bytes) -> bytes:
    return struct.pack("<Q", len(data)) + data + b"\0" * (-len(data) % 8)


def _words(*words: bytes) -> bytes:
    return b"".join(map(_word, words))


MAGIC = _word(b"nix-archive-1")


def _file(data: bytes, *, executable: bool = False) -> bytes:
    mark = _words(b"executable", b"") if executable else b""
    return _words(b"(", b"type", b"regular") + mark + _words(b"contents", data) + _word(b")")


def _link(target: bytes) -> bytes:
    return _words(b"(", b"type", b"symlink", b"target", target, b")")


def _directory(entries: dict[bytes, bytes]) -> bytes:
    inner = b"".join(
        _words(b"entry", b"(", b"name", name, b"node") + node + _word(b")") for name, node in sorted(entries.items())
    )
    return _words(b"(", b"type", b"directory") + inner + _word(b")")


SIZES = (0, 1, 7, 8, 9, 4096, INLINE_LINK_LIMIT - 1, INLINE_LINK_LIMIT, INLINE_LINK_LIMIT + 1, 1024 * 1024 + 5)
_CONTENTS = st.tuples(st.sampled_from(SIZES), st.integers(0, 2)).map(lambda c: bytes([65 + c[1]]) * c[0])
_NAMES = st.binary(min_size=1, max_size=12).filter(
    lambda n: n not in (b".", b"..") and b"/" not in n and b"\0" not in n
)
_LEAVES = st.one_of(
    st.tuples(_CONTENTS, st.booleans()).map(lambda f: _file(f[0], executable=f[1])),
    st.sampled_from((b"a", b"../b", b"t" * 4095, b"\xff\xfe")).map(_link),
)
_NODES = st.recursive(_LEAVES, lambda inner: st.dictionaries(_NAMES, inner, max_size=5).map(_directory), max_leaves=12)


class Outcome(NamedTuple):
    error: tuple[Any, ...] | None  # Any: a class, its words and an errno
    tree: dict[bytes, tuple[Any, ...]]  # Any: the type, mode, contents and link group of an entry
    hashed: tuple[bytes, int] | None
    missed: dict[bytes, str]
    hits: tuple[int, int]


def _tree(root: Path) -> dict[bytes, tuple[Any, ...]]:
    """Each entry below *root*: its type, mode, contents, and the first entry that shares its inode."""
    seen: dict[int, bytes] = {}
    found: dict[bytes, tuple[Any, ...]] = {}

    def visit(at: bytes) -> None:
        info = os.lstat(at)
        below = at[len(os.fsencode(root)) :]
        if stat.S_ISDIR(info.st_mode):
            found[below] = ("directory", stat.S_IMODE(info.st_mode))
            for name in sorted(os.listdir(at)):
                visit(os.path.join(at, name))
        else:
            first = seen.setdefault(info.st_ino, below)
            if stat.S_ISLNK(info.st_mode):
                found[below] = ("symlink", os.readlink(at), first)
            else:
                with open(at, "rb") as file:
                    found[below] = ("file", stat.S_IMODE(info.st_mode), hashlib.sha256(file.read()).digest(), first)

    if os.path.lexists(root):
        visit(os.fsencode(root))
    return found


def _reader(nar: bytes, cuts: list[int]) -> Callable[[int], bytes]:
    """*nar* in pieces of the sizes in *cuts*, again and again."""
    stream, turn = io.BytesIO(nar), iter(range(sys.maxsize))
    return lambda n: stream.read(min(n, cuts[next(turn) % len(cuts)]) if cuts else n)


def _unpack(backend: str, dest: Path, nar: bytes, cuts: list[int], links_dir: Path | None) -> Outcome:
    links = None if links_dir is None else InlineLinks(os.fsencode(links_dir))
    error, hashed = None, None
    with pytest.MonkeyPatch.context() as patch:
        if backend == "python":
            patch.setattr(native, "module", None)
        try:
            hashed = unpack_nar(dest, _reader(nar, cuts), links)
        except (ValueError, OSError) as raised:
            error = (type(raised), str(raised).replace(str(dest), "DEST"), getattr(raised, "errno", None))
    if links is None or error is not None:
        # The caller drops the tree of a failed unpack, and its links with it.
        return Outcome(error, _tree(dest), hashed, {}, (0, 0))
    return Outcome(error, _tree(dest), hashed, links.missed, (links.hits, links.hit_bytes))


def _filled_links(at: Path) -> Path:
    """A ``.links`` with entries that a generated tree hits, and one of a wrong size."""
    at.mkdir()
    for n, size in enumerate((0, 1, 8, 4096)):
        file = at / f"new-{n}"
        file.write_bytes(b"A" * size)
        file.chmod(0o444)
        file.rename(at / optimise.link_name(file))
    link = at / "new-link"
    link.symlink_to("a")
    link.rename(at / optimise.link_name(link))
    wrong = at / "new-wrong"
    wrong.write_bytes(b"B" * 9)
    name = optimise.link_name(wrong)
    wrong.write_bytes(b"B")
    wrong.rename(at / name)
    return at


@NEEDS_RUST
@settings(max_examples=150, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(
    node=_NODES, cuts=st.lists(st.integers(1, 200_000), max_size=4), after=st.binary(max_size=40), linked=st.booleans()
)
def test_both_make_the_same_tree(
    tmp_path_factory: pytest.TempPathFactory, node: bytes, cuts: list[int], after: bytes, linked: bool
) -> None:
    here = tmp_path_factory.mktemp("unpack")
    links_dir = _filled_links(here / "links") if linked else None
    nar = MAGIC + node

    rust = _unpack("native", here / "rust", nar + after, cuts, links_dir)
    python = _unpack("python", here / "python", nar + after, cuts, links_dir)

    assert rust == python
    assert rust.hashed == (hashlib.sha256(nar).digest(), len(nar)), "the bytes after the NAR are not in its hash"
    assert b"".join(dump_path(here / "rust")) == nar
    for below, name in rust.missed.items():
        assert optimise.link_name(here / f"rust{os.fsdecode(below)}") == name


@NEEDS_RUST
@settings(max_examples=300, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(data=st.data(), cuts=st.lists(st.integers(1, 5000), max_size=3), linked=st.booleans())
def test_both_refuse_a_broken_nar_with_the_same_words(
    tmp_path_factory: pytest.TempPathFactory, data: st.DataObject, cuts: list[int], linked: bool
) -> None:
    here = tmp_path_factory.mktemp("broken")
    small = st.one_of(
        st.tuples(st.binary(max_size=20), st.booleans()).map(lambda f: _file(f[0], executable=f[1])),
        st.sampled_from((b"a", b"../b")).map(_link),
    )
    node = data.draw(
        st.recursive(small, lambda inner: st.dictionaries(_NAMES, inner, max_size=3).map(_directory), max_leaves=5)
    )
    nar = bytearray(MAGIC + node)
    for _ in range(data.draw(st.integers(1, 2))):
        at = data.draw(st.integers(0, len(nar) - 1))
        match data.draw(st.sampled_from(("change", "drop", "add", "cut"))):
            case "change":
                nar[at] = data.draw(st.integers(0, 255))
            case "drop":
                del nar[at]
            case "add":
                nar.insert(at, data.draw(st.integers(0, 255)))
            case _:
                del nar[at + 1 :]
    links_dir = _filled_links(here / "links") if linked else None

    assert _unpack("native", here / "rust", bytes(nar), cuts, links_dir) == _unpack(
        "python", here / "python", bytes(nar), cuts, links_dir
    )


def _nested(depth: int) -> bytes:
    node = _file(b"x")
    for _ in range(depth):
        node = _directory({b"d": node})
    return node


HEAD = _words(b"(", b"type", b"regular", b"contents")
FAULTS = {
    "no magic": _word(b"nix-archive-2") + _file(b""),
    "long magic": struct.pack("<Q", 14) + b"x" * 30,
    "no open": MAGIC + _word(b"["),
    "no type": MAGIC + _words(b"(", b"kind"),
    "unknown type": MAGIC + _words(b"(", b"type", b"\xffsocket"),
    "deepest": MAGIC + _nested(MAX_DEPTH - 1),
    "too deep": MAGIC + _nested(MAX_DEPTH),
    "too deep, and it ends there": (MAGIC + _nested(MAX_DEPTH)).split(_file(b"x"))[0],
    "unsorted": MAGIC
    + _words(b"(", b"type", b"directory")
    + b"".join(_words(b"entry", b"(", b"name", name, b"node") + _file(b"") + _word(b")") for name in (b"b", b"a")),
    "same name": MAGIC
    + _words(b"(", b"type", b"directory")
    + 2 * (_words(b"entry", b"(", b"name", b"a", b"node") + _file(b"") + _word(b")")),
    "executable with a value": MAGIC + _words(b"(", b"type", b"regular", b"executable", b"x"),
    "executable without contents": MAGIC + _words(b"(", b"type", b"regular", b"executable", b"", b"other"),
    "file padding": MAGIC + HEAD + struct.pack("<Q", 1) + b"a" + b"\1" * 7 + _word(b")"),
    "large file padding": MAGIC
    + HEAD
    + struct.pack("<Q", INLINE_LINK_LIMIT + 1)
    + b"a" * (INLINE_LINK_LIMIT + 1)
    + b"\1" * 7,
    "word padding": MAGIC + struct.pack("<Q", 1) + b"(" + b"\0" * 6 + b"\1",
    "1 TiB": MAGIC + HEAD + struct.pack("<Q", 1 << 40) + b"a" * 100,
    "2^63": MAGIC + HEAD + struct.pack("<Q", 1 << 63) + b"a" * 100,
    "2^64-1": MAGIC + HEAD + struct.pack("<Q", (1 << 64) - 1) + b"a" * 100,
    "word of 2^64-1": MAGIC + struct.pack("<Q", (1 << 64) - 1) + b"(" * 100,
    "target with a NUL": MAGIC + _words(b"(", b"type", b"symlink", b"target", b"a\0b"),
    "empty target": MAGIC + _words(b"(", b"type", b"symlink", b"target", b""),
    "long target": MAGIC + _words(b"(", b"type", b"symlink", b"target", b"t" * 4096),
    "no end of a file": MAGIC + HEAD + _word(b"a") + _word(b"]"),
    "empty": b"",
    **{
        f"name {name[:4]!r} of {len(name)}": MAGIC + _directory({name: _file(b"")})
        for name in (b"", b".", b"..", b"a/b", b"a\0b", b"n" * 255, b"n" * 256, b"\xff/")
    },
}


@NEEDS_RUST
@pytest.mark.parametrize("linked", (False, True))
@pytest.mark.parametrize("fault", FAULTS)
def test_both_say_the_same_at_every_cut(tmp_path: Path, fault: str, linked: bool) -> None:
    nar = FAULTS[fault]
    links_dir = _filled_links(tmp_path / "links") if linked else None
    expected = _unpack("python", tmp_path / "python", nar, [], links_dir)
    cuts: list[list[int]] = [[], [1], [3], [8], *([at, 1 << 20] for at in range(1, min(len(nar), 260), 5))]
    if len(nar) >= 60_000:
        cuts = [[], [1000]]
    for n, cut in enumerate(cuts):
        assert _unpack("native", tmp_path / f"rust-{n}", nar, cut, links_dir) == expected, cut


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("linked", (False, True))
@pytest.mark.parametrize("node", ("file", "large", "directory", "symlink"))
def test_a_destination_that_exists_is_refused(tmp_path: Path, backend: str, linked: bool, node: str) -> None:
    nodes = {
        "file": _file(b"a"),
        "large": _file(b"a" * (INLINE_LINK_LIMIT + 1)),
        "directory": _directory({}),
        "symlink": _link(b"a"),
    }
    dest, target = tmp_path / "dest", tmp_path / "target"
    dest.symlink_to(target)
    links_dir = tmp_path / "links"
    links_dir.mkdir()

    done = _unpack(backend, dest, MAGIC + nodes[node], [], links_dir if linked else None)

    assert done.error is not None
    kind, words, number = done.error
    assert (kind, number) == (FileExistsError, errno.EEXIST)
    # `os.symlink` names both of its paths.
    assert words.startswith(f"[Errno {errno.EEXIST}] File exists: ")
    assert words.endswith("b'DEST'")
    assert not os.path.lexists(target), "it wrote through the symlink"


@pytest.mark.parametrize("backend", BACKENDS)
def test_the_umask_applies(tmp_path: Path, backend: str) -> None:
    before = os.umask(0o027)
    try:
        nar = MAGIC + _directory({b"plain": _file(b"a"), b"tool": _file(b"b", executable=True)})
        done = _unpack(backend, tmp_path / "x", nar, [], None)
    finally:
        os.umask(before)
    assert [entry[1] for entry in done.tree.values()] == [0o750, 0o640, 0o751]


@pytest.mark.parametrize("backend", BACKENDS)
def test_an_entry_of_the_other_type_is_no_hit(tmp_path: Path, backend: str) -> None:
    """A file and a symlink of one size: a hard link to the wrong one is a valid path with wrong contents."""
    links_dir = tmp_path / "links"
    links_dir.mkdir()
    new = links_dir / "new"
    new.write_bytes(b"f")
    file_name = optimise.link_name(new)
    new.unlink()
    new.symlink_to("s")
    link_name = optimise.link_name(new)
    new.rename(links_dir / file_name)
    (links_dir / link_name).write_bytes(b"x")
    nar = MAGIC + _directory({b"file": _file(b"f"), b"link": _link(b"s")})

    done = _unpack(backend, tmp_path / "x", nar, [], links_dir)

    assert done.hits == (0, 0)
    assert done.missed == {b"/file": file_name, b"/link": link_name}
    assert b"".join(dump_path(tmp_path / "x")) == nar


@pytest.mark.parametrize("linked", (False, True))
@pytest.mark.parametrize("backend", BACKENDS)
def test_a_read_that_raises_leaves_no_file_open(tmp_path: Path, backend: str, linked: bool) -> None:
    stream = io.BytesIO(MAGIC + HEAD + struct.pack("<Q", 1 << 30) + b"a" * 1000)

    def read(n: int) -> bytes:
        if not (piece := stream.read(n)):
            raise TimeoutError("the peer is silent")
        return piece

    def files() -> set[str]:
        return {
            os.readlink(f"/proc/self/fd/{fd}")
            for fd in os.listdir("/proc/self/fd")
            if os.path.lexists(f"/proc/self/fd/{fd}")
        }

    with pytest.MonkeyPatch.context() as patch:
        if backend == "python":
            patch.setattr(native, "module", None)
        with pytest.raises(TimeoutError) as raised:
            unpack_nar(tmp_path / "x", read, InlineLinks(os.fsencode(tmp_path)) if linked else None)
    assert (tmp_path / "x").exists()
    assert str(tmp_path / "x") not in files()
    assert raised.value


@NEEDS_RUST
def test_a_stopped_unpack_takes_nothing_and_answers_nothing(tmp_path: Path) -> None:
    built = native.module
    assert built is not None
    early = built.NarUnpack(tmp_path / "early", None, INLINE_LINK_LIMIT, MAX_DEPTH)
    assert early.feed(MAGIC) is False
    with pytest.raises(ValueError, match="not complete"):
        early.finish()
    whole = built.NarUnpack(tmp_path / "whole", None, INLINE_LINK_LIMIT, MAX_DEPTH)
    nar = MAGIC + _file(b"a")
    assert [whole.feed(piece) for piece in (nar, b"more", b"")] == [True, True, True]
    whole.close()
    assert whole.finish()[:2] == (hashlib.sha256(nar).digest(), len(nar))
    with pytest.raises(ValueError, match="not complete"):
        whole.finish()
    broken = built.NarUnpack(tmp_path / "broken", None, INLINE_LINK_LIMIT, MAX_DEPTH)
    with pytest.raises(built.NarError):
        broken.feed(b"x" * 40)
    with pytest.raises(ValueError, match="stopped"):
        broken.feed(MAGIC + _file(b""))
    with pytest.raises(ValueError, match="not complete"):
        broken.finish()


@pytest.mark.parametrize("backend", BACKENDS)
def test_a_full_disk_is_an_oserror(tmp_path: Path, backend: str) -> None:
    with largest_file(100_000):
        done = _unpack(backend, tmp_path / "x", MAGIC + _file(b"a" * 300_000), [], None)
    assert done.error is not None
    assert done.error[0] is OSError
    assert done.error[2] == errno.EFBIG


@NEEDS_RUST
def test_an_entry_at_the_link_limit_is_written_instead(tmp_path: Path) -> None:
    links_dir = tmp_path / "links"
    links_dir.mkdir()
    entry = links_dir / "new"
    entry.write_bytes(b"")
    entry = entry.rename(links_dir / optimise.link_name(entry))
    more = tmp_path / "more"
    more.mkdir()
    try:
        # ext4 takes 65000 links, btrfs 65535 in one directory.
        for n in range(66_000):
            os.link(entry, more / str(n))
    except OSError as error:
        if error.errno != errno.EMLINK:
            raise
    else:
        pytest.skip("this file system has no limit within reach")
    for n in range(3):
        (more / f"dest-{n}").mkdir()
    done = _unpack(
        "native", more / "dest-0" / "x", MAGIC + _directory({b"a": _file(b""), b"b": _file(b"")}), [], links_dir
    )
    assert done.error is None
    if done.hits == (0, 0):
        assert set(done.missed) == {b"/a"}, "the second copy is a link to the first"
    else:
        pytest.skip("this file system counts links by directory")


@NEEDS_RUST
def test_another_thread_runs_during_a_feed(tmp_path: Path) -> None:
    """The GIL is free while a piece unpacks: one feed of a large NAR lets a Python thread count on."""
    built = native.module
    assert built is not None
    nar = MAGIC + _directory({b"%05d" % n: _file(b"%d" % n * 50) for n in range(20_000)})
    unpack = built.NarUnpack(tmp_path / "x", None, INLINE_LINK_LIMIT, MAX_DEPTH)
    ticks, stop = [0], threading.Event()

    def tick() -> None:
        while not stop.is_set():
            ticks[0] += 1
            time.sleep(0.001)

    thread = threading.Thread(target=tick)
    thread.start()
    started, before = time.monotonic(), ticks[0]
    assert unpack.feed(nar) is True
    took, during = time.monotonic() - started, ticks[0] - before
    stop.set()
    thread.join()
    assert during > took * 1000 / 20, f"{during} ticks in {took:.2f} s"


@NEEDS_RUST
def test_a_large_file_is_not_held(tmp_path: Path) -> None:
    size = 256 * 1024 * 1024
    head = MAGIC + HEAD + struct.pack("<Q", size)
    piece = random.Random(1).randbytes(1024 * 1024)
    left = [head, *[piece] * 256, _word(b")")]

    def peak_kib() -> int:
        return next(int(line.split()[1]) for line in open("/proc/self/status") if line.startswith("VmHWM"))

    # The peak starts again from here: an earlier test in this process may have had a higher one.
    with open("/proc/self/clear_refs", "w") as peak:
        peak.write("5")
    before = peak_kib()
    unpack_nar(tmp_path / "x", lambda _n: left.pop(0), None)
    assert (tmp_path / "x").stat().st_size == size
    assert peak_kib() - before < 32 * 1024
