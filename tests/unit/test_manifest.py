"""A manifest holds everything a NAR holds but file contents (nixidae/nixidae#1976, ``docs/design/delta-transfer.md``).

The round trip is the contract: the manifest of a tree, plus the contents of its digests, gives the tree's NAR byte
for byte. A delta transfer that rebuilds a path from a manifest relies on nothing else. Each file's digest is the
``.links`` name :func:`optimise.link_name` reads, or the peer could not find the file it holds.
"""

from __future__ import annotations

import io
import os
from typing import TYPE_CHECKING

import pytest

from pynixd_store import optimise
from pynixd_store.manifest import (
    MAGIC,
    Item,
    Kind,
    Manifest,
    ManifestError,
    Scanned,
    decode,
    encode,
    file_inodes,
    files_at,
    link_hits,
    manifest,
    nar_from,
    read_files,
    scan,
)
from pynixd_store.nar_fs import dump_path, nar_sha256
from pynixd_store.nar_parse import MAX_DEPTH
from pynixd_store.utils import nix32_encode

if TYPE_CHECKING:
    from collections.abc import Iterable
    from pathlib import Path

LARGE = bytes(range(256)) * 600
DIGEST = bytes(range(32))


def _tree(root: Path) -> None:
    """Every node kind and the edges a NAR has: executable bits, empty files and directories, repeated content."""
    root.mkdir()
    (root / "bin").mkdir()
    (root / "bin" / "tool").write_bytes(b"#!/bin/sh\n")
    (root / "bin" / "tool").chmod(0o555)
    (root / "share").mkdir()
    (root / "share" / "same-bytes-not-executable").write_bytes(b"#!/bin/sh\n")
    (root / "share" / "empty").write_bytes(b"")
    (root / "share" / "large").write_bytes(LARGE)
    (root / "share" / "copy-a").write_bytes(b"twice\n")
    (root / "share" / "copy-b").write_bytes(b"twice\n")
    (root / "share" / "link").symlink_to("../bin/tool")
    (root / "share" / "nothing").mkdir()
    (root / "share" / "deep").mkdir()
    (root / "share" / "deep" / "er").mkdir()
    (root / "share" / "deep" / "er" / "file").write_bytes(b"deep\n")
    (root / "z-after-share").write_bytes(b"last\n")


def _contents(root: Path) -> dict[bytes, bytes]:
    """Each file's bytes by its digest, hashed here independently of the manifest."""
    found: dict[bytes, bytes] = {}
    for path in [root, *root.rglob("*")] if root.is_dir() else [root]:
        if path.is_file() and not path.is_symlink():
            found[nar_sha256(path).digest()] = path.read_bytes()
    return found


def _rebuilt(found: Manifest, contents: dict[bytes, bytes]) -> bytes:
    def content(digest: bytes) -> Iterable[bytes]:
        return [contents[digest]]

    return b"".join(nar_from(found, content))


def _nar(root: Path) -> bytes:
    return b"".join(dump_path(root))


def test_manifest_plus_contents_is_the_nar(tmp_path: Path) -> None:
    root = tmp_path / "root"
    _tree(root)

    found = manifest(scan(root), links_dir=None, named={})

    assert _rebuilt(found, _contents(root)) == _nar(root)


@pytest.mark.parametrize("kind", ["file", "executable", "symlink", "empty-directory"])
def test_a_root_that_is_not_a_directory_round_trips(tmp_path: Path, kind: str) -> None:
    root = tmp_path / "root"
    match kind:
        case "file" | "executable":
            root.write_bytes(LARGE)
            root.chmod(0o555 if kind == "executable" else 0o444)
        case "symlink":
            root.symlink_to("/nix/store/eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee-x")
        case "empty-directory":
            root.mkdir()

    found = manifest(scan(root), links_dir=None, named={})

    assert len(found.items) == 1
    assert _rebuilt(found, _contents(root)) == _nar(root)


def test_each_digest_is_the_links_name(tmp_path: Path) -> None:
    """The executable mark is in the hash: the two ``#!/bin/sh`` files differ, the two copies do not."""
    root = tmp_path / "root"
    _tree(root)

    found = manifest(scan(root), links_dir=None, named={})

    by_path = {item.path: item for item in found.items}
    for path, item in by_path.items():
        if item.kind is Kind.REGULAR:
            assert nix32_encode(item.digest) == optimise.link_name(root / os.fsdecode(path))
    assert by_path[b"bin/tool"].digest != by_path[b"share/same-bytes-not-executable"].digest
    assert by_path[b"share/copy-a"].digest == by_path[b"share/copy-b"].digest
    assert len(found.digests()) == len([i for i in found.items if i.kind is Kind.REGULAR]) - 1


def _links(tmp_path: Path) -> Path:
    links_dir = tmp_path / ".links"
    links_dir.mkdir()
    return links_dir


def test_an_index_name_whose_entry_is_the_file_is_used_unread(tmp_path: Path) -> None:
    """The inode matches the entry, so the name is taken as the digest without reading the file.

    The name here is not the file's hash: the result shows the index answered, not a read.
    """
    root = tmp_path / "root"
    _tree(root)
    links_dir = _links(tmp_path)
    claimed = nix32_encode(DIGEST)
    os.link(root / "share" / "large", links_dir / claimed)
    scanned = scan(root)
    inode = (root / "share" / "large").stat().st_ino
    assert inode in file_inodes(scanned)

    found = manifest(scanned, links_dir=links_dir, named={inode: claimed})

    assert {item.path: item for item in found.items}[b"share/large"].digest == DIGEST


@pytest.mark.parametrize("entry", ["absent", "another-inode", "not-nix32"])
def test_an_index_name_that_is_not_the_file_is_hashed(tmp_path: Path, entry: str) -> None:
    """A stale row: the entry is gone, or a collection freed the inode and another file took it."""
    root = tmp_path / "root"
    _tree(root)
    links_dir = _links(tmp_path)
    name = nix32_encode(DIGEST) if entry != "not-nix32" else "not-a-name"
    match entry:
        case "another-inode":
            (links_dir / name).write_bytes(LARGE)
        case "not-nix32":
            os.link(root / "share" / "large", links_dir / name)
        case "absent":
            pass
    inode = (root / "share" / "large").stat().st_ino

    found = manifest(scan(root), links_dir=links_dir, named={inode: name})

    large = {item.path: item for item in found.items}[b"share/large"]
    assert nix32_encode(large.digest) == optimise.link_name(root / "share" / "large")


def test_an_index_name_for_the_same_inode_on_another_device_is_hashed(tmp_path: Path) -> None:
    """A lower store's file can have the inode number of an entry on the store's own device."""
    root = tmp_path / "root"
    _tree(root)
    links_dir = _links(tmp_path)
    name = nix32_encode(DIGEST)
    os.link(root / "share" / "large", links_dir / name)
    inode = (root / "share" / "large").stat().st_ino
    scanned = [
        Scanned(entry.item, entry.disk, entry.inode, entry.device + 1) if entry.inode == inode else entry
        for entry in scan(root)
    ]

    found = manifest(scanned, links_dir=links_dir, named={inode: name})

    large = {item.path: item for item in found.items}[b"share/large"]
    assert nix32_encode(large.digest) == optimise.link_name(root / "share" / "large")


def test_the_wire_form_round_trips(tmp_path: Path) -> None:
    root = tmp_path / "root"
    _tree(root)
    found = manifest(scan(root), links_dir=None, named={})

    wire = b"".join(encode(found))

    assert decode(io.BytesIO(wire).read, max_items=len(found.items)) == found


def test_a_wire_form_read_a_byte_at_a_time_round_trips(tmp_path: Path) -> None:
    root = tmp_path / "root"
    _tree(root)
    found = manifest(scan(root), links_dir=None, named={})
    stream = io.BytesIO(b"".join(encode(found)))

    assert decode(lambda n: stream.read(min(n, 1)), max_items=100) == found


def _wire(items: list[Item]) -> bytes:
    """*items* in the wire form, unchecked: a peer that sends what :class:`Manifest` refuses."""
    found = object.__new__(Manifest)
    object.__setattr__(found, "items", tuple(items))
    return b"".join(encode(found))


DIRECTORY = Item(b"", Kind.DIRECTORY)


def _file(path: bytes) -> Item:
    return Item(path, Kind.REGULAR, size=1, digest=DIGEST)


@pytest.mark.parametrize(
    ("items", "message"),
    [
        ([_file(b"a")], "starts with its root"),
        ([DIRECTORY, _file(b"b"), _file(b"a")], "out of order"),
        ([DIRECTORY, _file(b"a"), _file(b"a")], "out of order"),
        ([DIRECTORY, _file(b"x/a")], "not inside an open directory"),
        ([DIRECTORY, _file(b"..")], "invalid file name"),
        ([DIRECTORY, _file(b"a\0b")], "invalid file name"),
        ([Item(b"", Kind.REGULAR, size=1, digest=b"short")], "valid digest"),
        ([Item(b"", Kind.SYMLINK)], "valid target"),
        ([Item(b"", Kind.REGULAR, size=0, digest=DIGEST), _file(b"a")], "not inside an open directory"),
        ([Item(b"", Kind.REGULAR, size=1, digest=DIGEST), Item(b"", Kind.REGULAR, size=1, digest=DIGEST)], "one root"),
        ([Item(b"", Kind.SYMLINK, target=b"x"), Item(b"", Kind.REGULAR, size=1, digest=DIGEST)], "one root"),
        ([DIRECTORY, _file(b"a"), Item(b"b", Kind.REGULAR, size=2, digest=DIGEST)], "another size or mode"),
        (
            [DIRECTORY, _file(b"a"), Item(b"b", Kind.REGULAR, executable=True, size=1, digest=DIGEST)],
            "another size or mode",
        ),
    ],
)
def test_a_manifest_no_nar_could_have_is_refused(items: list[Item], message: str) -> None:
    with pytest.raises(ManifestError, match=message):
        Manifest(tuple(items))
    with pytest.raises(ManifestError, match=message):
        decode(io.BytesIO(_wire(items)).read, max_items=10)


def test_a_tree_past_the_nar_depth_is_refused() -> None:
    items = [DIRECTORY]
    path = b""
    for _ in range(MAX_DEPTH):
        path = path + b"/d" if path else b"d"
        items.append(Item(path, Kind.DIRECTORY))

    with pytest.raises(ManifestError, match="depth"):
        Manifest(tuple(items))


def test_a_closed_directory_is_not_reopened() -> None:
    """``b/x`` follows ``c``: ``b`` closed when ``c`` opened, and a NAR cannot return to it."""
    items = [DIRECTORY, Item(b"b", Kind.DIRECTORY), Item(b"c", Kind.DIRECTORY), _file(b"b/x")]

    with pytest.raises(ManifestError, match="not inside an open directory"):
        Manifest(tuple(items))


@pytest.mark.parametrize(
    "damage",
    ["magic", "truncated", "count", "padding", "kind", "executable"],
)
def test_a_damaged_wire_form_is_refused(tmp_path: Path, damage: str) -> None:
    root = tmp_path / "root"
    _tree(root)
    found = manifest(scan(root), links_dir=None, named={})
    wire = bytearray(b"".join(encode(found)))
    head = 8 + 24  # the magic's length and its padded bytes
    max_items = len(found.items)
    match damage:
        case "magic":
            wire[8] ^= 1
        case "truncated":
            del wire[-3:]
        case "count":
            max_items -= 1
        case "padding":
            # The first item's kind tag: one byte, then seven bytes of padding.
            wire[head + 8 + 8 + 1] = 1
        case "kind":
            wire[head + 8 + 8] = ord("x")
        case "executable":
            first_file = wire.index(b"\x08\0\0\0\0\0\0\0bin/tool")
            wire[first_file + 16] = 2
    assert wire[8 : 8 + len(MAGIC)] == MAGIC or damage == "magic"

    with pytest.raises(ManifestError):
        decode(io.BytesIO(bytes(wire)).read, max_items=max_items)


@pytest.mark.parametrize("delta", [-1, 1])
def test_content_of_the_wrong_size_is_refused(tmp_path: Path, delta: int) -> None:
    root = tmp_path / "root"
    _tree(root)
    found = manifest(scan(root), links_dir=None, named={})
    contents = {digest: data + b"x" if delta > 0 else data[:-1] for digest, data in _contents(root).items() if data}
    contents |= {digest: b"" for digest, data in _contents(root).items() if not data}

    with pytest.raises(ManifestError, match="is not"):
        _rebuilt(found, contents)


def test_a_source_reads_the_files_a_peer_names_by_position_with_a_scan_alone(tmp_path: Path) -> None:
    """A receiver names each file it lacks by its position in the manifest's items: the source maps it with
    :func:`scan`, which hashes nothing, and the bytes it reads are the contents of the missing digests, in order."""
    root = tmp_path / "root"
    _tree(root)
    found = manifest(scan(root), links_dir=None, named={})
    contents = _contents(root)

    pending = link_hits(tmp_path / "stage", found, None)

    assert list(pending.wanted) == list(found.digests())
    assert pending.size == sum(found.digests().values())
    sent = b"".join(read_files(files_at(scan(root), pending.positions)))
    assert sent == b"".join(contents[digest] for digest in pending.wanted)


@pytest.mark.parametrize(
    ("positions", "message"),
    [
        ([99], "out of range"),
        ([-1], "out of range"),
        ([2, 2], "out of order"),
        ([4, 2], "out of order"),
        ([0], "not a regular file"),
    ],
)
def test_a_position_that_names_no_file_of_the_scan_is_refused(
    tmp_path: Path, positions: list[int], message: str
) -> None:
    root = tmp_path / "root"
    _tree(root)

    with pytest.raises(ManifestError, match=message):
        files_at(scan(root), positions)
