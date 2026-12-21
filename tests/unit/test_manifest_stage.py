"""A path staged from a manifest: ``.links`` hits are hard links, and only the misses are fetched (nixidae/nixidae#1976).

The link is the pin. A collector frees a ``.links`` entry only at one link (``collect.unlink_named``); a staged hit is
a second link, so the entry and its content survive a collection while the stage runs. An entry that goes before the
link is a miss, and is fetched. ``docs/design/delta-transfer.md``, "Pinning".
"""

from __future__ import annotations

import hashlib
import io
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from pynixd_store import collect, manifest
from pynixd_store.add import IGNORED_ACLS, Placement, _move_into_place, delete_path, stage_nar
from pynixd_store.manifest import Kind, Manifest, ManifestError, scan
from pynixd_store.nar_fs import InlineLinks, dump_path, link_entry, nar_sha256
from pynixd_store.utils import nix32_encode

if TYPE_CHECKING:
    from collections.abc import Callable

LARGE = bytes(range(256)) * 600


def _tree(root: Path, *, changed: bytes = b"old\n") -> None:
    root.mkdir()
    (root / "bin").mkdir()
    (root / "bin" / "tool").write_bytes(b"#!/bin/sh\n")
    (root / "bin" / "tool").chmod(0o555)
    (root / "share").mkdir()
    (root / "share" / "large").write_bytes(LARGE)
    (root / "share" / "empty").write_bytes(b"")
    (root / "share" / "copy-a").write_bytes(b"twice\n")
    (root / "share" / "copy-b").write_bytes(b"twice\n")
    (root / "share" / "changed").write_bytes(changed)
    (root / "share" / "link").symlink_to("../bin/tool")


def _nar(root: Path) -> bytes:
    return b"".join(dump_path(root))


def _manifest(root: Path) -> Manifest:
    return manifest.manifest(scan(root), links_dir=None, named={})


@dataclass
class _Peer:
    """The sending side: every file of *root* by digest, and what the stage asked it for."""

    root: Path
    asked: list[list[bytes]] = field(default_factory=list)
    before_send: Callable[[], None] | None = None
    damage: Callable[[bytes], bytes] | None = None

    def contents(self) -> dict[bytes, bytes]:
        files = [Path(os.fsdecode(entry.disk)) for entry in scan(self.root) if entry.item.kind is Kind.REGULAR]
        return {nar_sha256(path).digest(): path.read_bytes() for path in files}

    def fetch(self, digests: list[bytes]) -> Callable[[int], bytes]:
        self.asked.append(digests)
        if self.before_send is not None:
            self.before_send()
        contents = self.contents()
        data = b"".join(contents[digest] for digest in digests)
        return io.BytesIO(self.damage(data) if self.damage else data).read


@dataclass
class _Store:
    root: Path
    links_dir: Path

    @property
    def placement(self) -> Placement:
        return Placement(IGNORED_ACLS, self.links_dir)

    def place_nar(self, source: Path, name: str) -> Path:
        """An ordinary import, so ``.links`` holds the tree's files as a real store's does."""
        staged = self.root / f".stage-{name}"
        done = stage_nar(staged, io.BytesIO(_nar(source)).read, self.links_dir)
        _move_into_place(staged, self.root / name, self.placement, done.links)
        return self.root / name

    def entry(self, path: Path) -> Path:
        return self.links_dir / nix32_encode(nar_sha256(path).digest())


def _store(tmp_path: Path) -> _Store:
    root = tmp_path / "store"
    links_dir = root / ".links"
    links_dir.mkdir(parents=True)
    return _Store(root, links_dir)


def _stage(
    store: _Store, found: Manifest, peer: _Peer, links_dir: Path | None
) -> tuple[Path, InlineLinks | None, bytes]:
    """Both halves of a delta: the hits linked when it opens, then the misses written, as the peer sends them.

    The tree moves between the halves, as it does from the open delta's directory into the add's stage.
    """
    opened = store.root / ".open-new"
    pending = manifest.link_hits(opened, found, links_dir)
    assert pending.positions == sorted(pending.positions)
    assert [found.items[position].digest for position in pending.positions] == list(pending.wanted)
    read = peer.fetch(list(pending.wanted)) if pending.wanted else io.BytesIO().read
    staged = store.root / ".stage-new"
    manifest.move_pending(opened, staged, pending)
    links = manifest.write_misses(staged, pending, read)
    assert read(1) == b""
    return staged, links, hashlib.sha256(_nar(staged)).digest()


def _changed(tmp_path: Path) -> tuple[_Store, Path, _Peer]:
    """A store that holds the old tree, and a peer with the new one: one file differs."""
    store = _store(tmp_path)
    old = tmp_path / "old"
    _tree(old)
    store.place_nar(old, "old-path")
    new = tmp_path / "new"
    _tree(new, changed=b"new\n")
    return store, new, _Peer(new)


def test_only_the_changed_file_is_fetched(tmp_path: Path) -> None:
    store, new, peer = _changed(tmp_path)
    found = _manifest(new)

    staged, links, nar_hash = _stage(store, found, peer, store.links_dir)

    assert peer.asked == [[nar_sha256(new / "share" / "changed").digest()]]
    assert nar_hash == hashlib.sha256(_nar(new)).digest()
    assert _nar(staged) == _nar(new)
    assert links is not None
    assert links.hit_bytes == len(LARGE) + len(b"#!/bin/sh\n") + len(b"twice\n")
    # A hit is the entry itself: the same inode, one link more.
    large = store.entry(new / "share" / "large")
    assert (staged / "share" / "large").stat().st_ino == large.stat().st_ino


def test_the_placement_links_what_was_fetched(tmp_path: Path) -> None:
    """The fetched file gets its ``.links`` entry by name, unread, as an ordinary import's misses do."""
    store, new, peer = _changed(tmp_path)
    staged, links, _ = _stage(store, _manifest(new), peer, store.links_dir)

    _move_into_place(staged, store.root / "new-path", store.placement, links)

    changed = store.root / "new-path" / "share" / "changed"
    assert store.entry(changed).stat().st_ino == changed.stat().st_ino


def test_an_empty_links_directory_fetches_each_digest_once(tmp_path: Path) -> None:
    store = _store(tmp_path)
    new = tmp_path / "new"
    _tree(new)
    peer = _Peer(new)
    found = _manifest(new)

    staged, _, nar_hash = _stage(store, found, peer, store.links_dir)

    assert len(peer.asked) == 1
    assert sorted(peer.asked[0]) == sorted(found.digests())
    assert nar_hash == hashlib.sha256(_nar(new)).digest()
    assert (staged / "share" / "copy-a").stat().st_ino == (staged / "share" / "copy-b").stat().st_ino


def test_no_links_directory_fetches_everything(tmp_path: Path) -> None:
    """``repair`` or no ``auto-optimise-store``: the stage takes no hit and names nothing."""
    store, new, peer = _changed(tmp_path)

    _, links, nar_hash = _stage(store, _manifest(new), peer, None)

    assert links is None
    assert sorted(peer.asked[0]) == sorted(_manifest(new).digests())
    assert nar_hash == hashlib.sha256(_nar(new)).digest()


def test_an_entry_gone_before_the_link_is_fetched(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The race where the collector wins: it unlinks the entry between the stage's ``lstat`` and its ``link``."""
    store, new, peer = _changed(tmp_path)
    large = store.entry(new / "share" / "large")

    def collector_first(existing: bytes, at: bytes) -> bool:
        if existing == os.fsencode(large):
            large.unlink()
        return link_entry(existing, at)

    monkeypatch.setattr(manifest, "link_entry", collector_first)

    staged, _, nar_hash = _stage(store, _manifest(new), peer, store.links_dir)

    assert nar_sha256(new / "share" / "large").digest() in peer.asked[0]
    assert nar_hash == hashlib.sha256(_nar(new)).digest()
    assert (staged / "share" / "large").read_bytes() == LARGE


def test_a_collection_after_the_link_frees_nothing_the_stage_holds(tmp_path: Path) -> None:
    """The race where the stage wins: the old path is dead, and a collection runs while the misses are fetched.

    With the old path deleted, each of its entries has one link, so a collection would free it. The stage's hard
    link makes two, and ``collect.unlink_named`` keeps the entry.
    """
    store, new, peer = _changed(tmp_path)
    old_changed = store.entry(store.root / "old-path" / "share" / "changed")
    hits = [
        store.entry(new / "share" / "large"),
        store.entry(new / "bin" / "tool"),
        store.entry(new / "share" / "copy-a"),
    ]
    delete_path(store.root / "old-path")
    assert all(entry.stat().st_nlink == 1 for entry in [*hits, old_changed])
    names = {entry.stat().st_ino: entry.name for entry in [*hits, old_changed]}
    freed: list[collect.NamedLinks] = []
    peer.before_send = lambda: freed.append(collect.unlink_named(store.links_dir, names))

    _, _, nar_hash = _stage(store, _manifest(new), peer, store.links_dir)

    assert [name for _, name in freed[0].unlinked] == [old_changed.name]
    # The entry, plus one staged link per file: copy-a and copy-b share one inode.
    assert [entry.stat().st_nlink for entry in hits] == [2, 2, 3]
    assert nar_hash == hashlib.sha256(_nar(new)).digest()


def test_an_entry_unlinked_after_the_link_leaves_the_staged_content(tmp_path: Path) -> None:
    """The collector checked the link count before the stage linked, and unlinks after: only the name goes."""
    store, new, peer = _changed(tmp_path)
    large = store.entry(new / "share" / "large")
    peer.before_send = large.unlink

    staged, _, nar_hash = _stage(store, _manifest(new), peer, store.links_dir)

    assert not large.exists()
    assert (staged / "share" / "large").read_bytes() == LARGE
    assert nar_hash == hashlib.sha256(_nar(new)).digest()


@pytest.mark.parametrize("damage", ["size", "mode"])
def test_an_entry_of_another_size_or_mode_is_a_miss(tmp_path: Path, damage: str) -> None:
    store, new, peer = _changed(tmp_path)
    tool = store.entry(new / "bin" / "tool")
    match damage:
        case "size":
            tool.chmod(0o755)
            tool.write_bytes(b"#!/bin/sh\n# longer\n")
            tool.chmod(0o555)
        case "mode":
            tool.chmod(0o444)

    _, _, nar_hash = _stage(store, _manifest(new), peer, store.links_dir)

    assert nar_sha256(new / "bin" / "tool").digest() in peer.asked[0]
    assert nar_hash == hashlib.sha256(_nar(new)).digest()


def test_a_corrupt_entry_of_the_right_shape_fails_the_nar_hash(tmp_path: Path) -> None:
    """A hit trusts its entry's name; the tree's NAR hash is the check that catches a lie."""
    store, new, peer = _changed(tmp_path)
    large = store.entry(new / "share" / "large")
    large.chmod(0o644)
    large.write_bytes(bytes(reversed(LARGE)))
    large.chmod(0o444)
    assert large.stat().st_size == len(LARGE)

    _, _, nar_hash = _stage(store, _manifest(new), peer, store.links_dir)

    assert nar_hash != hashlib.sha256(_nar(new)).digest()


@pytest.mark.parametrize(("damage", "message"), [("flip", "does not match its digest"), ("short", "ends early")])
def test_content_that_is_not_the_digest_is_refused(tmp_path: Path, damage: str, message: str) -> None:
    store, new, peer = _changed(tmp_path)
    peer.damage = (lambda data: data[:-1] + bytes([data[-1] ^ 1])) if damage == "flip" else (lambda data: data[:-1])

    with pytest.raises(ManifestError, match=message):
        _stage(store, _manifest(new), peer, store.links_dir)


@pytest.mark.parametrize("held", [False, True], ids=["miss", "hit"])
def test_a_root_that_is_one_file_is_staged(tmp_path: Path, held: bool) -> None:
    """A path whose root is a regular file: a miss has no node until the peer sends it, so nothing moves before
    (``tests/functional/test_delta_differential.py`` draws such roots)."""
    store = _store(tmp_path)
    new = tmp_path / "file"
    new.write_bytes(b"one file\n" * 10)
    if held:
        store.place_nar(new, "old-path")
    peer = _Peer(new)
    found = _manifest(new)

    staged, _links, nar_hash = _stage(store, found, peer, store.links_dir)

    assert peer.asked == ([] if held else [[found.items[0].digest]])
    assert nar_hash == hashlib.sha256(_nar(new)).digest()
    assert _nar(staged) == _nar(new)
