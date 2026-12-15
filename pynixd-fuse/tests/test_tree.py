"""`parse_listing` against listings shaped as cache.nixos.org serves them, and the ones it refuses."""

from __future__ import annotations

import json

import pytest

from pynixd_fuse.tree import NO_CHILDREN, ROOT, Kind, ListingError, Node, parse_listing


def _listing(root: object) -> bytes:
    return json.dumps({"version": 1, "root": root}).encode()


# The shape of hello-2.12.3's `.ls` on cache.nixos.org, cut down.
HELLO = _listing(
    {
        "type": "directory",
        "entries": {
            "share": {"type": "directory", "entries": {"doc": {"type": "symlink", "target": "../bin"}}},
            "bin": {
                "type": "directory",
                "entries": {"hello": {"type": "regular", "executable": True, "narOffset": 400, "size": 64440}},
            },
        },
    }
)


def test_hello() -> None:
    nodes = parse_listing(HELLO)
    root = nodes[ROOT]
    assert root.kind is Kind.DIRECTORY
    assert list(root.children) == [b"bin", b"share"]
    hello = nodes[nodes[root.children[b"bin"]].children[b"hello"]]
    assert hello == Node(Kind.REGULAR, size=64440, executable=True, nar_offset=400)
    doc = nodes[nodes[root.children[b"share"]].children[b"doc"]]
    assert doc == Node(Kind.SYMLINK, size=6, target=b"../bin")
    # Files and symlinks share one empty mapping; each directory has its own.
    assert hello.children is doc.children is NO_CHILDREN
    assert len({id(node.children) for node in nodes if node.kind is Kind.DIRECTORY}) == 3


def test_single_file_path() -> None:
    assert parse_listing(_listing({"type": "regular", "size": 3, "narOffset": 96})) == (
        Node(Kind.REGULAR, size=3, nar_offset=96),
    )


@pytest.mark.parametrize(
    "root",
    [
        {"type": "directory", "entries": {"..": {"type": "regular", "size": 0}}},
        {"type": "directory", "entries": {"a/b": {"type": "regular", "size": 0}}},
        {"type": "directory", "entries": {"": {"type": "regular", "size": 0}}},
        {"type": "regular", "size": -1},
        {"type": "regular", "size": True},
        {"type": "symlink", "target": ""},
        {"type": "fifo"},
        [],
    ],
)
def test_refuses(root: object) -> None:
    with pytest.raises(ListingError):
        parse_listing(_listing(root))


def test_refuses_too_deep() -> None:
    root: dict[str, object] = {"type": "regular", "size": 0}
    for _ in range(70):
        root = {"type": "directory", "entries": {"d": root}}
    with pytest.raises(ListingError, match="deeper"):
        parse_listing(_listing(root))


@pytest.mark.parametrize("data", [b"not json", b"{}", json.dumps({"version": 2, "root": {}}).encode()])
def test_refuses_document(data: bytes) -> None:
    with pytest.raises(ListingError):
        parse_listing(data)
