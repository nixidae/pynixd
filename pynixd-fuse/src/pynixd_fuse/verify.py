"""A store path's NAR, checked before any byte of it is served: hashed, parsed and written to a file.

`Verifier` is synchronous and holds no loop, so a caller runs each `feed` on a worker thread. The checks are
`NarCheck`'s, the ones `addToStore` makes: the NAR grammar, the signed NAR hash and size, and the content address.
The tree the NAR holds is the one served; the unsigned listing only has to agree with it.
"""

from __future__ import annotations

import dataclasses
from typing import TYPE_CHECKING

from pynixd_store.nar_check import AddError, NarCheck
from pynixd_store.nar_parse import Contents, Directory, End, Entry, NarEvent, Regular, Symlink

from .tree import Kind, Node

if TYPE_CHECKING:
    from typing import BinaryIO

    from pynixd_store.nar_info import NarInfo


class NarRefused(Exception):
    """The NAR is not the one the signed narinfo names, or the listing does not describe it. Permanent."""


class _Tree:
    """The nodes a NAR's entries describe, in the order `parse_listing` gives them."""

    def __init__(self) -> None:
        self.nodes: list[Node] = []
        self._open: list[dict[bytes, int] | None] = []
        self._name: bytes | None = None

    def take(self, event: NarEvent, offset: int) -> None:
        match event:
            case Directory():
                children: dict[bytes, int] = {}
                self._add(Node(Kind.DIRECTORY, children=children), children)
            case Regular(executable=executable, size=size):
                self._add(Node(Kind.REGULAR, size=size, executable=executable, nar_offset=offset), None)
            case Symlink(target=target):
                self._add(Node(Kind.SYMLINK, size=len(target), target=target), None)
            case Entry(name=name):
                self._name = name
            case End():
                self._open.pop()
            case Contents():
                pass

    def _add(self, node: Node, children: dict[bytes, int] | None) -> None:
        if self._open:
            parent = self._open[-1]
            if parent is None or self._name is None:
                raise TypeError("a NAR node outside a directory entry")
            parent[self._name] = len(self.nodes)
            self._name = None
        self.nodes.append(node)
        self._open.append(children)


def merged(listed: tuple[Node, ...], nar: list[Node]) -> tuple[Node, ...] | None:
    """*nar*'s tree, made of *listed*'s nodes wherever the two are equal, so a view keeps one tree per path;
    `None` when *listed* does not describe *nar*. A listing may leave out a file's offset."""
    if len(listed) != len(nar):
        return None
    for index, (claim, node) in enumerate(zip(listed, nar, strict=True)):
        if claim == node:
            nar[index] = claim
        elif claim.nar_offset is not None or claim != dataclasses.replace(node, nar_offset=None):
            return None
    return listed if all(claim is node for claim, node in zip(listed, nar, strict=True)) else tuple(nar)


class Verifier:
    """*info*'s NAR, uncompressed: `feed` each piece the source gives, then `finish`.

    Each NAR byte goes to *out*, if any, once it is parsed and hashed; nothing in *out* is trustworthy before
    `finish` returns. With no *out* it checks a NAR that is already on disk.
    """

    def __init__(self, info: NarInfo, out: BinaryIO | None = None) -> None:
        self._tree = _Tree()
        self._check = NarCheck(info.path_info(), positions=True, observe=self._tree.take)
        self._left = info.nar_size
        self._nar_size = info.nar_size
        self._out = out

    def feed(self, piece: bytes) -> None:
        # `NarCheck.feed(b"")` is the end of the stream.
        if not piece:
            return
        if len(piece) > self._left:
            raise NarRefused(f"the NAR goes on past its size {self._nar_size}")
        self._left -= len(piece)
        try:
            taken = self._check.feed(piece)
        except AddError as e:
            raise NarRefused(str(e)) from e
        if taken < len(piece):
            raise NarRefused("data follows the NAR")
        if self._out is not None:
            self._out.write(piece)

    def finish(self, listed: tuple[Node, ...]) -> tuple[Node, ...]:
        """The NAR's tree, once every check passes and *listed* agrees with it."""
        try:
            self._check.finish()
        except AddError as e:
            raise NarRefused(str(e)) from e
        if self._out is not None:
            self._out.flush()
        nodes = merged(listed, self._tree.nodes)
        if nodes is None:
            raise NarRefused("the listing does not describe the NAR")
        return nodes
