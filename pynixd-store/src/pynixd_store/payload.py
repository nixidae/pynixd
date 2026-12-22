"""Where an add takes a path's bytes from: a NAR, a tree of files on this machine, or an open delta and its files.

The engine reads none of them when the path is valid already. A content with no files (a bucket's) takes a NAR
only, and refuses the other two with :exc:`~pynixd_store.errors.NoFiles`.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pathlib import Path

    from .open_delta import OpenDelta
    from .source import Source


@dataclass(frozen=True, slots=True)
class Nar:
    """The path's NAR, read from *source*."""

    source: Source


@dataclass(frozen=True, slots=True)
class Tree:
    """The path's files at *files*, in a store on this machine: the kernel copies them (:func:`add.tree_stage
    <pynixd_store.add.tree_stage>`)."""

    files: Path


@dataclass(frozen=True, slots=True)
class Delta:
    """The path's tree held in *opened*, with its hits linked, and the files it lacks read from *source*
    (:func:`add.delta_stage <pynixd_store.add.delta_stage>`)."""

    opened: OpenDelta
    source: Source


type Payload = Nar | Tree | Delta
