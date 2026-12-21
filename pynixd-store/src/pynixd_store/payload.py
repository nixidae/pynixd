"""Where an add takes a path's bytes from: a NAR, a tree of files on this machine, or a manifest and a fetch.

The engine reads none of them when the path is valid already. A content with no files (a bucket's) takes a NAR
only, and refuses the other two with :exc:`~pynixd_store.errors.NoFiles`.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pathlib import Path

    from .manifest import Fetch, Manifest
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
    """The path's tree as *manifest* gives it: each file from ``.links`` when the store holds it, else from *fetch*
    (:func:`add.manifest_stage <pynixd_store.add.manifest_stage>`)."""

    manifest: Manifest
    fetch: Fetch


type Payload = Nar | Tree | Delta
