"""buildah's cache, pruned to a cap least recently used first (nixidae/nixidae#1946).

buildah records no last use of an image, and its own prune takes either the untagged images or all of them. So
the builder keeps a ledger in the cache: each image's id and when a build last used it. A build used:

- each image that is in the store after the build and was not before it;
- each image buildah names on a `--> Using cache <id>` line, a step it did not run again;
- each image under one of those, by its layers: the base, and the steps before.

The cache-hit line is buildah's human output (`imagebuildah/stage_executor.go`, `logCacheHit`). If its format
changes, a reused image keeps an older time and goes sooner: a step builds again, the image stays right.

A layer's size is its directory in the `vfs` driver, measured once: a committed layer does not change, so the
ledger keeps the size. A layer that an `rmi` deletes frees its directory; one another image holds frees nothing.

Possible improvements:
- `rmi` also deletes an untagged parent that has no other child, even one a later build used (libimage
  `removeRecursive`). That costs the cache a step, not the image a file.
- A size counts blocks, so a layer that shares extents with another (a reflink) counts twice.
"""

from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final

from .engine import EngineError

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping
    from pathlib import Path

CACHE_HIT: Final = re.compile(r"^--> Using cache ([0-9a-f]{64})\s*$")
LEDGER_VERSION: Final = 2


class StorageError(EngineError):
    """buildah's storage holds a record this module cannot read."""


@dataclass(frozen=True, slots=True)
class Ledger:
    images: Mapping[str, float] = field(default_factory=dict)
    """Image id to the last time a build used it."""
    layers: Mapping[str, int] = field(default_factory=dict)
    """Layer id to its bytes on disk."""


@dataclass(frozen=True, slots=True)
class Storage:
    """What buildah's `vfs` storage holds: each image's top layer, and each layer's parent."""

    images: Mapping[str, str | None] = field(default_factory=dict)
    """Image id to its top layer; `None` for an image with no layer."""
    parents: Mapping[str, str | None] = field(default_factory=dict)
    """Layer id to its parent layer."""

    def chain(self, layer: str | None) -> list[str]:
        """*layer* and every layer under it, top first."""
        layers: list[str] = []
        while layer is not None and layer not in layers:
            layers.append(layer)
            layer = self.parents.get(layer)
        return layers


def cache_hits(lines: Iterable[str]) -> set[str]:
    """The image ids on buildah's `--> Using cache <id>` lines."""
    return {match.group(1) for line in lines if (match := CACHE_HIT.match(line.strip()))}


def used(storage: Storage, ids: Iterable[str]) -> set[str]:
    """*ids*, and every image whose top layer is in the layers of one of them."""
    present = {image for image in ids if image in storage.images}
    layers = {layer for image in present for layer in storage.chain(storage.images[image])}
    return present | {image for image, top in storage.images.items() if top is not None and top in layers}


def stamp(ledger: Mapping[str, float], storage: Storage, now_used: Iterable[str], now: float) -> dict[str, float]:
    """The ledger for the images in *storage*: *now_used* at *now*.

    An image the ledger does not know, the cache had before the ledger existed: it counts as never used.
    """
    stamped = {image: ledger.get(image, 0.0) for image in storage.images}
    stamped.update(dict.fromkeys((image for image in now_used if image in stamped), now))
    return stamped


def eviction_order(ledger: Mapping[str, float], storage: Storage) -> list[str]:
    """The images in *storage*, least recently used first.

    A child goes before its parent at the same time: an `rmi` of the parent first frees nothing.
    """
    return sorted(
        storage.images,
        key=lambda image: (ledger.get(image, 0.0), -len(storage.chain(storage.images[image])), image),
    )


def read_storage(root: Path) -> Storage:
    """The images and layers buildah's `vfs` storage at *root* records."""
    images = {
        _text(record, "id"): _optional(record, "layer") for record in _records(root / "vfs-images" / "images.json")
    }
    parents = {
        _text(record, "id"): _optional(record, "parent")
        for name in ("layers.json", "volatile-layers.json")
        for record in _records(root / "vfs-layers" / name)
    }
    return Storage(images, parents)


def _records(path: Path) -> list[dict[str, object]]:
    try:
        records = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return []  # a store that holds nothing yet has no file
    except (OSError, ValueError) as e:
        raise StorageError(f"cannot read {path}: {e}") from e
    if not isinstance(records, list) or not all(isinstance(record, dict) for record in records):
        raise StorageError(f"{path} is no list of records")
    return records


def _text(record: Mapping[str, object], key: str) -> str:
    value = record.get(key)
    if not isinstance(value, str) or not value:
        raise StorageError(f"a storage record has no {key}: {record}")
    return value


def _optional(record: Mapping[str, object], key: str) -> str | None:
    return _text(record, key) if record.get(key) else None


def sizes(root: Path, ledger: Ledger, layers: Iterable[str]) -> dict[str, int]:
    """The bytes of each of *layers*: from the ledger, or measured in the `vfs` driver at *root*."""
    return {
        layer: ledger.layers[layer] if layer in ledger.layers else _disk_usage(root / "vfs" / "dir" / layer)
        for layer in layers
    }


def _disk_usage(path: Path) -> int:
    total = 0
    seen: set[tuple[int, int]] = set()
    stack = [path]
    while stack:
        directory = stack.pop()
        try:
            entries = list(os.scandir(directory))
        except FileNotFoundError:
            continue
        for entry in entries:
            info = entry.stat(follow_symlinks=False)
            if (info.st_dev, info.st_ino) not in seen:
                seen.add((info.st_dev, info.st_ino))
                total += info.st_blocks * 512
            if entry.is_dir(follow_symlinks=False):
                stack.append(directory / entry.name)
    return total


def read_ledger(path: Path) -> Ledger:
    """The ledger at *path*; empty when there is none or it is not one this builder wrote.

    An empty ledger costs a measure of every layer and makes every image look unused, nothing more.
    """
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (FileNotFoundError, ValueError):
        return Ledger()
    if not isinstance(document, dict) or document.get("version") != LEDGER_VERSION:
        return Ledger()
    images, layers = document.get("images"), document.get("layers")
    if not isinstance(images, dict) or not isinstance(layers, dict):
        return Ledger()
    return Ledger(
        images={str(image): float(time) for image, time in images.items() if isinstance(time, int | float)},
        layers={str(layer): size for layer, size in layers.items() if isinstance(size, int)},
    )


def write_ledger(path: Path, ledger: Ledger) -> None:
    temporary = path.with_name(f".{path.name}.tmp")
    document = {"version": LEDGER_VERSION, "images": dict(ledger.images), "layers": dict(ledger.layers)}
    temporary.write_text(json.dumps(document, sort_keys=True), encoding="utf-8")
    temporary.replace(path)
