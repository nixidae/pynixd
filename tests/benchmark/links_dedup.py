"""What `auto-optimise-store` costs an import, and what each `.links` cleanup costs a collection (nixidae/nixidae#1937).

`import` restores each listed store path from its NAR (`nar_fs.dump_path` into `add.stage_nar`), then
calls `add._move_into_place`: the code an import runs, rename, canonicalise, and the hard-link dedup
as `--dedup` names it. A path already in the target is skipped, so a
second list is an update into a warm `.links`. `gc` deletes the listed paths and frees `.links` entries
the way `--cleanup` names.

The writes come from `/proc/self/io`: `write_bytes` counts each page the process dirties, and
`cancelled_write_bytes` each dirty page a delete or truncate dropped before writeback. A duplicate that
the dedup replaces before the flusher runs is in both. `used_bytes` is the drop in free space after a
`sync`, so it counts what reached the disk after compression.

stdout: one JSON object per run. Synchronous on purpose: there is no event loop to measure.
Run from `pynixd/` as `python -m tests.benchmark.links_dedup import --store DIR --paths FILE --label L`.
"""

from __future__ import annotations

import argparse
import dataclasses
import enum
import json
import os
import resource
import sys
import time
from pathlib import Path
from typing import TYPE_CHECKING

from pynixd_store import collect, optimise
from pynixd_store.add import IGNORED_ACLS, Placement, _move_into_place, stage_nar
from pynixd_store.nar_fs import _PieceReader, dump_path

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Sequence


@dataclasses.dataclass(frozen=True, slots=True)
class Counters:
    wall: float
    cpu: float
    write_bytes: int
    cancelled_write_bytes: int
    wchar: int
    free_bytes: int

    @classmethod
    def now(cls, store: Path) -> Counters:
        os.sync()
        io = dict(line.split(": ") for line in Path("/proc/self/io").read_text().splitlines())
        usage = resource.getrusage(resource.RUSAGE_SELF)
        stats = os.statvfs(store)
        return cls(
            wall=time.monotonic(),
            cpu=usage.ru_utime + usage.ru_stime,
            write_bytes=int(io["write_bytes"]),
            cancelled_write_bytes=int(io["cancelled_write_bytes"]),
            wchar=int(io["wchar"]),
            free_bytes=stats.f_bavail * stats.f_frsize,
        )


def _delta(before: Counters, after: Counters) -> dict[str, float | int]:
    return {
        "wall_s": round(after.wall - before.wall, 3),
        "cpu_s": round(after.cpu - before.cpu, 3),
        "write_bytes": after.write_bytes - before.write_bytes,
        "cancelled_write_bytes": after.cancelled_write_bytes - before.cancelled_write_bytes,
        "wchar": after.wchar - before.wchar,
        "used_bytes": before.free_bytes - after.free_bytes,
    }


def _links_dir(store: Path) -> Path:
    return store / ".links"


class Dedup(enum.StrEnum):
    #: No `auto-optimise-store`.
    NONE = "none"
    #: `optimise_path` reads every file back after the placement, as Nix does.
    READBACK = "readback"
    #: The restore names each file and takes hits from `.links` (`nar_fs.InlineLinks`).
    INLINE = "inline"


def import_paths(store: Path, paths: Sequence[Path], dedup: Dedup) -> dict[str, int]:
    placement = Placement(IGNORED_ACLS, None if dedup is Dedup.NONE else _links_dir(store))
    inline = placement.inline_links_dir if dedup is Dedup.INLINE else None
    if placement.links_dir is not None:
        placement.links_dir.mkdir(exist_ok=True)
    staging = store / ".staging"
    staging.mkdir(exist_ok=True)
    imported = hits = hit_bytes = 0
    for source in paths:
        real = store / source.name
        if real.exists():
            continue
        staged = staging / source.name
        done = stage_nar(staged, _PieceReader(dump_path(source)), inline)
        _move_into_place(staged, real, placement, done.links)
        imported += 1
        if done.links is not None:
            hits += done.links.hits
            hit_bytes += done.links.hit_bytes
    staging.rmdir()
    return {"paths": imported, "hits": hits, "hit_bytes": hit_bytes}


def gc_paths(store: Path, paths: Sequence[Path], cleanup: collect.LinksCleanup) -> dict[str, float | int]:
    """The deletes, then the `.links` cleanup; `cleanup_s` is the cleanup's share of the wall time.

    DYING names its links before each delete, so that hashing counts in `cleanup_s` too.
    """
    freed = 0
    cleanup_s = 0.0
    dying: list[collect.DyingLink] = []
    for source in paths:
        real = store / source.name
        if not real.exists():
            continue
        if cleanup is collect.LinksCleanup.DYING:
            started = time.monotonic()
            dying.extend(collect.dying_links(real))
            cleanup_s += time.monotonic() - started
        freed += collect.delete_path(real)
    started = time.monotonic()
    if cleanup is collect.LinksCleanup.DYING:
        unlinked = len(collect.unlink_dead_links(_links_dir(store), dying))
    else:
        unlinked = len(collect.sweep_unused_links(_links_dir(store)).unlinked)
    cleanup_s += time.monotonic() - started
    return {"freed_bytes": freed, "links_unlinked": unlinked, "cleanup_s": round(cleanup_s, 3)}


def optimise_store(store: Path) -> dict[str, int]:
    """`nix store optimise` over the whole store: after an import that shared everything, it links nothing."""
    stats = optimise.OptimiseStats()
    links = _links_dir(store)
    inode_hash = optimise.load_inode_hash(links)
    for entry in sorted(os.listdir(store)):
        if entry.startswith("."):
            continue
        optimise.optimise_path(store / entry, inode_hash, real_store_dir=store, links_dir=links, stats=stats)
    return {"files_linked": stats.files_linked, "bytes_freed": stats.bytes_freed}


def _measured(store: Path, label: str, work: Callable[[], Mapping[str, float | int]]) -> None:
    before = Counters.now(store)
    result = work()
    after = Counters.now(store)
    links = _links_dir(store)
    entries = sum(1 for _ in os.scandir(links)) if links.exists() else 0
    print(json.dumps({"label": label, **result, **_delta(before, after), "links_entries": entries}), flush=True)


def _read_list(path: Path) -> list[Path]:
    return [Path(line) for line in path.read_text().split() if line]


def main(args: argparse.Namespace) -> None:
    store: Path = args.store
    store.mkdir(parents=True, exist_ok=True)
    if args.command == "import":
        paths = _read_list(args.paths)
        _measured(store, args.label, lambda: import_paths(store, paths, Dedup(args.dedup)))
    elif args.command == "optimise":
        _measured(store, args.label, lambda: optimise_store(store))
    else:
        paths = _read_list(args.paths)
        cleanup = collect.LinksCleanup(args.cleanup)
        _measured(store, args.label, lambda: gc_paths(store, paths, cleanup))


def parse(argv: Sequence[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    imports = commands.add_parser("import", help="restore and place each listed store path")
    imports.add_argument("--dedup", choices=list(Dedup), default=Dedup.INLINE)
    collects = commands.add_parser("gc", help="delete each listed path, then free the dead `.links` entries")
    collects.add_argument("--cleanup", choices=[c.value for c in collect.LinksCleanup], required=True)
    optimises = commands.add_parser("optimise", help="optimise the whole store; report what it still linked")
    for sub in (imports, collects, optimises):
        sub.add_argument("--store", type=Path, required=True, help="a directory that stands in for the store")
        sub.add_argument("--label", required=True)
    for sub in (imports, collects):
        sub.add_argument("--paths", type=Path, required=True, help="a file of store paths, one per line")
    return parser.parse_args(argv)


if __name__ == "__main__":
    main(parse(sys.argv[1:]))
