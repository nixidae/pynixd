"""How fast pynixd unpacks a NAR as it streams in, stage by stage, against `nix-store --restore`.

Each stage adds one layer of the import path (`add.nar_stage`) to the one before:

- `read`: the NAR in frames, no work: the floor.
- `sha256`: the NAR hash alone.
- `parse`: `nar_parse` entries, nothing written.
- `restore`: `restore_path` behind `HashingReader`, on one thread: `nar_stage` without the event loop.
- `restore-mmap`: the NAR's first file written through `mmap`, its `.links` name hashed as it goes.
- `restore-links`: `restore` with `InlineLinks` into an empty `.links`: every file hashed, none linked.
- `async`: `Pieces` on the event loop, `BlockingReader` on a worker thread: the whole of `nar_stage`.
- `async-prefetch`: `async` with a task on the loop that reads up to two MiB ahead into a queue.
- `decode`: the cache path for `--codec`: `open_codec` and `pull` on worker threads, then `async`.
- `decode-thread`: the codec read on the restore's own thread, with no hop to the loop.
- `decode-ahead`: a thread of its own decodes `--depth` pieces ahead of the restore into a queue on the loop.
- `decode-only`: the codec read to its end on one thread, nothing written: the floor of the `decode` stages.
- `read-ahead`: `decode`, with a task on the loop that pulls `pull` `--depth` pieces ahead of the restore.
- `nix`, `nix-decode`: `nix-store --restore`, and `zstd -dc` or `xz -dc` into it.

The NAR is read into memory first, so no stage reads a disk. `wall` ends when the stage returns; `synced`
also counts a `sync`. stdout: one JSON object per run.
Run from `pynixd/` as `python -m tests.benchmark.nar_stream --nar FILE --out DIR --stage restore`.
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import importlib.util
import json
import mmap
import os
import resource
import shutil
import subprocess
import sys
import time
from pathlib import Path
from typing import TYPE_CHECKING, Final

import anyio
import anyio.from_thread
import anyio.to_thread

from pynixd.store.binary_cache import NAR_PIECE, open_codec, pull
from pynixd_store import nar_fs, nar_parse
from pynixd_store.add import HashingReader
from pynixd_store.nar_fs import InlineLinks, restore_path
from pynixd_store.nar_parse import Contents, Regular, parse_nar
from pynixd_store.source import CHUNK, BlockingReader, Pieces, read_up_to
from pynixd_store.utils import nix32_encode

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator, Callable, Iterator, Sequence

    from anyio.streams.memory import MemoryObjectReceiveStream

    from pynixd_store.nar_parse import NarEvent

STAGES = (
    "read",
    "sha256",
    "parse",
    "restore",
    "restore-mmap",
    "restore-links",
    "async",
    "async-prefetch",
    "decode",
    "decode-thread",
    "decode-ahead",
    "decode-only",
    "read-ahead",
    "nix",
    "nix-decode",
)


def frames(data: bytes, size: int) -> Iterator[bytes]:
    view = memoryview(data)
    for start in range(0, len(view), size):
        yield bytes(view[start : start + size])


class FrameReader:
    """The sync `read` over frames of *size*, as `BlockingReader` serves a parser."""

    def __init__(self, data: bytes, size: int) -> None:
        self._frames = frames(data, size)
        self._piece = memoryview(b"")

    def __call__(self, n: int) -> bytes:
        while not self._piece:
            piece = next(self._frames, None)
            if piece is None:
                return b""
            self._piece = memoryview(piece)
        out = bytes(self._piece[:n])
        self._piece = self._piece[n:]
        return out


async def _pieces(data: bytes, size: int) -> AsyncIterator[bytes]:
    for frame in frames(data, size):
        yield frame


def _restore(dest: Path, read: Callable[[int], bytes]) -> int:
    reader = HashingReader(read)
    restore_path(dest, reader)
    reader.hasher.digest()
    return reader.size


def _restore_mmap(dest: Path, read: Callable[[int], bytes]) -> int:
    """The first regular file of the NAR alone, written through a shared mapping, its link name hashed as it goes."""
    reader = HashingReader(read)
    events = parse_nar(reader)
    head = next(event for event in events if isinstance(event, Regular))
    fd = os.open(dest, os.O_CREAT | os.O_EXCL | os.O_RDWR | os.O_CLOEXEC, 0o666)
    file_hash = hashlib.sha256()
    try:
        os.ftruncate(fd, head.size)
        with mmap.mmap(fd, head.size) if head.size else contextlib.nullcontext() as mapped:
            at = 0
            for event in events:
                if isinstance(event, Contents):
                    file_hash.update(event.data)
                    if mapped is not None:
                        mapped[at : at + len(event.data)] = event.data
                    at += len(event.data)
    finally:
        os.close(fd)
    nix32_encode(file_hash.digest())
    reader.hasher.digest()
    return reader.size


async def _async(dest: Path, data: bytes, frame: int) -> int:
    async with Pieces(_pieces(data, frame)) as source:
        return await anyio.to_thread.run_sync(_restore, dest, BlockingReader(source))


class _PrefetchReader:
    """`BlockingReader` with a queue in front: a task on the loop reads ahead while the thread unpacks."""

    def __init__(self, receive: MemoryObjectReceiveStream[bytes]) -> None:
        self._receive = receive
        self._buffer = memoryview(b"")
        self._ended = False

    def __call__(self, n: int) -> bytes:
        if not self._buffer and not self._ended:
            piece = anyio.from_thread.run(self._receive.receive)
            self._ended = not piece
            self._buffer = memoryview(piece)
        out = bytes(self._buffer[:n])
        self._buffer = self._buffer[n:]
        return out


async def _async_prefetch(dest: Path, data: bytes, frame: int, depth: int) -> int:
    send, receive = anyio.create_memory_object_stream[bytes](depth)

    async def produce(source: Pieces) -> None:
        async with send:
            while piece := (await read_up_to(source, CHUNK))[0]:
                await send.send(piece)
            await send.send(b"")

    async with Pieces(_pieces(data, frame)) as source, receive, anyio.create_task_group() as group:
        group.start_soon(produce, source)
        size = await anyio.to_thread.run_sync(_restore, dest, _PrefetchReader(receive))
    return size


SUFFIXES: Final = {"zstd": ".zst", "xz": ".xz"}


async def _decode(dest: Path, compressed: Path, codec_name: str) -> int:
    codec = open_codec(codec_name, compressed.open("rb"))
    async with Pieces(pull(codec)) as source:
        return await anyio.to_thread.run_sync(_restore, dest, BlockingReader(source))


def _decode_thread(dest: Path, compressed: Path, codec_name: str) -> int:
    codec = open_codec(codec_name, compressed.open("rb"))
    try:
        return _restore(dest, codec.read)
    finally:
        codec.close()


def _decode_only(compressed: Path, codec_name: str) -> int:
    codec = open_codec(codec_name, compressed.open("rb"))
    size = 0
    try:
        while piece := codec.read(NAR_PIECE):
            size += len(piece)
    finally:
        codec.close()
    return size


async def _read_ahead(dest: Path, compressed: Path, codec_name: str, depth: int) -> int:
    """A task on the loop pulls the unchanged `pull` up to *depth* pieces ahead of the restore."""
    send, receive = anyio.create_memory_object_stream[bytes](depth)

    async def produce(pieces: AsyncGenerator[bytes]) -> None:
        async with send, contextlib.aclosing(pieces):
            async for piece in pieces:
                await send.send(piece)

    async def ahead() -> AsyncIterator[bytes]:
        async with receive:
            async for piece in receive:
                yield piece

    async with anyio.create_task_group() as group:
        group.start_soon(produce, pull(open_codec(codec_name, compressed.open("rb"))))
        async with Pieces(ahead()) as source:
            size = await anyio.to_thread.run_sync(_restore, dest, BlockingReader(source))
    return size


async def _decode_ahead(dest: Path, compressed: Path, codec_name: str, depth: int) -> int:
    """A thread of its own decodes up to *depth* pieces ahead of the restore, through the loop as today."""
    codec = open_codec(codec_name, compressed.open("rb"))
    send, receive = anyio.create_memory_object_stream[bytes](depth)

    def produce() -> None:
        with send:
            while piece := codec.read(NAR_PIECE):
                anyio.from_thread.run(send.send, piece)

    async def pieces() -> AsyncIterator[bytes]:
        async with receive:
            async for piece in receive:
                yield piece

    try:
        async with anyio.create_task_group() as group:
            group.start_soon(anyio.to_thread.run_sync, produce)
            async with Pieces(pieces()) as source:
                size = await anyio.to_thread.run_sync(_restore, dest, BlockingReader(source))
    finally:
        codec.close()
    return size


def run_stage(  # noqa: PLR0911 -- one return per stage
    stage: str, nar: Path, data: bytes, dest: Path, frame: int, codec: str = "zstd", depth: int = 4
) -> int:
    compressed = nar.with_name(f"{nar.name}{SUFFIXES[codec]}")
    match stage:
        case "read":
            return sum(len(piece) for piece in frames(data, frame))
        case "sha256":
            digest = hashlib.sha256()
            for piece in frames(data, frame):
                digest.update(piece)
            return len(data)
        case "parse":
            for _ in parse_nar(FrameReader(data, frame)):
                pass
            return len(data)
        case "restore":
            return _restore(dest, FrameReader(data, frame))
        case "restore-mmap":
            return _restore_mmap(dest, FrameReader(data, frame))
        case "restore-links":
            links = dest.parent / f"{dest.name}.links"
            links.mkdir()
            reader = HashingReader(FrameReader(data, frame))
            restore_path(dest, reader, InlineLinks(os.fsencode(links)))
            return reader.size
        case "async":
            return anyio.run(_async, dest, data, frame)
        case "async-prefetch":
            return anyio.run(_async_prefetch, dest, data, frame, 2)
        case "decode":
            return anyio.run(_decode, dest, compressed, codec)
        case "decode-thread":
            return _decode_thread(dest, compressed, codec)
        case "decode-ahead":
            return anyio.run(_decode_ahead, dest, compressed, codec, depth)
        case "decode-only":
            return _decode_only(compressed, codec)
        case "read-ahead":
            return anyio.run(_read_ahead, dest, compressed, codec, depth)
        case "nix":
            subprocess.run(["nix-store", "--restore", dest], input=data, check=True)
            return len(data)
        case "nix-decode":
            tool = {"zstd": "zstd -dc", "xz": "xz -dc -T0"}[codec]
            subprocess.run(f"{tool} {compressed} | nix-store --restore {dest}", shell=True, check=True)  # noqa: S602 -- fixed command over our own paths
            return len(data)
    raise ValueError(f"unknown stage {stage}")


def _cpu() -> float:
    total = 0.0
    for who in (resource.RUSAGE_SELF, resource.RUSAGE_CHILDREN):
        usage = resource.getrusage(who)
        total += usage.ru_utime + usage.ru_stime
    return total


def _clear(out: Path) -> None:
    if out.exists():
        for path in out.rglob("*"):
            if path.is_dir() and not path.is_symlink():
                path.chmod(0o755)
        shutil.rmtree(out)
    out.mkdir(parents=True)


def measure(  # noqa: PLR0913 -- the knobs of one run
    stage: str, nar: Path, data: bytes, out: Path, frame: int, codec: str = "zstd", depth: int = 4
) -> dict[str, object]:
    _clear(out)
    os.sync()
    dest = out / "x"
    cpu, start = _cpu(), time.monotonic()
    size = run_stage(stage, nar, data, dest, frame, codec, depth)
    wall = time.monotonic() - start
    os.sync()
    synced, cpu = time.monotonic() - start, _cpu() - cpu
    mib = len(data) / 2**20
    _clear(out)
    return {
        "stage": stage,
        "codec": codec,
        "depth": depth,
        "nar": nar.name,
        "frame": frame,
        "bytes": size,
        "wall": round(wall, 3),
        "synced": round(synced, 3),
        "cpu": round(cpu, 3),
        "mib_s": round(mib / wall, 1),
        "mib_s_synced": round(mib / synced, 1),
    }


def _parsers(other: Path | None) -> dict[str, Callable[[Callable[[int], bytes]], Iterator[NarEvent]]]:
    """`nar_parse.parse_nar` as `current`, and with *other* a second version of `nar_parse.py` as `other`."""
    parsers: dict[str, Callable[[Callable[[int], bytes]], Iterator[NarEvent]]] = {"current": nar_parse.parse_nar}
    if other is not None:
        spec = importlib.util.spec_from_file_location("other_nar_parse", other)
        if spec is None or spec.loader is None:
            raise ValueError(f"cannot load {other}")
        module = importlib.util.module_from_spec(spec)
        # `dataclass` looks its module up here.
        sys.modules[spec.name] = module
        spec.loader.exec_module(module)
        # Its entries must be the classes `restore_path` matches on, or the restore writes nothing.
        for name in ("Directory", "Entry", "Regular", "Contents", "Symlink", "End"):
            setattr(module, name, getattr(nar_parse, name))
        parsers["other"] = module.parse_nar
    return parsers


def main(args: argparse.Namespace) -> None:
    data = args.nar.read_bytes()
    parsers = _parsers(args.other_parser)
    for stage in args.stage:
        for round_ in range(args.repeat):
            # In turn and in alternating order, so both see the same load on the host and neither always goes first.
            order = list(parsers.items())
            for name, parser in order if round_ % 2 == 0 else reversed(order):
                # `restore_path` and the `parse` stage look the name up at each call.
                setattr(nar_fs, "parse_nar", parser)  # noqa: B010 -- a module global the checker sees as final
                globals()["parse_nar"] = parser
                result = measure(stage, args.nar, data, args.out, args.frame, args.codec, args.depth)
                print(json.dumps({**result, "parser": name}), flush=True)


def parse(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--nar", type=Path, required=True, help="a NAR file; `zstd` stages read FILE.zst")
    parser.add_argument("--out", type=Path, required=True, help="a scratch directory on the target file system")
    parser.add_argument("--stage", action="append", choices=STAGES, required=True)
    parser.add_argument("--frame", type=int, default=32 * 1024, help="bytes per piece of the source")
    parser.add_argument("--codec", choices=sorted(SUFFIXES), default="zstd", help="what the `decode` stages read")
    parser.add_argument("--depth", type=int, default=4, help="pieces the `-ahead` stages hold ready")
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--other-parser", type=Path, help="another `nar_parse.py` to run each stage with, in turn")
    return parser.parse_args(argv)


if __name__ == "__main__":
    main(parse())
