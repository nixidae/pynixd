"""The output of an action's derivation as an :class:`ActionResult`. These block."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING, Final

from reapi_proto import remote_execution_pb2 as re_pb2

from .blobs import Digest

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence
    from pathlib import Path

    from pynixd_store.add import FlatFile

    from .blobs import Blobs

INLINE_BYTES: Final = 64 * 1024
"""The most of stdout or stderr that an :class:`ActionResult` carries itself."""
TIMEOUT: Final = "timeout"
"""What the runner writes for the exit status of a command that took longer than it may."""


class Collector:
    """Stages each file of the outputs as a blob, and says what :class:`ActionResult` names it."""

    def __init__(self, blobs: Blobs) -> None:
        self._blobs = blobs
        self.files: dict[Digest, FlatFile] = {}
        """What the result names, one of each."""

    def _take(self, stage: Callable[[], tuple[Digest, FlatFile]]) -> re_pb2.Digest:
        digest, file = stage()
        if digest in self.files:
            file.staged.unlink()
        else:
            self.files[digest] = file
        return re_pb2.Digest(hash=digest.sha256, size_bytes=digest.size)

    def _file(self, path: Path) -> re_pb2.Digest:
        return self._take(lambda: self._blobs.stage_file(path))

    def _bytes(self, data: bytes) -> re_pb2.Digest:
        digest = Digest.of(data)
        return self._take(lambda: (digest, self._blobs.stage(digest, data)))

    def result(self, out: Path, command: re_pb2.Command, names: Sequence[str]) -> re_pb2.ActionResult:
        """The result whose output N is *out*/N and has the name N of *names*."""
        status = (out / "exit").read_text()
        result = re_pb2.ActionResult(exit_code=-1 if status == TIMEOUT else int(status))
        separate = command.output_directory_format != re_pb2.Command.TREE_ONLY
        for index, name in enumerate(names):
            path = out / str(index)
            if path.is_symlink():
                link = re_pb2.OutputSymlink(path=name, target=str(path.readlink()))
                result.output_symlinks.append(link)
                if not command.output_paths:
                    old = result.output_file_symlinks
                    if name in command.output_directories:
                        old = result.output_directory_symlinks
                    old.append(link)
            elif path.is_dir():
                result.output_directories.append(self._directory(name, path, separate=separate))
            elif path.exists():
                result.output_files.add(path=name, digest=self._file(path), is_executable=_executable(path))
        for name in ("stdout", "stderr"):
            path = out / name
            if path.stat().st_size <= INLINE_BYTES:
                setattr(result, f"{name}_raw", path.read_bytes())
            else:
                getattr(result, f"{name}_digest").CopyFrom(self._file(path))
        return result

    def _directory(self, name: str, path: Path, *, separate: bool) -> re_pb2.OutputDirectory:
        """*separate* stores each :class:`Directory` too."""
        parents: list[bytes] = []
        """Each directory once, a child before its parents."""
        seen: set[bytes] = set()

        def add(at: Path) -> re_pb2.Digest:
            message = re_pb2.Directory()
            with os.scandir(at) as found:
                entries = sorted(found, key=lambda entry: entry.name.encode())
            for entry in entries:
                child = at / entry.name
                if entry.is_symlink():
                    message.symlinks.add(name=entry.name, target=str(child.readlink()))
                elif entry.is_dir():
                    message.directories.add(name=entry.name, digest=add(child))
                else:
                    message.files.add(name=entry.name, digest=self._file(child), is_executable=_executable(child))
            data = message.SerializeToString(deterministic=True)
            if data not in seen:
                seen.add(data)
                parents.append(data)
            digest = Digest.of(data)
            return self._bytes(data) if separate else re_pb2.Digest(hash=digest.sha256, size_bytes=digest.size)

        root = add(path)
        output = re_pb2.OutputDirectory(path=name, is_topologically_sorted=True)
        # `Tree`, root first: a reversed post-order, in the encoding `is_topologically_sorted` asks for.
        records = [
            (b"\x0a" if index == 0 else b"\x12") + _varint(len(data)) + data
            for index, data in enumerate(reversed(parents))
        ]
        output.tree_digest.CopyFrom(self._bytes(b"".join(records)))
        if separate:
            output.root_directory_digest.CopyFrom(root)
        return output


def _executable(path: Path) -> bool:
    return bool(path.stat().st_mode & 0o111)


def _varint(value: int) -> bytes:
    data = bytearray()
    while value > 0x7F:
        data.append(value & 0x7F | 0x80)
        value >>= 7
    return bytes((*data, value))
