"""A REAPI action as a derivation: its inputs by directory, its manifest, its output path. No effects."""

from __future__ import annotations

import hashlib
import re
import struct
from dataclasses import dataclass
from functools import lru_cache
from pathlib import PurePosixPath
from typing import TYPE_CHECKING, Final

from nix_daemon_protocol.basic_derivation import BasicDerivation
from nix_daemon_protocol.derivation_output import DerivationOutput
from nix_daemon_protocol.store_dir import store_prefix
from nix_daemon_protocol.store_path import StorePath
from pynixd_store.builder.refscan import HASH_LEN
from pynixd_store.content_address import ContentAddress, Method, content_addressed_path
from pynixd_store.drv_hash import make_output_path
from pynixd_store.utils import NIX32_CHARS

from ..exceptions import PynixdError
from ..goals.resolution import unparse_basic_derivation

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator, Sequence

    from reapi_proto import remote_execution_pb2 as re_pb2

DERIVATION_NAME: Final = "reapi-action"
DIRECTORY_NAME: Final = "reapi-directory"


class UnsupportedActionError(PynixdError):
    """An action this server does not run as the client means it."""


@dataclass(frozen=True, slots=True)
class InputFile:
    """One file of an input directory."""

    name: str
    sha256: str
    size: int
    executable: bool


@dataclass(frozen=True, slots=True)
class InputSymlink:
    """One symlink of an input directory."""

    name: str
    target: str


@dataclass(frozen=True, slots=True)
class InputDirectory:
    """One directory of an input tree: its own files and symlinks, and the digests of the directories in it."""

    files: tuple[InputFile, ...]
    symlinks: tuple[InputSymlink, ...]
    directories: tuple[tuple[str, str, int], ...]
    key: bytes
    """Names the files and the symlinks: two directories with one key have one store path."""

    @property
    def empty(self) -> bool:
        """It has no entry but directories."""
        return not self.files and not self.symlinks

    @classmethod
    def parse(cls, message: re_pb2.Directory) -> InputDirectory:
        for node in (message, *message.files, *message.symlinks):
            _no_properties(node.node_properties)
        files = tuple(
            InputFile(checked_name(node.name), node.digest.hash, node.digest.size_bytes, node.is_executable)
            for node in message.files
        )
        symlinks = tuple(
            InputSymlink(checked_name(node.name), _checked_target(node.target)) for node in message.symlinks
        )
        directories = tuple(
            (checked_name(node.name), node.digest.hash, node.digest.size_bytes) for node in message.directories
        )
        names = [file.name for file in files] + [link.name for link in symlinks] + [name for name, _, _ in directories]
        if len(set(names)) != len(names):
            raise UnsupportedActionError("an input directory names one entry twice")
        text = [f"{file.sha256}{int(file.executable)}{file.name}\0" for file in files]
        text += [f"-> {link.name}\0{link.target}\0" for link in symlinks]
        key = hashlib.sha256("".join(text).encode()).digest()
        return cls(files=files, symlinks=symlinks, directories=directories, key=key)


def _no_properties(properties: re_pb2.NodeProperties) -> None:
    if properties.ByteSize():
        raise UnsupportedActionError("node properties: the capabilities name none")


def _checked_target(target: str) -> str:
    if not target or "\0" in target:
        raise UnsupportedActionError(f"a symlink to {target!r}")
    return target


def checked_name(name: str) -> str:
    """*name*, which must be one component of a path below the input root."""
    if not name or name in {".", ".."} or "/" in name or "\0" in name:
        raise UnsupportedActionError(f"input name {name!r} is not a file name")
    return name


def walk(
    root: InputDirectory, child: Callable[[str, int], InputDirectory], at: str = ""
) -> Iterator[tuple[str, InputDirectory]]:
    """Each directory of an input tree, parents first; *child* reads one by its digest."""
    yield at, root
    for name, sha256, size in root.directories:
        yield from walk(child(sha256, size), child, f"{at}/{name}" if at else name)


def directory_nar(files: Iterable[tuple[InputFile, bytes]], symlinks: Iterable[InputSymlink]) -> Iterator[bytes]:
    """The NAR of a directory that holds *files* and *symlinks*."""

    def text(value: bytes) -> bytes:
        return struct.pack("<Q", len(value)) + value + b"\0" * (-len(value) % 8)

    def file_node(file: InputFile, data: bytes) -> bytes:
        mode = (b"executable", b"") if file.executable else ()
        return b"".join(map(text, (b"type", b"regular", *mode, b"contents", data)))

    def link_node(link: InputSymlink) -> bytes:
        return b"".join(map(text, (b"type", b"symlink", b"target", link.target.encode())))

    nodes = {file.name.encode(): file_node(file, data) for file, data in files}
    nodes |= {link.name.encode(): link_node(link) for link in symlinks}
    yield b"".join(map(text, (b"nix-archive-1", b"(", b"type", b"directory")))
    for name in sorted(nodes):
        yield b"".join(map(text, (b"entry", b"(", b"name", name, b"node", b"("))) + nodes[name]
        yield text(b")") + text(b")")
    yield text(b")")


def output_names(command: re_pb2.Command) -> list[str]:
    """The outputs of *command*, relative to its working directory."""
    if command.output_node_properties:
        raise UnsupportedActionError("output node properties: the capabilities name none")
    names = list(command.output_paths or (*command.output_files, *command.output_directories))
    for name in names:
        inside(name, command.working_directory)
    return names


def check_platform(platform: re_pb2.Platform, system: str) -> None:
    """Refuse a *platform* that a build of *system* is not. An action that asks for more would run without it."""
    machine, _, kernel = system.partition("-")
    here = {"OSFamily": {kernel}, "ISA": {machine, machine.replace("_", "-")}, "Arch": {machine}}
    for wanted in platform.properties:
        if wanted.value.lower() not in here.get(wanted.name, ()):
            raise UnsupportedActionError(f"the platform property {wanted.name}={wanted.value!r} is not one of {system}")


def named_hashes(command: re_pb2.Command) -> set[str]:
    """The hash parts of the store paths that *command* names.

    A name may run into the text after it (``=``, ``.``): only the hash part is sure. nixpkgs' scrubbed paths, all ``e``,
    are no store paths.
    """
    texts = (*command.arguments, *(variable.value for variable in command.environment_variables))
    return {found for text in texts for found in hashes_in(text.encode())}


def hashes_in(data: bytes) -> set[str]:
    """The hash parts of the store paths that *data* names."""
    return {found[1].decode() for found in _named_pattern(store_prefix()).finditer(data)}


@lru_cache(1)
def _named_pattern(prefix: str) -> re.Pattern[bytes]:
    return re.compile(f"{re.escape(prefix)}([{NIX32_CHARS}]{{{HASH_LEN}}})-".encode())


def inside(path: str, base: str = "") -> None:
    """Refuse a *path* that leaves the input root from *base*."""
    depth = 0
    for part in (*PurePosixPath(base).parts, *PurePosixPath(path).parts):
        depth += -1 if part == ".." else 1
        if depth < 0 or part == "/":
            raise UnsupportedActionError(f"path {path!r} leaves the input root")


def manifest(
    command: re_pb2.Command, inputs: Sequence[tuple[str, str]], outputs: Sequence[str], seconds: int = 0
) -> str:
    """What the runner (``nix/reapi/runner.c``) reads. *inputs* are directories, each with the store path of its entries.

    The command may take *seconds*, 0 for no limit.
    """
    inside(command.working_directory)

    def record(tag: str, value: str) -> str:
        if "\0" in value:
            raise UnsupportedActionError(f"a NUL in {value!r}")
        return f"{tag}{len(value.encode())}:{value}"

    records = [record("W", command.working_directory)]
    for directory, files in inputs:
        records += (record("D", directory), record("S", files))
    records += (record("A", argument) for argument in command.arguments)
    records += (record("E", f"{variable.name}={variable.value}") for variable in command.environment_variables)
    # The whole working directory has an empty name.
    records += (record("O", name or ".") for name in outputs)
    if seconds:
        records.append(record("T", str(seconds)))
    return "".join(records)


@dataclass(frozen=True, slots=True)
class ActionDerivation:
    """The derivation of an action. Its path is a text address, so the store needs no ``.drv`` file to build it."""

    drv_path: StorePath
    derivation: BasicDerivation
    output: str


def derivation(
    *, manifest: str, sources: Iterable[str], runner: str, platform: str, salt: str, store_dir: str
) -> ActionDerivation:
    """The input-addressed derivation that runs *manifest* with *runner*, reading *sources*.

    Actions with different *salt* share no output.
    """

    def made(output: str) -> BasicDerivation:
        return BasicDerivation(
            outputs={"out": DerivationOutput(path=output)},
            input_srcs={StorePath(path=path) for path in sources},
            platform=platform,
            builder=runner,
            args=[],
            env={
                "allowSubstitutes": "",
                "manifest": manifest,
                "name": DERIVATION_NAME,
                "out": output,
                "passAsFile": "manifest",
                "salt": salt,
                "system": platform,
            },
        )

    sources = frozenset(sources)
    masked = hashlib.sha256(unparse_basic_derivation(made("")).encode()).digest()
    output = make_output_path("out", masked, DERIVATION_NAME, store_dir)
    drv = made(output)
    text = hashlib.sha256(unparse_basic_derivation(drv).encode()).digest()
    path = content_addressed_path(
        ContentAddress(Method.TEXT, "sha256", text), f"{DERIVATION_NAME}.drv", sources, store_dir
    )
    return ActionDerivation(StorePath(path=path), drv, output)
