"""Store operations as data, the strategies that generate them, and one run of a list of them on both arms.

An operation names the paths it uses by index into the paths known so far.
Index 0 is a path no example ever adds, so a query or a reference can name an
absent path, and hypothesis shrinks a failing list to the fewest operations
with the smallest indices.
"""

from __future__ import annotations

import asyncio
import functools
import hashlib
import io
import itertools
import os
import re
import sys
import threading
import traceback
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING

import anyio
import anyio.abc
import huggorm  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
from huggorm.errors import NixError  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
from hypothesis import event, strategies as st
from hypothesis.control import currently_in_test_context

from nix_daemon_protocol.store_dir_config import make_store_path
from pynixd_store.drv_hash import make_output_path

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

    from huggorm import (  # type: ignore[import-not-found]  # the type gate has no huggorm; see default.nix
        AsyncStore,
        PathInfo,
        StorePath,
    )

STORE_URI = "<store>"
STORE_ROOT = "<root>"
ABSENT = huggorm.StorePath("00000000000000000000000000000000-absent")
# What a store path name may hold (`nix/store/path.cc`, `checkName`), plus a few it may not.
NAME_CHARS = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789+-._?="
BAD_NAME_CHARS = "/ ~!"
METHODS = [huggorm.ContentAddressMethod.FLAT, huggorm.ContentAddressMethod.NAR, huggorm.ContentAddressMethod.TEXT]
# Whether the control parses a `.drv` as Nix master does, refusing a duplicate (NixOS/nix#16284). A lane's
# huggorm and its `nix daemon` are one release, so the client's own version answers for the daemon.
_VERSION = re.match(r"(\d+)\.(\d+)", huggorm.nix_version())
CANONICAL_ATERM = _VERSION is not None and (int(_VERSION[1]), int(_VERSION[2])) >= (2, 36)
# 2.34 keys a realisation by the derivation's hash modulo, 2.35 by its store path (`nix/store/realisation.hh`).
KEYED_BY_PATH = _VERSION is not None and (int(_VERSION[1]), int(_VERSION[2])) >= (2, 35)
OUTPUT_NAMES = ["out", "dev"]
# One operation's bound. A daemon that answers neither a result nor an error diverges from one that answers.
OP_DEADLINE = 30


class Query(StrEnum):
    VALID = "is_valid_path"
    INFO = "query_path_info"
    VALID_PATHS = "query_valid_paths"
    REFERRERS = "query_referrers"
    CLOSURE = "compute_fs_closure"
    REVERSE_CLOSURE = "compute_fs_closure(flip_direction=True)"
    HASH_PART = "query_path_from_hash_part"
    ALL_VALID = "query_all_valid_paths"
    DERIVERS = "query_valid_derivers"
    TOPO_SORT = "topo_sort_paths"
    OUTPUT_MAP = "query_derivation_output_map"
    MISSING = "query_missing"
    NAR = "nar_from_path"
    TRUSTED = "is_trusted_client"
    REALISATION = "query_realisation"


@dataclass(frozen=True, slots=True)
class Add:
    name: str
    data: bytes
    method: huggorm.ContentAddressMethod
    references: tuple[int, ...]


@dataclass(frozen=True, slots=True)
class Ask:
    query: Query
    targets: tuple[int, ...]


@dataclass(frozen=True, slots=True)
class Derive:
    """A `.drv` that names `inputs` as sources, written as `writeDerivation` writes one: text, with references."""

    name: str
    inputs: tuple[int, ...]


@dataclass(frozen=True, slots=True)
class Import:
    """A NAR and its path info from another store, as `nix copy` and `nix-store --import` send them."""

    name: str
    data: bytes


@dataclass(frozen=True, slots=True)
class Realise:
    """Say that output `output` of `drv` turned out to be `out`, as a CA build or `nix copy` of one does."""

    drv: int
    output: str
    out: int


@dataclass(frozen=True, slots=True)
class Copy:
    """A path from another store, as `nix copy` sends it: `AddMultipleToStore`, and op 49 to Determinate."""

    name: str
    data: bytes


@dataclass(frozen=True, slots=True)
class Root:
    """A temporary root, held by the client's connection."""

    target: int


@dataclass(frozen=True, slots=True)
class Collect:
    """A garbage collection: the whole store's live or dead paths, or a delete of `targets`."""

    action: huggorm.GCAction
    targets: tuple[int, ...]


class Body(StrEnum):
    """What the builder of a `Make` does."""

    WRITE = "write"
    FAIL = "fail"
    FIXED = "fixed"
    FIXED_WRONG = "fixed-wrong"


@dataclass(frozen=True, slots=True)
class Make:
    """A `.drv` a builder can realise: one output, `/bin/sh` and shell builtins, as the sandbox offers.

    `FIXED` and `FIXED_WRONG` declare the SHA-256 of `text` as a flat fixed output; `FIXED_WRONG` writes other bytes,
    as a fake hash in nixpkgs does.
    """

    name: str
    body: Body
    text: str
    # The builder counts first, for about a second, so that a cancel can land while it runs.
    slow: bool = False


@dataclass(frozen=True, slots=True)
class Build:
    """Realise every output of a derivation, or substitute a plain path, as `nix build` does."""

    target: int


@dataclass(frozen=True, slots=True)
class Abandon:
    """Start a build of `target` and give it up after `after` seconds, as a client killed mid-build does; then
    build it again to the end. Only the second build is compared: whether the first one finished is timing.

    With `reached`, the client leaves as soon as that event is set, and `after` is the latest it leaves."""

    target: int
    after: float
    reached: anyio.Event | None = None


@dataclass(frozen=True, slots=True)
class Race:
    """`clients` builds of `target` at once, as several `nix build` of one derivation are."""

    target: int
    clients: int


@dataclass(frozen=True, slots=True)
class State:
    """Every valid path and its path info. `run` asks it after the last operation; no list generates it."""


type Op = Add | Ask | Derive | Import | Realise | Copy | Root | Collect | Make | Build | Abandon | Race | State
# A plain value both arms can be compared on: strings, numbers, bools and tuples of them.
type Plain = str | int | bool | tuple[Plain, ...] | None


@dataclass(frozen=True, slots=True)
class Outcome:
    value: Plain = None
    error: tuple[str, str] | None = None


@dataclass(frozen=True, slots=True)
class Divergence:
    step: int
    op: Op
    control: Outcome
    pynixd: Outcome

    def describe(self) -> str:
        return f"step {self.step}: {self.op!r}\n  nix-daemon: {self.control!r}\n  pynixd:     {self.pynixd!r}"


# `one_of` picks a branch evenly, so three valid branches to one that may not be.
_valid_names = st.text(alphabet=NAME_CHARS, min_size=1, max_size=40)
names = st.one_of(_valid_names, _valid_names, _valid_names, st.text(alphabet=NAME_CHARS + BAD_NAME_CHARS, max_size=8))
# 0 is the absent path, about one pick in thirteen.
indices = st.integers(min_value=0, max_value=12)
adds = st.builds(
    Add,
    name=names,
    data=st.binary(max_size=256),
    method=st.sampled_from(METHODS),
    references=st.lists(indices, max_size=3).map(tuple),
)
asks = st.builds(Ask, query=st.sampled_from(Query), targets=st.lists(indices, min_size=1, max_size=3).map(tuple))
derives = st.builds(Derive, name=names, inputs=st.lists(indices, max_size=3).map(tuple))
imports = st.builds(Import, name=names, data=st.binary(max_size=256))
output_names = st.one_of(st.sampled_from(OUTPUT_NAMES), names)
realises = st.builds(Realise, drv=indices, output=output_names, out=indices)
copies = st.builds(Copy, name=names, data=st.binary(max_size=256))
roots = st.builds(Root, target=indices)
makes = st.builds(
    Make, name=names, body=st.sampled_from(Body), text=st.text(alphabet=NAME_CHARS, max_size=40), slow=st.booleans()
)
builds = st.builds(Build, target=indices)
abandons = st.builds(Abandon, target=indices, after=st.sampled_from([0.0, 0.1, 0.5, 1.0, 2.0]))
races = st.builds(Race, target=indices, clients=st.integers(min_value=2, max_value=4))
# Not `DELETE_DEAD`: it empties the store, and every later step then asks about nothing.
GC_ACTIONS = [huggorm.GCAction.RETURN_LIVE, huggorm.GCAction.RETURN_DEAD, huggorm.GCAction.DELETE_SPECIFIC]
collects = st.builds(
    Collect, action=st.sampled_from(GC_ACTIONS), targets=st.lists(indices, min_size=1, max_size=3).map(tuple)
)
operations = st.lists(
    st.one_of(adds, asks, derives, imports, realises, copies, roots, collects, makes, builds, builds, abandons, races),
    min_size=1,
    max_size=12,
)


class _Nar(huggorm.Sink):  # type: ignore[misc]  # the type gate has no huggorm; see default.nix
    def __init__(self) -> None:
        super().__init__()
        self.parts: list[bytes] = []

    def write(self, data: bytes) -> None:
        self.parts.append(data)

    def nar(self) -> bytes:
        return b"".join(self.parts)


class _Bytes(huggorm.Source):  # type: ignore[misc]  # the type gate has no huggorm; see default.nix
    def __init__(self, data: bytes) -> None:
        super().__init__()
        self.data: bytes = data

    def read(self, n: int) -> bytes:
        out = self.data[:n]
        self.data = self.data[n:]
        return out


def _pick(known: list[StorePath], index: int) -> StorePath:
    """Index 0 is the absent path; any other index names one of the added paths, while there is one."""
    if index == 0 or len(known) == 1:
        return known[0]
    return known[1 + (index - 1) % (len(known) - 1)]


def _paths(paths: list[StorePath]) -> tuple[str, ...]:
    return tuple(sorted(str(path) for path in paths))


def _info(info: PathInfo) -> Plain:
    """Everything but `registration_time`, which is a clock reading."""
    deriver = info.deriver()
    ca = info.ca()
    return (
        str(info.path()),
        str(info.nar_hash()),
        info.nar_size(),
        None if deriver is None else str(deriver),
        None if ca is None else str(ca),
        info.ultimate(),
        _paths(info.references()),
        tuple(sorted(str(sig) for sig in info.sigs())),
    )


async def _ask(store: AsyncStore, ask: Ask, known: list[StorePath]) -> Plain:
    targets = [_pick(known, index) for index in ask.targets]
    first = targets[0]
    match ask.query:
        case Query.VALID:
            return bool(await store.is_valid_path(first))
        case Query.INFO:
            return _info(await store.query_path_info(first))
        case Query.VALID_PATHS:
            return _paths(await store.query_valid_paths(targets))
        case Query.REFERRERS:
            return _paths(await store.query_referrers(first))
        case Query.CLOSURE:
            return _paths(await store.compute_fs_closure(targets))
        case Query.REVERSE_CLOSURE:
            return _paths(await store.compute_fs_closure(targets, flip_direction=True))
        case Query.HASH_PART:
            found = await store.query_path_from_hash_part(first.to_string()[:32])
            return None if found is None else str(found)
        case Query.ALL_VALID:
            return _paths(await store.query_all_valid_paths())
        case Query.DERIVERS:
            return _paths(await store.query_valid_derivers(first))
        case Query.TOPO_SORT:
            return tuple(str(path) for path in await store.topo_sort_paths(targets))
        case Query.OUTPUT_MAP:
            return tuple(
                sorted((name, str(path)) for name, path in (await store.query_derivation_output_map(first)).items())
            )
        case Query.MISSING:
            missing = await store.query_missing([_target(path) for path in targets])
            return (
                _paths(missing.will_build()),
                _paths(missing.will_substitute()),
                _paths(missing.unknown()),
                missing.download_size(),
                missing.nar_size(),
            )
        case Query.NAR:
            sink = _Nar()
            await store.nar_from_path(first, sink)
            return hashlib.sha256(sink.nar()).hexdigest()
        case Query.TRUSTED:
            return str(await store.is_trusted_client())
        case Query.REALISATION:
            found = await store.query_realisation(_drv_output(first, OUTPUT_NAMES[0]))
            if found is None:
                return None
            return (
                found.id().to_string(),
                str(found.out_path()),
                tuple(str(sig) for sig in found.signatures()),
            )


def _drv_output(drv: StorePath, output: str) -> object:
    if KEYED_BY_PATH:
        return huggorm.DrvOutput(drv, output)
    # Any hash is a key; this one follows the path, so one derivation has one key.
    digest = hashlib.sha256(str(drv).encode()).digest()
    return huggorm.DrvOutput(huggorm.Hash(huggorm.HashAlgorithm.SHA256, digest), output)


def _target(path: StorePath) -> object:
    """Every output of a derivation, or the path itself."""
    if path.to_string().endswith(".drv"):
        return huggorm.DerivedPathBuilt(path, huggorm.OutputsSpec(all=True))
    return path


def _quote(text: str) -> str:
    return '"' + text.replace("\\", "\\\\").replace('"', '\\"') + '"'


def _aterm(name: str, inputs: list[StorePath]) -> str:
    """`_unparse` with the output path `checkInvariants` expects.

    With no input derivation, `hashDerivationModulo` hashes the text with every output path blank.
    The control daemon checks the path, so an error here shows as a refused add in both arms.
    """
    masked = hashlib.sha256(_unparse(name, "", inputs).encode()).digest()
    try:
        out = make_output_path("out", masked, name, "/nix/store")
    except ValueError:
        # A name no output path may carry: the output stays blank, for the daemons to refuse.
        out = ""
    return _unparse(name, out, inputs)


def _unparse(name: str, out: str, inputs: list[StorePath], script: str = "true", fixed: str = "") -> str:
    """A derivation with one output, in Nix's ATerm form (`Derivation::unparse`).

    `fixed` is the hex SHA-256 of a flat fixed output; empty, the output is input-addressed.
    """
    sources = ",".join(_quote(f"/nix/store/{path}") for path in sorted(str(p) for p in inputs))
    env = {"builder": "/bin/sh", "name": name, "out": out, "system": "x86_64-linux"}
    if fixed:
        env |= {"outputHash": fixed, "outputHashAlgo": "sha256", "outputHashMode": "flat"}
    pairs = ",".join(f"({_quote(key)},{_quote(value)})" for key, value in sorted(env.items()))
    algo = "sha256" if fixed else ""
    return (
        f'Derive([("out",{_quote(out)},{_quote(algo)},{_quote(fixed)})],[],[{sources}],"x86_64-linux","/bin/sh",'
        f'["-c",{_quote(script)}],[{pairs}])'
    )


# Shell builtins only: the sandbox has `/bin/sh` and nothing else.
_SPIN = "i=0; while [ $i -lt 300000 ]; do i=$((i+1)); done; "


def _script(make: Make) -> str:
    spin = _SPIN if make.slow else ""
    match make.body:
        case Body.WRITE | Body.FIXED:
            return f"{spin}printf '%s' '{make.text}' > $out"
        case Body.FIXED_WRONG:
            return f"{spin}printf '%s' '{make.text}-' > $out"
        case Body.FAIL:
            return f"{spin}exit 1"


def fixed_path(name: str, content: bytes) -> str:
    """`makeFixedOutputPath` of a flat SHA-256 (`store-dir-config.cc:129`): where a fixed output of `content` goes."""
    inner = hashlib.sha256(f"fixed:out:sha256:{hashlib.sha256(content).hexdigest()}:".encode()).digest()
    return make_store_path("output:out", "sha256", inner, name, "/nix/store")


def _make_aterm(make: Make) -> str:
    """The `.drv` text of `make`, with the output path `checkInvariants` expects, or blank for a name none may carry."""
    script = _script(make)
    if make.body in (Body.FIXED, Body.FIXED_WRONG):
        try:
            out = fixed_path(make.name, make.text.encode())
        except ValueError:
            out = ""
        return _unparse(make.name, out, [], script, hashlib.sha256(make.text.encode()).hexdigest())
    masked = hashlib.sha256(_unparse(make.name, "", [], script).encode()).digest()
    try:
        out = make_output_path("out", masked, make.name, "/nix/store")
    except ValueError:
        out = ""
    return _unparse(make.name, out, [], script)


def _build_result(result: object) -> Plain:
    """What a build answered, without its clock readings: `start_time`, `stop_time` and the CPU times."""
    success = result.success()  # type: ignore[attr-defined]  # the type gate has no huggorm; see default.nix
    if success is not None:
        outputs = tuple(sorted((name, str(real.out_path())) for name, real in success.built_outputs().items()))
        return ("success", str(success.status()), outputs)
    error = result.error()  # type: ignore[attr-defined]  # the type gate has no huggorm; see default.nix
    return ("failure", str(error.status), str(error), bool(error.is_non_deterministic))


def _settled(result: Plain) -> Plain:
    """A build result without the word that says whether this call or an earlier one built it."""
    if isinstance(result, tuple) and result[:1] == ("success",):
        return (result[0], result[2])
    return result


async def _build(store: AsyncStore, target: StorePath) -> Plain:
    [result] = await store.build_paths_with_results([_target(target)])
    return _build_result(result)


async def _build_until(reached: anyio.Event | None, store: AsyncStore, target: StorePath) -> None:
    """Build `target`, and give it up when `reached` is set."""
    if reached is None:
        await _build(store, target)
        return
    refused: NixError | None = None
    async with anyio.create_task_group() as group:

        async def leave() -> None:
            await reached.wait()
            group.cancel_scope.cancel()

        group.start_soon(leave)
        # The group would wrap the error, and `_apply` reads a `NixError`.
        try:
            await _build(store, target)
        except NixError as error:
            refused = error
        group.cancel_scope.cancel()
    if refused is not None:
        raise refused


async def _race(fresh: Callable[[], AsyncStore], target: StorePath, clients: int) -> Plain:
    results: list[Plain] = []

    async def one() -> None:
        results.append(_settled(await _build(fresh(), target)))

    async with anyio.create_task_group() as group:
        for _ in range(clients):
            group.start_soon(one)
    return tuple(sorted(results, key=repr))


async def _state(store: AsyncStore) -> Plain:
    paths = sorted(await store.query_all_valid_paths(), key=str)
    return tuple([_info(await store.query_path_info(path)) for path in paths])


async def _add(store: AsyncStore, add: Add, known: list[StorePath], scratch: Path) -> StorePath:
    references = [_pick(known, i) for i in add.references]
    if add.method is not huggorm.ContentAddressMethod.NAR:
        return await store.add_to_store(add.name, add.data, method=add.method, references=references)
    # `add_to_store` sends a flat dump, and `RemoteStore::addToStoreFromDump` (`remote-store.cc:429`)
    # refuses a flat dump with a NAR hash on every remote store (nixidae/nixidae#1289). `add_path_to_store`
    # sends a NAR.
    await anyio.Path(scratch).write_bytes(add.data)
    return await store.add_path_to_store(add.name, str(scratch), method=add.method, references=references)


async def _import(store: AsyncStore, staging: AsyncStore, op: Import) -> StorePath:
    """Add to `staging`, then send its NAR and path info: unsigned, which a trusted client may send."""
    path = await staging.add_to_store(op.name, op.data)
    info = await staging.query_path_info(path)
    sink = _Nar()
    await staging.nar_from_path(path, sink)
    await store.add_to_store_nar(info, _Bytes(sink.nar()), check_sigs=False)
    return path


def _gc_options(op: Collect, known: list[StorePath]) -> object:
    if op.action is not huggorm.GCAction.DELETE_SPECIFIC:
        return huggorm.GCOptions(action=op.action)
    targets = [_pick(known, i) for i in op.targets]
    return huggorm.GCOptions(action=op.action, paths_to_delete=huggorm.GCSpecificPaths(targets))


async def _apply(  # noqa: PLR0913 -- each is one fact of the arm or of the run
    store: AsyncStore,
    uri: str,
    op: Op,
    known: list[StorePath],
    scratch: Path,
    staging: AsyncStore,
    fresh: Callable[[], AsyncStore],
) -> tuple[Outcome, StorePath | None]:
    try:
        match op:
            case Add():
                path = await _add(store, op, known, scratch)
                return Outcome(value=str(path)), path
            case Derive():
                inputs = [_pick(known, i) for i in op.inputs]
                text = _aterm(op.name, inputs)
                path = await store.add_to_store(
                    f"{op.name}.drv", text.encode(), method=huggorm.ContentAddressMethod.TEXT, references=inputs
                )
                return Outcome(value=str(path)), path
            case Import():
                path = await _import(store, staging, op)
                return Outcome(value=str(path)), path
            case Ask():
                return Outcome(value=await _ask(store, op, known)), None
            case Realise():
                realisation = huggorm.Realisation(_drv_output(_pick(known, op.drv), op.output), _pick(known, op.out))
                await store.register_drv_output(realisation, check_sigs=False)
                return Outcome(), None
            case Copy():
                path = await staging.add_to_store(op.name, op.data)
                await staging.copy_closure(store, [path], check_sigs=False)
                return Outcome(value=str(path)), path
            case Root():
                await store.add_temp_root(_pick(known, op.target))
                return Outcome(), None
            case Collect():
                results = await store.collect_garbage(_gc_options(op, known))
                return Outcome(value=(tuple(sorted(results.paths())), results.bytes_freed())), None
            case Make():
                text = _make_aterm(op)
                path = await store.add_to_store(
                    f"{op.name}.drv", text.encode(), method=huggorm.ContentAddressMethod.TEXT, references=[]
                )
                return Outcome(value=str(path)), path
            case Build():
                return Outcome(value=await _build(store, _pick(known, op.target))), None
            case Abandon():
                # A client of its own, as a killed `nix build` is: a cancel during the handshake leaves Nix's
                # `RemoteStore` refusing every later call with "previously failed", which says nothing of the daemon.
                with anyio.move_on_after(op.after):
                    await _build_until(op.reached, fresh(), _pick(known, op.target))
                return Outcome(value=_settled(await _build(store, _pick(known, op.target)))), None
            case Race():
                return Outcome(value=await _race(fresh, _pick(known, op.target), op.clients)), None
            case State():
                return Outcome(value=await _state(store)), None
    except NixError as error:
        # The client names the store it asked, and the two arms listen on two sockets.
        return Outcome(error=(type(error).__name__, str(error).replace(uri, STORE_URI))), None


_PARSING = re.compile(r"error parsing derivation '[^']*': ")


def _on_purpose(op: Op, control: Outcome, pynixd: Outcome) -> bool:
    """A divergence pynixd makes on purpose, where both arms refuse and pynixd says why.

    The NIX-DEFECT of `drv_parser._check_monotonic`: before 2.36 the control merges a duplicate input
    source and refuses the output path; pynixd refuses the duplicate, as master does.

    The NIX-DEFECT of `drv_parser._Parser`: pynixd parses as master does, and before 2.36 Nix words a parse
    refusal its own way (`bad path '' in derivation`, where master says `path '' is not in the Nix store`). As in
    `test_parse_derivation`, such a lane compares a parse refusal by verdict alone; the git lane compares the words.

    The NIX-DEFECT of `drv_parser.parse_store_drv`: master names the derivation in a format error and not in the
    refusal of a store path in it; pynixd names it in both. The words after the name are compared.

    The NIX-DEFECT of `register.register_drv_output`: on 2.34 the control fails an SQLite constraint on an
    output path that is not valid; pynixd names the path.

    The NIX-DEVIATION of `collector.Collection.refuses`: a path that cannot go is refused by both, and pynixd
    names why. Upstream says "since it is still alive"; Determinate v3.24.0 names a temporary root
    `{nix-process:<pid>}` (`gc.cc:290`), where pynixd and Determinate's `main` name its file.
    """
    if control.error is None or pynixd.error is None:
        return False
    if isinstance(op, Derive | Make):
        parse = "error parsing derivation"
        if CANONICAL_ATERM:
            return control.error == (pynixd.error[0], _PARSING.sub("", pynixd.error[1], count=1))
        return parse in pynixd.error[1] and (parse in control.error[1] or ": duplicate store path '" in pynixd.error[1])
    if isinstance(op, Realise):
        return (
            not KEYED_BY_PATH
            and "NOT NULL constraint failed: Realisations.outputPath" in control.error[1]
            and "' is not valid" in pynixd.error[1]
        )
    if isinstance(op, Collect):
        return _same_refused_path(control.error[1], pynixd.error[1])
    return False


_REFUSED = re.compile(r"Cannot delete path '([^']+)' (since it is still alive|because it's)")


async def _debris_only(op: Op, control: AsyncStore, expected: Outcome, actual: Outcome) -> bool:
    """Whether the collections differ only in paths the control lists and holds no row for.

    NIX-DEFECT (#23): `LocalStore::addToStoreFromDump` (`src/libstore/local-store.cc:1363`) roots the path,
    moves the dump into place, then registers it. A registration that fails, such as a reference that is not
    valid, leaves the file. The collector walks the store directory (`gc.cc:839`), so the file is live while the
    root holds it and dead after. pynixd removes the file of a failed add (`add.one_unit`), so it lists neither.
    `test_failed_add` holds the case. Lillecarl/nix#451.
    """
    if not isinstance(op, Collect) or not isinstance(expected.value, tuple) or not isinstance(actual.value, tuple):
        return False
    (theirs, freed), (ours, our_freed) = expected.value, actual.value
    if not isinstance(theirs, tuple) or not isinstance(ours, tuple) or freed != our_freed:
        return False
    extra = set(theirs) - set(ours)
    if not extra or not set(ours) <= set(theirs):
        return False
    for path in extra:
        if not isinstance(path, str) or await control.is_valid_path(huggorm.StorePath(path.rsplit("/", 1)[1])):
            return False
    return True


def _same_refused_path(control: str, pynixd: str) -> bool:
    expected, actual = _REFUSED.search(control), _REFUSED.search(pynixd)
    return expected is not None and actual is not None and expected[1] == actual[1] and actual[2] == "because it's"


def _scrub(value: Plain, root: str) -> Plain:
    """`value` with the arm's chroot root, which a build message names, replaced by one word for both arms."""
    match value:
        case str():
            return value.replace(root, STORE_ROOT)
        case tuple():
            return tuple(_scrub(item, root) for item in value)
        case _:
            return value


_dumps = itertools.count()


async def _daemons() -> list[str]:
    """What each `nix` process waits on, and every file lock: the control's side of a hang is another process."""
    lines = []
    async for proc in anyio.Path("/proc").iterdir():
        if not proc.name.isdigit():
            continue
        try:
            argv = (await (proc / "cmdline").read_bytes()).split(b"\0")
            if not argv[0].endswith(b"nix") and b"nix-daemon" not in argv[0]:
                continue
            wchan = await (proc / "wchan").read_text()
            status = await (proc / "status").read_text()
        except OSError:
            # The process ended between the listing and the read.
            continue
        state = next((line for line in status.splitlines() if line.startswith(("State:", "PPid:"))), "")
        lines.append(f"pid {proc.name} {b' '.join(argv).decode(errors='replace')!r} wchan={wchan} {state}")
    lines += ["/proc/locks:", await anyio.Path("/proc/locks").read_text()]
    return lines


async def _dump(op: Op, uri: str) -> anyio.Path | None:
    """Every thread's stack and every task's await chain, under `$PYNIXD_TEST_LOG_DIR`, when an operation misses
    its deadline. pynixd's arm runs on this loop, so its side of a hang is here too (nixidae/nixidae#1903)."""
    logs = os.environ.get("PYNIXD_TEST_LOG_DIR")
    if logs is None:
        return None
    names = {thread.ident: thread.name for thread in threading.enumerate()}
    lines = [f"{op!r} on {uri} gave no answer in {OP_DEADLINE} s", ""]
    for ident, frame in sys._current_frames().items():  # noqa: SLF001 -- the only way to read another thread's frame
        lines += [f"thread {names.get(ident, '?')} ({ident}):", *traceback.format_stack(frame)]
    for task in asyncio.all_tasks():
        if sys.version_info >= (3, 14):
            lines.append(asyncio.format_call_graph(task))
        else:
            # 3.13 has no await graph: the task's own frames, which stop at its innermost await.
            text = io.StringIO()
            task.print_stack(file=text)
            lines.append(text.getvalue())
    lines += ["", *await _daemons()]
    lock = anyio.Path(uri.removeprefix("unix://").removesuffix(".sock")) / "nix/var/nix/db/big-lock"
    if await lock.exists():
        lines.append(f"{lock}: inode {(await lock.stat()).st_ino}")
    path = anyio.Path(logs) / "deadline" / f"{next(_dumps)}.txt"
    await path.parent.mkdir(parents=True, exist_ok=True)
    await path.write_text("\n".join(lines))
    return path


async def _bounded(  # noqa: PLR0913 -- `_apply`'s
    store: AsyncStore,
    uri: str,
    op: Op,
    known: list[StorePath],
    scratch: Path,
    staging: AsyncStore,
    fresh: Callable[[], AsyncStore],
) -> tuple[Outcome, StorePath | None]:
    # `arms.open_arms`: the socket `<root>.sock` sits beside the root.
    root = uri.removeprefix("unix://").removesuffix(".sock")
    answer: list[tuple[Outcome, StorePath | None]] = []

    async def operate(group: anyio.abc.TaskGroup) -> None:
        answer.append(await _apply(store, uri, op, known, scratch, staging, fresh))
        group.cancel_scope.cancel()

    async def watch() -> None:
        await anyio.sleep(OP_DEADLINE)
        # Before the cancel, while the hang is still there to see. Not in the outcome: the path differs per arm.
        await _dump(op, uri)
        group.cancel_scope.cancel()

    async with anyio.create_task_group() as group:
        group.start_soon(operate, group)
        group.start_soon(watch)
    if not answer:
        return Outcome(error=("Deadline", f"no answer in {OP_DEADLINE} s")), None
    [(outcome, added)] = answer
    error = None if outcome.error is None else (outcome.error[0], outcome.error[1].replace(root, STORE_ROOT))
    return Outcome(value=_scrub(outcome.value, root), error=error), added


async def run(
    arms: dict[str, AsyncStore],
    ops: list[Op],
    scratch: Path,
    staging: AsyncStore,
    open_store: Callable[[str], AsyncStore],
    answers: list[Outcome] | None = None,
) -> Divergence | None:
    """Apply `ops` to both stores, keyed by URI, control first; the first operation whose outcomes differ, or None.

    After the last operation, both stores must hold the same paths with the same path info. `staging` is a store of
    neither arm, where an `Import` makes its NAR. `open_store` opens another client of an arm's URI. `answers`
    receives the control's outcome of each step.
    """
    (control_uri, control), (pynixd_uri, pynixd) = arms.items()
    # The arm's own client opens its store first. Two first clients of a new store hang one `nix daemon` worker
    # until the other disconnects (Lillecarl/nix#450); `test_first_clients` holds that case for pynixd.
    for store in (control, pynixd):
        with anyio.fail_after(OP_DEADLINE):
            await store.is_valid_path(ABSENT)
    known = [ABSENT]
    for step, op in enumerate([*ops, State()]):
        expected, added = await _bounded(
            control, control_uri, op, known, scratch, staging, functools.partial(open_store, control_uri)
        )
        actual, _ = await _bounded(
            pynixd, pynixd_uri, op, known, scratch, staging, functools.partial(open_store, pynixd_uri)
        )
        if answers is not None:
            answers.append(expected)
        match op:
            case Add():
                kind = f"add {op.method}"
            case Ask():
                kind = str(op.query)
            case Derive():
                kind = "derive"
            case Import():
                kind = "import"
            case Realise():
                kind = "realise"
            case Copy():
                kind = "copy"
            case Root():
                kind = "root"
            case Collect():
                kind = f"gc {op.action}"
            case Make():
                kind = f"make {op.body}{' slow' if op.slow else ''}"
            case Abandon():
                kind = f"abandon after {op.after} s"
            case Race():
                kind = "race"
            case Build():
                # How a build ended, so the statistics show that builds ran at all.
                kind = f"build {expected.value[:2]}" if isinstance(expected.value, tuple) else "build"
            case State():
                kind = "state"
        # The fixed lists of `test_a_build_ends_the_same` run outside hypothesis, which refuses an event there.
        if currently_in_test_context():
            event(f"{kind}: {'error ' + expected.error[0] if expected.error else 'answered'}")
        if (
            expected != actual
            and not _on_purpose(op, expected, actual)
            and not await _debris_only(op, control, expected, actual)
        ):
            return Divergence(step=step, op=op, control=expected, pynixd=actual)
        if added is not None:
            known.append(added)
    return None
