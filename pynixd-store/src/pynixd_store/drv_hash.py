"""``hashDerivationModulo`` over the closure of a derivation.

:meth:`Derivation.hash_derivation_modulo` hashes one derivation. It needs the hash
of each output that the derivation reads from another derivation, so this
walks the input derivations and collects those hashes.

``hashDerivationModulo`` at ``derivations.cc:891`` of Nix gives two rules, and
each one is easy to get wrong:

- **The walk does not mask the output paths, and the top of the walk does.**
  ``pathDerivationModulo`` calls ``hashDerivationModulo(..., false)``, and the
  caller of the outermost derivation passes ``true``.
- **The key of an input is the plain hexadecimal hash of that output.** Nix
  does not hash it a second time.

Measured against the 235 input-addressed derivations of one machine: the path
that ``makeOutputPath`` builds from each hash is the path that the derivation
itself states.

The hash names a derivation output on the wire, as ``sha256:<hex>!<name>``.
Issue nixidae/nixidae#218 gives the answer that needs it.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Final

import structlog

from nix_daemon_protocol.derivation_env import INLINE_CHARS, off_loop, text_size
from nix_daemon_protocol.derivation_output import OutputKind
from nix_daemon_protocol.store_dir import store_dir as current_store_dir

from .content_address import make_store_path
from .drv_parser import from_basic_derivation
from .memo import Found, Memo

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping

    from nix_daemon_protocol.basic_derivation import BasicDerivation

    from .drv_hash_table import DrvHashTable
    from .drv_parser import Derivation

log = structlog.get_logger(__name__)

type DerivationReader = Callable[[str], Awaitable[Derivation | None]]
type OutputHashes = dict[str, str]
type KeptHashes = tuple[str, ...]
"""An :data:`OutputHashes` as a memo keeps it: each output's name, then its hash.

A flat tuple of strings, not a dict: the memory collector stops visiting such a tuple, and visits every dict.
"""

DEFAULT_MEMO_BYTES: Final = 256 * 1024**2
"""Holds the output hashes of about half a million derivations: a sg1 deploy's closure is 36,632."""
DEFAULT_MEMO_IDLE_SECONDS: Final = 24 * 3600.0

_ENTRY_BYTES: Final = 400
"""Measured: an entry of one output costs about 500 bytes, its key and hash strings included."""


def _hashes_size(hashes: KeptHashes) -> int:
    return _ENTRY_BYTES + sum(map(len, hashes))


def hashes_memo(
    max_bytes: int = DEFAULT_MEMO_BYTES, idle_seconds: float = DEFAULT_MEMO_IDLE_SECONDS
) -> Memo[KeptHashes]:
    """A memo of output hashes of its own, as a test passes to :func:`output_hashes` to start with none."""
    return Memo(max_bytes=max_bytes, idle_seconds=idle_seconds, sizeof=_hashes_size)


def deferred_memo(max_bytes: int = DEFAULT_MEMO_BYTES, idle_seconds: float = DEFAULT_MEMO_IDLE_SECONDS) -> Memo[bool]:
    """A memo of :func:`has_deferred_input`'s answers. An entry counts as much as the smallest one of
    :func:`hashes_memo`, so the same *max_bytes* holds as many."""
    return Memo(max_bytes=max_bytes, idle_seconds=idle_seconds, sizeof=lambda _: _ENTRY_BYTES)


# **The walk reads every derivation of the closure, so it keeps the answers.**
# `DaemonStore.read_derivation` asks the daemon for the path information and
# then for a whole NAR, so one walk over a large closure is thousands of
# requests. A bound below one request's closure thrashes: at 20,000 entries a
# repeat walk of a 36,632-derivation closure read 46,631 of them again
# (nixidae/nixidae#1761).
#
# Each entry is proved: the text that was read is the one its store path is
# the content address of, and so is each text below that the answer reads. So
# an entry can never go stale: a path that GC deleted and a client added again
# holds the same text. A trusted client or a damaged disk can put another text
# there, and :class:`Known` holds what follows from that (nixidae/nixidae#2371).
VERSION: Final = 1
"""Of this module's answers. A change of what it answers for any text needs a new number: the store database keeps them
(:mod:`drv_hash_table`), and a row of another version does not count."""

HASHES: Memo[KeptHashes] = hashes_memo()
DEFERRED: Memo[bool] = deferred_memo()


@dataclass(slots=True)
class Known:
    """The answers that one request found, by path, proved or not. They end with the request.

    A memo refuses an answer that is not proved, and one that it has no room for. Without this table, each layer of a
    closure above such an input reads the layers below once for each path down: 12 layers of two files, 8,190 reads.
    """

    table: DrvHashTable | None = None
    """Where the store keeps the answers of earlier processes."""
    hashes: dict[str, Found[KeptHashes]] = field(default_factory=dict)
    deferred: dict[str, Found[bool]] = field(default_factory=dict)
    _asked: set[str] = field(default_factory=set)

    async def ask(self, inputs: list[tuple[str, list[str]]]) -> None:
        """Ask :attr:`table` in one question for what neither this request nor a memo knows of *inputs*."""
        if self.table is None or not self.table.asks:
            return
        unknown = [path for path, _names in inputs if path not in self._asked and not self._knows(path)]
        self._asked.update(unknown)
        for path, stored in (await self.table.ask(unknown)).items():
            self.keep(path, stored.hashes, deferred=stored.deferred)

    def _knows(self, path: str) -> bool:
        return (path in self.hashes or HASHES.peek(path) is not None) and (
            path in self.deferred or DEFERRED.peek(path) is not None
        )

    def keep(self, path: str, hashes: KeptHashes, *, deferred: bool) -> None:
        """A row of :attr:`table`: proved, so the memos keep it too."""
        self.hashes[path], self.deferred[path] = Found(hashes, proved=True), Found(deferred, proved=True)
        HASHES.put(path, hashes)
        DEFERRED.put(path, deferred)

    def paths(self) -> dict[str, None]:
        """Each derivation with an answer here, once, in the order of the answers."""
        return dict.fromkeys((*self.hashes, *self.deferred))


async def _find[T](
    path: str, memo: Memo[T], known: dict[str, Found[T]], compute: Callable[[], Awaitable[Found[T] | None]]
) -> Found[T] | None:
    found = known.get(path)
    if found is None and (found := await memo.get_or_find(path, compute)) is not None:
        known[path] = found
    return found


def configure_memos(*, max_bytes: int, idle_seconds: float) -> None:
    """Bound the process's memos: *max_bytes* for each. A walk needs an entry in both (nixidae/nixidae#2399)."""
    HASHES.configure(max_bytes=max_bytes, idle_seconds=idle_seconds)
    DEFERRED.configure(max_bytes=max_bytes, idle_seconds=idle_seconds)


def sweep_memos() -> int:
    """Free entries of the process's memos idle past their lifetime; the count freed."""
    return HASHES.sweep() + DEFERRED.sweep()


async def has_deferred_input(
    parsed: Derivation, read: DerivationReader, cache: Memo[bool] | None = None, known: Known | None = None
) -> Found[bool]:
    """True when Nix master gives *parsed* no masked hash: ``maskInputDrvs`` (``derivation/masked.cc:93``) answers none.

    An input with a dynamic output does that, and so does an input that is neither fixed nor input-addressed, at
    any depth: its outputs are not known until it is built. Its dependents' outputs are then deferred too.
    :func:`output_hashes` still answers for such a derivation, because a daemon of Nix 2.x keys its realisations by
    that hash. A missing input answers no here, which proves nothing; :func:`output_hashes` reports it.

    *known* is the request's own, for a caller that asks more than once.
    """
    if has_dynamic_output_input(parsed):
        return Found(value=True, proved=parsed.proved)
    memo = DEFERRED if cache is None else cache
    known = known or Known()
    proved = parsed.proved
    inputs = wanted_inputs(parsed)
    await known.ask(inputs)
    for path, _names in inputs:
        found = await _find(path, memo, known.deferred, lambda path=path: _is_deferred(path, read, memo, known))
        if found is None:
            proved = False  # what is missing now can come back deferred
        elif found.value:
            return Found(value=True, proved=parsed.proved and found.proved)
        else:
            proved = proved and found.proved
    return Found(value=False, proved=proved)


async def _is_deferred(path: str, read: DerivationReader, memo: Memo[bool], known: Known) -> Found[bool] | None:
    drv = await read(path)
    if drv is None:
        return None
    if drv.is_fixed_output:
        return Found(value=False, proved=drv.proved)
    if has_unknown_output(drv):
        return Found(value=True, proved=drv.proved)
    return await has_deferred_input(drv, read, memo, known)


def has_dynamic_output_input(drv: Derivation) -> bool:
    """True when *drv* uses an output of a derivation that a build makes."""
    return any(node.children for node in drv.dynamic_input_drvs.values())


def has_unknown_output(drv: Derivation) -> bool:
    """True when *drv*, no fixed output, has an output whose path is not known until it is built."""
    return any(kind is not OutputKind.INPUT_ADDRESSED for kind in drv.output_kinds())


async def output_hashes(
    parsed: Derivation,
    read: DerivationReader,
    cache: Memo[KeptHashes] | None = None,
    known: Known | None = None,
) -> OutputHashes | None:
    """Return the hash of each output of *parsed*, as hexadecimal.

    Answers ``None`` when the closure gives no answer. A dynamic input
    derivation and a missing input derivation both do that, and neither one
    is a fault of the caller.

    *cache* holds the answer for each input derivation, and it lasts as long
    as the caller keeps it. The default is the one of this module, which lasts
    as long as the process. A test that wants no memory passes its own.
    *known* is the request's own, for a caller that asks more than once.
    """
    inputs = await input_hashes(parsed, read, HASHES if cache is None else cache, known)
    if inputs is None:
        return None
    return await _hash(parsed, inputs.value, mask_outputs=True)


async def basic_output_hashes(derivation: BasicDerivation) -> OutputHashes:
    """:func:`output_hashes` of a derivation as a ``BuildDerivation`` request holds it: with no input derivation."""
    return await _hash(from_basic_derivation(derivation), None, mask_outputs=True)


async def _hash(parsed: Derivation, inputs: dict[str, list[str]] | None, *, mask_outputs: bool) -> OutputHashes:
    return await off_loop(
        text_size(parsed.env),
        lambda: parsed.hash_derivation_modulo(mask_outputs=mask_outputs, input_drv_hashes=inputs),
    )


async def _closure_hashes(
    drv_path: str, read: DerivationReader, cache: Memo[KeptHashes], known: Known
) -> Found[KeptHashes] | None:
    """The hashes of one input derivation, with the output paths in place, computed once for concurrent askers."""
    return await _find(drv_path, cache, known.hashes, lambda: _compute_closure_hashes(drv_path, read, cache, known))


def kept(hashes: OutputHashes) -> KeptHashes:
    return tuple(text for pair in hashes.items() for text in pair)


async def _compute_closure_hashes(
    drv_path: str, read: DerivationReader, cache: Memo[KeptHashes], known: Known
) -> Found[KeptHashes] | None:
    parsed = await read(drv_path)
    if parsed is None:
        log.debug("drv_hash_input_missing", drv_path=drv_path)
        return None
    return await _kept_hashes(parsed, read, cache, known)


async def _kept_hashes(
    parsed: Derivation, read: DerivationReader, cache: Memo[KeptHashes], known: Known
) -> Found[KeptHashes] | None:
    # A fixed output's hash is over its own path and content hash (`derivations.cc:902`), so its inputs, a whole
    # bootstrap for each `fetchurl`, stay unread.
    inputs: Found[dict[str, list[str]]] | None = Found({}, proved=True)
    if not parsed.is_fixed_output:
        inputs = await input_hashes(parsed, read, cache, known)
    if inputs is None:
        return None
    hashes = kept(await _hash(parsed, inputs.value, mask_outputs=False))
    return Found(hashes, proved=parsed.proved and inputs.proved)


async def hashes_as_input(
    parsed: Derivation,
    read: DerivationReader,
    deferred: Found[bool] | None,
    cache: Memo[KeptHashes] | None = None,
    known: Known | None = None,
) -> KeptHashes | None:
    """What a walk will ask of *parsed* as an input, for :func:`remember`; ``None`` for one it has to read.

    Only a proved answer, of a derivation with no deferred input: *deferred* is what :func:`has_deferred_input` said of
    it, ``None`` for a fixed output, which nobody asks. For one whose output paths were checked, the inputs' hashes are
    in the memo or in *known* from that check, so this reads no file.
    """
    if not parsed.proved:
        return None
    if not parsed.is_fixed_output and set(parsed.output_kinds()) != {OutputKind.INPUT_ADDRESSED}:
        return None
    # The hash prints the whole text once more, and few use a large one as an input: a rendered manifest is the last of
    # its closure. A walk reads it when one does.
    if text_size(parsed.env) >= INLINE_CHARS:
        return None
    if not parsed.is_fixed_output and (deferred is None or deferred.value or not deferred.proved):
        return None
    found = await _kept_hashes(parsed, read, HASHES if cache is None else cache, known or Known())
    return found.value if found is not None and found.proved else None


def remember(
    drv_path: str, hashes: KeptHashes | None, cache: Memo[KeptHashes] | None = None, deferred: Memo[bool] | None = None
) -> None:
    """Keep the *hashes* of :func:`hashes_as_input` for the valid path *drv_path*, in place of what is kept for it.

    ``None`` forgets: a trusted client can add a ``.drv`` with no content address, whose text is not the path's.

    An evaluation adds a derivation right before the ones that use it. Without this, the next add read the file back and
    parsed it, once for each memo: on dynhetz an add that read five inputs or more took 21 ms, and one that read none
    2.4 ms (nixidae/nixidae#2364).
    """
    cache = HASHES if cache is None else cache
    deferred = DEFERRED if deferred is None else deferred
    if hashes is None:
        cache.forget(drv_path)
        deferred.forget(drv_path)
        return
    cache.put(drv_path, hashes)
    deferred.put(drv_path, False)


async def input_hashes(
    parsed: Derivation,
    read: DerivationReader,
    cache: Memo[KeptHashes],
    known: Known | None = None,
) -> Found[dict[str, list[str]]] | None:
    """Collect ``{hexadecimal hash: [output name, ...]}`` for the input derivations.

    **A dynamic input takes part, and its tree does not.**
    ``hashDerivationModulo`` at ``derivations.cc:931`` walks ``drv.inputDrvs.map``
    and reads ``node.value``, which holds the direct outputs alone. It puts each
    one in a fresh map that carries no child, and ``Derivation::unparse`` writes
    that map. So an input that names a dynamic output only adds nothing to the
    text.

    This walk answered ``None`` for a dynamic derivation, so
    ``EnsureDerivedPathGoal`` could not re-key the realisation of one. The client
    asked ``queryPartialDerivationOutputMap`` for the derivation it instantiated,
    got no path, and ``nix-build.cc:730`` stopped the program on an assertion.
    ``dyn-drv:dep-built-drv`` is the test.

    The walk still reads each dynamic input, because Nix reads it as well:
    ``pathDerivationModulo`` runs for every entry of the map, and the derivation
    that it names has to be there.
    """
    known = known or Known()
    wanted = wanted_inputs(parsed)
    await known.ask(wanted)
    found: dict[str, KeptHashes] = {}
    proved = True
    for input_drv, _names in wanted:
        hashes = await _closure_hashes(input_drv, read, cache, known)
        if hashes is None:
            return None
        found[input_drv] = hashes.value
        proved = proved and hashes.proved
    inputs = names_by_digest(wanted, found)
    return None if inputs is None else Found(inputs, proved)


def wanted_inputs(parsed: Derivation) -> list[tuple[str, list[str]]]:
    """Each input derivation of *parsed*, with the outputs it reads from it."""
    wanted = [(str(path), names) for path, names in parsed.input_drvs.items()]
    return wanted + [(str(path), node.outputs) for path, node in parsed.dynamic_input_drvs.items()]


def names_by_digest(
    wanted: list[tuple[str, list[str]]], found: Mapping[str, KeptHashes]
) -> dict[str, list[str]] | None:
    """:func:`input_hashes` from the hashes *found* of each input; ``None`` when one lacks an output it is asked for."""
    # A set, sorted: Nix's `StringSet` (`derivations.cc:951`). Two fixed-output
    # inputs with one hash are one entry with one "out".
    inputs: dict[str, set[str]] = {}
    for input_drv, output_names in wanted:
        flat = found[input_drv]
        hashes = dict(zip(flat[::2], flat[1::2], strict=True))
        for output_name in output_names:
            digest = hashes.get(output_name)
            if digest is None:
                log.debug("drv_hash_output_missing", drv_path=input_drv, output=output_name)
                return None
            inputs.setdefault(digest, set()).add(output_name)
    return {digest: sorted(names) for digest, names in inputs.items()}


def output_path_name(drv_name: str, output_name: str) -> str:
    """``outputPathName`` at ``derivations.cc``: the name of an output's store path."""
    if output_name == "out":
        return drv_name
    return f"{drv_name}-{output_name}"


def make_output_path(output_id: str, hash_modulo: bytes, drv_name: str, store_dir: str = "") -> str:
    """``makeOutputPath``: the path of an input-addressed output.

    The store directory is a part of the hashed text. :func:`current_store_dir`
    reads the value of this process, and a default argument cannot: Python
    evaluates a default once, at import, and the daemon sets the directory
    after that.
    """
    name = output_path_name(drv_name, output_id)
    return make_store_path(f"output:{output_id}", "sha256", hash_modulo, name, store_dir or current_store_dir())
