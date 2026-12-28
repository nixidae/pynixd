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

from typing import TYPE_CHECKING, Final

import structlog

from nix_daemon_protocol.derivation_env import INLINE_CHARS, off_loop, text_size
from nix_daemon_protocol.derivation_output import OutputKind
from nix_daemon_protocol.store_dir import store_dir as current_store_dir

from .content_address import make_store_path
from .drv_parser import from_basic_derivation
from .memo import Memo

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping

    from nix_daemon_protocol.basic_derivation import BasicDerivation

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
# A store path is a content address of the text of the derivation, and the
# hash reads that text alone, so an entry can never go stale: a path that GC
# deleted and a client added again holds the same text.
HASHES: Memo[KeptHashes] = hashes_memo()
DEFERRED: Memo[bool] = deferred_memo()


def configure_memos(*, max_bytes: int, idle_seconds: float) -> None:
    """Bound the process's memos: *max_bytes* for each. A walk needs an entry in both (nixidae/nixidae#2399)."""
    HASHES.configure(max_bytes=max_bytes, idle_seconds=idle_seconds)
    DEFERRED.configure(max_bytes=max_bytes, idle_seconds=idle_seconds)


def sweep_memos() -> int:
    """Free entries of the process's memos idle past their lifetime; the count freed."""
    return HASHES.sweep() + DEFERRED.sweep()


async def has_deferred_input(parsed: Derivation, read: DerivationReader, cache: Memo[bool] | None = None) -> bool:
    """True when Nix master gives *parsed* no masked hash: ``maskInputDrvs`` (``derivation/masked.cc:93``) answers none.

    An input with a dynamic output does that, and so does an input that is neither fixed nor input-addressed, at
    any depth: its outputs are not known until it is built. Its dependents' outputs are then deferred too.
    :func:`output_hashes` still answers for such a derivation, because a daemon of Nix 2.x keys its realisations by
    that hash. A missing input answers no here; :func:`output_hashes` reports it.
    """
    if has_dynamic_output_input(parsed):
        return True
    memo = DEFERRED if cache is None else cache
    for path, _names in wanted_inputs(parsed):
        if await memo.get_or_compute(path, lambda path=path: _is_deferred(path, read, memo)):
            return True
    return False


async def _is_deferred(path: str, read: DerivationReader, memo: Memo[bool]) -> bool | None:
    drv = await read(path)
    if drv is None:
        return None
    return not drv.is_fixed_output and (has_unknown_output(drv) or await has_deferred_input(drv, read, memo))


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
) -> OutputHashes | None:
    """Return the hash of each output of *parsed*, as hexadecimal.

    Answers ``None`` when the closure gives no answer. A dynamic input
    derivation and a missing input derivation both do that, and neither one
    is a fault of the caller.

    *cache* holds the answer for each input derivation, and it lasts as long
    as the caller keeps it. The default is the one of this module, which lasts
    as long as the process. A test that wants no memory passes its own.
    """
    inputs = await input_hashes(parsed, read, HASHES if cache is None else cache)
    if inputs is None:
        return None
    return await _hash(parsed, inputs, mask_outputs=True)


async def basic_output_hashes(derivation: BasicDerivation) -> OutputHashes:
    """:func:`output_hashes` of a derivation as a ``BuildDerivation`` request holds it: with no input derivation."""
    return await _hash(from_basic_derivation(derivation), None, mask_outputs=True)


async def _hash(parsed: Derivation, inputs: dict[str, list[str]] | None, *, mask_outputs: bool) -> OutputHashes:
    return await off_loop(
        text_size(parsed.env),
        lambda: parsed.hash_derivation_modulo(mask_outputs=mask_outputs, input_drv_hashes=inputs),
    )


async def _closure_hashes(drv_path: str, read: DerivationReader, cache: Memo[KeptHashes]) -> KeptHashes | None:
    """The hashes of one input derivation, with the output paths in place, computed once for concurrent askers."""
    return await cache.get_or_compute(drv_path, lambda: _compute_closure_hashes(drv_path, read, cache))


def kept(hashes: OutputHashes) -> KeptHashes:
    return tuple(text for pair in hashes.items() for text in pair)


async def _compute_closure_hashes(drv_path: str, read: DerivationReader, cache: Memo[KeptHashes]) -> KeptHashes | None:
    parsed = await read(drv_path)
    if parsed is None:
        log.debug("drv_hash_input_missing", drv_path=drv_path)
        return None
    return await _kept_hashes(parsed, read, cache)


async def _kept_hashes(parsed: Derivation, read: DerivationReader, cache: Memo[KeptHashes]) -> KeptHashes | None:
    # A fixed output's hash is over its own path and content hash (`derivations.cc:902`), so its inputs, a whole
    # bootstrap for each `fetchurl`, stay unread.
    inputs = {} if parsed.is_fixed_output else await input_hashes(parsed, read, cache)
    if inputs is None:
        return None
    return kept(await _hash(parsed, inputs, mask_outputs=False))


async def hashes_as_input(
    parsed: Derivation, read: DerivationReader, cache: Memo[KeptHashes] | None = None
) -> KeptHashes | None:
    """What a walk will ask of *parsed* as an input, for :func:`remember`; ``None`` for one it has to read.

    Only for a derivation whose output paths were checked: of an input-addressed one that means that no input is deferred.
    Its input hashes are in *cache* from that check, so this reads no file.
    """
    if not parsed.is_fixed_output and set(parsed.output_kinds()) != {OutputKind.INPUT_ADDRESSED}:
        return None
    # The hash prints the whole text once more, and few use a large one as an input: a rendered manifest is the last of
    # its closure. A walk reads it when one does.
    if text_size(parsed.env) >= INLINE_CHARS:
        return None
    return await _kept_hashes(parsed, read, HASHES if cache is None else cache)


def remember(
    drv_path: str, hashes: KeptHashes | None, cache: Memo[KeptHashes] | None = None, deferred: Memo[bool] | None = None
) -> None:
    """Keep the *hashes* of :func:`hashes_as_input` for the valid path *drv_path*, in place of what is kept for it.

    A trusted client can add a ``.drv`` with no content address, so the path does not fix the text: ``None`` forgets.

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
) -> dict[str, list[str]] | None:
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
    wanted = wanted_inputs(parsed)
    found: dict[str, KeptHashes] = {}
    for input_drv, _names in wanted:
        hashes = await _closure_hashes(input_drv, read, cache)
        if hashes is None:
            return None
        found[input_drv] = hashes
    return names_by_digest(wanted, found)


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
