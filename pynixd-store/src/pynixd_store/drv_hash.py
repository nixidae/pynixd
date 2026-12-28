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

from nix_daemon_protocol.derivation_env import off_loop, text_size
from nix_daemon_protocol.derivation_output import OutputKind
from nix_daemon_protocol.store_dir import store_dir as current_store_dir

from .content_address import make_store_path
from .drv_parser import from_basic_derivation
from .memo import Memo

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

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
DEFERRED: Memo[bool] = Memo(
    max_bytes=DEFAULT_MEMO_BYTES // 8, idle_seconds=DEFAULT_MEMO_IDLE_SECONDS, sizeof=lambda _: _ENTRY_BYTES
)


def configure_memos(*, max_bytes: int, idle_seconds: float) -> None:
    """Bound the process's memos: *max_bytes* for the hashes, an eighth of it for the deferred answers."""
    HASHES.configure(max_bytes=max_bytes, idle_seconds=idle_seconds)
    DEFERRED.configure(max_bytes=max_bytes // 8, idle_seconds=idle_seconds)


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
    if any(node.children for node in parsed.dynamic_input_drvs.values()):
        return True
    memo = DEFERRED if cache is None else cache
    for path in map(str, (*parsed.input_drvs, *parsed.dynamic_input_drvs)):
        if await memo.get_or_compute(path, lambda path=path: _is_deferred(path, read, memo)):
            return True
    return False


async def _is_deferred(path: str, read: DerivationReader, memo: Memo[bool]) -> bool | None:
    drv = await read(path)
    if drv is None:
        return None
    return not drv.is_fixed_output and (
        any(kind is not OutputKind.INPUT_ADDRESSED for kind in drv.output_kinds())
        or await has_deferred_input(drv, read, memo)
    )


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


async def _closure_hashes(drv_path: str, read: DerivationReader, cache: Memo[KeptHashes]) -> OutputHashes | None:
    """The hashes of one input derivation, with the output paths in place, computed once for concurrent askers."""
    kept = await cache.get_or_compute(drv_path, lambda: _compute_closure_hashes(drv_path, read, cache))
    return None if kept is None else dict(zip(kept[::2], kept[1::2], strict=True))


async def _compute_closure_hashes(drv_path: str, read: DerivationReader, cache: Memo[KeptHashes]) -> KeptHashes | None:
    parsed = await read(drv_path)
    if parsed is None:
        log.debug("drv_hash_input_missing", drv_path=drv_path)
        return None
    # A fixed output's hash is over its own path and content hash (`derivations.cc:902`), so its inputs, a whole
    # bootstrap for each `fetchurl`, stay unread.
    inputs = {} if parsed.is_fixed_output else await input_hashes(parsed, read, cache)
    if inputs is None:
        return None
    hashes = await _hash(parsed, inputs, mask_outputs=False)
    return tuple(text for pair in hashes.items() for text in pair)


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
    # A set, sorted: Nix's `StringSet` (`derivations.cc:951`). Two fixed-output
    # inputs with one hash are one entry with one "out".
    inputs: dict[str, set[str]] = {}
    wanted: list[tuple[str, list[str]]] = [(str(path), names) for path, names in parsed.input_drvs.items()]
    wanted += [(str(path), node.outputs) for path, node in parsed.dynamic_input_drvs.items()]
    for input_drv, output_names in wanted:
        hashes = await _closure_hashes(input_drv, read, cache)
        if hashes is None:
            return None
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
