"""The input hashes a registration needs, read from the store's files on one worker thread.

:func:`drv_hash.has_deferred_input` and :func:`drv_hash.output_hashes` read an input they do not know with an await for
each step, and each reads it for itself. Beside a busy event loop each await waits its turn: the 4,704 derivations
below one development shell took 34.7 s, and 1.9 s in one thread (nixidae/nixidae#2364). So :func:`fill` puts both
answers for every unknown input in their memos first, and those two then find them there.

This walk never reports a fault. An input that is missing, does not parse, or lacks an output that is asked for stays
out of the memos, with everything above it, and :mod:`drv_hash` reads it again and raises the error.
"""

from __future__ import annotations

import time
from typing import TYPE_CHECKING, Final, NamedTuple
from weakref import WeakValueDictionary

import anyio

from . import drv_hash
from .drv_parser import load_drv_file
from .errors import PynixdError

if TYPE_CHECKING:
    from collections.abc import Iterator

    from .drv_hash import KeptHashes
    from .drv_parser import Derivation
    from .store_layout import StoreLayout

SLICE_SECONDS: Final = 0.1
"""How long one walk keeps the others waiting. At the end of a slice its answers are in the memos for them."""
TURN_SECONDS: Final = 0.001
PAUSE_SECONDS: Final = 0.0002
"""After each turn of work the thread sleeps, so that the event loop gets the GIL.

Python takes the GIL from a running thread only after 5 ms, and the loop asks for it again after each system call. Over
4,704 files, a turn of the loop with 16 system calls took 5.2 ms at p99 without the pause and 1.3 ms with it, and the
walk 1.9 s and 2.5 s.
"""


class _Answer(NamedTuple):
    hashes: KeptHashes
    deferred: bool


class _Node(NamedTuple):
    path: str | None
    """``None`` for the derivation whose inputs are asked for."""
    drv: Derivation
    unread: Iterator[str]


# One walk at a time: two threads that run Python take turns anyway, and two adds that miss the same inputs must not
# both read them. The second finds the first one's answers in the memos, and in `_PARSED` what it is still reading.
_WALKING = anyio.Lock()
_PARSED: WeakValueDictionary[str, Derivation] = WeakValueDictionary()


def _kept(path: str) -> _Answer | None:
    """Both answers for *path*, from the memos. Safe on a worker thread: each is one read of a dict."""
    hashes, deferred = drv_hash.HASHES.peek(path), drv_hash.DEFERRED.peek(path)
    return None if hashes is None or deferred is None else _Answer(hashes, deferred)


def _node(path: str | None, drv: Derivation) -> _Node:
    # `_kept_hashes` says why a fixed output's inputs stay unread.
    fixed = path is not None and drv.is_fixed_output
    return _Node(path, drv, iter(() if fixed else [name for name, _ in drv_hash.wanted_inputs(drv)]))


class _Walk:
    """Depth first, so that a derivation is hashed after all its inputs and its text is dropped right then."""

    def __init__(self, top: Derivation, layout: StoreLayout) -> None:
        self._layout = layout
        self._open = [_node(None, top)]
        self._begun: set[str] = set()
        self._answers: dict[str, _Answer] = {}

    @property
    def ended(self) -> bool:
        return not self._open

    def advance(self, seconds: float) -> dict[str, _Answer]:
        """Walk for about *seconds*; the answers found. Runs on a worker thread, with :data:`_WALKING` held."""
        now = time.monotonic()
        until, turn = now + seconds, now + TURN_SECONDS
        found: dict[str, _Answer] = {}
        while self._open:
            node = self._open[-1]
            path = next((name for name in node.unread if name not in self._begun and self._answer(name) is None), None)
            if path is not None:
                self._begun.add(path)
                if (drv := self._load(path)) is not None:
                    self._open.append(_node(path, drv))
            else:
                self._open.pop()
                if node.path is not None and self._answer(node.path) is None:
                    answer = self._settle(node.drv)
                    if answer is not None:
                        self._answers[node.path] = found[node.path] = answer
            now = time.monotonic()
            if now >= until:
                break
            if now >= turn:
                time.sleep(PAUSE_SECONDS)
                turn = time.monotonic() + TURN_SECONDS
        return found

    def _answer(self, path: str) -> _Answer | None:
        return self._answers.get(path) or _kept(path)

    def _load(self, path: str) -> Derivation | None:
        if (drv := _PARSED.get(path)) is not None:
            return drv
        try:
            drv = load_drv_file(path, self._layout)
        except (OSError, ValueError, PynixdError):
            return None  # `drv_hash` reads it again, and its error reaches the client
        if drv is not None:
            _PARSED[path] = drv
        return drv

    def _settle(self, drv: Derivation) -> _Answer | None:
        """The answer for *drv*, whose inputs were all tried; ``None`` when one of them has none."""
        if drv.is_fixed_output:
            return _Answer(drv_hash.kept(drv.hash_derivation_modulo(mask_outputs=False, input_drv_hashes={})), False)
        wanted = drv_hash.wanted_inputs(drv)
        inputs: dict[str, _Answer] = {}
        for path, _names in wanted:
            answer = self._answer(path)
            if answer is None:
                return None
            inputs[path] = answer
        digests = drv_hash.names_by_digest(wanted, {path: answer.hashes for path, answer in inputs.items()})
        if digests is None:
            return None
        return _Answer(
            drv_hash.kept(drv.hash_derivation_modulo(mask_outputs=False, input_drv_hashes=digests)),
            drv_hash.has_unknown_output(drv)
            or drv_hash.has_dynamic_output_input(drv)
            or any(answer.deferred for answer in inputs.values()),
        )


async def fill(parsed: Derivation, layout: StoreLayout) -> None:
    """Put what :mod:`drv_hash` will ask of the inputs of *parsed* in its memos, from the files of *layout*."""
    if all(_kept(path) is not None for path, _names in drv_hash.wanted_inputs(parsed)):
        return
    walk = _Walk(parsed, layout)
    while not walk.ended:
        async with _WALKING:
            found = await anyio.to_thread.run_sync(walk.advance, SLICE_SECONDS)
            for path, answer in found.items():
                drv_hash.HASHES.fill(path, answer.hashes)
                drv_hash.DEFERRED.fill(path, answer.deferred)
